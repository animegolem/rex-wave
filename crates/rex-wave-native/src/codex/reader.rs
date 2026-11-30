//! Background stdout NDJSON reader and wire-ordered event projection for
//! native Codex `app-server` worker processes.

use super::*;

pub(super) async fn run_codex_stdout_reader(
    weak_bridge: Weak<CodexBridge>,
    worker: Arc<CodexWorkerState>,
    stdout: tokio::process::ChildStdout,
    stderr_task: tokio::task::JoinHandle<String>,
    pgid_slot: PgidSlot,
) {
    let mut reader = BufReader::new(stdout);
    let mut scratch = Vec::with_capacity(4096);

    while let Ok(Some(item)) =
        read_bounded_line(&mut reader, &mut scratch, MAX_STDOUT_LINE_BYTES).await
    {
        match item {
            BoundedLine::Line(line) => {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
                    continue;
                };
                handle_codex_message(&weak_bridge, &worker, &val);
            }
            BoundedLine::Oversized(total) => {
                worker
                    .log
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push_event(AgentEventKind::Other {
                        bb_type: format!("oversized_stdout_line_dropped: {total} bytes"),
                    });
            }
        }
    }

    let stderr_tail = tokio::time::timeout(Duration::from_millis(500), stderr_task)
        .await
        .ok()
        .and_then(|r| r.ok())
        .unwrap_or_default();

    {
        let mut core = worker.lock_core();
        core.fail_all_pending_rpc("Codex stdout closed");
        if core.lifecycle.is_retiring_or_retired() {
            return;
        }
        core.lifecycle.mark_dead();
        core.stdin_tx.take();
    }
    // Codex app-server has no post-exit session resume; revoke its bearer token and reap its group.
    revoke_native_worker_token(worker.state_dir.as_deref(), &worker.thread);

    let exit_status = if let Some(mut live) = worker.live_child.lock().await.take() {
        let st = tokio::time::timeout(Duration::from_secs(2), live.child.wait())
            .await
            .ok()
            .and_then(|r| r.ok());
        live.mark_reaped();
        claim_and_kill_pgid(&pgid_slot);
        st
    } else {
        claim_and_kill_pgid(&pgid_slot);
        None
    };

    let (had_in_flight_or_queued, cancelled_prompts) = {
        let mut core = worker.lock_core();
        if core.lifecycle.is_retiring_or_retired() {
            return;
        }
        core.pending_approvals.clear();
        let active = core.turn_state.in_flight
            || core.turn_state.active_turn_id.is_some()
            || !core.turn_state.queued_turns.is_empty();
        let drained = core.turn_state.clear_and_drain();
        (active, drained)
    };
    push_cancelled_prompts(&worker.log, cancelled_prompts, "process_exit");

    let already_terminal = {
        let log = worker.log.lock().unwrap_or_else(|e| e.into_inner());
        !had_in_flight_or_queued
            && matches!(
                log.activity,
                Activity::Refused { .. } | Activity::Errored { .. } | Activity::Idle
            )
    };
    if already_terminal {
        return;
    }

    let detail = match exit_status {
        Some(st) if !stderr_tail.is_empty() => {
            format!("Codex app-server exited with {st}: {stderr_tail}")
        }
        Some(st) => format!("Codex app-server exited with {st}"),
        None if !stderr_tail.is_empty() => {
            format!("Codex app-server closed unexpectedly: {stderr_tail}")
        }
        None => "Codex app-server closed unexpectedly".to_owned(),
    };
    let act = if is_refusal_error_text(&detail) {
        Activity::Refused { reason: detail }
    } else {
        Activity::Errored { error: detail }
    };
    worker.emit_activity(act, true);
}

fn record_turn_started_wire_ordered(
    worker: &Arc<CodexWorkerState>,
    turn_id: &str,
    status: Option<&str>,
) {
    let push_started = {
        let mut core = worker.lock_core();
        if core.turn_state.completed_turns.contains(turn_id) {
            return;
        }
        let terminal = status.is_some_and(|s| matches!(s, "completed" | "failed" | "interrupted"));
        if !terminal {
            core.turn_state.in_flight = true;
            core.turn_state.active_turn_id = Some(turn_id.to_owned());
        }
        core.turn_state.started_turns.insert(turn_id.to_owned())
    };
    if push_started {
        worker
            .log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push_event(AgentEventKind::TurnStarted);
    }
}

fn handle_codex_message(
    weak_bridge: &Weak<CodexBridge>,
    worker: &Arc<CodexWorkerState>,
    val: &Value,
) {
    let has_method = val.get("method").and_then(|v| v.as_str()).is_some();
    let has_id = val.get("id").is_some_and(|v| !v.is_null());

    // Response to a client->server JSON-RPC request.
    if has_id && !has_method {
        if let Some(id_num) = val.get("id").and_then(|v| v.as_u64()) {
            let (was_turn_start, pending_tx) = {
                let mut core = worker.lock_core();
                let was = core.turn_state.turn_start_rpc_ids.remove(&id_num);
                let tx = core.pending_rpc.remove(&id_num);
                (was, tx)
            };

            if was_turn_start
                && val.get("error").is_none_or(Value::is_null)
                && let Some(res) = val.get("result")
                && let Some(turn_id) = res
                    .get("turn")
                    .and_then(|t| t.get("id"))
                    .or_else(|| res.get("turnId"))
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
            {
                let status = res
                    .get("turn")
                    .and_then(|t| t.get("status"))
                    .and_then(Value::as_str);
                record_turn_started_wire_ordered(worker, turn_id, status);
            }

            if let Some(tx) = pending_tx {
                if let Some(err) = val.get("error").filter(|v| !v.is_null()) {
                    let msg = err
                        .get("message")
                        .and_then(|v| v.as_str())
                        .map(str::to_owned)
                        .unwrap_or_else(|| err.to_string());
                    let _ = tx.send(Err(msg));
                } else if let Some(res) = val.get("result") {
                    let _ = tx.send(Ok(res.clone()));
                } else {
                    let _ = tx.send(Err("malformed JSON-RPC response missing result".into()));
                }
            }
        }
        return;
    }

    let Some(method) = val.get("method").and_then(|v| v.as_str()) else {
        return;
    };
    let params = val.get("params").unwrap_or(&Value::Null);

    // Server->client JSON-RPC request (approvals / user input).
    if has_id {
        let rpc_id = val.get("id").cloned().unwrap_or(Value::Null);
        if let Some(interaction) = parse_codex_approval_request(&rpc_id, method, params) {
            let requested_permissions = (method == "item/permissions/requestApproval")
                .then(|| params.get("permissions").cloned())
                .flatten();
            let question_ids = match &interaction.kind {
                InteractionKind::Question { questions } => {
                    Some(questions.iter().map(|q| q.id.clone()).collect())
                }
                _ => None,
            };
            let publish_now = {
                let mut core = worker.lock_core();
                let was_empty = core.pending_approvals.is_empty();
                core.pending_approvals.push_back(PendingCodexApproval {
                    interaction: interaction.clone(),
                    rpc_id,
                    method: method.to_owned(),
                    requested_permissions,
                    question_ids,
                });
                was_empty
            };
            {
                let mut log = worker.log.lock().unwrap_or_else(|e| e.into_inner());
                log.push_event(AgentEventKind::Other {
                    bb_type: format!("approval_request: {}", interaction.summary),
                });
            }
            if publish_now {
                worker.emit_activity(Activity::Blocked { interaction }, false);
            }
        } else if let Some(tx) = worker.lock_core().stdin_tx.clone() {
            let err_payload = json!({
                "jsonrpc": "2.0",
                "id": rpc_id,
                "error": {
                    "code": -32601,
                    "message": format!("unsupported server request method '{method}'"),
                }
            })
            .to_string();
            let (reply_tx, _) = oneshot::channel();
            let _ = tx.send((err_payload, reply_tx));
        }
        return;
    }

    // Server->client JSON-RPC notification.
    match method {
        "serverRequest/resolved" => {
            let Some(req_id) = params.get("requestId") else {
                return;
            };
            let next_state = {
                let mut core = worker.lock_core();
                let was_front = core
                    .pending_approvals
                    .front()
                    .is_some_and(|p| &p.rpc_id == req_id);
                core.pending_approvals.retain(|p| &p.rpc_id != req_id);
                was_front.then(|| {
                    core.pending_approvals
                        .front()
                        .map(|p| p.interaction.clone())
                })
            };
            if let Some(maybe_next) = next_state {
                match maybe_next {
                    Some(next_interaction) => {
                        worker.emit_activity(
                            Activity::Blocked {
                                interaction: next_interaction,
                            },
                            false,
                        );
                    }
                    None => {
                        worker.emit_activity(Activity::Working, false);
                    }
                }
            }
        }
        "turn/started" => {
            if let Some(tid) = params
                .get("turn")
                .and_then(|t| t.get("id"))
                .or_else(|| params.get("turnId"))
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
            {
                let status = params
                    .get("turn")
                    .and_then(|t| t.get("status"))
                    .and_then(Value::as_str);
                record_turn_started_wire_ordered(worker, tid, status);
            }
            let needs_working = {
                let log = worker.log.lock().unwrap_or_else(|e| e.into_inner());
                !matches!(log.activity, Activity::Working | Activity::Blocked { .. })
            };
            if needs_working {
                worker.emit_activity(Activity::Working, false);
            }
        }
        "item/started" => {
            if let Some(item) = params.get("item")
                && let Some(ev_kind) = normalize_codex_item_started(item)
            {
                worker
                    .log
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push_event(ev_kind);
            }
        }
        "item/agentMessage/delta" => {
            if let Some(delta) = params.get("delta").and_then(|v| v.as_str())
                && !delta.is_empty()
            {
                if let Some(item_id) = params.get("itemId").and_then(|v| v.as_str()) {
                    worker.lock_core().streamed_items.insert(item_id.to_owned());
                }
                worker
                    .log
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push_event(AgentEventKind::AssistantText {
                        text: delta.to_owned(),
                    });
            }
        }
        "item/completed" => {
            if let Some(item) = params.get("item") {
                let item_id = item.get("id").and_then(|v| v.as_str());
                let already_streamed =
                    item_id.is_some_and(|id| worker.lock_core().streamed_items.remove(id));
                if let Some(ev_kind) = normalize_codex_item_completed(item, already_streamed) {
                    worker
                        .log
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .push_event(ev_kind);
                }
            }
        }
        "thread/tokenUsage/updated" => {
            if let Some(usage) = parse_codex_token_usage(params) {
                let mut log = worker.log.lock().unwrap_or_else(|e| e.into_inner());
                log.usage = Some(usage.clone());
                log.push_event(AgentEventKind::Usage { usage });
            }
        }
        "error" => {
            let will_retry = params
                .get("willRetry")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            if !will_retry && let Some(err) = params.get("error").filter(|v| !v.is_null()) {
                worker.lock_core().last_error = Some(err.clone());
                let msg = err
                    .get("message")
                    .and_then(|v| v.as_str())
                    .unwrap_or("Codex error");
                worker
                    .log
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push_event(AgentEventKind::Other {
                        bb_type: format!("error: {msg}"),
                    });
            }
        }
        "turn/completed" => {
            let completed_tid = params
                .get("turn")
                .and_then(|t| t.get("id"))
                .or_else(|| params.get("turnId"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);

            let prior_err = {
                let mut core = worker.lock_core();
                core.pending_approvals.clear();
                core.last_error.take()
            };
            {
                let mut log = worker.log.lock().unwrap_or_else(|e| e.into_inner());
                log.pending = None;
                log.push_event(AgentEventKind::TurnEnded);
            }
            let activity = classify_codex_turn(params, prior_err.as_ref());

            let (next_queued, codex_tid, cancelled_prompts) = {
                let mut core = worker.lock_core();
                if let Some(ref tid) = completed_tid {
                    core.turn_state.completed_turns.insert(tid.clone());
                    if core.turn_state.active_turn_id.as_deref() == Some(tid.as_str()) {
                        core.turn_state.active_turn_id = None;
                    }
                } else {
                    core.turn_state.active_turn_id = None;
                }
                if !core.lifecycle.is_retiring_or_retired()
                    && matches!(activity, Activity::Idle)
                    && let Some(next) = core.turn_state.queued_turns.pop_front()
                {
                    core.turn_state.in_flight = true;
                    (Some(next), core.codex_thread_id.clone(), Vec::new())
                } else {
                    core.turn_state.in_flight = false;
                    let drained = if !matches!(activity, Activity::Idle) {
                        core.turn_state.queued_turns.drain(..).collect::<Vec<_>>()
                    } else {
                        Vec::new()
                    };
                    (None, None, drained)
                }
            };

            if !cancelled_prompts.is_empty() {
                let why = match &activity {
                    Activity::Refused { .. } => "turn_refused",
                    Activity::Errored { .. } => "turn_errored",
                    _ => "turn_ended",
                };
                push_cancelled_prompts(&worker.log, cancelled_prompts, why);
            }

            if let (Some(next_prompt), Some(codex_tid)) = (next_queued, codex_tid)
                && let Some(bridge) = weak_bridge.upgrade()
            {
                let w = worker.clone();
                tokio::spawn(async move {
                    let _guard = w.turn_lock.lock().await;
                    if !w.lock_core().lifecycle.is_retiring_or_retired() {
                        let _ = bridge
                            .start_codex_turn_now(&w, codex_tid, &next_prompt)
                            .await;
                    }
                });
                return;
            }

            worker.emit_activity(activity, true);
        }
        _ => {}
    }
}

fn normalize_codex_item_started(item: &Value) -> Option<AgentEventKind> {
    match item.get("type").and_then(|v| v.as_str())? {
        "commandExecution" => {
            let summary = item
                .get("command")
                .and_then(|v| v.as_str())
                .map(|s| truncate_summary(s, 240))
                .unwrap_or_default();
            Some(AgentEventKind::ToolCall {
                name: "command_execution".into(),
                summary,
            })
        }
        "fileChange" => {
            let summary = summarize_file_changes(item);
            Some(AgentEventKind::ToolCall {
                name: "file_change".into(),
                summary,
            })
        }
        "mcpToolCall" | "dynamicToolCall" => {
            let name = item
                .get("tool")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .unwrap_or("tool")
                .to_owned();
            let summary = item
                .get("arguments")
                .filter(|v| !v.is_null())
                .map(|v| truncate_summary(&v.to_string(), 240))
                .unwrap_or_default();
            Some(AgentEventKind::ToolCall { name, summary })
        }
        "webSearch" => {
            let summary = item
                .get("query")
                .and_then(|v| v.as_str())
                .map(|s| truncate_summary(s, 240))
                .unwrap_or_default();
            Some(AgentEventKind::ToolCall {
                name: "web_search".into(),
                summary,
            })
        }
        _ => None,
    }
}

fn normalize_codex_item_completed(item: &Value, already_streamed: bool) -> Option<AgentEventKind> {
    let status = item
        .get("status")
        .and_then(|v| v.as_str())
        .unwrap_or("completed");
    match item.get("type").and_then(|v| v.as_str())? {
        "agentMessage" => {
            if already_streamed {
                return None;
            }
            let text = item
                .get("text")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())?;
            Some(AgentEventKind::AssistantText {
                text: text.to_owned(),
            })
        }
        "commandExecution" => {
            let exit_ok = item
                .get("exitCode")
                .and_then(|v| v.as_i64())
                .is_none_or(|c| c == 0);
            let ok = status == "completed" && exit_ok;
            let summary = item
                .get("aggregatedOutput")
                .or_else(|| item.get("command"))
                .and_then(|v| v.as_str())
                .map(|s| truncate_summary(s, 240))
                .unwrap_or_default();
            Some(AgentEventKind::ToolResult {
                name: "command_execution".into(),
                ok,
                summary,
            })
        }
        "fileChange" => {
            let ok = status == "completed";
            Some(AgentEventKind::ToolResult {
                name: "file_change".into(),
                ok,
                summary: summarize_file_changes(item),
            })
        }
        "mcpToolCall" => {
            let name = item
                .get("tool")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .unwrap_or("mcp_tool")
                .to_owned();
            let ok = status == "completed" && item.get("error").is_none_or(|e| e.is_null());
            let summary = item
                .get("error")
                .filter(|v| !v.is_null())
                .or_else(|| item.get("result").filter(|v| !v.is_null()))
                .map(|v| truncate_summary(&v.to_string(), 240))
                .unwrap_or_default();
            Some(AgentEventKind::ToolResult { name, ok, summary })
        }
        "dynamicToolCall" => {
            let name = item
                .get("tool")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .unwrap_or("dynamic_tool")
                .to_owned();
            let ok = item
                .get("success")
                .and_then(|v| v.as_bool())
                .unwrap_or(status == "completed");
            let summary = item
                .get("contentItems")
                .map(|v| truncate_summary(&v.to_string(), 240))
                .unwrap_or_default();
            Some(AgentEventKind::ToolResult { name, ok, summary })
        }
        "webSearch" => {
            let summary = item
                .get("query")
                .and_then(|v| v.as_str())
                .map(|s| truncate_summary(s, 240))
                .unwrap_or_default();
            Some(AgentEventKind::ToolResult {
                name: "web_search".into(),
                ok: true,
                summary,
            })
        }
        _ => None,
    }
}

fn summarize_file_changes(item: &Value) -> String {
    if let Some(arr) = item.get("changes").and_then(|v| v.as_array()) {
        let paths: Vec<&str> = arr
            .iter()
            .filter_map(|c| c.get("path").and_then(|v| v.as_str()))
            .collect();
        if !paths.is_empty() {
            return truncate_summary(&paths.join(", "), 240);
        }
    }
    String::new()
}
