//! Background stdout `stream-json` reader and event projection for native
//! Claude Code worker processes.

use super::*;

pub(super) async fn run_claude_stdout_reader(
    weak_bridge: Weak<ClaudeBridge>,
    worker: Arc<ClaudeWorkerState>,
    stdout: tokio::process::ChildStdout,
    stderr_task: tokio::task::JoinHandle<String>,
    generation: u64,
    pgid_slot: PgidSlot,
) {
    let mut reader = BufReader::new(stdout);
    let mut scratch = Vec::with_capacity(4096);
    let mut prior_refusal: Option<String> = None;
    let mut last_assistant_usage: Option<ThreadContextUsage> = None;

    while let Ok(Some(item)) =
        read_bounded_line(&mut reader, &mut scratch, MAX_STDOUT_LINE_BYTES).await
    {
        if worker.lock_core().generation != generation {
            break;
        }
        match item {
            BoundedLine::Line(line) => {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
                    continue;
                };
                handle_claude_line(
                    &weak_bridge,
                    &worker,
                    &val,
                    &mut prior_refusal,
                    &mut last_assistant_usage,
                    generation,
                );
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
        if core.lifecycle.is_retiring_or_retired() {
            return;
        }
        // If a newer generation was already spawned (e.g. `--resume`), reap only our own
        // process group and never clobber the newer generation's turn or stdin state.
        if core.generation != generation {
            drop(core);
            claim_and_kill_pgid(&pgid_slot);
            return;
        }
        if core
            .stdin_tx
            .as_ref()
            .is_some_and(|(g, _)| *g == generation)
        {
            core.stdin_tx.take();
        }
    }

    let exit_status = {
        let mut guard = worker.live_child.lock().await;
        if guard.as_ref().is_some_and(|l| l.generation == generation) {
            if let Some(mut live) = guard.take() {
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
            }
        } else {
            claim_and_kill_pgid(&pgid_slot);
            None
        }
    };

    let (owns_state, mid_turn, resume_target, cancelled_prompts, revoke_token) = {
        let mut core = worker.lock_core();
        core.pending_controls.retain(|c| c.generation != generation);
        if core.lifecycle.is_retiring_or_retired() || core.generation != generation {
            (false, false, None, Vec::new(), false)
        } else {
            let can_resume = core.session_id.is_some();
            if !can_resume {
                core.lifecycle.mark_dead();
            }
            if core.turn_queue.dispatching
                || (core.turn_queue.in_flight && core.turn_queue.in_flight_generation != generation)
            {
                (false, false, None, Vec::new(), !can_resume)
            } else {
                let was_in_flight = core.turn_queue.in_flight;
                let unstarted = core.turn_queue.unstarted_prompt.take();
                core.turn_queue.interrupt_pending = false;
                if exit_status.is_some_and(|s| s.success()) && can_resume {
                    if let Some(p) = unstarted {
                        core.generation = core.generation.saturating_add(1);
                        let next_gen = core.generation;
                        core.turn_queue.in_flight = true;
                        core.turn_queue.in_flight_generation = next_gen;
                        (true, was_in_flight, Some((p, false)), Vec::new(), false)
                    } else if let Some(next) = core.turn_queue.queued.pop_front() {
                        core.generation = core.generation.saturating_add(1);
                        let next_gen = core.generation;
                        core.turn_queue.in_flight = true;
                        core.turn_queue.in_flight_generation = next_gen;
                        (true, was_in_flight, Some((next, true)), Vec::new(), false)
                    } else {
                        core.turn_queue.in_flight = false;
                        (true, was_in_flight, None, Vec::new(), false)
                    }
                } else {
                    core.turn_queue.in_flight = false;
                    let drained = core.turn_queue.queued.drain(..).collect::<Vec<_>>();
                    (true, was_in_flight, None, drained, !can_resume)
                }
            }
        }
    };

    if revoke_token {
        revoke_native_worker_token(worker.state_dir.as_deref(), &worker.thread);
    }

    if !owns_state {
        return;
    }

    if !cancelled_prompts.is_empty() {
        push_cancelled_prompts(&worker.log, cancelled_prompts, "process_exit");
    }

    {
        let mut log = worker.log.lock().unwrap_or_else(|e| e.into_inner());
        log.pending = None;
    }

    if let Some((next_prompt, record_user_event)) = resume_target
        && let Some(bridge) = weak_bridge.upgrade()
    {
        let w = worker.clone();
        tokio::spawn(async move {
            let _guard = w.turn_lock.lock().await;
            if !w.lock_core().lifecycle.is_retiring_or_retired() {
                let _ = bridge
                    .dispatch_prompt_now(&w, &next_prompt, record_user_event)
                    .await;
            }
        });
        return;
    }

    match exit_status {
        Some(status) if status.success() => {
            if mid_turn {
                if let Some(reason) = prior_refusal.take() {
                    worker.emit_activity(Activity::Refused { reason }, true);
                } else {
                    worker.emit_activity(Activity::Idle, true);
                }
            }
        }
        Some(status) => {
            if mid_turn {
                let detail = if stderr_tail.is_empty() {
                    format!("Claude process exited with {status}")
                } else {
                    format!("Claude process exited with {status}: {stderr_tail}")
                };
                let act = if is_refusal_error_text(&detail) {
                    Activity::Refused { reason: detail }
                } else {
                    Activity::Errored { error: detail }
                };
                worker.emit_activity(act, true);
            }
        }
        None => {
            if mid_turn {
                let detail = if stderr_tail.is_empty() {
                    "Claude process terminated unexpectedly".to_owned()
                } else {
                    format!("Claude process terminated unexpectedly: {stderr_tail}")
                };
                worker.emit_activity(Activity::Errored { error: detail }, true);
            }
        }
    }
}

fn handle_claude_line(
    weak_bridge: &Weak<ClaudeBridge>,
    worker: &Arc<ClaudeWorkerState>,
    val: &Value,
    prior_refusal: &mut Option<String>,
    last_assistant_usage: &mut Option<ThreadContextUsage>,
    generation: u64,
) {
    let ty = val.get("type").and_then(|v| v.as_str());
    {
        let mut core = worker.lock_core();
        if core.generation != generation {
            return;
        }
        if let Some(sid) = val
            .get("session_id")
            .or_else(|| val.get("sessionId"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            core.session_id = Some(sid.to_owned());
        }
        // Only turn-execution frames prove the process consumed a newly written stdin prompt;
        // ambient frames like `rate_limit_event` or `control_response` must leave `unstarted_prompt`
        // armed so a process exiting cleanly before reading stdin still triggers `--resume`.
        if matches!(
            ty,
            Some("assistant" | "user" | "control_request" | "result")
        ) && core.turn_queue.in_flight_generation == generation
        {
            core.turn_queue.unstarted_prompt = None;
        }
    }

    let Some(ty) = ty else {
        return;
    };

    match ty {
        "system" => {
            let hint = worker.preferred_model_hint();
            let (model, account) =
                extract_claude_runtime_meta_with_hint(val, hint.as_deref(), true);
            worker.emit_runtime_meta_if_changed(model, account);
        }
        "assistant" => {
            let hint = worker.preferred_model_hint();
            let (model, account) =
                extract_claude_runtime_meta_with_hint(val, hint.as_deref(), true);
            worker.emit_runtime_meta_if_changed(model, account);

            let msg = val.get("message").unwrap_or(val);
            if let Some(sr) = msg
                .get("stop_reason")
                .or_else(|| msg.get("stopReason"))
                .and_then(|v| v.as_str())
                && is_refusal_stop_reason(sr)
            {
                *prior_refusal = Some(sr.to_owned());
            }

            if let Some(content) = msg.get("content") {
                if let Some(text) = content.as_str() {
                    if !text.is_empty() {
                        worker
                            .log
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .push_event(AgentEventKind::AssistantText {
                                text: text.to_owned(),
                            });
                    }
                } else if let Some(blocks) = content.as_array() {
                    for block in blocks {
                        match block.get("type").and_then(|v| v.as_str()) {
                            Some("text") => {
                                if let Some(text) = block.get("text").and_then(|v| v.as_str())
                                    && !text.is_empty()
                                {
                                    worker
                                        .log
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .push_event(AgentEventKind::AssistantText {
                                            text: text.to_owned(),
                                        });
                                }
                            }
                            Some("tool_use") => {
                                let name = block
                                    .get("name")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("tool")
                                    .to_owned();
                                if let Some(id) = block.get("id").and_then(|v| v.as_str()) {
                                    worker
                                        .lock_core()
                                        .tool_names
                                        .insert(id.to_owned(), name.clone());
                                }
                                let summary = block
                                    .get("input")
                                    .map(|v| truncate_summary(&v.to_string(), 240))
                                    .unwrap_or_default();
                                worker
                                    .log
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .push_event(AgentEventKind::ToolCall { name, summary });
                            }
                            _ => {}
                        }
                    }
                }
            }

            let hint_after = worker.preferred_model_hint();
            if let Some(usage) = parse_claude_usage_for_model(msg, hint_after.as_deref()) {
                *last_assistant_usage = Some(usage.clone());
                let mut log = worker.log.lock().unwrap_or_else(|e| e.into_inner());
                log.usage = Some(usage.clone());
                log.push_event(AgentEventKind::Usage { usage });
            }
        }
        "user" => {
            let msg = val.get("message").unwrap_or(val);
            if let Some(blocks) = msg.get("content").and_then(|v| v.as_array()) {
                for block in blocks {
                    if block.get("type").and_then(|v| v.as_str()) != Some("tool_result") {
                        continue;
                    }
                    let tool_name = block
                        .get("tool_use_id")
                        .and_then(|v| v.as_str())
                        .and_then(|id| worker.lock_core().tool_names.get(id).cloned())
                        .unwrap_or_else(|| "tool".to_owned());
                    let ok = !block
                        .get("is_error")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);
                    let summary = extract_tool_result_summary(block.get("content"));
                    worker
                        .log
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .push_event(AgentEventKind::ToolResult {
                            name: tool_name,
                            ok,
                            summary,
                        });
                }
            }
        }
        "control_cancel_request" => {
            let Some(req_id_raw) = val
                .get("request_id")
                .or_else(|| val.get("id"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            else {
                return;
            };
            let next_state = {
                let mut core = worker.lock_core();
                let was_front = core
                    .pending_controls
                    .front()
                    .is_some_and(|p| p.interaction.id.as_str() == req_id_raw);
                core.pending_controls
                    .retain(|p| p.interaction.id.as_str() != req_id_raw);
                was_front.then(|| core.pending_controls.front().map(|p| p.interaction.clone()))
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
        "control_request" => {
            let Some(req_id_raw) = val
                .get("request_id")
                .or_else(|| val.get("id"))
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
            else {
                return;
            };
            let req_obj = val.get("request").unwrap_or(val);
            let subtype = req_obj.get("subtype").and_then(|v| v.as_str());
            if subtype != Some("can_use_tool") {
                if let Some(tx) = worker
                    .lock_core()
                    .stdin_tx
                    .as_ref()
                    .map(|(_, tx)| tx.clone())
                {
                    let err_line = encode_claude_control_error(
                        req_id_raw,
                        "unsupported control_request subtype",
                    );
                    let (reply_tx, _) = tokio::sync::oneshot::channel();
                    let _ = tx.send((err_line, reply_tx));
                }
                return;
            }
            let Ok(interaction_id) = HostInteractionId::parse(req_id_raw) else {
                if let Some(tx) = worker
                    .lock_core()
                    .stdin_tx
                    .as_ref()
                    .map(|(_, tx)| tx.clone())
                {
                    let err_line =
                        encode_claude_control_error(req_id_raw, "invalid control request_id");
                    let (reply_tx, _) = tokio::sync::oneshot::channel();
                    let _ = tx.send((err_line, reply_tx));
                }
                return;
            };
            let tool_name = req_obj
                .get("tool_name")
                .and_then(|v| v.as_str())
                .unwrap_or("tool");
            let orig_input = req_obj.get("input").cloned().unwrap_or_else(|| json!({}));
            let suggestions = req_obj.get("permission_suggestions").cloned();
            let reason = req_obj
                .get("decision_reason")
                .or_else(|| req_obj.get("blocked_path"))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let summary = match reason {
                Some(r) => format!("{tool_name}: {r}"),
                None => format!(
                    "{tool_name}: {}",
                    truncate_summary(&orig_input.to_string(), 160)
                ),
            };
            let interaction = PendingInteraction {
                id: interaction_id,
                kind: InteractionKind::Permission,
                summary: summary.clone(),
            };
            let publish_now = {
                let mut core = worker.lock_core();
                core.pending_controls.retain(|c| c.generation == generation);
                let was_empty = core.pending_controls.is_empty();
                core.pending_controls.push_back(PendingClaudeControl {
                    generation,
                    interaction: interaction.clone(),
                    orig_input,
                    permission_suggestions: suggestions,
                });
                was_empty
            };
            {
                let mut log = worker.log.lock().unwrap_or_else(|e| e.into_inner());
                log.push_event(AgentEventKind::Other {
                    bb_type: format!("permission_request: {summary}"),
                });
            }
            if publish_now {
                worker.emit_activity(Activity::Blocked { interaction }, false);
            }
        }
        "result" => {
            let had_model = {
                let mut core = worker.lock_core();
                core.pending_controls.retain(|c| c.generation != generation);
                core.last_model.is_some()
            };
            let hint = worker.preferred_model_hint();
            let (model, account) =
                extract_claude_runtime_meta_with_hint(val, hint.as_deref(), !had_model);
            worker.emit_runtime_meta_if_changed(model, account);

            let hint_after = worker.preferred_model_hint();
            if let Some(res_usage) = parse_claude_usage_for_model(val, hint_after.as_deref()) {
                let effective = match last_assistant_usage.take() {
                    Some(occ) => merge_assistant_and_result_usage(occ, &res_usage),
                    None => res_usage,
                };
                let mut log = worker.log.lock().unwrap_or_else(|e| e.into_inner());
                log.usage = Some(effective.clone());
                log.push_event(AgentEventKind::Usage { usage: effective });
            } else {
                let _ = last_assistant_usage.take();
            }

            {
                let mut log = worker.log.lock().unwrap_or_else(|e| e.into_inner());
                log.pending = None;
                log.push_event(AgentEventKind::TurnEnded);
            }

            let raw_activity = classify_claude_result(val, prior_refusal.as_deref());
            *prior_refusal = None;
            let result_subtype = val.get("subtype").and_then(Value::as_str).unwrap_or("");

            let (owns_turn, effective_activity, next_queued, cancelled_prompts) = {
                let mut core = worker.lock_core();
                if core.generation != generation
                    || (core.turn_queue.in_flight
                        && core.turn_queue.in_flight_generation != generation)
                {
                    (false, raw_activity, None, Vec::new())
                } else {
                    core.turn_queue.unstarted_prompt = None;
                    let was_interrupted =
                        std::mem::replace(&mut core.turn_queue.interrupt_pending, false);
                    let activity = if was_interrupted
                        && result_subtype == "error_during_execution"
                        && !matches!(raw_activity, Activity::Refused { .. })
                    {
                        Activity::Idle
                    } else {
                        raw_activity
                    };

                    if !core.lifecycle.is_retiring_or_retired()
                        && matches!(activity, Activity::Idle)
                        && let Some(next) = core.turn_queue.queued.pop_front()
                    {
                        core.turn_queue.in_flight = true;
                        core.turn_queue.in_flight_generation = generation;
                        (true, activity, Some(next), Vec::new())
                    } else {
                        core.turn_queue.in_flight = false;
                        let cancelled = if !matches!(activity, Activity::Idle) {
                            core.turn_queue.queued.drain(..).collect::<Vec<_>>()
                        } else {
                            Vec::new()
                        };
                        (true, activity, None, cancelled)
                    }
                }
            };

            if !owns_turn {
                return;
            }

            if !cancelled_prompts.is_empty() {
                let why = match &effective_activity {
                    Activity::Refused { .. } => "turn_refused",
                    Activity::Errored { .. } => "turn_errored",
                    _ => "turn_ended",
                };
                push_cancelled_prompts(&worker.log, cancelled_prompts, why);
            }

            if let Some(next_prompt) = next_queued
                && let Some(bridge) = weak_bridge.upgrade()
            {
                let w = worker.clone();
                tokio::spawn(async move {
                    let _guard = w.turn_lock.lock().await;
                    if !w.lock_core().lifecycle.is_retiring_or_retired() {
                        let _ = bridge.dispatch_prompt_now(&w, &next_prompt, true).await;
                    }
                });
                return;
            }

            worker.emit_activity(effective_activity, true);
        }
        _ => {}
    }
}
