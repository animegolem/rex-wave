//! Native Codex worker state and `AgentHost` process-lifecycle actor methods.

use super::*;

#[derive(Clone)]
pub(super) struct PendingCodexApproval {
    pub(super) interaction: PendingInteraction,
    pub(super) rpc_id: Value,
    pub(super) method: String,
    pub(super) requested_permissions: Option<Value>,
    pub(super) question_ids: Option<HashSet<String>>,
}

/// Wire-ordered per-worker turn state updated synchronously from the stdout reader
/// so batched `turn/start` response + `turn/started` + `turn/completed` frames never
/// leave a completed turn marked active.
#[derive(Default)]
pub(super) struct CodexTurnState {
    pub(super) in_flight: bool,
    pub(super) active_turn_id: Option<String>,
    pub(super) started_turns: HashSet<String>,
    pub(super) completed_turns: HashSet<String>,
    pub(super) turn_start_rpc_ids: HashSet<u64>,
    pub(super) queued_turns: VecDeque<String>,
}

impl CodexTurnState {
    pub(super) fn clear_and_drain(&mut self) -> Vec<String> {
        self.in_flight = false;
        self.active_turn_id = None;
        self.queued_turns.drain(..).collect()
    }
}

/// Cohesive per-worker state protected by a single lock so lifecycle, RPC correlation,
/// stdin handle, approval queue, and turn state transitions are atomic.
pub(super) struct CodexCore {
    pub(super) lifecycle: NativeLifecycle,
    pub(super) next_rpc_id: u64,
    pub(super) codex_thread_id: Option<String>,
    pub(super) turn_state: CodexTurnState,
    pub(super) streamed_items: HashSet<String>,
    pub(super) last_error: Option<Value>,
    pub(super) stdin_tx: Option<mpsc::UnboundedSender<StdinLine>>,
    pub(super) pending_rpc: HashMap<u64, oneshot::Sender<Result<Value, String>>>,
    pub(super) pending_approvals: VecDeque<PendingCodexApproval>,
}

impl CodexCore {
    pub(super) fn new(stdin_tx: mpsc::UnboundedSender<StdinLine>) -> Self {
        Self {
            lifecycle: NativeLifecycle::Live,
            next_rpc_id: 1,
            codex_thread_id: None,
            turn_state: CodexTurnState::default(),
            streamed_items: HashSet::new(),
            last_error: None,
            stdin_tx: Some(stdin_tx),
            pending_rpc: HashMap::new(),
            pending_approvals: VecDeque::new(),
        }
    }

    pub(super) fn fail_all_pending_rpc(&mut self, reason: &str) {
        for (_, tx) in self.pending_rpc.drain() {
            let _ = tx.send(Err(reason.to_owned()));
        }
    }
}

pub(super) struct CodexWorkerState {
    pub(super) thread: HostThreadId,
    pub(super) attempt: u32,
    pub(super) req: SpawnRequest,
    pub(super) state_dir: Option<PathBuf>,
    pub(super) log: Arc<Mutex<ThreadEventLog>>,
    pub(super) observer: mpsc::UnboundedSender<ObserverItem>,
    pub(super) core: Mutex<CodexCore>,
    pub(super) live_child: tokio::sync::Mutex<Option<LiveChild>>,
    pub(super) turn_lock: tokio::sync::Mutex<()>,
}

impl CodexWorkerState {
    pub(super) fn lock_core(&self) -> MutexGuard<'_, CodexCore> {
        self.core.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn emit_activity(&self, activity: Activity, include_settled: bool) {
        emit_worker_activity(
            &self.log,
            &self.observer,
            &self.thread,
            activity,
            include_settled,
        );
    }

    pub(super) async fn rpc_call(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, HostError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        let (id, stdin_tx) = {
            let mut core = self.lock_core();
            let Some(tx) = core.stdin_tx.clone() else {
                return Err(HostError::Unreachable(format!(
                    "Codex thread {} stdin closed",
                    self.thread
                )));
            };
            let id = core.next_rpc_id;
            core.next_rpc_id = core.next_rpc_id.saturating_add(1);
            if method == "turn/start" {
                core.turn_state.turn_start_rpc_ids.insert(id);
            }
            core.pending_rpc.insert(id, reply_tx);
            (id, tx)
        };

        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        })
        .to_string();

        if let Err(err) = write_stdin_line(&stdin_tx, payload, "Codex").await {
            let mut core = self.lock_core();
            if method == "turn/start" {
                core.turn_state.turn_start_rpc_ids.remove(&id);
            }
            core.pending_rpc.remove(&id);
            return Err(HostError::Unreachable(format!(
                "send Codex RPC {method}: {err}"
            )));
        }

        match tokio::time::timeout(timeout, reply_rx).await {
            Ok(Ok(Ok(val))) => Ok(val),
            Ok(Ok(Err(rpc_err))) => Err(HostError::Rejected(format!(
                "Codex RPC {method} failed: {rpc_err}"
            ))),
            Ok(Err(_)) => Err(HostError::Unreachable(format!(
                "Codex process closed while awaiting {method}"
            ))),
            Err(_) => {
                let mut core = self.lock_core();
                if method == "turn/start" {
                    core.turn_state.turn_start_rpc_ids.remove(&id);
                }
                core.pending_rpc.remove(&id);
                Err(HostError::Unreachable(format!(
                    "Codex RPC {method} timed out after {}ms",
                    timeout.as_millis()
                )))
            }
        }
    }

    pub(super) async fn rpc_notify(&self, method: &str, params: Value) -> Result<(), HostError> {
        let payload = json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        })
        .to_string();
        let stdin_tx = self.lock_core().stdin_tx.clone().ok_or_else(|| {
            HostError::Unreachable(format!("Codex thread {} stdin closed", self.thread))
        })?;
        write_stdin_line(&stdin_tx, payload, "Codex")
            .await
            .map_err(|e| HostError::Unreachable(format!("send Codex notification {method}: {e}")))
    }

    pub(super) async fn rpc_respond(&self, rpc_id: Value, result: Value) -> Result<(), HostError> {
        let payload = json!({
            "jsonrpc": "2.0",
            "id": rpc_id,
            "result": result,
        })
        .to_string();
        let stdin_tx = self.lock_core().stdin_tx.clone().ok_or_else(|| {
            HostError::Unreachable(format!("Codex thread {} stdin closed", self.thread))
        })?;
        write_stdin_line(&stdin_tx, payload, "Codex")
            .await
            .map_err(|e| HostError::Unreachable(format!("send Codex approval response: {e}")))
    }
}

impl CodexBridge {
    pub(super) async fn spawn_worker(&self, req: SpawnRequest) -> Result<HostThreadId, HostError> {
        let thread = codex_thread_id(&req.wave, &req.role, req.attempt)?;
        let spawn_lock = self.thread_spawn_lock(&thread);
        let _spawn_guard = spawn_lock.lock().await;

        if let Some(existing) = self
            .registry
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_thread(&thread)
            && !existing.lock_core().lifecycle.is_retiring_or_retired()
        {
            return Ok(thread);
        }

        let cwd = resolve_worker_workspace(&req, self.cfg.bb_data_dir.as_deref()).await?;
        let provisioned = provision_native_worker_token(
            self.cfg.state_dir.as_deref(),
            &req.wave,
            &req.role,
            &thread,
        )?;
        let worker_token = provisioned.map(|p| p.token);

        let args = build_codex_args(&self.cfg);
        let mut cmd = Command::new(self.cfg.effective_bin());
        scrub_daemon_env(&mut cmd);
        cmd.args(&args)
            .current_dir(&cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .env("BELL_GUARD", "1")
            .env(WORKER_THREAD_ENV, thread.as_str());

        if let Some(ref sock) = self.cfg.socket_path {
            cmd.env("REX_WAVE_SOCKET", sock);
        }
        if let Some(ref tok) = worker_token {
            cmd.env("REX_WAVE_TOKEN", tok);
        }

        let (mut child, pgid) = match spawn_in_process_group(&mut cmd) {
            Ok(pair) => pair,
            Err(err) => {
                revoke_native_worker_token(self.cfg.state_dir.as_deref(), &thread);
                return Err(err);
            }
        };
        let pgid_slot = new_pgid_slot(pgid);
        let stdin_opt = child.stdin.take();
        let stdout_opt = child.stdout.take();
        let stderr_opt = child.stderr.take();
        let live = LiveChild::with_slot(child, pgid_slot.clone(), 1);

        let (Some(stdin), Some(stdout), Some(stderr)) = (stdin_opt, stdout_opt, stderr_opt) else {
            drop(live);
            revoke_native_worker_token(self.cfg.state_dir.as_deref(), &thread);
            return Err(HostError::Unreachable(
                "Codex child stdio pipes unavailable".into(),
            ));
        };

        let log = Arc::new(Mutex::new(ThreadEventLog::new(
            thread.clone(),
            req.wave.clone(),
            req.role.clone(),
            req.attempt,
        )));
        let observer = spawn_worker_observer(
            self.backend.get().cloned(),
            self.cfg.system_principal.clone(),
            req.wave.clone(),
            req.role.clone(),
            thread.clone(),
            req.attempt,
        );

        let stdin_tx = spawn_stdin_writer(stdin, "Codex");
        let stderr_task = spawn_stderr_drainer(stderr, MAX_STDERR_BYTES);

        let worker = Arc::new(CodexWorkerState {
            thread: thread.clone(),
            attempt: req.attempt,
            req: req.clone(),
            state_dir: self.cfg.state_dir.clone(),
            log,
            observer,
            core: Mutex::new(CodexCore::new(stdin_tx)),
            live_child: tokio::sync::Mutex::new(Some(live)),
            turn_lock: tokio::sync::Mutex::new(()),
        });

        let guard_worker = worker.clone();
        let mut cleanup_guard = SpawnRollbackGuard::new(
            self.cfg.state_dir.clone(),
            thread.clone(),
            pgid_slot.clone(),
            move || {
                let mut core = guard_worker.lock_core();
                core.lifecycle.begin_retire();
                core.fail_all_pending_rpc("Codex handshake aborted");
                core.stdin_tx.take();
            },
        );

        let reader_worker = worker.clone();
        let weak_bridge = self.self_weak.clone();
        tokio::spawn(async move {
            run_codex_stdout_reader(weak_bridge, reader_worker, stdout, stderr_task, pgid_slot)
                .await;
        });

        let handshake_res = self.run_codex_handshake(&worker, &cwd, &req).await;
        if let Err(err) = handshake_res {
            {
                let mut core = worker.lock_core();
                core.lifecycle.begin_retire();
                core.fail_all_pending_rpc("Codex handshake failed");
                core.stdin_tx.take();
            }
            revoke_native_worker_token(self.cfg.state_dir.as_deref(), &thread);
            if let Some(mut live) = worker.live_child.lock().await.take() {
                terminate_process_group(&mut live, self.cfg.retire_grace).await;
            }
            cleanup_guard.disarm();
            return Err(err);
        }

        {
            let mut reg = self.registry.lock().unwrap_or_else(|e| e.into_inner());
            reg.insert_live(
                thread.clone(),
                req.wave.clone(),
                req.role.clone(),
                req.attempt,
                worker,
            );
        }
        cleanup_guard.disarm();

        Ok(thread)
    }

    pub(super) async fn run_codex_handshake(
        &self,
        worker: &Arc<CodexWorkerState>,
        cwd: &std::path::Path,
        req: &SpawnRequest,
    ) -> Result<(), HostError> {
        worker
            .rpc_call(
                "initialize",
                json!({
                    "clientInfo": {
                        "name": "rex-wave",
                        "version": env!("CARGO_PKG_VERSION"),
                    }
                }),
                self.cfg.rpc_timeout,
            )
            .await?;

        worker.rpc_notify("initialized", json!({})).await?;

        // Probe account identity via `account/read` with a short bounded timeout so builds
        // that omit or ignore `account/read` never stall handshake.
        let actual_account = worker
            .rpc_call(
                "account/read",
                json!({ "refreshToken": false }),
                self.cfg.rpc_timeout.min(Duration::from_secs(2)),
            )
            .await
            .ok()
            .and_then(|res| extract_codex_account_identity(&res));

        let (approval_policy, sandbox) = codex_approval_and_sandbox(req.agent.permission);
        let mut thread_params = Map::new();
        thread_params.insert(
            "cwd".into(),
            Value::String(cwd.to_string_lossy().into_owned()),
        );
        thread_params.insert(
            "approvalPolicy".into(),
            Value::String(approval_policy.to_owned()),
        );
        thread_params.insert("sandbox".into(), Value::String(sandbox.to_owned()));
        if let Some(ref model) = req.agent.model {
            thread_params.insert("model".into(), Value::String(model.as_str().to_owned()));
        }
        if let Some(tier) = req.agent.service_tier.as_deref().map(str::trim)
            && !tier.is_empty()
        {
            thread_params.insert("serviceTier".into(), Value::String(tier.to_owned()));
        }

        let thread_res = worker
            .rpc_call(
                "thread/start",
                Value::Object(thread_params),
                self.cfg.rpc_timeout,
            )
            .await?;

        let codex_tid = thread_res
            .get("thread")
            .and_then(|t| t.get("id"))
            .or_else(|| thread_res.get("threadId"))
            .or_else(|| thread_res.get("id"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                HostError::Rejected("Codex thread/start reply missing thread.id".into())
            })?
            .to_owned();

        worker.lock_core().codex_thread_id = Some(codex_tid.clone());

        let actual_model = thread_res
            .get("model")
            .or_else(|| thread_res.get("thread").and_then(|t| t.get("model")))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(|s| ModelId::parse(s).ok());
        if actual_model.is_some() || actual_account.is_some() {
            let _ = worker
                .observer
                .send(ObserverItem::Observe(Observation::runtime_meta(
                    actual_model,
                    actual_account,
                    Some(worker.thread.clone()),
                    Some(worker.attempt),
                )));
        }

        let mut turn_params = Map::new();
        turn_params.insert("threadId".into(), Value::String(codex_tid));
        turn_params.insert(
            "input".into(),
            json!([{ "type": "text", "text": req.prompt.as_str() }]),
        );
        if let Some(effort) = req.agent.reasoning.as_deref().map(str::trim)
            && !effort.is_empty()
        {
            turn_params.insert("effort".into(), Value::String(effort.to_owned()));
        }
        if let Some(ref schema) = req.return_schema {
            turn_params.insert("outputSchema".into(), schema.clone());
        }

        worker.lock_core().turn_state.in_flight = true;
        {
            let mut log = worker.log.lock().unwrap_or_else(|e| e.into_inner());
            log.push_event(AgentEventKind::UserMessage {
                text: req.prompt.as_str().to_owned(),
            });
        }

        if let Err(err) = worker
            .rpc_call(
                "turn/start",
                Value::Object(turn_params),
                self.cfg.rpc_timeout,
            )
            .await
        {
            let mut core = worker.lock_core();
            core.turn_state.in_flight = false;
            core.turn_state.active_turn_id = None;
            return Err(err);
        }

        Ok(())
    }

    pub(super) async fn start_codex_turn_now(
        &self,
        worker: &Arc<CodexWorkerState>,
        codex_tid: String,
        prompt_text: &str,
    ) -> Result<(), HostError> {
        {
            let mut core = worker.lock_core();
            if core.lifecycle.is_retiring_or_retired() {
                let cancelled = core.turn_state.clear_and_drain();
                drop(core);
                push_cancelled_prompts(&worker.log, cancelled, "retired");
                return Err(HostError::Rejected(format!(
                    "Codex thread {} is retired",
                    worker.thread
                )));
            }
        }

        let mut params = Map::new();
        params.insert("threadId".into(), Value::String(codex_tid));
        params.insert(
            "input".into(),
            json!([{ "type": "text", "text": prompt_text }]),
        );
        if let Some(effort) = worker.req.agent.reasoning.as_deref().map(str::trim)
            && !effort.is_empty()
        {
            params.insert("effort".into(), Value::String(effort.to_owned()));
        }

        {
            let mut log = worker.log.lock().unwrap_or_else(|e| e.into_inner());
            log.push_event(AgentEventKind::UserMessage {
                text: prompt_text.to_owned(),
            });
        }
        // Emit Working before turn/start so a fast turn/completed strictly follows it in host_seq.
        worker.emit_activity(Activity::Working, false);

        if let Err(err) = worker
            .rpc_call("turn/start", Value::Object(params), self.cfg.rpc_timeout)
            .await
        {
            let (cancelled, should_report) = {
                let mut core = worker.lock_core();
                let cancelled = core.turn_state.clear_and_drain();
                (cancelled, !core.lifecycle.is_retiring_or_retired())
            };
            push_cancelled_prompts(&worker.log, cancelled, "turn_start_failed");
            if should_report {
                worker.emit_activity(
                    Activity::Errored {
                        error: err.to_string(),
                    },
                    false,
                );
            }
            return Err(err);
        }

        Ok(())
    }

    /// Delivers a prompt to `thread`. Note that Codex `app-server` provides native in-turn
    /// steering via `turn/steer`, so both `Steer` and `SteerIfActive` dispatch `turn/steer`
    /// into the running turn rather than aborting it via `turn/interrupt`.
    pub(super) async fn tell_worker(
        &self,
        thread: &HostThreadId,
        body: &Body,
        mode: SteerDeliveryMode,
    ) -> Result<(), HostError> {
        let worker = self
            .registry
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_thread(thread)
            .ok_or_else(|| HostError::Rejected(format!("unknown Codex thread {thread}")))?;

        let _turn_guard = worker.turn_lock.lock().await;
        let (codex_tid, steer_target) = {
            let mut core = worker.lock_core();
            if core.lifecycle.is_retiring_or_retired() {
                return Err(HostError::Rejected(format!(
                    "Codex thread {thread} is retired"
                )));
            }
            let codex_tid = core.codex_thread_id.clone().ok_or_else(|| {
                HostError::Rejected(format!("Codex thread {thread} has no active session"))
            })?;
            let steer_target = if core.turn_state.in_flight {
                match mode {
                    SteerDeliveryMode::Start => {
                        return Err(HostError::Rejected(format!(
                            "Codex thread {thread} already has an active turn; use Steer or Auto"
                        )));
                    }
                    SteerDeliveryMode::Auto | SteerDeliveryMode::QueueIfActive => {
                        core.turn_state
                            .queued_turns
                            .push_back(body.as_str().to_owned());
                        return Ok(());
                    }
                    SteerDeliveryMode::Steer | SteerDeliveryMode::SteerIfActive => {
                        match core.turn_state.active_turn_id.clone() {
                            Some(tid) => Some(tid),
                            None => {
                                core.turn_state
                                    .queued_turns
                                    .push_back(body.as_str().to_owned());
                                return Ok(());
                            }
                        }
                    }
                }
            } else {
                core.turn_state.in_flight = true;
                None
            };
            (codex_tid, steer_target)
        };

        if let Some(expected_turn_id) = steer_target {
            let steer_res = worker
                .rpc_call(
                    "turn/steer",
                    json!({
                        "threadId": codex_tid,
                        "expectedTurnId": expected_turn_id,
                        "input": [{ "type": "text", "text": body.as_str() }],
                    }),
                    self.cfg.rpc_timeout,
                )
                .await;
            match steer_res {
                Ok(_) => {
                    worker
                        .log
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .push_event(AgentEventKind::UserMessage {
                            text: body.as_str().to_owned(),
                        });
                    return Ok(());
                }
                Err(HostError::Rejected(_)) if mode == SteerDeliveryMode::SteerIfActive => {
                    let should_start = {
                        let mut core = worker.lock_core();
                        if core.turn_state.in_flight {
                            core.turn_state
                                .queued_turns
                                .push_back(body.as_str().to_owned());
                            false
                        } else {
                            core.turn_state.in_flight = true;
                            true
                        }
                    };
                    if !should_start {
                        return Ok(());
                    }
                }
                Err(err) => return Err(err),
            }
        }

        self.start_codex_turn_now(&worker, codex_tid, body.as_str())
            .await
    }

    pub(super) fn validate_resolve_worker(
        &self,
        thread: &HostThreadId,
        interaction: &HostInteractionId,
        resolution: &InteractionResolution,
    ) -> Result<(Arc<CodexWorkerState>, Value, Value), HostError> {
        let worker = self
            .registry
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_thread(thread)
            .ok_or_else(|| HostError::Rejected(format!("unknown Codex thread {thread}")))?;

        let (rpc_id, result) = {
            let core = worker.lock_core();
            if core.lifecycle.is_retiring_or_retired() {
                return Err(HostError::Rejected(format!(
                    "Codex thread {thread} is retired"
                )));
            }
            if core.stdin_tx.is_none() {
                return Err(HostError::Unreachable(format!(
                    "Codex thread {thread} stdin closed"
                )));
            }
            let Some(front) = core.pending_approvals.front() else {
                return Err(HostError::Rejected(format!(
                    "no pending Codex approval on {thread}"
                )));
            };
            if &front.interaction.id != interaction {
                return Err(HostError::Rejected(format!(
                    "Codex thread {thread} is blocked on {}, not {interaction}",
                    front.interaction.id
                )));
            }
            let encoded = encode_codex_approval_result_full(
                &front.method,
                resolution,
                front.requested_permissions.as_ref(),
                front.question_ids.as_ref(),
            )?;
            (front.rpc_id.clone(), encoded)
        };

        Ok((worker, rpc_id, result))
    }

    pub(super) async fn resolve_worker(
        &self,
        thread: &HostThreadId,
        interaction: &HostInteractionId,
        resolution: &InteractionResolution,
    ) -> Result<(), HostError> {
        let (worker, rpc_id, result) =
            self.validate_resolve_worker(thread, interaction, resolution)?;

        if let Err(err) = worker.rpc_respond(rpc_id.clone(), result).await {
            let msg = format!("deliver Codex approval {interaction}: {err}");
            let (cancelled, should_report) = {
                let mut core = worker.lock_core();
                core.lifecycle.mark_dead();
                core.stdin_tx.take();
                core.pending_approvals.clear();
                core.fail_all_pending_rpc("Codex stdin broken during approval delivery");
                let cancelled = core.turn_state.clear_and_drain();
                (cancelled, !core.lifecycle.is_retiring_or_retired())
            };
            push_cancelled_prompts(&worker.log, cancelled, "approval_delivery_failed");
            revoke_native_worker_token(worker.state_dir.as_deref(), &worker.thread);
            if should_report {
                worker.emit_activity(Activity::Errored { error: msg.clone() }, true);
                if let Some(mut live) = worker.live_child.lock().await.take() {
                    terminate_process_group(&mut live, self.cfg.retire_grace).await;
                }
            }
            return Err(HostError::Unreachable(msg));
        }

        let (popped, next_blocked) = {
            let mut core = worker.lock_core();
            if core
                .pending_approvals
                .front()
                .is_some_and(|f| &f.interaction.id == interaction && f.rpc_id == rpc_id)
            {
                core.pending_approvals.pop_front();
                (
                    true,
                    core.pending_approvals
                        .front()
                        .map(|p| p.interaction.clone()),
                )
            } else {
                (false, None)
            }
        };

        if popped {
            emit_post_resolve_activity(
                &worker.log,
                &worker.observer,
                &worker.thread,
                interaction,
                next_blocked,
            );
        }
        Ok(())
    }

    pub(super) async fn retire_worker(&self, thread: &HostThreadId) -> Result<(), HostError> {
        revoke_native_worker_token(self.cfg.state_dir.as_deref(), thread);

        let worker = self
            .registry
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_thread(thread);

        let Some(worker) = worker else {
            self.spawn_locks
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(thread);
            return Ok(());
        };

        let (codex_tid, turn_id, cancelled) = {
            let mut core = worker.lock_core();
            core.lifecycle.begin_retire();
            let codex_tid = core.codex_thread_id.clone();
            let turn_id = core.turn_state.active_turn_id.take();
            core.turn_state.in_flight = false;
            let cancelled = core.turn_state.queued_turns.drain(..).collect::<Vec<_>>();
            (codex_tid, turn_id, cancelled)
        };
        push_cancelled_prompts(&worker.log, cancelled, "retired");

        if let (Some(ctid), Some(tid)) = (codex_tid, turn_id) {
            let _ = worker
                .rpc_call(
                    "turn/interrupt",
                    json!({ "threadId": ctid, "turnId": tid }),
                    INTERRUPT_TIMEOUT,
                )
                .await;
        }

        {
            let mut core = worker.lock_core();
            core.pending_approvals.clear();
            core.fail_all_pending_rpc("Codex worker retired");
            core.stdin_tx.take();
        }

        if let Some(mut live) = worker.live_child.lock().await.take() {
            terminate_process_group(&mut live, self.cfg.retire_grace).await;
        }

        {
            let mut log = worker.log.lock().unwrap_or_else(|e| e.into_inner());
            log.trim_archived();
        }
        {
            let mut reg = self.registry.lock().unwrap_or_else(|e| e.into_inner());
            reg.mark_archived(thread, |w| {
                (w.req.wave.clone(), w.req.role.clone(), w.attempt)
            });
        }
        self.spawn_locks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(thread);

        if worker.lock_core().lifecycle.finish_retire() {
            let _ = worker
                .observer
                .send(ObserverItem::Observe(Observation::archived_for(
                    worker.thread.clone(),
                    Some(worker.attempt),
                )));
            flush_observer(&worker.observer).await;
        }

        Ok(())
    }

    pub(super) async fn check_worker_live(
        &self,
        thread: &HostThreadId,
    ) -> Result<Option<Observation>, HostError> {
        let worker = self
            .registry
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_thread(thread);
        match worker {
            Some(w) => match w.lock_core().lifecycle {
                NativeLifecycle::Retired => Ok(Some(Observation::archived_for(
                    thread.clone(),
                    Some(w.attempt),
                ))),
                NativeLifecycle::Dead => Ok(Some(Observation::activity_with_bounds(
                    Activity::Errored {
                        error: "native Codex app-server process exited".into(),
                    },
                    thread.clone(),
                    None,
                    Vec::new(),
                ))),
                NativeLifecycle::Live | NativeLifecycle::Retiring => Ok(None),
            },
            None => {
                revoke_native_worker_token(self.cfg.state_dir.as_deref(), thread);
                Ok(Some(Observation::activity_with_bounds(
                    Activity::Errored {
                        error: "native Codex worker process missing after restart".into(),
                    },
                    thread.clone(),
                    None,
                    Vec::new(),
                )))
            }
        }
    }
}
