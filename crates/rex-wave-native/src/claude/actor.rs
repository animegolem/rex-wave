//! Native Claude worker state and `AgentHost` process-lifecycle actor methods.

use super::*;

#[derive(Clone)]
pub(super) struct PendingClaudeControl {
    pub(super) generation: u64,
    pub(super) interaction: PendingInteraction,
    pub(super) orig_input: Value,
    pub(super) permission_suggestions: Option<Value>,
}

pub(super) struct ClaudeTurnQueue {
    pub(super) in_flight: bool,
    pub(super) in_flight_generation: u64,
    pub(super) dispatching: bool,
    pub(super) interrupt_pending: bool,
    pub(super) unstarted_prompt: Option<String>,
    pub(super) queued: VecDeque<String>,
}

impl ClaudeTurnQueue {
    pub(super) fn reset_and_drain(&mut self) -> Vec<String> {
        self.in_flight = false;
        self.dispatching = false;
        self.interrupt_pending = false;
        self.unstarted_prompt = None;
        self.queued.drain(..).collect()
    }

    pub(super) fn clear_in_flight_and_drain(&mut self) -> Vec<String> {
        self.in_flight = false;
        self.interrupt_pending = false;
        self.unstarted_prompt = None;
        self.queued.drain(..).collect()
    }
}

/// Cohesive per-worker state protected by a single lock so lifecycle, generation,
/// stdin handle, control queue, and turn queue transitions are atomic.
pub(super) struct ClaudeCore {
    pub(super) lifecycle: NativeLifecycle,
    pub(super) generation: u64,
    pub(super) interrupt_seq: u64,
    pub(super) session_id: Option<String>,
    pub(super) last_model: Option<ModelId>,
    pub(super) last_account: Option<String>,
    pub(super) stdin_tx: Option<(u64, mpsc::UnboundedSender<StdinLine>)>,
    pub(super) pending_controls: VecDeque<PendingClaudeControl>,
    pub(super) tool_names: HashMap<String, String>,
    pub(super) turn_queue: ClaudeTurnQueue,
}

impl ClaudeCore {
    pub(super) fn new() -> Self {
        Self {
            lifecycle: NativeLifecycle::Live,
            generation: 1,
            interrupt_seq: 0,
            session_id: None,
            last_model: None,
            last_account: None,
            stdin_tx: None,
            pending_controls: VecDeque::new(),
            tool_names: HashMap::new(),
            turn_queue: ClaudeTurnQueue {
                in_flight: true,
                in_flight_generation: 1,
                dispatching: false,
                interrupt_pending: false,
                unstarted_prompt: None,
                queued: VecDeque::new(),
            },
        }
    }

    pub(super) fn begin_retire(&mut self) -> Vec<String> {
        self.lifecycle.begin_retire();
        self.pending_controls.clear();
        self.stdin_tx.take();
        self.turn_queue.clear_in_flight_and_drain()
    }
}

pub(super) struct ClaudeWorkerState {
    pub(super) thread: HostThreadId,
    pub(super) attempt: u32,
    pub(super) req: SpawnRequest,
    pub(super) cwd: PathBuf,
    pub(super) state_dir: Option<PathBuf>,
    pub(super) worker_token: Option<String>,
    pub(super) log: Arc<Mutex<ThreadEventLog>>,
    pub(super) observer: mpsc::UnboundedSender<ObserverItem>,
    pub(super) core: Mutex<ClaudeCore>,
    pub(super) live_child: tokio::sync::Mutex<Option<LiveChild>>,
    pub(super) turn_lock: tokio::sync::Mutex<()>,
}

impl ClaudeWorkerState {
    pub(super) fn lock_core(&self) -> MutexGuard<'_, ClaudeCore> {
        self.core.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn preferred_model_hint(&self) -> Option<String> {
        self.lock_core()
            .last_model
            .as_ref()
            .map(|m| m.as_str().to_owned())
            .or_else(|| self.req.agent.model.as_ref().map(|m| m.as_str().to_owned()))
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

    pub(super) fn emit_runtime_meta_if_changed(
        &self,
        actual_model: Option<ModelId>,
        actual_account: Option<String>,
    ) {
        let (emit_model, emit_account) = {
            let mut core = self.lock_core();
            let mut emit_model = None;
            if let Some(m) = actual_model
                && core.last_model.as_ref() != Some(&m)
            {
                core.last_model = Some(m.clone());
                emit_model = Some(m);
            }
            let mut emit_account = None;
            if let Some(a) = actual_account
                && core.last_account.as_ref() != Some(&a)
            {
                core.last_account = Some(a.clone());
                emit_account = Some(a);
            }
            (emit_model, emit_account)
        };
        if emit_model.is_some() || emit_account.is_some() {
            let _ = self
                .observer
                .send(ObserverItem::Observe(Observation::runtime_meta(
                    emit_model,
                    emit_account,
                    Some(self.thread.clone()),
                    Some(self.attempt),
                )));
        }
    }
}

impl ClaudeBridge {
    pub(super) fn spawn_process_for_worker(
        &self,
        worker: &Arc<ClaudeWorkerState>,
        resume_session_id: Option<&str>,
        generation: u64,
    ) -> Result<(LiveChild, PgidSlot, mpsc::UnboundedSender<StdinLine>), HostError> {
        let args = build_claude_args(&self.cfg, &worker.req, resume_session_id);
        let mut cmd = Command::new(self.cfg.effective_bin());
        scrub_daemon_env(&mut cmd);
        cmd.args(&args)
            .current_dir(&worker.cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .env("BELL_GUARD", "1")
            .env(WORKER_THREAD_ENV, worker.thread.as_str());

        if let Some(ref sock) = self.cfg.socket_path {
            cmd.env("REX_WAVE_SOCKET", sock);
        }
        if let Some(ref tok) = worker.worker_token {
            cmd.env("REX_WAVE_TOKEN", tok);
        }

        let (mut child, pgid) = spawn_in_process_group(&mut cmd)?;
        let pgid_slot = new_pgid_slot(pgid);
        let stdin_opt = child.stdin.take();
        let stdout_opt = child.stdout.take();
        let stderr_opt = child.stderr.take();
        let live = LiveChild::with_slot(child, pgid_slot.clone(), generation);

        let (Some(stdin), Some(stdout), Some(stderr)) = (stdin_opt, stdout_opt, stderr_opt) else {
            drop(live);
            return Err(HostError::Unreachable(
                "Claude child stdio pipes unavailable".into(),
            ));
        };

        let stdin_tx = spawn_stdin_writer(stdin, "Claude");
        let stderr_task = spawn_stderr_drainer(stderr, MAX_STDERR_BYTES);

        let reader_worker = worker.clone();
        let reader_pgid = pgid_slot.clone();
        let weak_bridge = self.self_weak.clone();
        tokio::spawn(async move {
            run_claude_stdout_reader(
                weak_bridge,
                reader_worker,
                stdout,
                stderr_task,
                generation,
                reader_pgid,
            )
            .await;
        });

        Ok((live, pgid_slot, stdin_tx))
    }

    pub(super) async fn spawn_worker(&self, req: SpawnRequest) -> Result<HostThreadId, HostError> {
        let thread = claude_thread_id(&req.wave, &req.role, req.attempt)?;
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

        let initial_prompt = req.prompt.as_str().to_owned();
        let worker = Arc::new(ClaudeWorkerState {
            thread: thread.clone(),
            attempt: req.attempt,
            req,
            cwd,
            state_dir: self.cfg.state_dir.clone(),
            worker_token,
            log,
            observer,
            core: Mutex::new(ClaudeCore::new()),
            live_child: tokio::sync::Mutex::new(None),
            turn_lock: tokio::sync::Mutex::new(()),
        });

        let (mut live, pgid_slot, stdin_tx) = match self.spawn_process_for_worker(&worker, None, 1)
        {
            Ok(triple) => triple,
            Err(err) => {
                revoke_native_worker_token(self.cfg.state_dir.as_deref(), &thread);
                return Err(err);
            }
        };

        let guard_worker = worker.clone();
        let mut cleanup_guard = SpawnRollbackGuard::new(
            self.cfg.state_dir.clone(),
            thread.clone(),
            pgid_slot,
            move || {
                let mut core = guard_worker.lock_core();
                core.lifecycle.begin_retire();
                core.stdin_tx.take();
            },
        );

        let generation = live.generation;
        worker.lock_core().stdin_tx = Some((generation, stdin_tx.clone()));
        {
            let mut log = worker.log.lock().unwrap_or_else(|e| e.into_inner());
            log.push_event(AgentEventKind::UserMessage {
                text: initial_prompt.clone(),
            });
            log.push_event(AgentEventKind::TurnStarted);
        }

        if let Err(err) = write_stdin_line(
            &stdin_tx,
            encode_claude_user_turn(&initial_prompt),
            "Claude",
        )
        .await
        {
            {
                let mut core = worker.lock_core();
                core.lifecycle.begin_retire();
                core.stdin_tx.take();
            }
            revoke_native_worker_token(self.cfg.state_dir.as_deref(), &thread);
            drop(stdin_tx);
            terminate_process_group(&mut live, self.cfg.retire_grace).await;
            cleanup_guard.disarm();
            return Err(HostError::Unreachable(format!(
                "write initial prompt to Claude stdin: {err}"
            )));
        }

        {
            let mut child_guard = worker.live_child.lock().await;
            *child_guard = Some(live);
        }

        {
            let mut reg = self.registry.lock().unwrap_or_else(|e| e.into_inner());
            reg.insert_live(
                thread.clone(),
                worker.req.wave.clone(),
                worker.req.role.clone(),
                worker.attempt,
                worker,
            );
        }
        cleanup_guard.disarm();

        Ok(thread)
    }

    pub(super) async fn dispatch_prompt_now(
        &self,
        worker: &Arc<ClaudeWorkerState>,
        prompt_text: &str,
        record_user_event: bool,
    ) -> Result<(), HostError> {
        let thread = &worker.thread;
        {
            let mut core = worker.lock_core();
            if core.lifecycle.is_retiring_or_retired() {
                let cancelled = core.turn_queue.reset_and_drain();
                drop(core);
                push_cancelled_prompts(&worker.log, cancelled, "retired");
                return Err(HostError::Rejected(format!(
                    "Claude thread {thread} is retired"
                )));
            }
            core.turn_queue.in_flight = true;
            core.turn_queue.dispatching = true;
        }

        struct DispatchCancelGuard<'a> {
            worker: &'a Arc<ClaudeWorkerState>,
            armed: bool,
        }
        impl Drop for DispatchCancelGuard<'_> {
            fn drop(&mut self) {
                if !self.armed {
                    return;
                }
                let (cancelled, post_activity) = {
                    let mut core = self.worker.lock_core();
                    core.turn_queue.dispatching = false;
                    if core.stdin_tx.is_none() {
                        let cancelled = core.turn_queue.clear_in_flight_and_drain();
                        let act = if core.lifecycle.is_retiring_or_retired() {
                            None
                        } else if core.session_id.is_some() {
                            Some(Activity::Idle)
                        } else {
                            Some(Activity::Errored {
                                error: "Claude prompt dispatch cancelled before session start"
                                    .into(),
                            })
                        };
                        (cancelled, act)
                    } else {
                        (Vec::new(), None)
                    }
                };
                push_cancelled_prompts(&self.worker.log, cancelled, "dispatch_cancelled");
                if let Some(act) = post_activity {
                    self.worker.emit_activity(act, false);
                }
            }
        }

        let mut cancel_guard = DispatchCancelGuard {
            worker,
            armed: true,
        };
        let res = self
            .dispatch_prompt_inner(worker, prompt_text, record_user_event)
            .await;
        cancel_guard.armed = false;

        worker.lock_core().turn_queue.dispatching = false;

        res
    }

    pub(super) async fn dispatch_prompt_inner(
        &self,
        worker: &Arc<ClaudeWorkerState>,
        prompt_text: &str,
        record_user_event: bool,
    ) -> Result<(), HostError> {
        let thread = &worker.thread;
        let prompt_line = encode_claude_user_turn(prompt_text);
        let existing_stdin = {
            let mut core = worker.lock_core();
            if core.stdin_tx.is_none() && core.session_id.is_none() {
                let cancelled = core.turn_queue.clear_in_flight_and_drain();
                drop(core);
                push_cancelled_prompts(&worker.log, cancelled, "session_unavailable");
                return Err(HostError::Unreachable(format!(
                    "Claude thread {thread} exited before reporting session_id; cannot resume"
                )));
            }
            core.stdin_tx.clone()
        };

        if record_user_event {
            let mut log = worker.log.lock().unwrap_or_else(|e| e.into_inner());
            log.push_event(AgentEventKind::UserMessage {
                text: prompt_text.to_owned(),
            });
            log.push_event(AgentEventKind::TurnStarted);
        }
        worker.emit_activity(Activity::Working, false);

        let mut sent = false;
        if let Some((cur_gen, tx)) = existing_stdin {
            {
                let mut core = worker.lock_core();
                core.turn_queue.in_flight = true;
                core.turn_queue.in_flight_generation = cur_gen;
                core.turn_queue.interrupt_pending = false;
                core.turn_queue.unstarted_prompt = Some(prompt_text.to_owned());
            }
            if write_stdin_line(&tx, prompt_line.clone(), "Claude")
                .await
                .is_ok()
                && worker
                    .lock_core()
                    .stdin_tx
                    .as_ref()
                    .is_some_and(|(g, _)| *g == cur_gen)
            {
                sent = true;
            }
        }

        if !sent {
            // Atomically fence generation, transfer turn ownership, clear old controls/stdin,
            // and capture session_id BEFORE awaiting old-process teardown so the exiting
            // process's stdout reader cannot clear `in_flight` or emit a stale `Idle`.
            let (next_gen, session_id) = {
                let mut core = worker.lock_core();
                core.generation = core.generation.saturating_add(1);
                let next_gen = core.generation;
                core.turn_queue.in_flight = true;
                core.turn_queue.in_flight_generation = next_gen;
                core.turn_queue.interrupt_pending = false;
                core.turn_queue.unstarted_prompt = None;
                core.pending_controls.clear();
                core.stdin_tx.take();
                let Some(sid) = core.session_id.clone() else {
                    let cancelled = core.turn_queue.clear_in_flight_and_drain();
                    drop(core);
                    let msg = format!(
                        "Claude thread {thread} exited before reporting session_id; cannot resume"
                    );
                    push_cancelled_prompts(&worker.log, cancelled, "session_unavailable");
                    worker.emit_activity(Activity::Errored { error: msg.clone() }, false);
                    return Err(HostError::Unreachable(msg));
                };
                (next_gen, sid)
            };

            if let Some(mut old_live) = worker.live_child.lock().await.take() {
                terminate_process_group(&mut old_live, Duration::from_millis(200)).await;
            }

            {
                let mut core = worker.lock_core();
                if core.lifecycle.is_retiring_or_retired() {
                    let cancelled = core.turn_queue.clear_in_flight_and_drain();
                    drop(core);
                    push_cancelled_prompts(&worker.log, cancelled, "retired");
                    return Err(HostError::Rejected(format!(
                        "Claude thread {thread} is retired"
                    )));
                }
            }

            let (new_live, _pgid_slot, new_stdin) =
                match self.spawn_process_for_worker(worker, Some(&session_id), next_gen) {
                    Ok(triple) => triple,
                    Err(err) => {
                        let cancelled = worker.lock_core().turn_queue.clear_in_flight_and_drain();
                        push_cancelled_prompts(&worker.log, cancelled, "respawn_failed");
                        worker.emit_activity(
                            Activity::Errored {
                                error: err.to_string(),
                            },
                            false,
                        );
                        return Err(err);
                    }
                };
            let retired = {
                let mut child_guard = worker.live_child.lock().await;
                let mut core = worker.lock_core();
                if core.lifecycle.is_retiring_or_retired() {
                    Some((core.turn_queue.clear_in_flight_and_drain(), new_live))
                } else {
                    core.stdin_tx = Some((next_gen, new_stdin.clone()));
                    *child_guard = Some(new_live);
                    None
                }
            };
            if let Some((cancelled, mut new_live)) = retired {
                drop(new_stdin);
                terminate_process_group(&mut new_live, self.cfg.retire_grace).await;
                push_cancelled_prompts(&worker.log, cancelled, "retired");
                return Err(HostError::Rejected(format!(
                    "Claude thread {thread} retired during respawn"
                )));
            }
            if let Err(err) = write_stdin_line(&new_stdin, prompt_line, "Claude").await {
                let msg = format!("write resumed prompt to Claude stdin: {err}");
                let cancelled = {
                    let mut core = worker.lock_core();
                    core.stdin_tx.take();
                    core.turn_queue.clear_in_flight_and_drain()
                };
                push_cancelled_prompts(&worker.log, cancelled, "stdin_error");
                worker.emit_activity(Activity::Errored { error: msg.clone() }, false);
                drop(new_stdin);
                if let Some(mut live) = worker.live_child.lock().await.take() {
                    terminate_process_group(&mut live, self.cfg.retire_grace).await;
                }
                return Err(HostError::Unreachable(msg));
            }
        }

        Ok(())
    }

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
            .ok_or_else(|| HostError::Rejected(format!("unknown Claude thread {thread}")))?;

        let _turn_guard = worker.turn_lock.lock().await;
        let interrupt_target = {
            let mut core = worker.lock_core();
            if core.lifecycle.is_retiring_or_retired() {
                return Err(HostError::Rejected(format!(
                    "Claude thread {thread} is retired"
                )));
            }
            let cur_gen = core.generation;
            if core.turn_queue.in_flight {
                match mode {
                    SteerDeliveryMode::Start => {
                        return Err(HostError::Rejected(format!(
                            "Claude thread {thread} already has an active turn; use Steer or Auto"
                        )));
                    }
                    SteerDeliveryMode::Auto | SteerDeliveryMode::QueueIfActive => {
                        core.turn_queue.queued.push_back(body.as_str().to_owned());
                        return Ok(());
                    }
                    SteerDeliveryMode::Steer | SteerDeliveryMode::SteerIfActive => {
                        core.turn_queue.interrupt_pending = true;
                        core.turn_queue.queued.push_back(body.as_str().to_owned());
                        let seq = {
                            core.interrupt_seq = core.interrupt_seq.saturating_add(1);
                            core.interrupt_seq
                        };
                        Some((seq, core.stdin_tx.clone()))
                    }
                }
            } else {
                core.turn_queue.in_flight = true;
                core.turn_queue.in_flight_generation = cur_gen;
                core.turn_queue.interrupt_pending = false;
                core.turn_queue.unstarted_prompt = None;
                None
            }
        };

        if let Some((seq, stdin_pair)) = interrupt_target {
            let write_err = match stdin_pair {
                Some((stdin_gen, tx)) => {
                    write_stdin_line(&tx, encode_claude_interrupt_request(seq), "Claude")
                        .await
                        .err()
                        .map(|e| (Some(stdin_gen), e))
                }
                None => Some((None, "Claude worker stdin is closed".to_owned())),
            };
            if let Some((failed_gen, err)) = write_err {
                let msg = format!("write Claude interrupt control_request: {err}");
                let (cancelled, should_report) = {
                    let mut core = worker.lock_core();
                    if let Some(fg) = failed_gen
                        && core.stdin_tx.as_ref().is_some_and(|(g, _)| *g == fg)
                    {
                        core.stdin_tx = None;
                    }
                    let cancelled =
                        if failed_gen.is_none_or(|fg| core.turn_queue.in_flight_generation == fg) {
                            core.turn_queue.clear_in_flight_and_drain()
                        } else {
                            core.turn_queue.queued.drain(..).collect()
                        };
                    (cancelled, !core.lifecycle.is_retiring_or_retired())
                };
                push_cancelled_prompts(&worker.log, cancelled, "interrupt_delivery_failed");
                if should_report {
                    worker.emit_activity(Activity::Errored { error: msg.clone() }, true);
                    if let Some(fg) = failed_gen {
                        let maybe_live = {
                            let mut guard = worker.live_child.lock().await;
                            if guard.as_ref().is_some_and(|l| l.generation == fg) {
                                guard.take()
                            } else {
                                None
                            }
                        };
                        if let Some(mut live) = maybe_live {
                            terminate_process_group(&mut live, self.cfg.retire_grace).await;
                        }
                    }
                }
                return Err(HostError::Unreachable(msg));
            }
            return Ok(());
        }

        self.dispatch_prompt_now(&worker, body.as_str(), true).await
    }

    pub(super) fn validate_resolve_worker(
        &self,
        thread: &HostThreadId,
        interaction: &HostInteractionId,
        resolution: &InteractionResolution,
    ) -> Result<
        (
            Arc<ClaudeWorkerState>,
            u64,
            mpsc::UnboundedSender<StdinLine>,
            String,
        ),
        HostError,
    > {
        let worker = self
            .registry
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_thread(thread)
            .ok_or_else(|| HostError::Rejected(format!("unknown Claude thread {thread}")))?;

        let (stdin_gen, stdin_tx, response_line) = {
            let mut core = worker.lock_core();
            if core.lifecycle.is_retiring_or_retired() {
                return Err(HostError::Rejected(format!(
                    "Claude thread {thread} is retired"
                )));
            }
            let (stdin_gen, stdin_tx) = core.stdin_tx.clone().ok_or_else(|| {
                HostError::Unreachable(format!("Claude thread {thread} stdin is closed"))
            })?;
            let cur_gen = core.generation;
            core.pending_controls.retain(|c| c.generation == cur_gen);
            let Some(front) = core.pending_controls.front() else {
                return Err(HostError::Rejected(format!(
                    "no pending Claude control_request on {thread}"
                )));
            };
            if &front.interaction.id != interaction {
                return Err(HostError::Rejected(format!(
                    "Claude thread {thread} is blocked on {}, not {interaction}",
                    front.interaction.id
                )));
            }
            let response_line = encode_claude_control_response(
                interaction.as_str(),
                resolution,
                &front.orig_input,
                front.permission_suggestions.as_ref(),
            )?;
            (stdin_gen, stdin_tx, response_line)
        };

        Ok((worker, stdin_gen, stdin_tx, response_line))
    }

    pub(super) async fn resolve_worker(
        &self,
        thread: &HostThreadId,
        interaction: &HostInteractionId,
        resolution: &InteractionResolution,
    ) -> Result<(), HostError> {
        let (worker, stdin_gen, stdin_tx, response_line) =
            self.validate_resolve_worker(thread, interaction, resolution)?;

        if let Err(err) = write_stdin_line(&stdin_tx, response_line, "Claude").await {
            let msg = format!("write Claude control_response for {interaction}: {err}");
            let (cancelled, should_report) = {
                let mut core = worker.lock_core();
                if core.stdin_tx.as_ref().is_some_and(|(g, _)| *g == stdin_gen) {
                    core.stdin_tx = None;
                }
                core.pending_controls.retain(|c| c.generation != stdin_gen);
                let cancelled = if core.turn_queue.in_flight_generation == stdin_gen {
                    core.turn_queue.clear_in_flight_and_drain()
                } else {
                    core.turn_queue.queued.drain(..).collect()
                };
                let should_report =
                    !core.lifecycle.is_retiring_or_retired() && core.generation == stdin_gen;
                (cancelled, should_report)
            };
            push_cancelled_prompts(&worker.log, cancelled, "approval_delivery_failed");
            if should_report {
                worker.emit_activity(Activity::Errored { error: msg.clone() }, true);
                let maybe_live = {
                    let mut guard = worker.live_child.lock().await;
                    if guard.as_ref().is_some_and(|l| l.generation == stdin_gen) {
                        guard.take()
                    } else {
                        None
                    }
                };
                if let Some(mut live) = maybe_live {
                    terminate_process_group(&mut live, self.cfg.retire_grace).await;
                }
            }
            return Err(HostError::Unreachable(msg));
        }

        let (popped, next_blocked) = {
            let mut core = worker.lock_core();
            let latest_gen = core.generation;
            core.pending_controls.retain(|c| c.generation == latest_gen);
            if latest_gen == stdin_gen
                && core
                    .pending_controls
                    .front()
                    .is_some_and(|f| &f.interaction.id == interaction && f.generation == stdin_gen)
            {
                core.pending_controls.pop_front();
                (
                    true,
                    core.pending_controls.front().map(|p| p.interaction.clone()),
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

        let cancelled = worker.lock_core().begin_retire();
        push_cancelled_prompts(&worker.log, cancelled, "retired");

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
                        error:
                            "native Claude worker exited before establishing a resumable session"
                                .into(),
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
                        error: "native Claude worker process missing after restart".into(),
                    },
                    thread.clone(),
                    None,
                    Vec::new(),
                )))
            }
        }
    }
}
