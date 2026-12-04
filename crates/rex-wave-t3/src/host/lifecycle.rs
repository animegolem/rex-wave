//! Startup reconciliation, `AgentHost` worker lifecycle operations, and
//! `AgentFeed` thread paging/live streaming for [`T3Bridge`].

use super::*;

impl T3Bridge {
    pub(super) async fn reconcile_live_workers(&self) {
        let (tx, rx) = oneshot::channel();
        if self
            .state
            .send(StateMsg::ListLiveWorkers { reply: tx })
            .is_err()
        {
            return;
        }
        let Ok(workers) = rx.await else { return };
        for (wave, role, thread, tracked_activity, shell_epoch) in workers {
            let raw_proj = match self.fetch_thread_projection(&thread).await {
                Ok(v) => v,
                Err(HostError::Rejected(msg)) => {
                    if let Some(obs) = classify_t3_missing_or_archived(&msg) {
                        let already_terminal_failure = matches!(
                            tracked_activity,
                            Activity::Errored { .. } | Activity::Refused { .. }
                        );
                        if !already_terminal_failure || matches!(obs, Observation::Archived { .. })
                        {
                            let attempt =
                                parse_t3_thread_id(&thread).map(|(_, _, a)| a).unwrap_or(1);
                            if matches!(obs, Observation::Archived { .. }) {
                                match self
                                    .can_archive_worker_for_thread(&wave, &role, &thread, attempt)
                                    .await
                                {
                                    Some(true) => {
                                        if self
                                            .try_wave_observe(
                                                wave,
                                                role,
                                                Observation::archived_for(
                                                    thread.clone(),
                                                    Some(attempt),
                                                ),
                                            )
                                            .await
                                        {
                                            self.unlink_worker_token(&thread);
                                        }
                                    }
                                    Some(false) => {
                                        self.unlink_worker_token(&thread);
                                    }
                                    None => {}
                                }
                            } else if self.current_shell_epoch(&wave, &role, &thread).await
                                == Some(shell_epoch)
                            {
                                let scoped = match obs {
                                    Observation::Activity {
                                        activity,
                                        host_seq,
                                        settled_seq,
                                        suppress_keys,
                                        ..
                                    } => Observation::Activity {
                                        activity,
                                        thread: Some(thread.clone()),
                                        host_seq,
                                        settled_seq,
                                        suppress_keys,
                                    },
                                    other => other,
                                };
                                self.call_wave_observe(wave, role, scoped).await;
                            }
                        }
                    }
                    continue;
                }
                Err(HostError::Unreachable(_)) => continue,
            };
            let proj = unwrap_projection(&raw_proj);
            let thread_obj = proj.get("thread");
            if thread_obj
                .and_then(|t| t.get("archivedAt"))
                .is_some_and(|v| !v.is_null() && v.as_str().is_none_or(|s| !s.is_empty()))
            {
                let attempt = parse_t3_thread_id(&thread).map(|(_, _, a)| a).unwrap_or(1);
                match self
                    .can_archive_worker_for_thread(&wave, &role, &thread, attempt)
                    .await
                {
                    Some(true) => {
                        if self
                            .try_wave_observe(
                                wave,
                                role,
                                Observation::archived_for(thread.clone(), Some(attempt)),
                            )
                            .await
                        {
                            self.unlink_worker_token(&thread);
                        }
                    }
                    Some(false) => {
                        self.unlink_worker_token(&thread);
                    }
                    None => {}
                }
                continue;
            }

            let worker_attempt = parse_t3_thread_id(&thread).map(|(_, _, a)| a).unwrap_or(1);
            if let Some(pending) = active_pending_interaction(proj) {
                let (proj_model, proj_account) = extract_runtime_meta_from_value(proj);
                self.observe_runtime_meta_if_present(
                    &wave,
                    &role,
                    &thread,
                    worker_attempt,
                    proj_model,
                    proj_account,
                )
                .await;
                if self
                    .mirror_turns_from_projection(
                        &wave,
                        &role,
                        &thread,
                        None,
                        proj,
                        TerminalTurnState::InProgress,
                    )
                    .await
                    && self.current_shell_epoch(&wave, &role, &thread).await == Some(shell_epoch)
                {
                    self.call_wave_observe(
                        wave,
                        role,
                        Observation::activity_with_bounds(
                            Activity::Blocked {
                                interaction: pending,
                            },
                            thread.clone(),
                            None,
                            Vec::new(),
                        ),
                    )
                    .await;
                }
                continue;
            }

            let (proj_model, proj_account) = extract_runtime_meta_from_value(proj);
            self.observe_runtime_meta_if_present(
                &wave,
                &role,
                &thread,
                worker_attempt,
                proj_model,
                proj_account,
            )
            .await;
            let derived = derive_activity_from_projection(proj);
            if matches!(
                tracked_activity,
                Activity::Blocked { .. } | Activity::Parked { .. }
            ) && matches!(derived, Some(Activity::Working))
            {
                continue;
            }
            if let Some(activity) = derived {
                let terminal_state = classify_projection_terminal_state(proj);
                if self
                    .mirror_turns_from_projection(&wave, &role, &thread, None, proj, terminal_state)
                    .await
                    && self.current_shell_epoch(&wave, &role, &thread).await == Some(shell_epoch)
                {
                    self.call_wave_observe(
                        wave,
                        role,
                        Observation::activity_with_bounds(
                            activity,
                            thread.clone(),
                            None,
                            Vec::new(),
                        ),
                    )
                    .await;
                }
            }
        }
    }

    pub(super) fn unlink_worker_token(&self, thread: &BbThreadId) {
        if let Some(state_dir) = &self.cfg.state_dir {
            let _ = remove_worker_token_file(state_dir, thread.as_str());
        }
    }

    pub(super) async fn resolve_model_for_spawn(
        &self,
        attempt_key: &(WaveSlug, RoleName, u32),
        provider_instance: &str,
        explicit: Option<&ModelId>,
    ) -> Result<String, HostError> {
        if let Some(m) = explicit {
            return Ok(m.as_str().to_owned());
        }
        if let Some(existing) = self
            .pinned_models
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(attempt_key)
            .cloned()
        {
            return Ok(existing);
        }
        let resolved = if let Some(ref rx) = self.cfg.config_rx
            && let Some(slot) = rex_wave_api::config::HarnessProvider::parse_slot(provider_instance)
            && let Some(ref m) = rx.borrow().harnesses.profile(slot).model
        {
            m.as_str().to_owned()
        } else if let Some(def) = self.cfg.default_models.get(provider_instance) {
            def.clone()
        } else {
            let config = self.rpc.call("server.getConfig", json!({})).await?;
            default_model_from_server_config(&config, provider_instance).ok_or_else(|| {
                HostError::Rejected(format!(
                    "no model specified for T3 provider '{provider_instance}' and server.getConfig listed none"
                ))
            })?
        };
        let _io_guard = self.pin_io_lock.lock().await;
        let (evicted, bytes_opt) = {
            let mut pinned = self.pinned_models.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(existing) = pinned.get(attempt_key).cloned() {
                return Ok(existing);
            }
            let evicted = pinned.insert_if_absent(attempt_key.clone(), resolved.clone());
            let bytes_opt = if self.cfg.state_dir.is_some() {
                match encode_t3_model_pins(&pinned) {
                    Ok(bytes) => Some(bytes),
                    Err(e) => {
                        pinned.rollback_insert(attempt_key, evicted);
                        return Err(HostError::Unreachable(format!("encode T3 model pin: {e}")));
                    }
                }
            } else {
                None
            };
            (evicted, bytes_opt)
        };
        if let (Some(state_dir), Some(bytes)) = (self.cfg.state_dir.as_ref(), bytes_opt) {
            let path = state_dir.join("t3-model-pins.json");
            let write_res = tokio::task::spawn_blocking(move || {
                PinnedModelStore::write_bytes_atomic(&path, &bytes)
            })
            .await
            .map_err(|e| std::io::Error::other(format!("pin write join error: {e}")))
            .and_then(|r| r);
            if let Err(e) = write_res {
                let mut pinned = self.pinned_models.lock().unwrap_or_else(|e| e.into_inner());
                pinned.rollback_insert(attempt_key, evicted);
                return Err(HostError::Unreachable(format!("persist T3 model pin: {e}")));
            }
        }
        Ok(resolved)
    }

    pub(super) async fn spawn_worker_thread(
        &self,
        req: SpawnRequest,
    ) -> Result<BbThreadId, HostError> {
        let thread = deterministic_thread_id(&req.wave, &req.role, req.attempt)?;
        let provider_instance = strip_t3_provider_prefix(req.agent.provider.as_str()).to_owned();

        let resolved_project =
            resolve_or_ensure_t3_project(&self.rpc, &req.project, self.cfg.bb_data_dir.as_deref())
                .await?;
        self.replace_or_merge_project_names(&resolved_project.all_projects, false);
        if req.project.as_str() != resolved_project.t3_project_id {
            self.upsert_project_name(req.project.as_str(), &resolved_project.title);
        }

        let attempt_key = (req.wave.clone(), req.role.clone(), req.attempt);
        let model = self
            .resolve_model_for_spawn(&attempt_key, &provider_instance, req.agent.model.as_ref())
            .await?;

        // Provision the worker token before launch so T3's process sees it immediately on startup.
        let provisioned = if let Some(state_dir) = &self.cfg.state_dir {
            Some(provision_worker_token(
                state_dir,
                &req.wave,
                &req.role,
                &thread,
                self.token_minter.as_ref(),
            )?)
        } else {
            None
        };

        let payload = launch_thread_payload(
            &req,
            &thread,
            &resolved_project.t3_project_id,
            &provider_instance,
            &model,
        );
        let reply = match self.rpc.call("orchestration.launchThread", payload).await {
            Ok(v) => v,
            Err(err @ HostError::Rejected(_)) => {
                if let Some(prov) = provisioned
                    && prov.created
                    && let Some(state_dir) = &self.cfg.state_dir
                {
                    let _ = remove_worker_token_file(state_dir, thread.as_str());
                }
                return Err(err);
            }
            Err(err) => return Err(err),
        };

        let returned = reply
            .get("threadId")
            .and_then(|v| v.as_str())
            .map(BbThreadId::parse)
            .transpose()
            .map_err(|e| HostError::Rejected(e.to_string()))?
            .unwrap_or(thread);

        let (reply_model, reply_account) = extract_runtime_meta_from_value(&reply);
        let _ = self.state.send(StateMsg::BindThread {
            wave: req.wave.clone(),
            role: req.role.clone(),
            attempt: req.attempt,
            thread: returned.clone(),
        });
        self.observe_runtime_meta_if_present(
            &req.wave,
            &req.role,
            &returned,
            req.attempt,
            reply_model,
            reply_account,
        )
        .await;
        Ok(returned)
    }

    pub(super) async fn check_thread_live(
        &self,
        thread: &BbThreadId,
    ) -> Result<Option<Observation>, HostError> {
        match self.fetch_thread_projection(thread).await {
            Ok(raw_proj) => {
                let proj = unwrap_projection(&raw_proj);
                if proj
                    .get("thread")
                    .and_then(|t| t.get("archivedAt"))
                    .is_some_and(|v| !v.is_null() && v.as_str().is_none_or(|s| !s.is_empty()))
                {
                    let attempt = parse_t3_thread_id(thread).map(|(_, _, a)| a);
                    self.unlink_worker_token(thread);
                    return Ok(Some(Observation::archived_for(thread.clone(), attempt)));
                }
                if let Some(Activity::Refused { reason }) = derive_activity_from_projection(proj) {
                    if let Some((wave, role, _, false)) = self.resolve_worker_identity(thread).await
                    {
                        self.mirror_turns_from_projection(
                            &wave,
                            &role,
                            thread,
                            None,
                            proj,
                            TerminalTurnState::Suppressed,
                        )
                        .await;
                    }
                    return Ok(Some(Observation::activity_with_bounds(
                        Activity::Refused { reason },
                        thread.clone(),
                        None,
                        Vec::new(),
                    )));
                }
                Ok(None)
            }
            Err(HostError::Rejected(msg)) => {
                let attempt = parse_t3_thread_id(thread).map(|(_, _, a)| a);
                let obs = classify_t3_missing_or_archived(&msg).map(|o| match o {
                    Observation::Activity {
                        activity,
                        host_seq,
                        settled_seq,
                        suppress_keys,
                        ..
                    } => Observation::Activity {
                        activity,
                        thread: Some(thread.clone()),
                        host_seq,
                        settled_seq,
                        suppress_keys,
                    },
                    Observation::Archived { .. } => {
                        Observation::archived_for(thread.clone(), attempt)
                    }
                    other => other,
                });
                if matches!(obs, Some(Observation::Archived { .. })) {
                    self.unlink_worker_token(thread);
                }
                Ok(obs)
            }
            Err(HostError::Unreachable(msg)) => Err(HostError::Unreachable(msg)),
        }
    }

    pub(super) async fn tell_worker_thread(
        &self,
        thread: &BbThreadId,
        body: &Body,
        mode: SteerDeliveryMode,
    ) -> Result<(), HostError> {
        let nonce = self.next_nonce();
        let command_id = format!("rex-wave:tell:{thread}:{nonce}");
        let message_id = format!("rex-wave:msg:{thread}:{nonce}");
        let payload = message_dispatch_payload(thread, body, mode, command_id, message_id);
        self.rpc
            .call("orchestration.dispatchCommand", payload)
            .await
            .map(|_| ())
    }

    pub(super) async fn resolve_worker_interaction(
        &self,
        thread: &BbThreadId,
        interaction: &BbInteractionId,
        resolution: &InteractionResolution,
    ) -> Result<(), HostError> {
        let nonce = self.next_nonce();
        let command_id = format!("rex-wave:resolve:{thread}:{interaction}:{nonce}");
        let payload = runtime_request_respond_payload(thread, interaction, resolution, command_id)?;
        self.rpc
            .call("orchestration.dispatchCommand", payload)
            .await
            .map(|_| ())
    }

    pub(super) async fn retire_worker_thread(&self, thread: &BbThreadId) -> Result<(), HostError> {
        let stop_nonce = self.next_nonce();
        let stop_payload =
            thread_stop_payload(thread, format!("rex-wave:stop:{thread}:{stop_nonce}"));
        if let Err(err) = self
            .rpc
            .call("orchestration.dispatchCommand", stop_payload)
            .await
        {
            match &err {
                HostError::Rejected(msg) if is_benign_stop_rejection(msg) => {}
                HostError::Rejected(_) => {
                    if let Err(force_err) = self
                        .rpc
                        .call(
                            "orchestration.forceStopThread",
                            force_stop_thread_payload(thread),
                        )
                        .await
                    {
                        match force_err {
                            HostError::Rejected(msg) if is_benign_stop_rejection(&msg) => {}
                            other => return Err(other),
                        }
                    }
                }
                HostError::Unreachable(_) => {
                    if !self.rpc.connected() {
                        return Err(err);
                    }
                    if let Err(force_err) = self
                        .rpc
                        .call(
                            "orchestration.forceStopThread",
                            force_stop_thread_payload(thread),
                        )
                        .await
                    {
                        match force_err {
                            HostError::Rejected(msg) if is_benign_stop_rejection(&msg) => {}
                            other => return Err(other),
                        }
                    }
                }
            }
        }

        let archive_nonce = self.next_nonce();
        let archive_payload =
            thread_archive_payload(thread, format!("rex-wave:archive:{thread}:{archive_nonce}"));
        match self
            .rpc
            .call("orchestration.dispatchCommand", archive_payload)
            .await
        {
            Ok(_) => {}
            Err(HostError::Rejected(msg)) if is_already_archived(&msg) => {}
            Err(e) => return Err(e),
        }

        self.unlink_worker_token(thread);
        if let Some((wave, role, attempt, _)) = self.resolve_worker_identity(thread).await
            && self
                .can_archive_worker_for_thread(&wave, &role, thread, attempt)
                .await
                == Some(true)
        {
            self.call_wave_observe(
                wave,
                role,
                Observation::archived_for(thread.clone(), Some(attempt)),
            )
            .await;
        }
        Ok(())
    }

    pub(super) async fn lookup_worker(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
    ) -> Result<TrackedWorker, ApiError> {
        let (tx, rx) = oneshot::channel();
        let _ = self.state.send(StateMsg::LookupByRole {
            wave: wave.clone(),
            role: role.clone(),
            reply: tx,
        });
        if let Ok(Some(rec)) = rx.await
            && let Some(ref th) = rec.thread
            && is_t3_thread_id(th)
        {
            return Ok(rec);
        }

        if let Some(backend) = self.backend.get()
            && let WireReply::WaveView(snap) = backend
                .call_as(
                    self.cfg.system_principal.clone(),
                    WaveView { wave: wave.clone() }.into_wire(),
                )
                .await?
        {
            for (r, _, phase) in snap.workers {
                if &r == role {
                    return match phase {
                        WorkerPhase::Live { thread, activity } if is_t3_thread_id(&thread) => {
                            let attempt =
                                parse_t3_thread_id(&thread).map(|(_, _, a)| a).unwrap_or(1);
                            let _ = self.state.send(StateMsg::BindThread {
                                wave: wave.clone(),
                                role: role.clone(),
                                attempt,
                                thread: thread.clone(),
                            });
                            Ok(TrackedWorker::new_empty(
                                attempt,
                                Some(thread),
                                true,
                                activity,
                            ))
                        }
                        WorkerPhase::Retiring { thread, .. }
                        | WorkerPhase::Retired {
                            thread: Some(thread),
                            ..
                        } if is_t3_thread_id(&thread) => {
                            let attempt =
                                parse_t3_thread_id(&thread).map(|(_, _, a)| a).unwrap_or(1);
                            Ok(TrackedWorker::new_empty(
                                attempt,
                                Some(thread),
                                false,
                                Activity::Idle,
                            ))
                        }
                        _ => Err(ApiError::NotFound {
                            what: format!("T3 thread for @{wave}/{role}"),
                        }),
                    };
                }
            }
        }

        Err(ApiError::NotFound {
            what: format!("T3 worker @{wave}/{role}"),
        })
    }

    pub(super) async fn fetch_thread_page(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        after: Option<BbSeq>,
        limit: u32,
    ) -> Result<ThreadPageView, ApiError> {
        let rec = self.lookup_worker(wave, role).await?;
        let thread = rec.thread.ok_or_else(|| ApiError::NotFound {
            what: format!("T3 thread for @{wave}/{role}"),
        })?;
        let raw_proj = self
            .fetch_thread_projection(&thread)
            .await
            .map_err(|e| ApiError::Transport(e.to_string()))?;
        let proj = unwrap_projection(&raw_proj);

        let mut events = Vec::new();
        if let Some(items) = proj.get("turnItems").and_then(|v| v.as_array()) {
            let mut ordered: Vec<(usize, &Value)> = items.iter().enumerate().collect();
            ordered.sort_by_key(|(idx, item)| {
                item.get("ordinal")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(*idx as u64)
            });
            for (idx, item) in ordered {
                if let Some(ev) = normalize_turn_item(item, idx as u64) {
                    if let Some(after_seq) = after
                        && ev.seq <= after_seq
                    {
                        continue;
                    }
                    events.push(ev);
                }
            }
        }
        if limit > 0 && events.len() > limit as usize {
            events.truncate(limit as usize);
        }

        let next = events.last().map(|e| e.seq);
        let usage = parse_provider_turns_usage(proj);
        let pending = active_pending_interaction(proj).or(rec.pending_interaction);
        let activity = if let Some(ref p) = pending {
            Activity::Blocked {
                interaction: p.clone(),
            }
        } else {
            derive_activity_from_projection(proj).unwrap_or(rec.activity)
        };

        Ok(ThreadPageView {
            thread,
            activity,
            events,
            usage,
            pending,
            next,
        })
    }

    pub(super) async fn open_live_stream(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
    ) -> Result<FrameStream, ApiError> {
        let rec = self.lookup_worker(wave, role).await?;
        let thread = rec.thread.ok_or_else(|| ApiError::NotFound {
            what: format!("T3 thread for @{wave}/{role}"),
        })?;
        self.rpc
            .ensure_connected()
            .await
            .map_err(|e| ApiError::Transport(e.to_string()))?;

        let initial_payload = json!({ "threadId": thread.as_str() });
        let rpc_stream = self
            .rpc
            .open_stream("orchestration.subscribeThread", initial_payload)
            .await
            .map_err(|e| ApiError::Transport(e.to_string()))?;
        let (mut ev_rx, lease) = rpc_stream.into_parts();

        let (frame_tx, frame_rx) = mpsc::channel::<Result<Frame, ApiError>>(128);
        let (resume_tx, resume_rx) = mpsc::unbounded_channel::<Value>();
        let wave_owned = wave.clone();
        let role_owned = role.clone();
        let thread_str = thread.to_string();

        tokio::spawn(async move {
            let mut tracker = LiveSeqTracker::default();
            loop {
                tokio::select! {
                    biased;
                    () = frame_tx.closed() => break,
                    item = ev_rx.recv() => {
                        let Some(ev) = item else { break };
                        match ev {
                            StreamEvent::Reconnected => {}
                            StreamEvent::Closed(err) => {
                                if let Some(e) = err {
                                    let _ = frame_tx.send(Err(ApiError::Transport(e.to_string()))).await;
                                }
                                break;
                            }
                            StreamEvent::Values(values) => {
                                for val in values {
                                    let Some(kind) = val.get("kind").and_then(|v| v.as_str()) else {
                                        continue;
                                    };
                                    match kind {
                                        "snapshot" => {
                                            if let Some(seq) = val.get("snapshotSequence").and_then(|v| v.as_u64()) {
                                                let _ = resume_tx.send(json!({
                                                    "threadId": thread_str,
                                                    "afterSequence": seq,
                                                }));
                                            }
                                            let proj = unwrap_projection(&val);
                                            if let Some(items) = proj.get("turnItems").and_then(|v| v.as_array()) {
                                                let mut ordered: Vec<(usize, &Value)> = items.iter().enumerate().collect();
                                                ordered.sort_by_key(|(idx, it)| {
                                                    it.get("ordinal").and_then(|v| v.as_u64()).unwrap_or(*idx as u64)
                                                });
                                                for (idx, it) in ordered {
                                                    if let Some(agent_ev) = tracker.accept_turn_item(it, idx as u64)
                                                        && frame_tx.send(Ok(Frame::Agent {
                                                            wave: wave_owned.clone(),
                                                            role: role_owned.clone(),
                                                            event: agent_ev,
                                                        })).await.is_err()
                                                    {
                                                        return;
                                                    }
                                                }
                                            }
                                        }
                                        "event" => {
                                            let seq = val.get("sequence").and_then(|v| v.as_u64()).unwrap_or(0);
                                            if seq > 0 {
                                                let _ = resume_tx.send(json!({
                                                    "threadId": thread_str,
                                                    "afterSequence": seq,
                                                }));
                                            }
                                            if let Some(domain_ev) = val.get("event")
                                                && let Some(agent_ev) = tracker.accept_domain_event(seq, domain_ev)
                                                && frame_tx.send(Ok(Frame::Agent {
                                                    wave: wave_owned.clone(),
                                                    role: role_owned.clone(),
                                                    event: agent_ev,
                                                })).await.is_err()
                                            {
                                                return;
                                            }
                                        }
                                        _ => {}
                                    }
                                }
                            }
                        }
                    }
                }
            }
        });

        // Hold `lease` directly inside the returned stream so dropping `FrameStream`
        // synchronously sends `Interrupt` to T3 on drop.
        let stream = futures_util::stream::unfold(
            (frame_rx, resume_rx, lease),
            |(mut frame_rx, mut resume_rx, mut lease)| async move {
                loop {
                    tokio::select! {
                        biased;
                        Some(payload) = resume_rx.recv() => {
                            lease.update_resume_payload(payload);
                        }
                        item = frame_rx.recv() => match item {
                            Some(frame) => {
                                while let Ok(payload) = resume_rx.try_recv() {
                                    lease.update_resume_payload(payload);
                                }
                                return Some((frame, (frame_rx, resume_rx, lease)));
                            }
                            None => {
                                lease.disarm();
                                return None;
                            }
                        }
                    }
                }
            },
        );
        Ok(Box::pin(stream))
    }
}
