//! Live T3 shell event subscription, per-thread serialized action queues, and
//! worker shell-update handling for [`T3Bridge`].

use super::*;

pub(super) enum ThreadShellAction {
    Updated {
        location: Option<String>,
        shell: Value,
    },
    Removed,
}

impl T3Bridge {
    pub(super) async fn run_shell_subscription(
        self: Arc<Self>,
        mut shutdown: watch::Receiver<bool>,
    ) {
        let mut per_thread: HashMap<BbThreadId, mpsc::UnboundedSender<ThreadShellAction>> =
            HashMap::new();
        let mut last_seq: Option<u64> = None;

        loop {
            if *shutdown.borrow() {
                break;
            }
            let init_payload = match last_seq {
                Some(seq) => json!({ "afterSequence": seq }),
                None => json!({}),
            };
            let Ok(stream) = self
                .rpc
                .open_stream("orchestration.subscribeShell", init_payload)
                .await
            else {
                break;
            };
            let (mut ev_rx, lease) = stream.into_parts();

            let mut ended_by_shutdown = false;
            loop {
                let item = tokio::select! {
                    biased;
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            ended_by_shutdown = true;
                            break;
                        }
                        continue;
                    }
                    ev = ev_rx.recv() => ev,
                };
                let Some(ev) = item else { break };
                match ev {
                    StreamEvent::Reconnected => {
                        let b = self.clone();
                        tokio::spawn(async move {
                            b.refresh_http_projects().await;
                            b.reconcile_live_workers().await;
                        });
                    }
                    StreamEvent::Closed(_) => break,
                    StreamEvent::Values(values) => {
                        for val in values {
                            self.handle_shell_item(
                                &val,
                                &mut last_seq,
                                &lease,
                                &mut per_thread,
                                &shutdown,
                            )
                            .await;
                        }
                    }
                }
            }
            drop(lease);
            if ended_by_shutdown || *shutdown.borrow() {
                break;
            }
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
                () = tokio::time::sleep(self.cfg.reconnect_min) => {}
            }
        }
    }

    pub(super) async fn handle_shell_item(
        self: &Arc<Self>,
        item: &Value,
        last_seq: &mut Option<u64>,
        lease: &crate::rpc::RpcStreamLease,
        per_thread: &mut HashMap<BbThreadId, mpsc::UnboundedSender<ThreadShellAction>>,
        shutdown: &watch::Receiver<bool>,
    ) {
        let Some(kind) = item.get("kind").and_then(|v| v.as_str()) else {
            return;
        };
        match kind {
            "snapshot" => {
                if let Some(snap) = item.get("snapshot") {
                    if let Some(seq) = snap.get("snapshotSequence").and_then(|v| v.as_u64()) {
                        *last_seq = Some(seq);
                        lease.update_resume_payload(json!({ "afterSequence": seq }));
                    }
                    let projects = parse_t3_projects_snapshot(snap);
                    self.replace_or_merge_project_names(&projects, true);
                    if let Some(threads) = snap.get("threads").and_then(|v| v.as_array()) {
                        for th in threads {
                            self.enqueue_shell_thread(
                                per_thread,
                                Some("active"),
                                th.clone(),
                                shutdown,
                            );
                        }
                    }
                    if let Some(archived) = snap.get("archivedThreads").and_then(|v| v.as_array()) {
                        for th in archived {
                            self.enqueue_shell_thread(
                                per_thread,
                                Some("archive"),
                                th.clone(),
                                shutdown,
                            );
                        }
                    }
                }
            }
            "project.updated" => {
                if let Some(seq) = item.get("sequence").and_then(|v| v.as_u64()) {
                    *last_seq = Some(last_seq.map_or(seq, |p| p.max(seq)));
                    lease.update_resume_payload(json!({ "afterSequence": last_seq.unwrap() }));
                }
                if let Some(proj) = item.get("project")
                    && let Some(id) = proj.get("id").and_then(|v| v.as_str())
                    && let Some(title) = proj
                        .get("title")
                        .or_else(|| proj.get("name"))
                        .and_then(|v| v.as_str())
                {
                    self.upsert_project_name(id, title);
                }
            }
            "project.removed" => {
                if let Some(seq) = item.get("sequence").and_then(|v| v.as_u64()) {
                    *last_seq = Some(last_seq.map_or(seq, |p| p.max(seq)));
                    lease.update_resume_payload(json!({ "afterSequence": last_seq.unwrap() }));
                }
                if let Some(id) = item.get("projectId").and_then(|v| v.as_str()) {
                    self.remove_project_name(id);
                }
            }
            "thread.updated" => {
                if let Some(seq) = item.get("sequence").and_then(|v| v.as_u64()) {
                    *last_seq = Some(last_seq.map_or(seq, |p| p.max(seq)));
                    lease.update_resume_payload(json!({ "afterSequence": last_seq.unwrap() }));
                }
                let loc = item.get("location").and_then(|v| v.as_str());
                if let Some(th) = item.get("thread") {
                    self.enqueue_shell_thread(per_thread, loc, th.clone(), shutdown);
                }
            }
            "thread.removed" => {
                if let Some(seq) = item.get("sequence").and_then(|v| v.as_u64()) {
                    *last_seq = Some(last_seq.map_or(seq, |p| p.max(seq)));
                    lease.update_resume_payload(json!({ "afterSequence": last_seq.unwrap() }));
                }
                if let Some(id_raw) = item.get("threadId").and_then(|v| v.as_str())
                    && let Ok(tid) = BbThreadId::parse(id_raw)
                    && is_t3_thread_id(&tid)
                {
                    self.enqueue_thread_action(
                        per_thread,
                        tid,
                        ThreadShellAction::Removed,
                        shutdown,
                    );
                }
            }
            _ => {}
        }
    }

    pub(super) fn enqueue_shell_thread(
        self: &Arc<Self>,
        per_thread: &mut HashMap<BbThreadId, mpsc::UnboundedSender<ThreadShellAction>>,
        location: Option<&str>,
        shell: Value,
        shutdown: &watch::Receiver<bool>,
    ) {
        let Some(id_raw) = shell.get("id").and_then(|v| v.as_str()) else {
            return;
        };
        let Ok(tid) = BbThreadId::parse(id_raw) else {
            return;
        };
        if !is_t3_thread_id(&tid) {
            return;
        }
        self.enqueue_thread_action(
            per_thread,
            tid,
            ThreadShellAction::Updated {
                location: location.map(str::to_owned),
                shell,
            },
            shutdown,
        );
    }

    /// Serializes shell updates per thread ID so rapid status transitions never race out of order.
    pub(super) fn enqueue_thread_action(
        self: &Arc<Self>,
        per_thread: &mut HashMap<BbThreadId, mpsc::UnboundedSender<ThreadShellAction>>,
        thread: BbThreadId,
        action: ThreadShellAction,
        shutdown: &watch::Receiver<bool>,
    ) {
        let pending = match per_thread.get(&thread) {
            Some(tx) => match tx.send(action) {
                Ok(()) => return,
                Err(err) => err.0,
            },
            None => action,
        };
        per_thread.remove(&thread);
        let tx = self.ensure_thread_queue(per_thread, thread, shutdown);
        let _ = tx.send(pending);
    }

    pub(super) fn ensure_thread_queue(
        self: &Arc<Self>,
        per_thread: &mut HashMap<BbThreadId, mpsc::UnboundedSender<ThreadShellAction>>,
        thread: BbThreadId,
        shutdown: &watch::Receiver<bool>,
    ) -> mpsc::UnboundedSender<ThreadShellAction> {
        per_thread.retain(|_, tx| !tx.is_closed());
        if let Some(tx) = per_thread.get(&thread) {
            return tx.clone();
        }
        let (tx, mut rx) = mpsc::unbounded_channel::<ThreadShellAction>();
        let bridge = self.clone();
        let tid = thread.clone();
        let mut thread_shutdown = shutdown.clone();
        tokio::spawn(async move {
            while let Some(action) = rx.recv().await {
                let mut retry_attempt = 0u32;
                let mut attempt_state = ShellActionAttemptState::default();
                let done = loop {
                    if *thread_shutdown.borrow() {
                        break true;
                    }
                    let disp = match &action {
                        ThreadShellAction::Updated { location, shell } => {
                            bridge
                                .process_thread_shell_update(
                                    &tid,
                                    location.as_deref(),
                                    shell,
                                    &mut attempt_state,
                                )
                                .await
                        }
                        ThreadShellAction::Removed => {
                            if bridge.process_thread_removed(&tid).await {
                                ShellUpdateDisposition::TerminalArchived
                            } else {
                                ShellUpdateDisposition::RetryNeeded
                            }
                        }
                    };
                    match disp {
                        ShellUpdateDisposition::Processed => break false,
                        ShellUpdateDisposition::TerminalArchived => break true,
                        ShellUpdateDisposition::RetryNeeded => {
                            retry_attempt = retry_attempt.saturating_add(1);
                            if retry_attempt >= MAX_SHELL_ACTION_RETRIES {
                                break matches!(action, ThreadShellAction::Removed);
                            }
                            if retry_attempt == 1 {
                                tokio::task::yield_now().await;
                                continue;
                            }
                            let backoff_ms = (15u64
                                .saturating_mul(1u64 << retry_attempt.saturating_sub(2).min(6)))
                            .min(1_000);
                            tokio::select! {
                                changed = thread_shutdown.changed() => {
                                    if changed.is_err() || *thread_shutdown.borrow() {
                                        break true;
                                    }
                                }
                                () = tokio::time::sleep(std::time::Duration::from_millis(backoff_ms)) => {}
                            }
                        }
                    }
                };
                if done {
                    break;
                }
            }
        });
        per_thread.insert(thread, tx.clone());
        tx
    }

    pub(super) async fn resolve_worker_identity(
        &self,
        thread: &BbThreadId,
    ) -> Option<(WaveSlug, RoleName, u32, bool)> {
        match self.resolve_worker_identity_checked(thread).await {
            T3IdentityResolution::Resolved(wave, role, attempt, retiring) => {
                Some((wave, role, attempt, retiring))
            }
            T3IdentityResolution::LateSpawnOnRetired(..)
            | T3IdentityResolution::NotWorker
            | T3IdentityResolution::TransientError => None,
        }
    }

    pub(super) async fn resolve_worker_identity_checked(
        &self,
        thread: &BbThreadId,
    ) -> T3IdentityResolution {
        let (tx, rx) = oneshot::channel();
        let _ = self.state.send(StateMsg::LookupByThread {
            thread: thread.clone(),
            reply: tx,
        });
        if let Ok(Some((wave, role, attempt))) = rx.await {
            return T3IdentityResolution::Resolved(wave, role, attempt, false);
        }

        let Some((wave, role, attempt)) = parse_t3_thread_id(thread) else {
            return T3IdentityResolution::NotWorker;
        };
        let Some(backend) = self.backend.get() else {
            return T3IdentityResolution::NotWorker;
        };
        match backend
            .call_as(
                self.cfg.system_principal.clone(),
                WaveView { wave: wave.clone() }.into_wire(),
            )
            .await
        {
            Ok(WireReply::WaveView(snap)) => {
                let mut matched_live = false;
                let mut matched_retiring = false;
                let mut matched_late_retired = false;
                for (r, spec, phase) in &snap.workers {
                    if r != &role {
                        continue;
                    }
                    let routes_to_t3 =
                        self.routes_to_t3_for_attempt(&wave, &role, attempt, &spec.provider);
                    match phase {
                        WorkerPhase::Live { thread: t, .. } if t == thread => {
                            matched_live = true;
                        }
                        WorkerPhase::Requested { attempt: a } if *a == attempt && routes_to_t3 => {
                            matched_live = true;
                        }
                        WorkerPhase::Retiring { thread: t, .. } if t == thread => {
                            matched_retiring = true;
                        }
                        WorkerPhase::Retired { thread: None, .. } if routes_to_t3 => {
                            matched_late_retired = true;
                        }
                        _ => {}
                    }
                }
                if matched_late_retired && !matched_live && !matched_retiring {
                    return T3IdentityResolution::LateSpawnOnRetired(wave, role, attempt);
                }
                if !matched_live && !matched_retiring {
                    return T3IdentityResolution::NotWorker;
                }
                if matched_live {
                    let _ = self.state.send(StateMsg::BindThread {
                        wave: wave.clone(),
                        role: role.clone(),
                        attempt,
                        thread: thread.clone(),
                    });
                }
                T3IdentityResolution::Resolved(wave, role, attempt, !matched_live)
            }
            Ok(_) | Err(ApiError::NotFound { .. }) => T3IdentityResolution::NotWorker,
            Err(_) => T3IdentityResolution::TransientError,
        }
    }

    pub(super) async fn try_wave_observe(
        &self,
        wave: WaveSlug,
        role: RoleName,
        observation: Observation,
    ) -> bool {
        if let Some(backend) = self.backend.get() {
            let res = backend
                .call_as(
                    self.cfg.system_principal.clone(),
                    WaveObserve {
                        wave: wave.clone(),
                        role: role.clone(),
                        observation: observation.clone(),
                    }
                    .into_wire(),
                )
                .await;
            let Ok(WireReply::WaveObserve(ack)) = res else {
                return false;
            };
            if ack.applied {
                let folded = ack.committed.unwrap_or(observation);
                self.observe_wave_event(
                    wave,
                    WaveEvent::WorkerObserved {
                        role,
                        observation: folded,
                    },
                );
            }
            return true;
        }
        self.observe_wave_event(wave, WaveEvent::WorkerObserved { role, observation });
        true
    }

    pub(super) async fn call_wave_observe(
        &self,
        wave: WaveSlug,
        role: RoleName,
        observation: Observation,
    ) {
        let _ = self.try_wave_observe(wave, role, observation).await;
    }

    pub(super) async fn fetch_thread_projection(
        &self,
        thread: &BbThreadId,
    ) -> Result<Value, HostError> {
        let encoded = percent_encode_query(thread.as_str());
        let path = format!("/api/orchestration/threads/{encoded}");
        self.rpc.http_get_json(&path).await
    }

    pub(super) async fn can_archive_worker_for_thread(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        expected_attempt: u32,
    ) -> Option<bool> {
        if !is_t3_thread_id(thread) {
            return Some(false);
        }
        if let Some(backend) = self.backend.get() {
            let snap = match backend
                .call_as(
                    self.cfg.system_principal.clone(),
                    WaveView { wave: wave.clone() }.into_wire(),
                )
                .await
            {
                Ok(WireReply::WaveView(snap)) => snap,
                Ok(_) | Err(ApiError::NotFound { .. }) => return Some(false),
                Err(_) => return None,
            };
            return Some(snap.workers.iter().any(|(r, spec, phase)| {
                r == role
                    && match phase {
                        WorkerPhase::Live { thread: t, .. }
                        | WorkerPhase::Retiring { thread: t, .. } => t == thread,
                        WorkerPhase::Requested { attempt } => {
                            *attempt == expected_attempt && self.routes_to_t3(&spec.provider)
                        }
                        WorkerPhase::Retired { .. } | WorkerPhase::Failed { .. } => false,
                    }
            }));
        }
        let (tx, rx) = oneshot::channel();
        if self
            .state
            .send(StateMsg::LookupByRole {
                wave: wave.clone(),
                role: role.clone(),
                reply: tx,
            })
            .is_err()
        {
            return Some(false);
        }
        match rx.await {
            Ok(Some(rec)) => Some(
                !rec.foreign_bound
                    && rec.attempt == expected_attempt
                    && rec.thread.as_ref() == Some(thread),
            ),
            _ => Some(false),
        }
    }

    pub(super) async fn process_thread_removed(&self, thread: &BbThreadId) -> bool {
        match self.resolve_worker_identity_checked(thread).await {
            T3IdentityResolution::TransientError => return false,
            T3IdentityResolution::NotWorker | T3IdentityResolution::LateSpawnOnRetired(..) => {}
            T3IdentityResolution::Resolved(wave, role, attempt, _) => {
                let _ = self.state.send(StateMsg::BumpShellEpoch {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                });
                match self
                    .can_archive_worker_for_thread(&wave, &role, thread, attempt)
                    .await
                {
                    Some(true) => {
                        if !self
                            .try_wave_observe(
                                wave,
                                role,
                                Observation::archived_for(thread.clone(), Some(attempt)),
                            )
                            .await
                        {
                            return false;
                        }
                    }
                    Some(false) => {}
                    None => return false,
                }
            }
        }
        self.unlink_worker_token(thread);
        true
    }

    pub(super) async fn current_shell_epoch(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
    ) -> Option<u64> {
        let (tx, rx) = oneshot::channel();
        self.state
            .send(StateMsg::LookupByRole {
                wave: wave.clone(),
                role: role.clone(),
                reply: tx,
            })
            .ok()?;
        let rec = rx.await.ok()??;
        (rec.live && !rec.foreign_bound && rec.thread.as_ref() == Some(thread))
            .then_some(rec.shell_epoch)
    }

    pub(super) async fn observe_runtime_meta_if_present(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        attempt: u32,
        actual_model: Option<ModelId>,
        actual_account: Option<String>,
    ) {
        if actual_model.is_none() && actual_account.is_none() {
            return;
        }
        self.call_wave_observe(
            wave.clone(),
            role.clone(),
            Observation::runtime_meta(
                actual_model,
                actual_account,
                Some(thread.clone()),
                Some(attempt),
            ),
        )
        .await;
    }

    pub(super) async fn process_thread_shell_update(
        &self,
        thread: &BbThreadId,
        location: Option<&str>,
        shell: &Value,
        attempt_state: &mut ShellActionAttemptState,
    ) -> ShellUpdateDisposition {
        let Some(obs) = derive_shell_observation(shell, location) else {
            return ShellUpdateDisposition::Processed;
        };
        let (wave, role, attempt, retiring) =
            match self.resolve_worker_identity_checked(thread).await {
                T3IdentityResolution::Resolved(w, r, a, ret) => (w, r, a, ret),
                T3IdentityResolution::LateSpawnOnRetired(w, r, a) => {
                    if !matches!(obs, ShellObservation::Archived)
                        && !self
                            .try_wave_observe(
                                w,
                                r,
                                Observation::Spawned {
                                    attempt: a,
                                    thread: thread.clone(),
                                },
                            )
                            .await
                    {
                        return ShellUpdateDisposition::RetryNeeded;
                    }
                    return ShellUpdateDisposition::Processed;
                }
                T3IdentityResolution::NotWorker => return ShellUpdateDisposition::Processed,
                T3IdentityResolution::TransientError => return ShellUpdateDisposition::RetryNeeded,
            };
        let _ = self.state.send(StateMsg::BumpShellEpoch {
            wave: wave.clone(),
            role: role.clone(),
            thread: thread.clone(),
        });
        if retiring {
            if matches!(obs, ShellObservation::Archived) {
                match self
                    .can_archive_worker_for_thread(&wave, &role, thread, attempt)
                    .await
                {
                    Some(true) => {
                        if !self
                            .try_wave_observe(
                                wave,
                                role,
                                Observation::archived_for(thread.clone(), Some(attempt)),
                            )
                            .await
                        {
                            return ShellUpdateDisposition::RetryNeeded;
                        }
                    }
                    Some(false) => {}
                    None => return ShellUpdateDisposition::RetryNeeded,
                }
                self.unlink_worker_token(thread);
                return ShellUpdateDisposition::TerminalArchived;
            }
            return ShellUpdateDisposition::Processed;
        }
        let (shell_model, shell_account) = extract_runtime_meta_from_value(shell);

        match obs {
            ShellObservation::Archived => {
                match self
                    .can_archive_worker_for_thread(&wave, &role, thread, attempt)
                    .await
                {
                    Some(true) => {
                        if !self
                            .try_wave_observe(
                                wave,
                                role,
                                Observation::archived_for(thread.clone(), Some(attempt)),
                            )
                            .await
                        {
                            return ShellUpdateDisposition::RetryNeeded;
                        }
                    }
                    Some(false) => {}
                    None => return ShellUpdateDisposition::RetryNeeded,
                }
                self.unlink_worker_token(thread);
                ShellUpdateDisposition::TerminalArchived
            }
            ShellObservation::Blocked {
                request_id,
                request_kind,
            } => {
                let projection = self.fetch_thread_projection(thread).await.ok();
                let interaction = projection
                    .as_ref()
                    .and_then(|proj| {
                        parse_pending_interaction_from_projection(
                            proj,
                            &request_id,
                            request_kind.as_deref(),
                        )
                    })
                    .or_else(|| {
                        parse_pending_interaction_from_projection(
                            &Value::Null,
                            &request_id,
                            request_kind.as_deref(),
                        )
                    });
                let Some(interaction) = interaction else {
                    return ShellUpdateDisposition::Processed;
                };
                if !self
                    .try_wave_observe(
                        wave.clone(),
                        role.clone(),
                        Observation::Spawned {
                            attempt,
                            thread: thread.clone(),
                        },
                    )
                    .await
                {
                    return ShellUpdateDisposition::RetryNeeded;
                }
                let (proj_model, proj_account) = projection
                    .as_ref()
                    .map(extract_runtime_meta_from_value)
                    .unwrap_or((None, None));
                self.observe_runtime_meta_if_present(
                    &wave,
                    &role,
                    thread,
                    attempt,
                    proj_model.or(shell_model),
                    proj_account.or(shell_account),
                )
                .await;
                if let Some(proj) = projection.as_ref()
                    && !self
                        .mirror_turns_from_projection(
                            &wave,
                            &role,
                            thread,
                            Some(shell),
                            proj,
                            TerminalTurnState::InProgress,
                        )
                        .await
                {
                    return ShellUpdateDisposition::RetryNeeded;
                }
                if !self
                    .try_wave_observe(
                        wave,
                        role,
                        Observation::activity_with_bounds(
                            Activity::Blocked { interaction },
                            thread.clone(),
                            None,
                            Vec::new(),
                        ),
                    )
                    .await
                {
                    return ShellUpdateDisposition::RetryNeeded;
                }
                ShellUpdateDisposition::Processed
            }
            ShellObservation::Working => {
                if !self
                    .try_wave_observe(
                        wave.clone(),
                        role.clone(),
                        Observation::Spawned {
                            attempt,
                            thread: thread.clone(),
                        },
                    )
                    .await
                {
                    return ShellUpdateDisposition::RetryNeeded;
                }
                self.observe_runtime_meta_if_present(
                    &wave,
                    &role,
                    thread,
                    attempt,
                    shell_model,
                    shell_account,
                )
                .await;
                if !self
                    .try_wave_observe(
                        wave,
                        role,
                        Observation::activity_with_bounds(
                            Activity::Working,
                            thread.clone(),
                            None,
                            Vec::new(),
                        ),
                    )
                    .await
                {
                    return ShellUpdateDisposition::RetryNeeded;
                }
                ShellUpdateDisposition::Processed
            }
            ShellObservation::Refused(reason) => {
                if !self
                    .try_wave_observe(
                        wave.clone(),
                        role.clone(),
                        Observation::Spawned {
                            attempt,
                            thread: thread.clone(),
                        },
                    )
                    .await
                {
                    return ShellUpdateDisposition::RetryNeeded;
                }
                let fetched_proj = self.fetch_thread_projection(thread).await.ok();
                let (proj_model, proj_account) = fetched_proj
                    .as_ref()
                    .map(extract_runtime_meta_from_value)
                    .unwrap_or((None, None));
                self.observe_runtime_meta_if_present(
                    &wave,
                    &role,
                    thread,
                    attempt,
                    proj_model.or(shell_model),
                    proj_account.or(shell_account),
                )
                .await;
                if !attempt_state.failure_projection_settled {
                    if !self
                        .handle_shell_failure_projection(
                            &wave,
                            &role,
                            thread,
                            shell,
                            fetched_proj.as_ref(),
                            attempt_state,
                        )
                        .await
                    {
                        return ShellUpdateDisposition::RetryNeeded;
                    }
                    attempt_state.failure_projection_settled = true;
                }
                if !self
                    .try_wave_observe(
                        wave,
                        role,
                        Observation::activity_with_bounds(
                            Activity::Refused { reason },
                            thread.clone(),
                            None,
                            Vec::new(),
                        ),
                    )
                    .await
                {
                    return ShellUpdateDisposition::RetryNeeded;
                }
                ShellUpdateDisposition::Processed
            }
            ShellObservation::Errored(error) => {
                if !self
                    .try_wave_observe(
                        wave.clone(),
                        role.clone(),
                        Observation::Spawned {
                            attempt,
                            thread: thread.clone(),
                        },
                    )
                    .await
                {
                    return ShellUpdateDisposition::RetryNeeded;
                }
                let fetched_proj = self.fetch_thread_projection(thread).await.ok();
                let (proj_model, proj_account) = fetched_proj
                    .as_ref()
                    .map(extract_runtime_meta_from_value)
                    .unwrap_or((None, None));
                self.observe_runtime_meta_if_present(
                    &wave,
                    &role,
                    thread,
                    attempt,
                    proj_model.or(shell_model),
                    proj_account.or(shell_account),
                )
                .await;
                if !attempt_state.failure_projection_settled {
                    if !self
                        .handle_shell_failure_projection(
                            &wave,
                            &role,
                            thread,
                            shell,
                            fetched_proj.as_ref(),
                            attempt_state,
                        )
                        .await
                    {
                        return ShellUpdateDisposition::RetryNeeded;
                    }
                    attempt_state.failure_projection_settled = true;
                }
                if !self
                    .try_wave_observe(
                        wave,
                        role,
                        Observation::activity_with_bounds(
                            Activity::Errored { error },
                            thread.clone(),
                            None,
                            Vec::new(),
                        ),
                    )
                    .await
                {
                    return ShellUpdateDisposition::RetryNeeded;
                }
                ShellUpdateDisposition::Processed
            }
            ShellObservation::Idle { mirror_candidate } => {
                if !self
                    .try_wave_observe(
                        wave.clone(),
                        role.clone(),
                        Observation::Spawned {
                            attempt,
                            thread: thread.clone(),
                        },
                    )
                    .await
                {
                    return ShellUpdateDisposition::RetryNeeded;
                }
                let fetched_proj = self.fetch_thread_projection(thread).await.ok();
                let (proj_model, proj_account) = fetched_proj
                    .as_ref()
                    .map(extract_runtime_meta_from_value)
                    .unwrap_or((None, None));
                self.observe_runtime_meta_if_present(
                    &wave,
                    &role,
                    thread,
                    attempt,
                    proj_model.or(shell_model),
                    proj_account.or(shell_account),
                )
                .await;
                if !mirror_candidate {
                    if !attempt_state.failure_projection_settled {
                        if !self
                            .handle_shell_failure_projection(
                                &wave,
                                &role,
                                thread,
                                shell,
                                fetched_proj.as_ref(),
                                attempt_state,
                            )
                            .await
                        {
                            return ShellUpdateDisposition::RetryNeeded;
                        }
                        attempt_state.failure_projection_settled = true;
                    }
                    if !self
                        .try_wave_observe(
                            wave,
                            role,
                            Observation::activity_with_bounds(
                                Activity::Idle,
                                thread.clone(),
                                None,
                                Vec::new(),
                            ),
                        )
                        .await
                    {
                        return ShellUpdateDisposition::RetryNeeded;
                    }
                    return ShellUpdateDisposition::Processed;
                }
                if let Some(proj) = fetched_proj.as_ref() {
                    let unwrapped = unwrap_projection(proj);
                    match derive_activity_from_projection(unwrapped) {
                        Some(activity @ (Activity::Refused { .. } | Activity::Errored { .. })) => {
                            if !self
                                .mirror_turns_from_projection(
                                    &wave,
                                    &role,
                                    thread,
                                    Some(shell),
                                    unwrapped,
                                    TerminalTurnState::Suppressed,
                                )
                                .await
                            {
                                return ShellUpdateDisposition::RetryNeeded;
                            }
                            if !self
                                .try_wave_observe(
                                    wave,
                                    role,
                                    Observation::activity_with_bounds(
                                        activity,
                                        thread.clone(),
                                        None,
                                        Vec::new(),
                                    ),
                                )
                                .await
                            {
                                return ShellUpdateDisposition::RetryNeeded;
                            }
                            return ShellUpdateDisposition::Processed;
                        }
                        _ => {
                            let terminal_state = classify_projection_terminal_state(unwrapped);
                            if !self
                                .mirror_turns_from_projection(
                                    &wave,
                                    &role,
                                    thread,
                                    Some(shell),
                                    unwrapped,
                                    terminal_state,
                                )
                                .await
                            {
                                return ShellUpdateDisposition::RetryNeeded;
                            }
                        }
                    }
                }
                if !self
                    .try_wave_observe(
                        wave,
                        role,
                        Observation::activity_with_bounds(
                            Activity::Idle,
                            thread.clone(),
                            None,
                            Vec::new(),
                        ),
                    )
                    .await
                {
                    return ShellUpdateDisposition::RetryNeeded;
                }
                ShellUpdateDisposition::Processed
            }
        }
    }
}
