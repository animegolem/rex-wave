use super::*;

#[test]
fn classify_t3_missing_or_archived_ignores_wave_or_role_names_in_url_path() {
    let auth_err_with_archived_slug = "GET /api/orchestration/threads/t3%3Aarchived-404%3Aworker%3Aa1 returned HTTP 401: unauthorized";
    assert_eq!(
        classify_t3_missing_or_archived(auth_err_with_archived_slug),
        None
    );

    let not_found_err =
        "GET /api/orchestration/threads/t3%3Aw1%3Aworker%3Aa1 returned HTTP 404: thread not found";
    assert!(matches!(
        classify_t3_missing_or_archived(not_found_err),
        Some(Observation::Activity {
            activity: Activity::Errored { ref error },
            ..
        }) if error.contains("missing after restart")
    ));

    let gone_err = "GET /api/orchestration/threads/t3%3Aw1%3Aworker%3Aa1 returned HTTP 410: gone";
    assert_eq!(
        classify_t3_missing_or_archived(gone_err),
        Some(Observation::archived())
    );
}

async fn run_stale_t3_archive_case(requested: bool, fail_view: bool) {
    use rex_wave_api::wave::{
        AgentSpec, PermissionMode, WaveSnapshot, WaveSpec, WaveStatus, Workspace,
    };

    struct ArchiveBackend {
        snap: Arc<std::sync::Mutex<WaveSnapshot>>,
        fail_read: std::sync::atomic::AtomicBool,
    }

    impl ErasedBackend for ArchiveBackend {
        fn call_as(
            &self,
            _me: Principal,
            cmd: WireCommand,
        ) -> BoxFut<'_, Result<WireReply, ApiError>> {
            Box::pin(async move {
                match cmd {
                    WireCommand::WaveView(_) => {
                        if self.fail_read.swap(false, Ordering::SeqCst) {
                            return Err(ApiError::Internal("one view failed".into()));
                        }
                        Ok(WireReply::WaveView(self.snap.lock().unwrap().clone()))
                    }
                    WireCommand::WaveObserve(c) => {
                        let mut snap = self.snap.lock().unwrap();
                        let phase = &mut snap.workers[0].2;
                        let mut applied = false;
                        if let Ok(next) = rex_wave_waves::worker_step(phase, &c.observation)
                            && *phase != next
                        {
                            *phase = next;
                            applied = true;
                        }
                        Ok(WireReply::WaveObserve(rex_wave_api::wave::WaveObserved {
                            applied,
                            committed: applied.then_some(c.observation),
                        }))
                    }
                    _ => unreachable!(),
                }
            })
        }
    }

    let wave = WaveSlug::parse("w-cross").unwrap();
    let role = RoleName::parse("worker").unwrap();
    let t3 = BbThreadId::parse("t3:w-cross:worker:a1").unwrap();
    let bb = BbThreadId::parse("th_current_bb").unwrap();
    let phase = if requested {
        WorkerPhase::Requested { attempt: 2 }
    } else {
        WorkerPhase::Live {
            thread: bb,
            activity: Activity::Idle,
        }
    };
    let agent = AgentSpec {
        provider: ProviderId::parse(if requested { "antigravity" } else { "pi" }).unwrap(),
        model: None,
        account: None,
        reasoning: None,
        service_tier: None,
        permission: PermissionMode::Full,
        workspace: Workspace::ProjectDefault,
    };
    let snapshot = Arc::new(std::sync::Mutex::new(WaveSnapshot {
        spec: WaveSpec {
            slug: wave.clone(),
            project: BbProjectId::parse("proj_a").unwrap(),
            goal: Body::parse("work").unwrap(),
            workers: Vec::new(),
            defaults: agent.clone(),
            output_dir: None,
        },
        status: WaveStatus::Running,
        counts: Default::default(),
        worker_meta: Default::default(),
        workers: vec![(role.clone(), agent, phase.clone())],
    }));
    let mut cfg = T3Config::explicit("ws://127.0.0.1:9/ws", "tok").unwrap();
    cfg.state_dir = None;
    let bridge = T3Bridge::new(cfg);
    assert!(
        bridge
            .backend
            .set(Arc::new(ArchiveBackend {
                snap: snapshot.clone(),
                fail_read: fail_view.into(),
            }))
            .is_ok()
    );
    assert!(
        bridge
            .try_wave_observe(
                wave,
                role,
                Observation::Spawned {
                    attempt: 1,
                    thread: t3.clone(),
                },
            )
            .await
    );
    assert_eq!(snapshot.lock().unwrap().workers[0].2, phase);
    if fail_view {
        assert!(!bridge.process_thread_removed(&t3).await);
        assert_eq!(snapshot.lock().unwrap().workers[0].2, phase);
    }
    assert!(bridge.process_thread_removed(&t3).await);
    assert_eq!(snapshot.lock().unwrap().workers[0].2, phase);
}

#[tokio::test]
async fn live_t3_archive_retries_after_read_fault_and_retires_worker() {
    use rex_wave_api::wave::{
        AgentSpec, PermissionMode, WaveSnapshot, WaveSpec, WaveStatus, Workspace,
    };

    struct ArchiveBackend {
        snap: Arc<std::sync::Mutex<WaveSnapshot>>,
        fail_read: std::sync::atomic::AtomicBool,
    }

    impl ErasedBackend for ArchiveBackend {
        fn call_as(
            &self,
            _me: Principal,
            cmd: WireCommand,
        ) -> BoxFut<'_, Result<WireReply, ApiError>> {
            Box::pin(async move {
                match cmd {
                    WireCommand::WaveView(_) => {
                        if self.fail_read.swap(false, Ordering::SeqCst) {
                            return Err(ApiError::Internal("one view failed".into()));
                        }
                        Ok(WireReply::WaveView(self.snap.lock().unwrap().clone()))
                    }
                    WireCommand::WaveObserve(c) => {
                        let mut snap = self.snap.lock().unwrap();
                        let phase = &mut snap.workers[0].2;
                        let mut applied = false;
                        if let Ok(next) = rex_wave_waves::worker_step(phase, &c.observation)
                            && *phase != next
                        {
                            *phase = next;
                            applied = true;
                        }
                        Ok(WireReply::WaveObserve(rex_wave_api::wave::WaveObserved {
                            applied,
                            committed: applied.then_some(c.observation),
                        }))
                    }
                    _ => unreachable!(),
                }
            })
        }
    }

    let wave = WaveSlug::parse("w-live").unwrap();
    let role = RoleName::parse("worker").unwrap();
    let t3 = BbThreadId::parse("t3:w-live:worker:a1").unwrap();
    let phase = WorkerPhase::Live {
        thread: t3.clone(),
        activity: Activity::Idle,
    };
    let agent = AgentSpec {
        provider: ProviderId::parse("antigravity").unwrap(),
        model: None,
        account: None,
        reasoning: None,
        service_tier: None,
        permission: PermissionMode::Full,
        workspace: Workspace::ProjectDefault,
    };
    let snapshot = Arc::new(std::sync::Mutex::new(WaveSnapshot {
        spec: WaveSpec {
            slug: wave.clone(),
            project: BbProjectId::parse("proj_a").unwrap(),
            goal: Body::parse("work").unwrap(),
            workers: Vec::new(),
            defaults: agent.clone(),
            output_dir: None,
        },
        status: WaveStatus::Running,
        counts: Default::default(),
        worker_meta: Default::default(),
        workers: vec![(role.clone(), agent, phase.clone())],
    }));
    let mut cfg = T3Config::explicit("ws://127.0.0.1:9/ws", "tok").unwrap();
    cfg.state_dir = None;
    let bridge = T3Bridge::new(cfg);
    assert!(
        bridge
            .backend
            .set(Arc::new(ArchiveBackend {
                snap: snapshot.clone(),
                fail_read: true.into(),
            }))
            .is_ok()
    );
    assert!(
        bridge
            .try_wave_observe(
                wave,
                role,
                Observation::Spawned {
                    attempt: 1,
                    thread: t3.clone(),
                },
            )
            .await
    );
    assert!(!bridge.process_thread_removed(&t3).await);
    assert_eq!(snapshot.lock().unwrap().workers[0].2, phase);
    assert!(bridge.process_thread_removed(&t3).await);
    assert_eq!(
        snapshot.lock().unwrap().workers[0].2,
        WorkerPhase::Retired {
            thread: Some(t3),
            errored: None,
            refused: None,
        }
    );
}

#[tokio::test]
async fn stale_t3_archive_read_fault_never_retires_live_bb_worker() {
    run_stale_t3_archive_case(false, true).await;
}

#[tokio::test]
async fn stale_t3_archive_attempt_one_never_retires_requested_attempt_two() {
    run_stale_t3_archive_case(true, false).await;
}

#[tokio::test]
async fn stale_t3_archive_control_never_retires_live_bb_worker() {
    run_stale_t3_archive_case(false, false).await;
}

#[tokio::test]
async fn cross_runner_stale_t3_activity_and_archive_never_retire_live_bb_worker() {
    use rex_wave_api::wave::{AgentSpec, PermissionMode, Workspace};

    let bridge = T3Bridge::new(T3Config::explicit("ws://127.0.0.1:9/ws", "tok").unwrap());
    let wave = WaveSlug::parse("w-cross").unwrap();
    let role = RoleName::parse("worker").unwrap();
    let bb_thread = BbThreadId::parse("th_current_bb").unwrap();
    let stale_t3 = BbThreadId::parse("t3:w-cross:worker:a1").unwrap();

    bridge.observe_wave_event(
        wave.clone(),
        WaveEvent::WorkerRequested {
            role: role.clone(),
            agent: AgentSpec {
                provider: ProviderId::parse("pi").unwrap(),
                model: None,
                account: None,
                reasoning: None,
                service_tier: None,
                permission: PermissionMode::Full,
                workspace: Workspace::ProjectDefault,
            },
            brief: Body::parse("work").unwrap(),
            attempt: 1,
            output_dir: None,
            writes: Vec::new(),
            return_schema: None,
        },
    );
    bridge.observe_wave_event(
        wave.clone(),
        WaveEvent::WorkerObserved {
            role: role.clone(),
            observation: Observation::Spawned {
                attempt: 1,
                thread: bb_thread,
            },
        },
    );
    bridge.observe_wave_event(
        wave.clone(),
        WaveEvent::WorkerObserved {
            role: role.clone(),
            observation: Observation::activity_with_bounds(
                Activity::Idle,
                stale_t3.clone(),
                Some(10),
                Vec::new(),
            ),
        },
    );

    assert_eq!(
        bridge.current_shell_epoch(&wave, &role, &stale_t3).await,
        None
    );
    assert_eq!(
        bridge
            .can_archive_worker_for_thread(&wave, &role, &stale_t3, 1)
            .await,
        Some(false)
    );
    assert!(bridge.process_thread_removed(&stale_t3).await);
}

#[tokio::test]
async fn late_spawn_on_retired_t3_worker_retries_failed_observe_until_committed() {
    use rex_wave_api::wave::{
        AgentSpec, PermissionMode, WaveSnapshot, WaveSpec, WaveStatus, Workspace,
    };

    struct LateSpawnBackend {
        snap: Arc<std::sync::Mutex<WaveSnapshot>>,
        fail_observe_once: std::sync::atomic::AtomicBool,
    }

    impl ErasedBackend for LateSpawnBackend {
        fn call_as(
            &self,
            _me: Principal,
            cmd: WireCommand,
        ) -> BoxFut<'_, Result<WireReply, ApiError>> {
            Box::pin(async move {
                match cmd {
                    WireCommand::WaveView(_) => {
                        Ok(WireReply::WaveView(self.snap.lock().unwrap().clone()))
                    }
                    WireCommand::WaveObserve(c) => {
                        if self.fail_observe_once.swap(false, Ordering::SeqCst) {
                            return Err(ApiError::Internal("transient observe fault".into()));
                        }
                        let mut snap = self.snap.lock().unwrap();
                        let phase = &mut snap.workers[0].2;
                        let mut applied = false;
                        if let Ok(next) = rex_wave_waves::worker_step(phase, &c.observation)
                            && *phase != next
                        {
                            *phase = next;
                            applied = true;
                        }
                        Ok(WireReply::WaveObserve(rex_wave_api::wave::WaveObserved {
                            applied,
                            committed: applied.then_some(c.observation),
                        }))
                    }
                    _ => unreachable!(),
                }
            })
        }
    }

    let wave = WaveSlug::parse("w-late").unwrap();
    let role = RoleName::parse("worker").unwrap();
    let t3 = BbThreadId::parse("t3:w-late:worker:a1").unwrap();
    let agent = AgentSpec {
        provider: ProviderId::parse("antigravity").unwrap(),
        model: None,
        account: None,
        reasoning: None,
        service_tier: None,
        permission: PermissionMode::Full,
        workspace: Workspace::ProjectDefault,
    };
    let snap = Arc::new(std::sync::Mutex::new(WaveSnapshot {
        spec: WaveSpec {
            slug: wave.clone(),
            project: BbProjectId::parse("proj_a").unwrap(),
            goal: Body::parse("work").unwrap(),
            workers: Vec::new(),
            defaults: agent.clone(),
            output_dir: None,
        },
        status: WaveStatus::Running,
        counts: Default::default(),
        worker_meta: Default::default(),
        workers: vec![(
            role.clone(),
            agent,
            WorkerPhase::Retired {
                thread: None,
                errored: None,
                refused: None,
            },
        )],
    }));

    let mut cfg = T3Config::explicit("ws://127.0.0.1:9/ws", "tok").unwrap();
    cfg.state_dir = None;
    let bridge = T3Bridge::new(cfg);
    assert!(
        bridge
            .backend
            .set(Arc::new(LateSpawnBackend {
                snap: snap.clone(),
                fail_observe_once: true.into(),
            }))
            .is_ok()
    );

    let shell = serde_json::json!({ "status": "running" });
    let mut attempt_state = ShellActionAttemptState::default();
    assert_eq!(
        bridge
            .process_thread_shell_update(&t3, None, &shell, &mut attempt_state)
            .await,
        ShellUpdateDisposition::RetryNeeded,
        "failed WaveObserve(Spawned) on LateSpawnOnRetired must request retry"
    );
    assert_eq!(
        bridge
            .process_thread_shell_update(&t3, None, &shell, &mut attempt_state)
            .await,
        ShellUpdateDisposition::Processed
    );
    assert_eq!(
        snap.lock().unwrap().workers[0].2,
        WorkerPhase::Retiring {
            thread: t3,
            errored: None,
            refused: None,
        }
    );
}
