use super::*;

async fn run_bb_suppression_fault_matrix_case(scenario: &str) {
    let scenario_owned = scenario.to_owned();
    tokio::task::spawn_blocking(move || {
        std::thread::Builder::new()
            .name(format!("bb-fault-{scenario_owned}"))
            .stack_size(16 * 1024 * 1024)
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .thread_stack_size(16 * 1024 * 1024)
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(run_bb_suppression_fault_matrix_case_inner(&scenario_owned));
            })
            .unwrap()
            .join()
            .unwrap();
    })
    .await
    .unwrap();
}

async fn run_bb_suppression_fault_matrix_case_inner(scenario: &str) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let token = "tok_bb_faults";
    let wave = WaveSlug::parse("bb-fault-inject").unwrap();
    let proj = BbProjectId::parse("proj_bb_fault").unwrap();
    let role_live = RoleName::parse("live-retry").unwrap();
    let role_cursor = RoleName::parse("cursor-unanch").unwrap();
    let role_same_idle = RoleName::parse("same-idle").unwrap();
    let role_cold = RoleName::parse("cold-hydrate").unwrap();
    let tid_live = BbThreadId::parse("th_live_retry").unwrap();
    let tid_cursor = if scenario == "r28_r30_long_id_restart" {
        BbThreadId::parse(format!("th_{}", "x".repeat(235))).unwrap()
    } else {
        BbThreadId::parse("th_cursor_unanch").unwrap()
    };
    let tid_same_idle = BbThreadId::parse("th_same_idle").unwrap();
    let tid_cold = BbThreadId::parse("th_cold_hydrate").unwrap();

    let live_rows = vec![
        serde_json::json!({ "seq": 1u64, "createdAt": 100u64, "type": "turn/started", "data": {} }),
        serde_json::json!({
            "seq": 2u64,
            "createdAt": 101u64,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "Earlier completed reply" } }
        }),
        serde_json::json!({
            "seq": 3u64,
            "createdAt": 102u64,
            "type": "turn/completed",
            "data": { "status": "completed" }
        }),
        serde_json::json!({ "seq": 4u64, "createdAt": 110u64, "type": "turn/started", "data": {} }),
        serde_json::json!({
            "seq": 5u64,
            "createdAt": 111u64,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "failed turn partial" } }
        }),
        serde_json::json!({
            "seq": 6u64,
            "createdAt": 112u64,
            "type": "turn/completed",
            "data": { "status": "completed" }
        }),
    ];
    let cold_rows = vec![
        serde_json::json!({ "seq": 1u64, "createdAt": 200u64, "type": "turn/started", "data": {} }),
        serde_json::json!({
            "seq": 2u64,
            "createdAt": 201u64,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "Suppressed cold draft" } }
        }),
        serde_json::json!({
            "seq": 3u64,
            "createdAt": 202u64,
            "type": "turn/completed",
            "data": { "status": "completed" }
        }),
        serde_json::json!({ "seq": 4u64, "createdAt": 210u64, "type": "turn/started", "data": {} }),
        serde_json::json!({
            "seq": 5u64,
            "createdAt": 211u64,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "Clean cold reply" } }
        }),
        serde_json::json!({
            "seq": 6u64,
            "createdAt": 212u64,
            "type": "turn/completed",
            "data": { "status": "completed" }
        }),
    ];

    let server_rows: Arc<std::sync::Mutex<HashMap<String, Vec<serde_json::Value>>>> =
        Arc::new(std::sync::Mutex::new(HashMap::new()));
    let fail_events_page_once = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let fail_backscan = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let fail_backscan_srv = fail_backscan.clone();
    let first_rpc = Arc::new(tokio::sync::Notify::new());
    let server_first_rpc = first_rpc.clone();
    let server_rows_srv = server_rows.clone();
    let fail_ep_srv = fail_events_page_once.clone();
    let server_task = tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                break;
            };
            let ws = ws::WsConn::accept(tcp, token).await.unwrap();
            let (mut ws_reader, mut ws_writer) = ws.into_split();
            let hello = protocol::Up::Hello {
                plugin_version: "0.1.0".into(),
                sdk_version: "0.6.132".into(),
            };
            let _ = ws_writer
                .send_text(&serde_json::to_string(&hello).unwrap())
                .await;
            while let Ok(Some(ws::WsInbound::Text(raw))) = ws_reader.recv().await {
                let Ok(down) = serde_json::from_str::<protocol::Down>(&raw) else {
                    continue;
                };
                if let protocol::Down::EventsPage {
                    req_id,
                    thread_id,
                    after_seq,
                    before_seq,
                    limit,
                    order,
                } = down
                {
                    server_first_rpc.notify_one();
                    if fail_ep_srv.swap(false, std::sync::atomic::Ordering::SeqCst)
                        || (before_seq.is_some()
                            && fail_backscan_srv.swap(false, std::sync::atomic::Ordering::SeqCst))
                    {
                        let err_reply = protocol::Up::Result {
                            req_id,
                            ok: false,
                            value: serde_json::json!("transient RPC error"),
                        };
                        let _ = ws_writer
                            .send_text(&serde_json::to_string(&err_reply).unwrap())
                            .await;
                        continue;
                    }
                    let src = server_rows_srv
                        .lock()
                        .unwrap()
                        .get(&thread_id)
                        .cloned()
                        .unwrap_or_default();
                    let mut rows: Vec<serde_json::Value> = src
                        .into_iter()
                        .filter(|r| {
                            let s = r["seq"].as_u64().unwrap_or(0);
                            after_seq.is_none_or(|a| s > a) && before_seq.is_none_or(|b| s < b)
                        })
                        .collect();
                    if matches!(order, Some(protocol::EventsOrder::Desc)) {
                        rows.reverse();
                    }
                    rows.truncate(limit as usize);
                    let reply = protocol::Up::Result {
                        req_id,
                        ok: true,
                        value: serde_json::Value::Array(rows),
                    };
                    let _ = ws_writer
                        .send_text(&serde_json::to_string(&reply).unwrap())
                        .await;
                }
            }
        }
    });

    let bridge = BbBridge::with_data_dir(
        BridgeConfig {
            url: format!("ws://{addr}/bridge"),
            token: token.into(),
        },
        None,
    );
    let (harness, _frame_rx) = LoopbackHarness::new(bridge.clone());
    let sys = harness.client(Principal::System {
        part: SystemPart::WaveConductor,
    });
    let owner = harness.client(Principal::Operator {
        seat: SeatName::parse("owner").unwrap(),
    });

    owner
        .call(WaveStart {
            spec: WaveSpec {
                slug: wave.clone(),
                project: proj.clone(),
                goal: Body::parse("survive suppression write and hydration read failures").unwrap(),
                output_dir: None,
                defaults: AgentSpec {
                    provider: ProviderId::parse(if scenario.starts_with("r28_x_cross_stale") {
                        "antigravity"
                    } else {
                        "pi"
                    })
                    .unwrap(),
                    model: None,
                    account: None,
                    reasoning: None,
                    service_tier: None,
                    permission: PermissionMode::Full,
                    workspace: Workspace::ProjectDefault,
                },
                workers: [&role_live, &role_cursor, &role_same_idle, &role_cold]
                    .into_iter()
                    .map(|r| WorkerSpec {
                        role: r.clone(),
                        agent: None,
                        brief: Body::parse("work").unwrap(),
                        output_dir: None,
                        writes: Vec::new(),
                        return_schema: None,
                    })
                    .collect(),
            },
            idem: None,
            config_defaults: Default::default(),
        })
        .await
        .unwrap();

    let room = rex_wave_waves::wave_room(&wave, &proj);
    sys.call(RoomEnsure {
        room: RoomRef::Id { id: room.clone() },
        topic: None,
        origin: Some(RoomOrigin::Wave { wave: wave.clone() }),
    })
    .await
    .unwrap();

    if scenario == "r28_x_pre_spawn" {
        sys.call(WaveObserve {
            wave: wave.clone(),
            role: role_cursor.clone(),
            observation: Observation::turns_suppressed(
                tid_cursor.clone(),
                vec![SuppressionKey::host("s1"), SuppressionKey::host("e3")],
            ),
        })
        .await
        .unwrap();
    }
    let t3_current = BbThreadId::parse("t3:actual_current").unwrap();
    for (role, tid) in [
        (&role_live, &tid_live),
        (
            &role_cursor,
            if scenario.starts_with("r28_x_cross_stale") {
                &t3_current
            } else {
                &tid_cursor
            },
        ),
        (&role_same_idle, &tid_same_idle),
        (&role_cold, &tid_cold),
    ] {
        let spawned = Observation::Spawned {
            attempt: 1,
            thread: tid.clone(),
        };
        sys.call(WaveObserve {
            wave: wave.clone(),
            role: role.clone(),
            observation: spawned.clone(),
        })
        .await
        .unwrap();
        bridge.observe_wave_event(
            wave.clone(),
            WaveEvent::WorkerObserved {
                role: role.clone(),
                observation: spawned,
            },
        );
        sys.call(RoomJoin {
            room: RoomRef::Id { id: room.clone() },
            member: Some(Principal::Worker {
                wave: wave.clone(),
                role: role.clone(),
            }),
            handle: Handle::parse(role.as_str()).ok(),
        })
        .await
        .unwrap();
    }

    sys.call(WaveObserve {
        wave: wave.clone(),
        role: role_cold.clone(),
        observation: Observation::turns_suppressed(
            tid_cold.clone(),
            vec![SuppressionKey::host("s1"), SuppressionKey::host("e3")],
        ),
    })
    .await
    .unwrap();

    if scenario == "r28_x_pre_spawn_control" {
        sys.call(WaveObserve {
            wave: wave.clone(),
            role: role_cursor.clone(),
            observation: Observation::turns_suppressed(
                tid_cursor.clone(),
                vec![SuppressionKey::host("s1"), SuppressionKey::host("e3")],
            ),
        })
        .await
        .unwrap();
    }

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let bridge_runner = tokio::spawn({
        let bridge = bridge.clone();
        let harness = harness.clone();
        async move { bridge.run_until(harness, shutdown_rx).await }
    });
    let (wc_tx, wc_rx) = oneshot::channel();
    bridge
        .owner
        .send(OwnerMsg::WaitConnected { reply: wc_tx })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), wc_rx)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), first_rpc.notified())
        .await
        .unwrap();
    bridge.flush_signal_queue().await;

    if scenario.starts_with("r28_") {
        let t = tid_cursor.clone();
        let failed = |msg: &str| protocol::Up::Thread {
            signal: protocol::ThreadSignal::Failed,
            thread_id: t.to_string(),
            project_id: proj.to_string(),
            meta: None,
            error: Some(msg.to_owned()),
            stop_reason: None,
            model: None,
            account: None,
            sequence: None,
            turn_id: None,
            request_id: None,
            input_accepted: None,
        };
        let idle = || protocol::Up::Thread {
            signal: protocol::ThreadSignal::Idle,
            thread_id: t.to_string(),
            project_id: proj.to_string(),
            meta: None,
            error: None,
            stop_reason: None,
            model: None,
            account: None,
            sequence: None,
            turn_id: None,
            request_id: None,
            input_accepted: None,
        };
        let publish_raw = |rows: &[serde_json::Value]| {
            server_rows
                .lock()
                .unwrap()
                .insert(t.to_string(), rows.to_vec());
        };
        let mut live_rows = live_rows.clone();
        let mut prelude = Vec::new();
        if scenario == "r28_r30_legacy_double_start" {
            let mut client_start = live_rows[0].clone();
            client_start["type"] = serde_json::json!("client/turn/start");
            for row in &mut live_rows {
                row["seq"] = serde_json::json!(row["seq"].as_u64().unwrap() + 1);
            }
            live_rows.insert(0, client_start);
            let worker = harness.client(Principal::Worker {
                wave: wave.clone(),
                role: role_cursor.clone(),
            });
            worker
                .call(RoomPost {
                    room: RoomRef::Id { id: room.clone() },
                    body: Body::parse("Earlier completed reply").unwrap(),
                    re: None,
                    after: None,
                    labels: Vec::new(),
                    task: None,
                    idem: Some(
                        rex_wave_waves::mirror_idem_key(&wave, &role_cursor, &t, "s2").unwrap(),
                    ),
                    origin: rex_wave_api::room::PostOrigin::Direct,
                })
                .await
                .unwrap();
            publish_raw(&live_rows[..4]);
            bridge.reconcile_live_workers().await;
            let page = owner
                .call(Read::stream(
                    StreamId::Room { room },
                    Seq::ORIGIN,
                    Some(100),
                ))
                .await
                .unwrap();
            let bodies: Vec<_> = page
                .entries
                .iter()
                .filter_map(|e| match &e.event {
                    Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                    _ => None,
                })
                .collect();
            assert_eq!(bodies, vec!["Earlier completed reply"], "{scenario}");
            let _ = shutdown_tx.send(true);
            let _ = bridge_runner.await;
            server_task.abort();
            return;
        }
        if scenario == "r28_r30_empty_restart" {
            live_rows[1]["data"]["item"]["type"] = serde_json::json!("reasoning");
        }
        if scenario == "r28_probe_historical_restart" {
            prelude = live_rows[..3].to_vec();
            prelude[1]["data"]["item"]["text"] = serde_json::json!("older failed turn");
            publish_raw(&prelude);
            bridge.on_thread_signal(failed("older failed turn")).await;
            for row in &mut live_rows {
                row["seq"] = serde_json::json!(row["seq"].as_u64().unwrap() + 3);
                row["createdAt"] = serde_json::json!(row["createdAt"].as_u64().unwrap() + 10);
            }
        }
        let publish = |rows: &[serde_json::Value]| {
            let mut joined = prelude.clone();
            joined.extend_from_slice(rows);
            publish_raw(&joined);
        };
        let active = || {
            let mut up = idle();
            if let protocol::Up::Thread { ref mut signal, .. } = up {
                *signal = protocol::ThreadSignal::Active;
            }
            up
        };
        let mut three = live_rows.clone();
        for (i, src_row) in live_rows[..3].iter().enumerate() {
            let mut row = src_row.clone();
            row["seq"] = serde_json::json!(prelude.len() + 7 + i);
            row["createdAt"] = serde_json::json!(120 + i + if prelude.is_empty() { 0 } else { 10 });
            if i == 1 {
                row["data"]["item"]["text"] = serde_json::json!("third reply");
                row["data"]["item"]["type"] = serde_json::json!("agentMessage");
            }
            three.push(row);
        }
        if !matches!(
            scenario,
            "r28_probe_single_active" | "r28_probe_first_restart" | "r28_r30_anchor_write_restart"
        ) {
            publish(&live_rows[..3]);
            bridge.reconcile_live_workers().await;
        }
        if scenario != "r28_successful_stale_read"
            && !scenario.starts_with("r28_review_active_crash")
            && !scenario.starts_with("r28_review_open_")
        {
            publish(&live_rows);
        }
        let fail_page = || fail_events_page_once.store(true, std::sync::atomic::Ordering::SeqCst);
        if matches!(
            scenario,
            "r28_probe_single_active" | "r28_probe_first_restart"
        ) {
            for row in &mut three[3..] {
                row["seq"] = serde_json::json!(row["seq"].as_u64().unwrap() - 3);
            }
            three.drain(..3);
            publish(&[]);
        }
        match scenario {
            "r28_probe_single_active" => {
                fail_page();
                bridge.on_thread_signal(failed("first failed")).await;
                bridge.on_thread_signal(active()).await;
                publish(&three);
                bridge.on_thread_signal(idle()).await;
            }
            "r28_r30_duplicate_rpc_error" => {
                publish(&live_rows[..5]);
                bridge.on_thread_signal(failed("turn.failed")).await;
                publish(&live_rows);
                fail_page();
                bridge.on_thread_signal(failed("thread.failed")).await;
                bridge.on_thread_signal(active()).await;
                publish(&three);
                bridge.on_thread_signal(idle()).await;
            }
            "r28_r30_reconcile_between" => {
                bridge.on_thread_signal(failed("second turn failed")).await;
                bridge.on_thread_signal(active()).await;
                bridge.reconcile_live_workers().await;
                bridge.on_thread_signal(failed("third turn failed")).await;
                publish(&three);
                bridge.on_thread_signal(idle()).await;
            }
            "r28_r31_failed_resolution" | "r28_r31_failed_resolution_control" => {
                fail_page();
                bridge.on_thread_signal(failed("second turn failed")).await;
                bridge.on_thread_signal(active()).await;
                if scenario == "r28_r31_failed_resolution" {
                    harness.inner.lock().await.fail_next_turns_suppressed = 2;
                }
                bridge.on_thread_signal(failed("third turn failed")).await;
                assert_eq!(harness.inner.lock().await.fail_next_turns_suppressed, 0);
                publish(&three);
                bridge.on_thread_signal(idle()).await;
            }
            "r28_r31_extended_anchor" | "r28_r31_extended_anchor_control" => {
                let mut start = live_rows[3].clone();
                start["type"] = serde_json::json!("client/turn/start");
                let mut rows = live_rows[..3].to_vec();
                rows.push(start);
                publish(&rows);
                bridge.on_thread_signal(failed("second turn failed")).await;
                bridge.on_thread_signal(active()).await;
                for mut row in three[3..].iter().cloned() {
                    row["seq"] = serde_json::json!(row["seq"].as_u64().unwrap() + 1);
                    rows.push(row);
                }
                publish(&rows[..7]);
                if scenario == "r28_r31_extended_anchor" {
                    bridge.reconcile_live_workers().await;
                }
                fail_page();
                bridge.on_thread_signal(failed("third turn failed")).await;
                publish(&rows);
                bridge.on_thread_signal(idle()).await;
            }
            "r28_r31_idle_restart_control" => {
                bridge.on_thread_signal(failed("second turn failed")).await;
                bridge.on_thread_signal(idle()).await;
                fail_page();
                bridge.on_thread_signal(failed("third turn failed")).await;
                publish(&three);
                bridge.on_thread_signal(idle()).await;
            }
            "r28_r31_ticket_resolve_between" | "r28_r31_ticket_resolve_between_control" => {
                fail_page();
                bridge.on_thread_signal(failed("second turn failed")).await;
                bridge.on_thread_signal(active()).await;
                if scenario == "r28_r31_ticket_resolve_between" {
                    bridge.reconcile_live_workers().await;
                }
                fail_page();
                bridge.on_thread_signal(failed("third turn failed")).await;
                publish(&three);
                bridge.on_thread_signal(idle()).await;
            }
            "r28_r31_partial_backscan" | "r28_r31_partial_backscan_control" => {
                bridge.on_thread_signal(failed("second turn failed")).await;
                let mut rows = live_rows.clone();
                for seq in 7u64..=208 {
                    rows.push(serde_json::json!({
                        "seq": seq,
                        "createdAt": seq + 120,
                        "type": "thread/contextWindowUsage/updated",
                        "data": {}
                    }));
                }
                for (i, row) in three[6..].iter().enumerate() {
                    let mut row = row.clone();
                    row["seq"] = serde_json::json!(209 + i);
                    row["createdAt"] = serde_json::json!(329 + i);
                    rows.push(row);
                }
                publish(&rows);
                fail_backscan.store(
                    scenario == "r28_r31_partial_backscan",
                    std::sync::atomic::Ordering::SeqCst,
                );
                bridge.on_thread_signal(failed("third turn failed")).await;
                assert!(!fail_backscan.load(std::sync::atomic::Ordering::SeqCst));
                bridge.on_thread_signal(idle()).await;
            }
            "r28_x_meta"
            | "r28_x_meta_control"
            | "r28_x_meta_no_turn"
            | "r28_x_meta_no_turn_duplicate"
            | "r28_x_meta_no_turn_duplicate_rpc_err"
            | "r28_x_meta_no_turn_flush"
            | "r28_x_meta_no_turn_flush_restart" => {
                if scenario.contains("_flush") {
                    harness.inner.lock().await.fail_next_spawned_observe = 1;
                }
                bridge.on_thread_signal(failed("second failed")).await;
                let mut rows = if scenario.starts_with("r28_x_meta_no_turn") {
                    live_rows.clone()
                } else {
                    three.clone()
                };
                let meta_start = if scenario.starts_with("r28_x_meta_no_turn") {
                    7u64
                } else {
                    10u64
                };
                for seq in meta_start..=220 {
                    rows.push(serde_json::json!({
                        "seq": seq,
                        "createdAt": seq + 200,
                        "type": "thread/contextWindowUsage/updated",
                        "data": {}
                    }));
                }
                publish(&rows);
                fail_backscan.store(
                    !scenario.ends_with("control"),
                    std::sync::atomic::Ordering::SeqCst,
                );
                if scenario.contains("_flush") {
                    harness.inner.lock().await.fail_next_turns_suppressed = 2;
                }
                bridge.on_thread_signal(failed("third failed")).await;
                assert!(!fail_backscan.load(std::sync::atomic::Ordering::SeqCst));
                if scenario.contains("_flush") {
                    assert_eq!(harness.inner.lock().await.fail_next_turns_suppressed, 0);
                }
                if scenario == "r28_x_meta_no_turn_duplicate" {
                    fail_backscan.store(true, std::sync::atomic::Ordering::SeqCst);
                    bridge.on_thread_signal(failed("third failed")).await;
                    assert!(!fail_backscan.load(std::sync::atomic::Ordering::SeqCst));
                } else if scenario == "r28_x_meta_no_turn_duplicate_rpc_err" {
                    fail_page();
                    bridge.on_thread_signal(failed("third failed")).await;
                    assert!(!fail_events_page_once.load(std::sync::atomic::Ordering::SeqCst));
                }
                if scenario.starts_with("r28_x_meta_no_turn") {
                    for (i, row) in three[6..].iter().enumerate() {
                        let mut row = row.clone();
                        row["seq"] = serde_json::json!(221 + i);
                        row["createdAt"] = serde_json::json!(421 + i);
                        if i == 1 {
                            row["data"]["item"]["text"] = serde_json::json!("clean fourth reply");
                        }
                        rows.push(row);
                    }
                    publish(&rows);
                }
                if scenario == "r28_x_meta_no_turn_flush_restart" {
                    let _ = shutdown_tx.send(true);
                    let _ = bridge_runner.await;
                    let cold = BbBridge::with_data_dir(
                        BridgeConfig {
                            url: format!("ws://{addr}/bridge"),
                            token: token.into(),
                        },
                        None,
                    );
                    let fresh = LoopbackHarness {
                        bridge: cold.clone(),
                        ..harness.clone()
                    };
                    let history = harness.inner.lock().await.entries
                        [&StreamId::Wave { wave: wave.clone() }]
                        .clone();
                    for env in history {
                        if let Event::Wave(ev) = env.event {
                            cold.observe_wave_event(wave.clone(), ev);
                        }
                    }
                    let (stop, go) = watch::channel(false);
                    let (tx, rx) = oneshot::channel();
                    cold.owner
                        .send(OwnerMsg::WaitConnected { reply: tx })
                        .unwrap();
                    let running = tokio::spawn(cold.clone().run_until(fresh, go));
                    tokio::time::timeout(Duration::from_secs(5), rx)
                        .await
                        .unwrap()
                        .unwrap();
                    cold.on_thread_signal(idle()).await;
                    let _ = stop.send(true);
                    let _ = running.await;
                    server_task.abort();
                    let page = owner
                        .call(Read::stream(
                            StreamId::Room { room },
                            Seq::ORIGIN,
                            Some(100),
                        ))
                        .await
                        .unwrap();
                    let bodies = page
                        .entries
                        .iter()
                        .filter_map(|e| match &e.event {
                            Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                            _ => None,
                        })
                        .collect::<Vec<_>>();
                    assert_eq!(
                        bodies,
                        vec!["Earlier completed reply", "clean fourth reply"],
                        "{scenario}"
                    );
                    return;
                }
                bridge.on_thread_signal(idle()).await;
            }
            "r28_x_prev"
            | "r28_x_prev_control"
            | "r28_x_prev_flush"
            | "r28_x_prev_flush_restart" => {
                if scenario.contains("_flush") {
                    harness.inner.lock().await.fail_next_spawned_observe = 1;
                }
                publish(&live_rows[..3]);
                fail_page();
                bridge.on_thread_signal(failed("second failed")).await;
                bridge.on_thread_signal(active()).await;
                let mut rows = three.clone();
                for seq in 10..=222 {
                    rows.push(serde_json::json!({
                        "seq": seq,
                        "createdAt": seq + 200,
                        "type": if seq == 10 { "turn/started" } else { "item/started" },
                        "data": {}
                    }));
                }
                let mut text = three[7].clone();
                text["seq"] = serde_json::json!(223);
                text["createdAt"] = serde_json::json!(423);
                text["data"]["item"]["text"] = serde_json::json!("fourth partial");
                rows.push(text);
                publish(&rows);
                fail_backscan.store(true, std::sync::atomic::Ordering::SeqCst);
                if scenario.contains("_flush") {
                    harness.inner.lock().await.fail_next_turns_suppressed = 2;
                } else if !scenario.ends_with("control") {
                    harness.inner.lock().await.fail_next_spawned_observe = 1;
                }
                bridge.on_thread_signal(failed("fourth failed")).await;
                assert_eq!(harness.inner.lock().await.fail_next_turns_suppressed, 0);
                assert!(!fail_backscan.load(std::sync::atomic::Ordering::SeqCst));
                assert_eq!(harness.inner.lock().await.fail_next_spawned_observe, 0);
                let mut end = three[8].clone();
                end["seq"] = serde_json::json!(224);
                end["createdAt"] = serde_json::json!(424);
                rows.push(end);
                publish(&rows);
                if scenario == "r28_x_prev_flush_restart" {
                    let _ = shutdown_tx.send(true);
                    let _ = bridge_runner.await;
                    let cold = BbBridge::with_data_dir(
                        BridgeConfig {
                            url: format!("ws://{addr}/bridge"),
                            token: token.into(),
                        },
                        None,
                    );
                    let fresh = LoopbackHarness {
                        bridge: cold.clone(),
                        ..harness.clone()
                    };
                    let history = harness.inner.lock().await.entries
                        [&StreamId::Wave { wave: wave.clone() }]
                        .clone();
                    for env in history {
                        if let Event::Wave(ev) = env.event {
                            cold.observe_wave_event(wave.clone(), ev);
                        }
                    }
                    let (stop, go) = watch::channel(false);
                    let (tx, rx) = oneshot::channel();
                    cold.owner
                        .send(OwnerMsg::WaitConnected { reply: tx })
                        .unwrap();
                    let running = tokio::spawn(cold.clone().run_until(fresh, go));
                    tokio::time::timeout(Duration::from_secs(5), rx)
                        .await
                        .unwrap()
                        .unwrap();
                    cold.on_thread_signal(idle()).await;
                    let _ = stop.send(true);
                    let _ = running.await;
                    server_task.abort();
                    let page = owner
                        .call(Read::stream(
                            StreamId::Room { room },
                            Seq::ORIGIN,
                            Some(100),
                        ))
                        .await
                        .unwrap();
                    let bodies = page
                        .entries
                        .iter()
                        .filter_map(|e| match &e.event {
                            Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                            _ => None,
                        })
                        .collect::<Vec<_>>();
                    assert_eq!(
                        bodies,
                        vec!["Earlier completed reply", "third reply"],
                        "{scenario}"
                    );
                    return;
                }
                bridge.on_thread_signal(idle()).await;
            }
            "r28_x_dirty_hydration" | "r28_x_dirty_hydration_control" => {
                let error = Activity::Errored {
                    error: "duplicate failure".into(),
                };
                let old_key = if scenario.ends_with("control") {
                    "ft:1:3:0:220"
                } else {
                    "ft:1:3"
                };
                let old_ticket = vec![
                    SuppressionKey::failure_ticket(old_key),
                    format_bb_failure_outcome_key("t1", &error).unwrap(),
                ];
                sys.call(WaveObserve {
                    wave: wave.clone(),
                    role: role_cursor.clone(),
                    observation: Observation::activity_with_bounds(
                        error.clone(),
                        t.clone(),
                        Some(3),
                        old_ticket,
                    ),
                })
                .await
                .unwrap();
                let make_cold = || async {
                    let cold = BbBridge::with_data_dir(
                        BridgeConfig {
                            url: format!("ws://{addr}/bridge"),
                            token: token.into(),
                        },
                        None,
                    );
                    let fresh = LoopbackHarness {
                        bridge: cold.clone(),
                        ..harness.clone()
                    };
                    assert!(cold.backend.set(Arc::new(fresh)).is_ok());
                    for env in harness.inner.lock().await.entries
                        [&StreamId::Wave { wave: wave.clone() }]
                        .clone()
                    {
                        if let Event::Wave(ev) = env.event {
                            cold.observe_wave_event(wave.clone(), ev);
                        }
                    }
                    cold
                };
                let cold = make_cold().await;
                let metadata = (4u64..=220)
                    .map(|i| {
                        serde_json::json!({
                            "seq": i,
                            "createdAt": 200 + i,
                            "type": "thread/contextWindowUsage/updated",
                            "data": {}
                        })
                    })
                    .collect::<Vec<_>>();
                harness.inner.lock().await.fail_next_spawned_observe = 1;
                cold.handle_terminal_failure_signal(
                    (wave.clone(), role_cursor.clone(), 1, t.clone()),
                    error,
                    None,
                    Ok((metadata[17..].to_vec(), true)),
                    (None, None),
                    false,
                )
                .await;
                let get = |b: Arc<BbBridge>| {
                    let (tx, rx) = oneshot::channel();
                    b.owner
                        .send(OwnerMsg::PendingUnsavedSuppressions {
                            wave: wave.clone(),
                            role: role_cursor.clone(),
                            thread: t.clone(),
                            reply: tx,
                        })
                        .unwrap();
                    rx
                };
                let dirty = get(cold.clone()).await.unwrap();
                assert!(!dirty.hydrated);
                assert_eq!(dirty.open_tickets[0].max_first_seq, Some(220));
                assert_eq!(
                    dirty.open_tickets[0].saved_in_journal,
                    scenario.ends_with("control")
                );
                let flushed = cold
                    .flush_and_hydrate_bb_suppressions(&wave, &role_cursor, &t)
                    .await
                    .unwrap();
                assert_eq!(flushed.open_tickets[0].max_first_seq, Some(220));
                let restarted = make_cold().await;
                let mut durable = restarted
                    .flush_and_hydrate_bb_suppressions(&wave, &role_cursor, &t)
                    .await
                    .unwrap();
                let mut rows = live_rows[..3].to_vec();
                rows.extend(metadata);
                for (i, src) in live_rows[..3].iter().enumerate() {
                    let mut row = src.clone();
                    row["seq"] = serde_json::json!(221 + i);
                    row["createdAt"] = serde_json::json!(421 + i);
                    if i == 1 {
                        row["data"]["item"]["text"] =
                            serde_json::json!("clean reply after metadata");
                    }
                    rows.push(row);
                }
                let replayed_bound = durable.open_tickets[0].max_first_seq;
                assert!(
                    restarted
                        .resolve_unanchored_failures_in_rows(
                            &wave,
                            &role_cursor,
                            &t,
                            &rows,
                            &mut durable
                        )
                        .await
                        .is_some()
                );
                assert!(
                    restarted
                        .mirror_outstanding_turns_from_tail(&wave, &role_cursor, &t, &rows)
                        .await
                );
                let _ = shutdown_tx.send(true);
                let _ = bridge_runner.await;
                server_task.abort();
                let page = owner
                    .call(Read::stream(
                        StreamId::Room { room },
                        Seq::ORIGIN,
                        Some(100),
                    ))
                    .await
                    .unwrap();
                let posts = page
                    .entries
                    .iter()
                    .filter_map(|e| match &e.event {
                        Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                        _ => None,
                    })
                    .collect::<Vec<_>>();
                assert!(
                    posts.contains(&"clean reply after metadata"),
                    "before flush {:?}, after restart {:?}, posts {posts:?}",
                    dirty.open_tickets[0].max_first_seq,
                    replayed_bound
                );
                return;
            }
            "r28_x_pre_spawn" | "r28_x_pre_spawn_control" => {
                let log = harness.inner.lock().await.entries
                    [&StreamId::Wave { wave: wave.clone() }]
                    .clone();
                let suppressed = log
                    .iter()
                    .position(|e| {
                        matches!(
                            &e.event,
                            Event::Wave(WaveEvent::WorkerObserved {
                                role,
                                observation: Observation::TurnsSuppressed {
                                    thread,
                                    keys,
                                    ..
                                }
                            }) if role == &role_cursor
                                && thread == &tid_cursor
                                && keys
                                    == &vec![
                                        SuppressionKey::host("s1"),
                                        SuppressionKey::host("e3"),
                                    ]
                        )
                    })
                    .unwrap();
                let spawned = log
                    .iter()
                    .position(|e| {
                        matches!(
                            &e.event,
                            Event::Wave(WaveEvent::WorkerObserved {
                                role,
                                observation: Observation::Spawned { thread, .. }
                            }) if role == &role_cursor && thread == &tid_cursor
                        )
                    })
                    .unwrap();
                assert_eq!(suppressed < spawned, !scenario.ends_with("control"));
                let _ = shutdown_tx.send(true);
                let _ = bridge_runner.await;
                server_task.abort();
                let page = owner
                    .call(Read::stream(
                        StreamId::Room { room },
                        Seq::ORIGIN,
                        Some(100),
                    ))
                    .await
                    .unwrap();
                let posts = page
                    .entries
                    .iter()
                    .filter_map(|e| match &e.event {
                        Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                        _ => None,
                    })
                    .collect::<Vec<_>>();
                assert!(
                    posts.is_empty(),
                    "pre-Spawned suppression keys are durable but BB mirrored {posts:?}"
                );
                return;
            }
            "r28_x_cross_stale_active"
            | "r28_x_cross_stale_active_control"
            | "r28_x_cross_stale_archive_fault"
            | "r28_x_cross_stale_archive_control" => {
                sys.call(WaveObserve {
                    wave: wave.clone(),
                    role: role_cursor.clone(),
                    observation: Observation::activity_with_bounds(
                        Activity::Idle,
                        t3_current.clone(),
                        None,
                        vec![],
                    ),
                })
                .await
                .unwrap();
                if scenario != "r28_x_cross_stale_active_control" {
                    assert!(
                        bridge
                            .try_wave_observe(
                                wave.clone(),
                                role_cursor.clone(),
                                Observation::Spawned {
                                    attempt: 1,
                                    thread: tid_cursor.clone(),
                                },
                            )
                            .await
                    );
                }
                let before = owner.call(WaveView { wave: wave.clone() }).await.unwrap();
                assert!(before.workers.iter().any(|(r, _, ph)| {
                    r == &role_cursor
                        && matches!(
                            ph,
                            WorkerPhase::Live {
                                thread,
                                activity: Activity::Idle
                            } if thread == &t3_current
                        )
                }));
                if scenario.starts_with("r28_x_cross_stale_active") {
                    let mut stale_active = active();
                    if let protocol::Up::Thread { ref mut meta, .. } = stale_active {
                        *meta = Some(protocol::WaveMeta {
                            wave_id: wave.to_string(),
                            role: role_cursor.to_string(),
                            attempt: 1,
                            room_id: String::new(),
                            run_stamp: None,
                            output_dir: None,
                            writes: Vec::new(),
                            account: None,
                        });
                    }
                    bridge.on_thread_signal(stale_active).await;
                } else {
                    if scenario.ends_with("fault") {
                        harness.inner.lock().await.fail_next_wave_views = 1;
                    }
                    let mut archived = idle();
                    if let protocol::Up::Thread {
                        ref mut signal,
                        ref mut meta,
                        ..
                    } = archived
                    {
                        *signal = protocol::ThreadSignal::Archived;
                        *meta = Some(protocol::WaveMeta {
                            wave_id: wave.to_string(),
                            role: role_cursor.to_string(),
                            attempt: 1,
                            room_id: String::new(),
                            run_stamp: None,
                            output_dir: None,
                            writes: Vec::new(),
                            account: None,
                        });
                    }
                    bridge.on_thread_signal(archived).await;
                    bridge.reconcile_live_workers().await;
                    assert_eq!(harness.inner.lock().await.fail_next_wave_views, 0);
                }
                let after = owner.call(WaveView { wave: wave.clone() }).await.unwrap();
                let phase = &after
                    .workers
                    .iter()
                    .find(|(r, _, _)| r == &role_cursor)
                    .unwrap()
                    .2;
                assert!(
                    matches!(
                        phase,
                        WorkerPhase::Live {
                            thread,
                            activity: Activity::Idle
                        } if thread == &t3_current
                    ),
                    "{scenario} expected Live T3 Idle, got {phase:?}"
                );
                let _ = shutdown_tx.send(true);
                let _ = bridge_runner.await;
                server_task.abort();
                return;
            }
            "r28_x_live_archive_fault" => {
                harness.inner.lock().await.fail_next_wave_views = 1;
                let mut archived = idle();
                if let protocol::Up::Thread { ref mut signal, .. } = archived {
                    *signal = protocol::ThreadSignal::Archived;
                }
                bridge.on_thread_signal(archived).await;
                assert_eq!(harness.inner.lock().await.fail_next_wave_views, 0);
                let mid = owner.call(WaveView { wave: wave.clone() }).await.unwrap();
                assert!(mid.workers.iter().any(|(r, _, ph)| {
                    r == &role_cursor
                        && matches!(ph, WorkerPhase::Live { thread, .. } if thread == &tid_cursor)
                }));
                bridge.reconcile_live_workers().await;
                let after = owner.call(WaveView { wave: wave.clone() }).await.unwrap();
                assert!(after.workers.iter().any(|(r, _, ph)| {
                    r == &role_cursor
                        && matches!(
                            ph,
                            WorkerPhase::Retired {
                                thread: Some(thread),
                                ..
                            } if thread == &tid_cursor
                        )
                }));
                let _ = shutdown_tx.send(true);
                let _ = bridge_runner.await;
                server_task.abort();
                return;
            }
            "r28_x_cross_stale" => {
                assert!(
                    !bridge
                        .is_current_live_thread(&wave, &role_cursor, &tid_cursor)
                        .await
                );
                let view = owner.call(WaveView { wave: wave.clone() }).await.unwrap();
                assert!(view.workers.iter().any(|(r, _, ph)| {
                    r == &role_cursor
                        && matches!(ph, WorkerPhase::Live { thread, .. } if thread == &t3_current)
                }));
                assert!(
                    bridge
                        .try_wave_observe(
                            wave.clone(),
                            role_cursor.clone(),
                            Observation::activity_with_bounds(
                                Activity::Idle,
                                tid_cursor.clone(),
                                Some(42),
                                vec![],
                            ),
                        )
                        .await
                );
                let erroneously_live = bridge
                    .is_current_live_thread(&wave, &role_cursor, &tid_cursor)
                    .await;
                let mut archived = idle();
                if let protocol::Up::Thread { ref mut signal, .. } = archived {
                    *signal = protocol::ThreadSignal::Archived;
                }
                bridge.on_thread_signal(archived).await;
                let view = owner.call(WaveView { wave: wave.clone() }).await.unwrap();
                let phase = &view
                    .workers
                    .iter()
                    .find(|(r, _, _)| r == &role_cursor)
                    .unwrap()
                    .2;
                assert!(
                    matches!(phase, WorkerPhase::Live { thread, .. } if thread == &t3_current),
                    "{phase:?}"
                );
                assert!(!erroneously_live);
                let _ = shutdown_tx.send(true);
                let _ = bridge_runner.await;
                server_task.abort();
                return;
            }
            "r28_x_stale" | "r28_x_stale_control" => {
                if !scenario.ends_with("control") {
                    assert!(
                        bridge
                            .try_wave_observe(
                                wave.clone(),
                                role_cursor.clone(),
                                Observation::activity_with_bounds(
                                    Activity::Idle,
                                    BbThreadId::parse("th_stale_old").unwrap(),
                                    Some(42),
                                    vec![]
                                )
                            )
                            .await
                    );
                }
                bridge.on_thread_signal(failed("second failed")).await;
                bridge.on_thread_signal(idle()).await;
            }
            "r28_x_repeat"
            | "r28_x_repeat_control"
            | "r28_ind_open"
            | "r28_ind_open_control"
            | "r28_ind_dup"
            | "r28_ind_dup_control" => {
                let mut rows = three[..7].to_vec();
                rows[4]["data"]["item"]["text"] = serde_json::json!("clean second reply");
                for seq in 8..=218 {
                    rows.push(serde_json::json!({
                        "seq": seq,
                        "createdAt": seq + 120,
                        "type": "item/started",
                        "data": {}
                    }));
                }
                let mut tail = three[7..].to_vec();
                for (i, row) in tail.iter_mut().enumerate() {
                    row["seq"] = serde_json::json!(219 + i);
                    row["createdAt"] = serde_json::json!(339 + i);
                }
                if scenario.contains("_dup") {
                    rows.extend_from_slice(&tail);
                    publish(&rows);
                    bridge.on_thread_signal(failed("third turn failed")).await;
                    rows.push(serde_json::json!({
                        "seq": 221,
                        "createdAt": 341,
                        "type": "thread/contextWindowUsage/updated",
                        "data": {}
                    }));
                } else {
                    rows.push(tail[0].clone());
                }
                publish(&rows);
                if scenario == "r28_x_repeat" {
                    fail_page();
                    bridge.on_thread_signal(failed("third turn failed")).await;
                }
                fail_backscan.store(
                    scenario.starts_with("r28_x_repeat") || !scenario.ends_with("control"),
                    std::sync::atomic::Ordering::SeqCst,
                );
                bridge.on_thread_signal(failed("third turn failed")).await;
                assert!(!fail_backscan.load(std::sync::atomic::Ordering::SeqCst));
                if scenario.contains("_dup") {
                    for (i, row) in three[6..].iter().enumerate() {
                        let mut row = row.clone();
                        row["seq"] = serde_json::json!(222 + i);
                        row["createdAt"] = serde_json::json!(342 + i);
                        if i == 1 {
                            row["data"]["item"]["text"] = serde_json::json!("clean fourth reply");
                        }
                        rows.push(row);
                    }
                } else {
                    rows.push(tail[1].clone());
                }
                publish(&rows);
                bridge.on_thread_signal(idle()).await;
            }
            "r28_x_cold" | "r28_x_cold_control" | "r28_x_cold_four" => {
                harness.inner.lock().await.fail_next_spawned_observe = 1;
                bridge.on_thread_signal(failed("second failed")).await;
                assert_eq!(harness.inner.lock().await.fail_next_spawned_observe, 0);
                fail_page();
                if !scenario.ends_with("control") {
                    harness.inner.lock().await.fail_next_turns_suppressed =
                        if scenario.ends_with("four") { 4 } else { 2 };
                }
                bridge.on_thread_signal(idle()).await;
                assert_eq!(harness.inner.lock().await.fail_next_turns_suppressed, 0);
                let _ = shutdown_tx.send(true);
                let _ = bridge_runner.await;
                let cold = BbBridge::with_data_dir(
                    BridgeConfig {
                        url: format!("ws://{addr}/bridge"),
                        token: token.into(),
                    },
                    None,
                );
                let fresh = LoopbackHarness {
                    bridge: cold.clone(),
                    ..harness.clone()
                };
                let history = harness.inner.lock().await.entries
                    [&StreamId::Wave { wave: wave.clone() }]
                    .clone();
                for env in history {
                    if let Event::Wave(ev) = env.event {
                        cold.observe_wave_event(wave.clone(), ev);
                    }
                }
                let (stop, go) = watch::channel(false);
                let (tx, rx) = oneshot::channel();
                cold.owner
                    .send(OwnerMsg::WaitConnected { reply: tx })
                    .unwrap();
                let running = tokio::spawn(cold.clone().run_until(fresh, go));
                tokio::time::timeout(Duration::from_secs(5), rx)
                    .await
                    .unwrap()
                    .unwrap();
                cold.reconcile_live_workers().await;
                cold.flush_signal_queue().await;
                cold.on_thread_signal(idle()).await;
                let _ = stop.send(true);
                let _ = running.await;
                server_task.abort();
                let page = owner
                    .call(Read::stream(
                        StreamId::Room { room },
                        Seq::ORIGIN,
                        Some(100),
                    ))
                    .await
                    .unwrap();
                let bodies = page
                    .entries
                    .iter()
                    .filter_map(|e| match &e.event {
                        Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                        _ => None,
                    })
                    .collect::<Vec<_>>();
                assert_eq!(bodies, vec!["Earlier completed reply"], "{scenario}");
                return;
            }
            "r28_ind_idle_order" | "r28_ind_idle_order_control" => {
                publish(&live_rows[..3]);
                if !scenario.ends_with("control") {
                    harness.inner.lock().await.fail_next_spawned_observe = 1;
                }
                fail_page();
                bridge.on_thread_signal(failed("second failed")).await;
                fail_page();
                bridge.on_thread_signal(idle()).await;
                bridge.reconcile_live_workers().await;
                let _ = shutdown_tx.send(true);
                let _ = bridge_runner.await;
                let cold = BbBridge::with_data_dir(
                    BridgeConfig {
                        url: format!("ws://{addr}/bridge"),
                        token: token.into(),
                    },
                    None,
                );
                let fresh = LoopbackHarness {
                    bridge: cold.clone(),
                    ..harness.clone()
                };
                let history = harness.inner.lock().await.entries
                    [&StreamId::Wave { wave: wave.clone() }]
                    .clone();
                for env in history {
                    if let Event::Wave(ev) = env.event {
                        cold.observe_wave_event(wave.clone(), ev);
                    }
                }
                let (stop, go) = watch::channel(false);
                let (tx, rx) = oneshot::channel();
                cold.owner
                    .send(OwnerMsg::WaitConnected { reply: tx })
                    .unwrap();
                let running = tokio::spawn(cold.clone().run_until(fresh, go));
                tokio::time::timeout(Duration::from_secs(5), rx)
                    .await
                    .unwrap()
                    .unwrap();
                cold.reconcile_live_workers().await;
                cold.flush_signal_queue().await;
                fail_page();
                cold.on_thread_signal(failed("third failed")).await;
                publish(&three);
                cold.on_thread_signal(idle()).await;
                let _ = stop.send(true);
                let _ = running.await;
                server_task.abort();
                let page = owner
                    .call(Read::stream(
                        StreamId::Room { room },
                        Seq::ORIGIN,
                        Some(100),
                    ))
                    .await
                    .unwrap();
                let bodies = page
                    .entries
                    .iter()
                    .filter_map(|e| match &e.event {
                        Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                        _ => None,
                    })
                    .collect::<Vec<_>>();
                assert_eq!(bodies, vec!["Earlier completed reply"], "{scenario}");
                return;
            }
            "r28_ind_stale" => {
                bridge
                    .on_thread_signal(failed("real current failure"))
                    .await;
                let finish_cmd = || rex_wave_api::wave::WaveFinish {
                    wave: wave.clone(),
                    outcome: rex_wave_api::wave::WaveOutcome::Completed {
                        summary: Body::parse("done").unwrap(),
                    },
                    allow_incomplete: false,
                };
                assert!(
                    owner.call(finish_cmd()).await.is_err(),
                    "precondition: current failure blocks completion"
                );
                sys.call(WaveObserve {
                    wave: wave.clone(),
                    role: role_cursor.clone(),
                    observation: Observation::activity_with_bounds(
                        Activity::Idle,
                        BbThreadId::parse("th_old").unwrap(),
                        Some(42),
                        vec![],
                    ),
                })
                .await
                .unwrap();
                let finish = owner.call(finish_cmd()).await;
                assert!(finish.is_err(), "stale Idle allowed completion: {finish:?}");
                let _ = shutdown_tx.send(true);
                let _ = bridge_runner.await;
                server_task.abort();
                return;
            }
            "r28_ind_sidebar" | "r28_x_retiring" => {
                bridge
                    .on_thread_signal(failed("real current failure"))
                    .await;
                bridge.on_thread_signal(active()).await;
                if scenario == "r28_x_retiring" {
                    owner
                        .call(rex_wave_api::wave::WaveRetireWorker {
                            wave: wave.clone(),
                            role: role_cursor.clone(),
                            reason: None,
                        })
                        .await
                        .unwrap();
                } else {
                    sys.call(WaveObserve {
                        wave: wave.clone(),
                        role: role_cursor.clone(),
                        observation: Observation::archived(),
                    })
                    .await
                    .unwrap();
                }
                let snap = owner.call(WaveView { wave: wave.clone() }).await.unwrap();
                let canonical = &snap
                    .workers
                    .iter()
                    .find(|(r, _, _)| r == &role_cursor)
                    .unwrap()
                    .2;
                if scenario == "r28_x_retiring" {
                    assert!(matches!(canonical, WorkerPhase::Retiring { .. }));
                }
                assert_eq!(canonical.error(), Some("real current failure"));
                let history = harness.inner.lock().await.entries
                    [&StreamId::Wave { wave: wave.clone() }]
                    .clone();
                let journal = rex_wave_store::Journal::in_memory().unwrap();
                let mut writer = journal
                    .claim(StreamId::Wave { wave: wave.clone() })
                    .unwrap();
                for env in history {
                    writer
                        .append(&env.by, env.at, None, vec![env.event])
                        .unwrap();
                }
                let sidebar = rex_wave_runtime::SidebarProjection::spawn(
                    journal,
                    rex_wave_runtime::Hub::new(32),
                );
                let tree = sidebar.snapshot(&Principal::Operator {
                    seat: SeatName::parse("owner").unwrap(),
                });
                let phase = &tree
                    .projects
                    .iter()
                    .flat_map(|p| &p.waves)
                    .find(|w| w.wave == wave)
                    .unwrap()
                    .workers
                    .iter()
                    .find(|w| w.role == role_cursor)
                    .unwrap()
                    .phase;
                assert_eq!(phase, canonical, "SidebarProjection vs WaveView");
                let _ = shutdown_tx.send(true);
                let _ = bridge_runner.await;
                server_task.abort();
                return;
            }
            "r28_review_idle_fault" | "r28_review_idle_control" => {
                bridge.on_thread_signal(failed("second turn failed")).await;
                if scenario == "r28_review_idle_fault" {
                    fail_page();
                }
                bridge.on_thread_signal(idle()).await;
                assert!(!fail_events_page_once.load(std::sync::atomic::Ordering::SeqCst));
                fail_page();
                bridge.on_thread_signal(failed("third turn failed")).await;
                publish(&three);
                bridge.on_thread_signal(idle()).await;
            }
            "r28_review_open_idle" | "r28_review_open_active" => {
                publish(&live_rows[..3]);
                fail_page();
                bridge.on_thread_signal(failed("second turn failed")).await;
                if scenario == "r28_review_open_active" {
                    bridge.on_thread_signal(active()).await;
                } else {
                    bridge.on_thread_signal(idle()).await;
                }
                fail_page();
                bridge.on_thread_signal(failed("third turn failed")).await;
                publish(&three);
                bridge.on_thread_signal(idle()).await;
            }
            "r28_review_long_fault" | "r28_review_long_control" => {
                let mut rows = three[..7].to_vec();
                rows[4]["data"]["item"]["text"] = serde_json::json!("clean second reply");
                for seq in 8..=218 {
                    rows.push(serde_json::json!({
                        "seq": seq,
                        "createdAt": seq + 120,
                        "type": "item/started",
                        "data": {}
                    }));
                }
                for (n, r) in three[7..].iter().enumerate() {
                    let mut r = r.clone();
                    r["seq"] = serde_json::json!(219 + n);
                    r["createdAt"] = serde_json::json!(339 + n);
                    rows.push(r);
                }
                publish(&rows);
                fail_backscan.store(
                    scenario == "r28_review_long_fault",
                    std::sync::atomic::Ordering::SeqCst,
                );
                bridge.on_thread_signal(failed("third turn failed")).await;
                assert!(!fail_backscan.load(std::sync::atomic::Ordering::SeqCst));
                bridge.on_thread_signal(idle()).await;
            }
            "r28_review_archived" | "r28_review_archived_control" => {
                fail_page();
                harness.inner.lock().await.fail_next_error_activity =
                    scenario == "r28_review_archived";
                bridge.on_thread_signal(failed("second turn failed")).await;
                assert!(!harness.inner.lock().await.fail_next_error_activity);
                let finish = || rex_wave_api::wave::WaveFinish {
                    wave: wave.clone(),
                    outcome: rex_wave_api::wave::WaveOutcome::Completed {
                        summary: Body::parse("done").unwrap(),
                    },
                    allow_incomplete: false,
                };
                assert!(
                    owner.call(finish()).await.is_err(),
                    "gate must already reject"
                );
                sys.call(WaveObserve {
                    wave: wave.clone(),
                    role: role_cursor.clone(),
                    observation: Observation::archived(),
                })
                .await
                .unwrap();
                let finished = owner.call(finish()).await;
                assert!(finished.is_err(), "after archive: {finished:?}");
                let _ = shutdown_tx.send(true);
                let _ = bridge_runner.await;
                server_task.abort();
                return;
            }
            "r28_review_flush_restart"
            | "r28_review_flush_restart_control"
            | "r28_review_resolve_crash"
            | "r28_review_resolve_crash_control"
            | "r28_review_refusal_upgrade"
            | "r28_review_refusal_upgrade_control"
            | "r28_review_active_crash"
            | "r28_review_active_crash_control" => {
                let resolved = scenario.contains("resolve_crash");
                let refusal = scenario.contains("refusal_upgrade");
                let active_crash = scenario.contains("active_crash");
                if refusal {
                    fail_page();
                    bridge.on_thread_signal(failed("turn failed")).await;
                    let mut up = failed("request declined");
                    if let protocol::Up::Thread {
                        ref mut stop_reason,
                        ..
                    } = up
                    {
                        *stop_reason = Some("refusal".to_owned());
                    }
                    harness.inner.lock().await.fail_next_error_activity =
                        !scenario.ends_with("_control");
                    fail_page();
                    bridge.on_thread_signal(up).await;
                    assert!(!harness.inner.lock().await.fail_next_error_activity);
                } else if active_crash {
                    publish(&live_rows[..3]);
                    bridge.on_thread_signal(active()).await;
                    fail_page();
                    harness.inner.lock().await.fail_next_error_activity =
                        !scenario.ends_with("_control");
                    bridge.on_thread_signal(failed("second turn failed")).await;
                    assert!(!harness.inner.lock().await.fail_next_error_activity);
                    bridge.on_thread_signal(active()).await;
                } else if resolved {
                    fail_page();
                    harness.inner.lock().await.fail_next_error_activity = true;
                    bridge.on_thread_signal(failed("second turn failed")).await;
                    assert!(!harness.inner.lock().await.fail_next_error_activity);
                    harness.inner.lock().await.fail_next_error_activity =
                        !scenario.ends_with("_control");
                    bridge.reconcile_live_workers().await;
                    assert!(!harness.inner.lock().await.fail_next_error_activity);
                } else {
                    bridge.on_thread_signal(failed("second turn failed")).await;
                    bridge.on_thread_signal(active()).await;
                    publish(&three);
                    harness.inner.lock().await.fail_next_spawned_observe =
                        u32::from(!scenario.ends_with("_control")) as _;
                    bridge.on_thread_signal(failed("third turn failed")).await;
                    assert_eq!(harness.inner.lock().await.fail_next_spawned_observe, 0);
                    bridge.reconcile_live_workers().await;
                }
                let _ = shutdown_tx.send(true);
                let _ = bridge_runner.await;
                if !resolved && !refusal && !active_crash {
                    let mut four = three.clone();
                    for (i, src) in three[6..].iter().enumerate() {
                        let mut r = src.clone();
                        r["seq"] = serde_json::json!(10 + i);
                        r["createdAt"] = serde_json::json!(130 + i);
                        if i == 1 {
                            r["data"]["item"]["text"] = serde_json::json!("fourth clean");
                        }
                        four.push(r);
                    }
                    publish(&four);
                }
                let cold = BbBridge::with_data_dir(
                    BridgeConfig {
                        url: format!("ws://{addr}/bridge"),
                        token: token.into(),
                    },
                    None,
                );
                let fresh = LoopbackHarness {
                    bridge: cold.clone(),
                    ..harness.clone()
                };
                let history = harness.inner.lock().await.entries
                    [&StreamId::Wave { wave: wave.clone() }]
                    .clone();
                for env in history {
                    if let Event::Wave(ev) = env.event {
                        cold.observe_wave_event(wave.clone(), ev);
                    }
                }
                let (stop, go) = watch::channel(false);
                let (tx, rx) = oneshot::channel();
                cold.owner
                    .send(OwnerMsg::WaitConnected { reply: tx })
                    .unwrap();
                let running = tokio::spawn(cold.clone().run_until(fresh, go));
                tokio::time::timeout(Duration::from_secs(5), rx)
                    .await
                    .unwrap()
                    .unwrap();
                cold.reconcile_live_workers().await;
                cold.flush_signal_queue().await;
                if active_crash {
                    fail_page();
                    cold.on_thread_signal(failed("third turn failed")).await;
                    publish(&three);
                    cold.on_thread_signal(idle()).await;
                }
                let _ = stop.send(true);
                let _ = running.await;
                server_task.abort();
                let page = owner
                    .call(Read::stream(
                        StreamId::Room { room },
                        Seq::ORIGIN,
                        Some(100),
                    ))
                    .await
                    .unwrap();
                let bodies = page
                    .entries
                    .iter()
                    .filter_map(|e| match &e.event {
                        Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                        _ => None,
                    })
                    .collect::<Vec<_>>();
                let snap = owner.call(WaveView { wave: wave.clone() }).await.unwrap();
                let phase = &snap
                    .workers
                    .iter()
                    .find(|(r, _, _)| r == &role_cursor)
                    .unwrap()
                    .2;
                if active_crash {
                    assert_eq!(bodies, vec!["Earlier completed reply"], "{scenario}");
                } else if refusal {
                    assert!(
                        phase.refusal().is_some(),
                        "{scenario} cold phase: {phase:?}"
                    );
                } else if resolved {
                    let gate = owner
                        .call(rex_wave_api::wave::WaveFinish {
                            wave: wave.clone(),
                            outcome: rex_wave_api::wave::WaveOutcome::Completed {
                                summary: Body::parse("done").unwrap(),
                            },
                            allow_incomplete: false,
                        })
                        .await;
                    assert!(gate.is_err(), "{scenario} finish gate: {gate:?}");
                    assert_eq!(bodies, vec!["Earlier completed reply"], "{scenario}");
                    assert!(
                        phase.error() == Some("second turn failed"),
                        "{scenario} cold phase: {phase:?}"
                    );
                } else {
                    assert_eq!(
                        bodies,
                        vec!["Earlier completed reply", "fourth clean"],
                        "{scenario} cold phase: {phase:?}"
                    );
                }
                return;
            }
            "r28_probe_new_failure_stale" => {
                bridge.on_thread_signal(failed("second turn failed")).await;
                bridge.on_thread_signal(active()).await;
                bridge.on_thread_signal(failed("third turn failed")).await;
                publish(&three);
                bridge.on_thread_signal(idle()).await;
            }
            "r28_probe_duplicate_extension" => {
                publish(&live_rows[..5]);
                bridge.on_thread_signal(failed("turn.failed")).await;
                publish(&live_rows);
                bridge.on_thread_signal(failed("thread.failed")).await;
                publish(&three);
                bridge.on_thread_signal(idle()).await;
            }
            "r28_probe_tail_after_settlement" => {
                fail_page();
                bridge.on_thread_signal(failed("second turn failed")).await;
                let mut rows = three.clone();
                for row in &mut rows[3..] {
                    row["seq"] = serde_json::json!(row["seq"].as_u64().unwrap() + 1);
                }
                rows.insert(
                    3,
                    serde_json::json!({
                        "type": "thread/contextWindowUsage/updated",
                        "seq": 4,
                        "createdAt": 104,
                        "data": {}
                    }),
                );
                publish(&rows);
                bridge.on_thread_signal(idle()).await;
            }
            "r28_probe_open_failure_successor" => {
                publish(&live_rows[..5]);
                bridge
                    .on_thread_signal(failed("second turn failed before a completion row"))
                    .await;
                let mut rows = three.clone();
                rows.remove(5);
                for row in &mut rows[5..] {
                    row["seq"] = serde_json::json!(row["seq"].as_u64().unwrap() - 1);
                }
                publish(&rows);
                bridge.on_thread_signal(active()).await;
                bridge.on_thread_signal(idle()).await;
            }
            "r28_probe_long_successor" => {
                fail_page();
                bridge.on_thread_signal(failed("second turn failed")).await;
                let mut rows = three[..7].to_vec();
                for n in 8..=218 {
                    rows.push(serde_json::json!({
                        "type": "item/started",
                        "seq": n,
                        "createdAt": n + 120,
                        "data": {}
                    }));
                }
                for (n, r) in three[7..].iter().enumerate() {
                    let mut r = r.clone();
                    r["seq"] = serde_json::json!(219 + n);
                    r["createdAt"] = serde_json::json!(339 + n);
                    rows.push(r);
                }
                publish(&rows);
                bridge.on_thread_signal(failed("third turn failed")).await;
                bridge.on_thread_signal(idle()).await;
            }
            "r28_pending_write" => {
                fail_page();
                bridge.on_thread_signal(failed("second turn failed")).await;
                harness.inner.lock().await.fail_next_turns_suppressed = 2;
                bridge.on_thread_signal(idle()).await;
                assert_eq!(harness.inner.lock().await.fail_next_turns_suppressed, 0);
                publish(&three);
                bridge.on_thread_signal(idle()).await;
            }
            "r28_successor_failed" => {
                fail_page();
                bridge.on_thread_signal(failed("second turn failed")).await;
                publish(&three);
                bridge.on_thread_signal(failed("third turn failed")).await;
            }
            "r28_duplicate_failure" => {
                for msg in ["turn failed", "thread failed"] {
                    fail_page();
                    bridge.on_thread_signal(failed(msg)).await;
                }
                publish(&three);
                bridge.on_thread_signal(idle()).await;
            }
            "r28_control" => {
                bridge.on_thread_signal(failed("second turn failed")).await;
                publish(&three);
                bridge.on_thread_signal(idle()).await;
            }
            "r28_two_start_markers" => {
                fail_page();
                bridge.on_thread_signal(failed("second turn failed")).await;
                let mut rows = live_rows[..4].to_vec();
                rows[3]["type"] = serde_json::json!("client/turn/start");
                publish(&rows);
                bridge.reconcile_live_workers().await;
                for item in &live_rows[3..6] {
                    let mut row = item.clone();
                    row["seq"] = serde_json::json!(row["seq"].as_u64().unwrap() + 1);
                    rows.push(row);
                }
                publish(&rows);
                bridge.reconcile_live_workers().await;
            }
            "r28_restart"
            | "r28_restart_write_fault"
            | "r28_probe_historical_restart"
            | "r28_r31_ticket_activity_crash"
            | "r28_r31_ticket_activity_crash_control"
            | "r28_r31_idle_restart"
            | "r28_r30_empty_restart"
            | "r28_r30_long_id_restart"
            | "r28_r30_anchor_write_restart"
            | "r28_r30_second_ticket_lost"
            | "r28_probe_first_restart" => {
                if matches!(
                    scenario,
                    "r28_restart_write_fault"
                        | "r28_probe_historical_restart"
                        | "r28_r30_long_id_restart"
                        | "r28_r30_empty_restart"
                        | "r28_r30_anchor_write_restart"
                        | "r28_probe_first_restart"
                ) {
                    harness.inner.lock().await.fail_next_turns_suppressed = 2;
                }
                if scenario == "r28_r31_ticket_activity_crash" {
                    harness.inner.lock().await.fail_next_error_activity = true;
                }
                if !matches!(
                    scenario,
                    "r28_r30_anchor_write_restart" | "r28_r31_idle_restart"
                ) {
                    fail_page();
                }
                bridge.on_thread_signal(failed("second turn failed")).await;
                if scenario == "r28_r30_second_ticket_lost" {
                    bridge.on_thread_signal(active()).await;
                    harness.inner.lock().await.fail_next_turns_suppressed = 2;
                    fail_page();
                    bridge.on_thread_signal(failed("third turn failed")).await;
                }
                if scenario == "r28_r31_idle_restart" {
                    bridge.on_thread_signal(idle()).await;
                }
                let _ = shutdown_tx.send(true);
                let _ = bridge_runner.await;
                if !matches!(
                    scenario,
                    "r28_r31_idle_restart"
                        | "r28_r31_ticket_activity_crash"
                        | "r28_r31_ticket_activity_crash_control"
                ) {
                    publish(&three);
                }
                let cold = BbBridge::with_data_dir(
                    BridgeConfig {
                        url: format!("ws://{addr}/bridge"),
                        token: token.into(),
                    },
                    None,
                );
                let fresh = LoopbackHarness {
                    bridge: cold.clone(),
                    ..harness.clone()
                };
                let history = harness.inner.lock().await.entries
                    [&StreamId::Wave { wave: wave.clone() }]
                    .clone();
                for env in history {
                    if let Event::Wave(ev) = env.event {
                        cold.observe_wave_event(wave.clone(), ev);
                    }
                }
                let (stop, go) = watch::channel(false);
                let (tx, rx) = oneshot::channel();
                cold.owner
                    .send(OwnerMsg::WaitConnected { reply: tx })
                    .unwrap();
                let running = tokio::spawn(cold.clone().run_until(fresh, go));
                tokio::time::timeout(Duration::from_secs(5), rx)
                    .await
                    .unwrap()
                    .unwrap();
                cold.reconcile_live_workers().await;
                cold.flush_signal_queue().await;
                if scenario == "r28_r31_idle_restart" {
                    fail_page();
                    cold.on_thread_signal(failed("third turn failed")).await;
                    publish(&three);
                    cold.on_thread_signal(idle()).await;
                }
                let _ = stop.send(true);
                let _ = running.await;
                server_task.abort();
                let page = owner
                    .call(Read::stream(
                        StreamId::Room { room },
                        Seq::ORIGIN,
                        Some(100),
                    ))
                    .await
                    .unwrap();
                let bodies: Vec<_> = page
                    .entries
                    .iter()
                    .filter_map(|e| match &e.event {
                        Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                        _ => None,
                    })
                    .collect();
                let snap = owner.call(WaveView { wave: wave.clone() }).await.unwrap();
                let phase = &snap
                    .workers
                    .iter()
                    .find(|(r, _, _)| r == &role_cursor)
                    .unwrap()
                    .2;
                assert_eq!(
                    bodies,
                    if matches!(
                        scenario,
                        "r28_probe_first_restart" | "r28_r30_empty_restart"
                    ) {
                        vec!["third reply"]
                    } else if matches!(
                        scenario,
                        "r28_r31_ticket_activity_crash_control"
                            | "r28_r31_ticket_activity_crash"
                            | "r28_r31_idle_restart"
                            | "r28_r30_second_ticket_lost"
                    ) {
                        vec!["Earlier completed reply"]
                    } else {
                        vec!["Earlier completed reply", "third reply"]
                    },
                    "{scenario}"
                );
                if matches!(
                    scenario,
                    "r28_r31_ticket_activity_crash_control" | "r28_r31_ticket_activity_crash"
                ) {
                    assert!(!harness.inner.lock().await.fail_next_error_activity);
                    let finish = owner
                        .call(rex_wave_api::wave::WaveFinish {
                            wave: wave.clone(),
                            outcome: rex_wave_api::wave::WaveOutcome::Completed {
                                summary: Body::parse("done").unwrap(),
                            },
                            allow_incomplete: false,
                        })
                        .await;
                    assert!(
                        finish.is_err(),
                        "wave accepted Completed after failed turn: {finish:?}; phase {phase:?}"
                    );
                }
                if matches!(
                    scenario,
                    "r28_r31_ticket_activity_crash_control"
                        | "r28_r31_ticket_activity_crash"
                        | "r28_r31_idle_restart"
                        | "r28_r30_second_ticket_lost"
                ) {
                    assert!(phase.error().is_some(), "{scenario}: {phase:?}");
                } else {
                    assert!(
                        matches!(
                            phase,
                            WorkerPhase::Live {
                                activity: Activity::Idle,
                                ..
                            }
                        ),
                        "{scenario}: {phase:?}"
                    );
                }
                return;
            }
            "r28_post_fetch_guard" => {
                harness.inner.lock().await.on_next_room_read = Some(failed("second turn failed"));
                bridge.handle_up(protocol::Up::Hello {
                    plugin_version: "0.1.0".into(),
                    sdk_version: "0.6.132".into(),
                });
                bridge.flush_signal_queue().await;
                bridge.flush_signal_queue().await;
                assert!(harness.inner.lock().await.on_next_room_read.is_none());
            }
            "r28_idle_queued" => {
                bridge.handle_up(idle());
                bridge.handle_up(failed("second turn failed"));
                bridge.flush_signal_queue().await;
            }
            "r28_successful_stale_read" => {
                bridge.on_thread_signal(failed("second turn failed")).await;
                publish(&live_rows);
                bridge.reconcile_live_workers().await;
            }
            _ => unreachable!(),
        }
        bridge.reconcile_live_workers().await;
        let page = owner
            .call(Read::stream(
                StreamId::Room { room },
                Seq::ORIGIN,
                Some(100),
            ))
            .await
            .unwrap();
        let bodies: Vec<_> = page
            .entries
            .iter()
            .filter_map(|e| match &e.event {
                Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                _ => None,
            })
            .collect();
        let snap = owner.call(WaveView { wave: wave.clone() }).await.unwrap();
        let phase = &snap
            .workers
            .iter()
            .find(|(r, _, _)| r == &role_cursor)
            .unwrap()
            .2;
        let expect_recovered = matches!(
            scenario,
            "r28_control"
                | "r28_pending_write"
                | "r28_duplicate_failure"
                | "r28_probe_tail_after_settlement"
                | "r28_probe_duplicate_extension"
                | "r28_r30_duplicate_rpc_error"
                | "r28_probe_open_failure_successor"
        );
        let expected = if scenario.starts_with("r28_x_prev") {
            vec!["Earlier completed reply", "third reply"]
        } else if scenario.starts_with("r28_x_meta_no_turn") {
            vec!["Earlier completed reply", "clean fourth reply"]
        } else if scenario.starts_with("r28_ind_dup") {
            vec![
                "Earlier completed reply",
                "clean second reply",
                "clean fourth reply",
            ]
        } else if scenario.starts_with("r28_x_repeat")
            || scenario.starts_with("r28_ind_open")
            || scenario.starts_with("r28_review_long")
        {
            vec!["Earlier completed reply", "clean second reply"]
        } else if scenario == "r28_probe_single_active" {
            vec!["third reply"]
        } else if expect_recovered {
            vec!["Earlier completed reply", "third reply"]
        } else {
            vec!["Earlier completed reply"]
        };
        assert_eq!(bodies, expected, "{scenario}");
        if expect_recovered
            || scenario == "r28_probe_single_active"
            || scenario.starts_with("r28_ind_dup")
            || scenario.starts_with("r28_x_meta_no_turn")
        {
            assert!(
                matches!(
                    phase,
                    WorkerPhase::Live {
                        activity: Activity::Idle,
                        ..
                    }
                ),
                "{scenario}: {phase:?}"
            );
        } else {
            assert!(phase.error().is_some(), "{scenario}: {phase:?}");
        }
        let _ = shutdown_tx.send(true);
        let _ = bridge_runner.await;
        server_task.abort();
        return;
    }

    server_rows
        .lock()
        .unwrap()
        .insert(tid_live.to_string(), live_rows.clone());
    harness.inner.lock().await.fail_next_turns_suppressed = 2;
    let failed_live = protocol::Up::Thread {
        signal: protocol::ThreadSignal::Failed,
        thread_id: tid_live.to_string(),
        project_id: proj.to_string(),
        meta: None,
        error: Some("upstream timeout".into()),
        stop_reason: None,
        model: None,
        account: None,
        sequence: None,
        turn_id: None,
        request_id: None,
        input_accepted: None,
    };
    if scenario == "hello-first" || scenario == "failed-first" {
        let hello = protocol::Up::Hello {
            plugin_version: "0.1.0".into(),
            sdk_version: "0.6.132".into(),
        };
        if scenario == "hello-first" {
            bridge.handle_up(hello);
            bridge.handle_up(failed_live);
        } else {
            bridge.handle_up(failed_live);
            bridge.handle_up(hello);
        }
        bridge.flush_signal_queue().await;
    } else if scenario == "concurrent-join" {
        tokio::join!(
            bridge.on_thread_signal(failed_live),
            bridge.reconcile_live_workers(),
        );
    } else {
        bridge.on_thread_signal(failed_live).await;
        bridge.reconcile_live_workers().await;
    }
    bridge.reconcile_live_workers().await;

    server_rows
        .lock()
        .unwrap()
        .insert(tid_cursor.to_string(), live_rows[..3].to_vec());
    bridge.reconcile_live_workers().await;
    if scenario != "stale-retry" {
        server_rows
            .lock()
            .unwrap()
            .insert(tid_cursor.to_string(), live_rows.clone());
    }
    fail_events_page_once.store(
        scenario != "spawn-only",
        std::sync::atomic::Ordering::SeqCst,
    );
    harness.inner.lock().await.fail_next_spawned_observe = 1;
    bridge
        .on_thread_signal(protocol::Up::Thread {
            signal: protocol::ThreadSignal::Failed,
            thread_id: tid_cursor.to_string(),
            project_id: proj.to_string(),
            meta: None,
            error: Some("upstream timeout".into()),
            stop_reason: None,
            model: None,
            account: None,
            sequence: None,
            turn_id: None,
            request_id: None,
            input_accepted: None,
        })
        .await;
    if scenario == "stale-retry" {
        bridge.reconcile_live_workers().await;
        server_rows
            .lock()
            .unwrap()
            .insert(tid_cursor.to_string(), live_rows.clone());
        harness.inner.lock().await.fail_next_turns_suppressed = 1;
        bridge.reconcile_live_workers().await;
    } else if scenario == "two-turn-retry" {
        let mut more = live_rows.clone();
        for (i, v) in live_rows[..3].iter().enumerate() {
            let mut row = v.clone();
            row["seq"] = serde_json::json!(i as u64 + 7);
            row["createdAt"] = serde_json::json!(i as u64 + 120);
            if i == 1 {
                row["data"]["item"]["text"] = serde_json::json!("Clean third reply");
            }
            more.push(row);
        }
        server_rows
            .lock()
            .unwrap()
            .insert(tid_cursor.to_string(), more);
    }
    bridge.reconcile_live_workers().await;

    server_rows
        .lock()
        .unwrap()
        .insert(tid_same_idle.to_string(), live_rows.clone());
    harness.inner.lock().await.fail_next_turns_suppressed = 2;
    bridge
        .on_thread_signal(protocol::Up::Thread {
            signal: protocol::ThreadSignal::Failed,
            thread_id: tid_same_idle.to_string(),
            project_id: proj.to_string(),
            meta: None,
            error: Some("upstream timeout".into()),
            stop_reason: (scenario == "refusal").then(|| "refusal".to_owned()),
            model: None,
            account: None,
            sequence: None,
            turn_id: None,
            request_id: None,
            input_accepted: None,
        })
        .await;
    bridge
        .on_thread_signal(protocol::Up::Thread {
            signal: protocol::ThreadSignal::Idle,
            thread_id: tid_same_idle.to_string(),
            project_id: proj.to_string(),
            meta: None,
            error: None,
            stop_reason: None,
            model: None,
            account: None,
            sequence: None,
            turn_id: None,
            request_id: None,
            input_accepted: None,
        })
        .await;
    bridge.reconcile_live_workers().await;
    bridge
        .on_thread_signal(protocol::Up::Thread {
            signal: protocol::ThreadSignal::Idle,
            thread_id: tid_same_idle.to_string(),
            project_id: proj.to_string(),
            meta: None,
            error: None,
            stop_reason: None,
            model: None,
            account: None,
            sequence: None,
            turn_id: None,
            request_id: None,
            input_accepted: None,
        })
        .await;

    let snap_mid = owner.call(WaveView { wave: wave.clone() }).await.unwrap();
    if scenario == "refusal" {
        assert!(snap_mid.workers.iter().any(|(r, _, p)| {
            r == &role_same_idle
                && matches!(
                    p,
                    WorkerPhase::Live {
                        activity: Activity::Refused { .. },
                        ..
                    }
                )
        }));
    } else {
        let same_idle_errored = snap_mid
            .workers
            .iter()
            .find(|(r, _, _)| r == &role_same_idle)
            .is_some_and(|(_, _, phase)| phase.error().is_some());
        assert!(same_idle_errored, "scenario={scenario}");
    }

    let mut recovered_rows = live_rows.clone();
    recovered_rows.extend([
        serde_json::json!({ "seq": 7u64, "createdAt": 120u64, "type": "turn/started", "data": {} }),
        serde_json::json!({
            "seq": 8u64,
            "createdAt": 121u64,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "Recovered third reply" } }
        }),
        serde_json::json!({
            "seq": 9u64,
            "createdAt": 122u64,
            "type": "turn/completed",
            "data": { "status": "completed" }
        }),
    ]);
    if scenario == "second-failure" {
        recovered_rows[7]["data"]["item"]["text"] = serde_json::json!("failed third draft");
    }
    server_rows
        .lock()
        .unwrap()
        .insert(tid_same_idle.to_string(), recovered_rows);
    if scenario == "second-failure" {
        fail_events_page_once.store(true, std::sync::atomic::Ordering::SeqCst);
        bridge
            .on_thread_signal(protocol::Up::Thread {
                signal: protocol::ThreadSignal::Failed,
                thread_id: tid_same_idle.to_string(),
                project_id: proj.to_string(),
                meta: None,
                error: Some("second failure".into()),
                stop_reason: None,
                model: None,
                account: None,
                sequence: None,
                turn_id: None,
                request_id: None,
                input_accepted: None,
            })
            .await;
    }
    bridge
        .on_thread_signal(protocol::Up::Thread {
            signal: protocol::ThreadSignal::Idle,
            thread_id: tid_same_idle.to_string(),
            project_id: proj.to_string(),
            meta: None,
            error: None,
            stop_reason: None,
            model: None,
            account: None,
            sequence: None,
            turn_id: None,
            request_id: None,
            input_accepted: None,
        })
        .await;

    let cold_bridge = BbBridge::with_data_dir(
        BridgeConfig {
            url: "ws://127.0.0.1:9/unused".into(),
            token: String::new(),
        },
        None,
    );
    let _ = cold_bridge.backend.set(Arc::new(harness.clone()));
    harness.inner.lock().await.fail_next_wave_reads = 1;
    assert!(
        !cold_bridge
            .mirror_outstanding_turns_from_tail(&wave, &role_cold, &tid_cold, &cold_rows)
            .await
    );
    assert!(
        cold_bridge
            .mirror_outstanding_turns_from_tail(&wave, &role_cold, &tid_cold, &cold_rows)
            .await
    );

    let read_page = owner
        .call(Read::stream(
            StreamId::Room { room },
            Seq::ORIGIN,
            Some(100),
        ))
        .await
        .unwrap();
    let snap = owner.call(WaveView { wave: wave.clone() }).await.unwrap();

    let bodies_for = |r: &RoleName| -> Vec<&str> {
        let p = Principal::Worker {
            wave: wave.clone(),
            role: r.clone(),
        };
        read_page
            .entries
            .iter()
            .filter(|e| e.by == p)
            .filter_map(|e| match &e.event {
                Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                _ => None,
            })
            .collect()
    };
    assert_eq!(
        bodies_for(&role_live),
        vec!["Earlier completed reply"],
        "scenario={scenario}"
    );
    if scenario == "two-turn-retry" {
        assert_eq!(
            bodies_for(&role_cursor),
            vec!["Earlier completed reply", "Clean third reply"],
            "scenario={scenario}"
        );
    } else {
        assert_eq!(
            bodies_for(&role_cursor),
            vec!["Earlier completed reply"],
            "scenario={scenario}"
        );
    }
    if scenario == "second-failure" {
        assert_eq!(
            bodies_for(&role_same_idle),
            vec!["Earlier completed reply"],
            "scenario={scenario}"
        );
    } else {
        assert_eq!(
            bodies_for(&role_same_idle),
            vec!["Earlier completed reply", "Recovered third reply"],
            "scenario={scenario}"
        );
    }
    assert_eq!(
        bodies_for(&role_cold),
        vec!["Clean cold reply"],
        "scenario={scenario}"
    );

    let live_errored = snap
        .workers
        .iter()
        .find(|(r, _, _)| r == &role_live)
        .is_some_and(|(_, _, phase)| phase.error().is_some());
    assert!(live_errored, "scenario={scenario}");

    if scenario == "two-turn-retry" {
        let cursor_recovered = snap
            .workers
            .iter()
            .find(|(r, _, _)| r == &role_cursor)
            .is_some_and(|(_, _, phase)| {
                matches!(
                    phase,
                    WorkerPhase::Live {
                        activity: Activity::Idle,
                        ..
                    }
                )
            });
        assert!(cursor_recovered, "scenario={scenario}");
    } else {
        let cursor_errored = snap
            .workers
            .iter()
            .find(|(r, _, _)| r == &role_cursor)
            .is_some_and(|(_, _, phase)| phase.error().is_some());
        assert!(cursor_errored, "scenario={scenario}");
    }

    if scenario == "second-failure" {
        let same_idle_err = snap
            .workers
            .iter()
            .find(|(r, _, _)| r == &role_same_idle)
            .and_then(|(_, _, phase)| phase.error());
        assert_eq!(same_idle_err, Some("second failure"), "scenario={scenario}");
    } else {
        let same_idle_recovered = snap
            .workers
            .iter()
            .find(|(r, _, _)| r == &role_same_idle)
            .is_some_and(|(_, _, phase)| {
                matches!(
                    phase,
                    WorkerPhase::Live {
                        activity: Activity::Idle,
                        ..
                    }
                )
            });
        assert!(same_idle_recovered, "scenario={scenario}");
    }

    let _ = shutdown_tx.send(true);
    let _ = bridge_runner.await;
    server_task.abort();
}

async fn run_bb_suppression_fault_matrix_batch(scenarios: &[&str]) {
    for scenario in scenarios {
        run_bb_suppression_fault_matrix_case(scenario).await;
    }
}

#[tokio::test]
async fn bb_suppression_fault_matrix_part_1_core_and_r28_base() {
    run_bb_suppression_fault_matrix_batch(&[
        "concurrent-join",
        "hello-first",
        "failed-first",
        "spawn-only",
        "refusal",
        "stale-retry",
        "two-turn-retry",
        "second-failure",
        "r28_control",
        "r28_pending_write",
        "r28_successor_failed",
        "r28_duplicate_failure",
        "r28_two_start_markers",
    ])
    .await;
}

#[tokio::test]
async fn bb_suppression_fault_matrix_part_2_r28_probes() {
    run_bb_suppression_fault_matrix_batch(&[
        "r28_restart",
        "r28_restart_write_fault",
        "r28_post_fetch_guard",
        "r28_idle_queued",
        "r28_successful_stale_read",
        "r28_probe_single_active",
        "r28_probe_first_restart",
        "r28_probe_historical_restart",
        "r28_probe_new_failure_stale",
        "r28_probe_duplicate_extension",
        "r28_probe_tail_after_settlement",
        "r28_probe_open_failure_successor",
        "r28_probe_long_successor",
    ])
    .await;
}

#[tokio::test]
async fn bb_suppression_fault_matrix_part_3_r30_and_r31_early() {
    run_bb_suppression_fault_matrix_batch(&[
        "r28_r30_long_id_restart",
        "r28_r30_legacy_double_start",
        "r28_r30_duplicate_rpc_error",
        "r28_r30_reconcile_between",
        "r28_r30_empty_restart",
        "r28_r30_second_ticket_lost",
        "r28_r30_anchor_write_restart",
        "r28_r31_ticket_resolve_between",
        "r28_r31_ticket_resolve_between_control",
        "r28_r31_partial_backscan",
        "r28_r31_partial_backscan_control",
        "r28_r31_idle_restart",
        "r28_r31_idle_restart_control",
    ])
    .await;
}

#[tokio::test]
async fn bb_suppression_fault_matrix_part_4_r31_and_review_early() {
    run_bb_suppression_fault_matrix_batch(&[
        "r28_r31_extended_anchor",
        "r28_r31_extended_anchor_control",
        "r28_r31_failed_resolution",
        "r28_r31_failed_resolution_control",
        "r28_r31_ticket_activity_crash",
        "r28_r31_ticket_activity_crash_control",
        "r28_review_idle_fault",
        "r28_review_idle_control",
        "r28_review_long_fault",
        "r28_review_long_control",
        "r28_review_archived",
        "r28_review_archived_control",
    ])
    .await;
}

#[tokio::test]
async fn bb_suppression_fault_matrix_part_5_review_and_ind() {
    run_bb_suppression_fault_matrix_batch(&[
        "r28_review_open_idle",
        "r28_review_open_active",
        "r28_review_flush_restart",
        "r28_review_flush_restart_control",
        "r28_review_resolve_crash",
        "r28_review_resolve_crash_control",
        "r28_review_refusal_upgrade",
        "r28_review_refusal_upgrade_control",
        "r28_review_active_crash",
        "r28_review_active_crash_control",
        "r28_ind_open",
        "r28_ind_open_control",
    ])
    .await;
}

#[tokio::test]
async fn bb_suppression_fault_matrix_part_6_ind_and_x_meta() {
    run_bb_suppression_fault_matrix_batch(&[
        "r28_ind_dup",
        "r28_ind_dup_control",
        "r28_ind_idle_order",
        "r28_ind_idle_order_control",
        "r28_ind_stale",
        "r28_ind_sidebar",
        "r28_x_meta",
        "r28_x_meta_control",
        "r28_x_meta_no_turn",
        "r28_x_meta_no_turn_duplicate",
        "r28_x_meta_no_turn_duplicate_rpc_err",
        "r28_x_meta_no_turn_flush",
    ])
    .await;
}

#[tokio::test]
async fn bb_suppression_fault_matrix_part_7_x_prev_and_cold() {
    run_bb_suppression_fault_matrix_batch(&[
        "r28_x_meta_no_turn_flush_restart",
        "r28_x_prev",
        "r28_x_prev_control",
        "r28_x_prev_flush",
        "r28_x_prev_flush_restart",
        "r28_x_cross_stale",
        "r28_x_stale",
        "r28_x_stale_control",
        "r28_x_repeat",
        "r28_x_repeat_control",
        "r28_x_cold",
        "r28_x_cold_control",
    ])
    .await;
}

#[tokio::test]
async fn bb_suppression_fault_matrix_part_8_x_tail() {
    run_bb_suppression_fault_matrix_batch(&[
        "r28_x_cold_four",
        "r28_x_retiring",
        "r28_x_dirty_hydration",
        "r28_x_dirty_hydration_control",
        "r28_x_pre_spawn",
        "r28_x_pre_spawn_control",
        "r28_x_cross_stale_active",
        "r28_x_cross_stale_active_control",
        "r28_x_cross_stale_archive_fault",
        "r28_x_cross_stale_archive_control",
        "r28_x_live_archive_fault",
    ])
    .await;
}
