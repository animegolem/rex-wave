use crate::bridge::{BbBridge, BbHost, BridgeConfig, CodeRunner, WorkerToolClient};
use crate::mirror::*;
use crate::normalize::*;
use crate::owner::*;
use crate::protocol;
use crate::suppression::*;
use crate::ws;
use rex_wave_api::board::{BoardEnsure, BoardEvent, BoardId, BoardInfo};
use rex_wave_api::read::{AgentEvent, AgentEventKind, Page, Read, ThreadPage, Wait};
use rex_wave_api::room::{
    Body, Mentions, Posted, RoomEnsure, RoomEvent, RoomId, RoomInfo, RoomJoin, RoomOrigin,
    RoomPost, RoomRef,
};
use rex_wave_api::wave::{
    Activity, AgentSpec, BaseBranch, FileSystemGrant, GrantedPermissions, InteractionKind,
    InteractionResolution, NetworkGrant, Observation, PendingInteraction, PermissionMode,
    SuppressionKey, UserAnswer, WaveEvent, WaveFinish, WaveObserve, WaveOutcome, WaveResolve,
    WaveSpec, WaveStart, WaveView, WorkerPhase, WorkerSpec, Workspace,
};
use rex_wave_api::*;
use rex_wave_host_common::ErasedBackend;
use rex_wave_runtime::{
    AgentFeed, BoxFut, BridgeBackend, DecideCtx, Decider, EntryMeta, LocalClient, Router, authorize,
};
use rex_wave_waves::{AgentHost, SpawnRequest, WaveConductor, WaveState, Waves};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, mpsc, oneshot, watch};

mod fault_matrix;

#[test]
fn rfc6455_accept_vector_and_protocol_fixtures_round_trip() {
    assert_eq!(
        ws::ws_accept("dGhlIHNhbXBsZSBub25jZQ=="),
        "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
    );

    let raw = include_str!("../../../../bb-plugin/protocol.fixtures.json");
    let doc: serde_json::Value = serde_json::from_str(raw).unwrap();
    let ups: Vec<protocol::Up> = serde_json::from_value(doc["up"].clone()).unwrap();
    let downs: Vec<protocol::Down> = serde_json::from_value(doc["down"].clone()).unwrap();
    assert_eq!(ups.len(), 6);
    assert_eq!(downs.len(), 11);
    assert_eq!(serde_json::to_value(&ups).unwrap(), doc["up"]);
    assert_eq!(serde_json::to_value(&downs).unwrap(), doc["down"]);
}

#[tokio::test]
async fn ws_auth_enforces_x_bb_plugin_token_and_concurrent_duplex_frames_never_desync() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let token = "tok_x_bb_check";

    let server = tokio::spawn(async move {
        let (bad_tcp, _) = listener.accept().await.unwrap();
        assert!(ws::WsConn::accept(bad_tcp, token).await.is_err());

        let (good_tcp, _) = listener.accept().await.unwrap();
        let conn = ws::WsConn::accept(good_tcp, token).await.unwrap();
        let (mut reader, mut writer) = conn.into_split();
        let big = "S".repeat(32 * 1024);
        let writer_task = tokio::spawn(async move {
            for i in 0..8 {
                writer.send_text(&format!("srv:{i}:{big}")).await.unwrap();
            }
        });
        let mut got = 0usize;
        while got < 8 {
            if let Some(ws::WsInbound::Text(txt)) = reader.recv().await.unwrap() {
                assert!(txt.starts_with("cli:") && txt.len() > 32 * 1024);
                got += 1;
            }
        }
        writer_task.await.unwrap();

        let (frag_tcp, _) = listener.accept().await.unwrap();
        let frag_conn = ws::WsConn::accept(frag_tcp, token).await.unwrap();
        let (mut frag_reader, _frag_writer) = frag_conn.into_split();
        assert!(matches!(
            frag_reader.recv().await.unwrap(),
            Some(ws::WsInbound::Ping(ref p)) if p == b"hb"
        ));
        assert!(matches!(
            frag_reader.recv().await.unwrap(),
            Some(ws::WsInbound::Text(ref t)) if t == "hello world"
        ));
    });

    let mut raw_bad = TcpStream::connect(addr).await.unwrap();
    raw_bad
        .write_all(
            b"GET /bridge HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
              Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\
              Authorization: Bearer tok_x_bb_check\r\n\r\n",
        )
        .await
        .unwrap();
    let mut resp = vec![0u8; 64];
    let n = raw_bad.read(&mut resp).await.unwrap();
    assert!(
        std::str::from_utf8(&resp[..n])
            .unwrap()
            .starts_with("HTTP/1.1 401")
    );

    let good = ws::WsConn::connect(&format!("ws://{addr}/bridge"), token)
        .await
        .unwrap();
    let (mut reader, mut writer) = good.into_split();
    let big = "C".repeat(32 * 1024);
    let send_task = tokio::spawn(async move {
        for i in 0..8 {
            writer.send_text(&format!("cli:{i}:{big}")).await.unwrap();
        }
    });
    let mut recv_count = 0usize;
    while recv_count < 8 {
        if let Some(ws::WsInbound::Text(txt)) = reader.recv().await.unwrap() {
            assert!(txt.starts_with("srv:") && txt.len() > 32 * 1024);
            recv_count += 1;
        }
    }
    send_task.await.unwrap();

    let mut raw_frag = TcpStream::connect(addr).await.unwrap();
    raw_frag
        .write_all(
            b"GET /bridge HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
              Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\
              x-bb-plugin-token: tok_x_bb_check\r\n\r\n",
        )
        .await
        .unwrap();
    let mut hs_buf = vec![0u8; 256];
    let hs_n = raw_frag.read(&mut hs_buf).await.unwrap();
    assert!(
        std::str::from_utf8(&hs_buf[..hs_n])
            .unwrap()
            .starts_with("HTTP/1.1 101")
    );
    // Fragment 1 (`fin=0, opcode=1`, unmasked for loopback reader): "hello "
    // Interleaved Ping (`fin=1, opcode=9`): "hb"
    // Continuation (`fin=1, opcode=0`): "world"
    let frames: &[u8] = &[
        0x01, 0x06, b'h', b'e', b'l', b'l', b'o', b' ', 0x89, 0x02, b'h', b'b', 0x80, 0x05, b'w',
        b'o', b'r', b'l', b'd',
    ];
    raw_frag.write_all(frames).await.unwrap();

    server.await.unwrap();
}

#[test]
fn spawn_args_and_resolutions_match_bb_sdk_0_6_132_shapes() {
    let room = rex_wave_waves::wave_room(
        &WaveSlug::parse("w1").unwrap(),
        &BbProjectId::parse("proj_1").unwrap(),
    );
    let mk_req = |provider: &str,
                  model: Option<&str>,
                  permission: PermissionMode,
                  workspace: Workspace| SpawnRequest {
        wave: WaveSlug::parse("w1").unwrap(),
        role: RoleName::parse("worker").unwrap(),
        attempt: 2,
        project: BbProjectId::parse("proj_1").unwrap(),
        agent: AgentSpec {
            provider: ProviderId::parse(provider).unwrap(),
            model: model.map(|m| ModelId::parse(m).unwrap()),
            account: None,
            reasoning: Some("xhigh".into()),
            service_tier: Some("fast".into()),
            permission,
            workspace,
        },
        room: room.clone(),
        prompt: Body::parse("ship it").unwrap(),
        title: "[w1] @worker".into(),
        run_stamp: "w1:worker:attempt-2:seq-1".into(),
        output_dir: None,
        writes: Vec::new(),
        return_schema: None,
    };

    let wt = spawn_args(&mk_req(
        "codex",
        Some("gpt-6.1-sol"),
        PermissionMode::AcceptEdits,
        Workspace::ManagedWorktree {
            base: BaseBranch::Named {
                name: "feat/x".into(),
            },
        },
    ));
    assert_eq!(wt["environment"]["type"], "host");
    assert_eq!(wt["environment"]["workspace"]["type"], "managed-worktree");
    assert_eq!(
        wt["environment"]["workspace"]["baseBranch"],
        serde_json::json!({"kind": "named", "name": "feat/x"})
    );
    assert_eq!(wt["visibility"], "hidden");
    assert!(wt.get("input").is_none());
    assert_eq!(wt["pluginMetadata"]["rexWave"]["waveId"], "w1");
    assert_eq!(wt["pluginMetadata"]["rexWave"]["attempt"], 2);

    let wt_default = spawn_args(&mk_req(
        "codex",
        Some("gpt-6.1-sol"),
        PermissionMode::AcceptEdits,
        Workspace::ManagedWorktree {
            base: BaseBranch::Default,
        },
    ));
    assert_eq!(
        wt_default["environment"],
        serde_json::json!({
            "type": "host",
            "workspace": {
                "type": "managed-worktree",
                "baseBranch": { "kind": "default" },
            },
        })
    );

    let existing = spawn_args(&mk_req(
        "acp-opencode",
        Some("opencode/gemini-4-carbon"),
        PermissionMode::Auto,
        Workspace::ExistingPath {
            path: "/tmp/wt".into(),
        },
    ));
    assert_eq!(
        existing["environment"],
        serde_json::json!({
            "type": "host",
            "workspace": { "type": "unmanaged", "path": "/tmp/wt" },
        })
    );

    let checkout = spawn_args(&mk_req(
        "pi",
        None,
        PermissionMode::Full,
        Workspace::ProjectDefault,
    ));
    assert_eq!(
        checkout["environment"],
        serde_json::json!({ "type": "project-default" })
    );
    assert!(checkout.get("model").is_none());

    let allow = resolution_json(&InteractionResolution::AllowForSession {
        granted_permissions: Some(GrantedPermissions {
            file_system: Some(FileSystemGrant {
                read: vec!["/a".into()],
                write: vec!["/b".into()],
            }),
            network: Some(NetworkGrant {
                enabled: Some(true),
            }),
        }),
    });
    assert_eq!(
        allow,
        serde_json::json!({
            "decision": "allow_for_session",
            "grantedPermissions": {
                "fileSystem": { "read": ["/a"], "write": ["/b"] },
                "network": { "enabled": true },
            }
        })
    );

    let mut answers = BTreeMap::new();
    answers.insert(
        "q1".into(),
        UserAnswer {
            selected: vec!["opt-a".into()],
            free_text: None,
        },
    );
    let ua = resolution_json(&InteractionResolution::UserAnswer { answers });
    assert_eq!(
        ua,
        serde_json::json!({"kind": "user_answer", "answers": {"q1": {"selected": ["opt-a"]}}})
    );
    assert_eq!(
        resolution_json(&InteractionResolution::RequestAnswer {
            value: serde_json::json!({"ok": 1})
        }),
        serde_json::json!({"kind": "request_answer", "value": {"ok": 1}})
    );
    assert_eq!(
        resolution_json(&InteractionResolution::Deny),
        serde_json::json!({"decision": "deny"})
    );
}

struct InMemState {
    waves: BTreeMap<WaveSlug, WaveState>,
    room_members: BTreeMap<RoomId, BTreeMap<Handle, Principal>>,
    room_posts: BTreeMap<(RoomId, IdemKey), Seq>,
    boards: BTreeSet<BoardId>,
    entries: BTreeMap<StreamId, Vec<Envelope>>,
    waiters: Vec<mpsc::UnboundedSender<Envelope>>,
    fail_next_error_activity: bool,
    fail_next_turns_suppressed: usize,
    fail_next_spawned_observe: usize,
    fail_next_wave_reads: usize,
    fail_next_wave_views: usize,
    on_next_room_read: Option<protocol::Up>,
}

#[derive(Clone)]
struct LoopbackHarness {
    inner: Arc<Mutex<InMemState>>,
    frame_tx: mpsc::UnboundedSender<Envelope>,
    bridge: Arc<BbBridge>,
}

impl LoopbackHarness {
    fn new(bridge: Arc<BbBridge>) -> (Self, mpsc::UnboundedReceiver<Envelope>) {
        let (frame_tx, frame_rx) = mpsc::unbounded_channel();
        let inner = Arc::new(Mutex::new(InMemState {
            waves: BTreeMap::new(),
            room_members: BTreeMap::new(),
            room_posts: BTreeMap::new(),
            boards: BTreeSet::new(),
            entries: BTreeMap::new(),
            waiters: Vec::new(),
            fail_next_error_activity: false,
            fail_next_turns_suppressed: 0,
            fail_next_spawned_observe: 0,
            fail_next_wave_reads: 0,
            fail_next_wave_views: 0,
            on_next_room_read: None,
        }));
        (
            LoopbackHarness {
                inner,
                frame_tx,
                bridge,
            },
            frame_rx,
        )
    }
}

#[derive(Clone)]
struct HarnessClient {
    me: Principal,
    harness: LoopbackHarness,
}

impl BridgeBackend for LoopbackHarness {
    type C = HarnessClient;
    fn client(&self, me: Principal) -> HarnessClient {
        HarnessClient {
            me,
            harness: self.clone(),
        }
    }
}

impl InMemState {
    fn commit(
        &mut self,
        stream: StreamId,
        by: Principal,
        event: Event,
        tx: &mpsc::UnboundedSender<Envelope>,
    ) -> Envelope {
        let log = self.entries.entry(stream.clone()).or_default();
        let seq = Seq(log.len() as u64 + 1);
        let env = Envelope {
            stream,
            seq,
            at: UnixMs(1_000 + seq.0),
            by,
            event,
        };
        log.push(env.clone());
        let _ = tx.send(env.clone());
        self.waiters.retain(|w| w.send(env.clone()).is_ok());
        env
    }
}

#[cfg(test)]
impl Client for HarnessClient {
    fn me(&self) -> &Principal {
        &self.me
    }

    fn call_wire(
        &self,
        cmd: WireCommand,
    ) -> impl Future<Output = Result<WireReply, ApiError>> + Send {
        let me = self.me.clone();
        let harness = self.harness.clone();
        async move {
            authorize(cmd.meta().audience, &me)?;
            match cmd.route() {
                Routed::Wave(wc) => {
                    let mut g = harness.inner.lock().await;
                    if matches!(&wc, rex_wave_api::WaveCommand::WaveView(_))
                        && g.fail_next_wave_views > 0
                    {
                        g.fail_next_wave_views -= 1;
                        return Err(ApiError::Internal("injected WaveView read failure".into()));
                    }
                    if matches!(
                        &wc,
                        rex_wave_api::WaveCommand::WaveObserve(WaveObserve {
                            observation: Observation::TurnsSuppressed { .. },
                            ..
                        })
                    ) && g.fail_next_turns_suppressed > 0
                    {
                        g.fail_next_turns_suppressed -= 1;
                        return Err(ApiError::Internal(
                            "injected TurnsSuppressed write failure".into(),
                        ));
                    }
                    if matches!(
                        &wc,
                        rex_wave_api::WaveCommand::WaveObserve(WaveObserve {
                            observation: Observation::Spawned { .. },
                            ..
                        })
                    ) && g.fail_next_spawned_observe > 0
                    {
                        g.fail_next_spawned_observe -= 1;
                        return Err(ApiError::Internal("injected Spawned write failure".into()));
                    }
                    if g.fail_next_error_activity
                        && matches!(
                            &wc,
                            rex_wave_api::WaveCommand::WaveObserve(WaveObserve {
                                observation: Observation::Activity {
                                    activity: Activity::Errored { .. } | Activity::Refused { .. },
                                    ..
                                },
                                ..
                            })
                        )
                    {
                        g.fail_next_error_activity = false;
                        return Err(ApiError::Internal("injected Activity write failure".into()));
                    }
                    let ctx = DecideCtx::for_test(me.clone(), UnixMs(1_000));
                    let stream = Waves::address(&wc, &ctx)?;
                    let StreamId::Wave { wave } = &stream else {
                        unreachable!()
                    };
                    let events = {
                        let st = g.waves.entry(wave.clone()).or_default();
                        Waves::decide(st, &wc, &ctx)?
                    };
                    let mut committed = Vec::new();
                    for ev in events {
                        harness.bridge.observe_wave_event(wave.clone(), ev.clone());
                        let env = g.commit(
                            stream.clone(),
                            me.clone(),
                            Event::Wave(ev.clone()),
                            &harness.frame_tx,
                        );
                        let meta = EntryMeta {
                            seq: env.seq,
                            at: env.at,
                            by: me.clone(),
                        };
                        Waves::evolve(g.waves.get_mut(wave).unwrap(), &ev, &meta);
                        committed.push(env);
                    }
                    let st = g.waves.get(wave).unwrap();
                    Ok(Waves::reply(st, wc, &committed, &ctx))
                }
                Routed::Room(rc) => {
                    let mut g = harness.inner.lock().await;
                    match rc {
                        RoomCommand::RoomEnsure(c) => {
                            let id = c.room.resolve(&me)?;
                            let origin = c.origin.unwrap_or(RoomOrigin::Manual);
                            let stream = StreamId::Room { room: id.clone() };
                            if !g.entries.contains_key(&stream) {
                                g.commit(
                                    stream.clone(),
                                    me,
                                    Event::Room(RoomEvent::Opened {
                                        id: id.clone(),
                                        origin: origin.clone(),
                                        topic: c.topic.clone(),
                                    }),
                                    &harness.frame_tx,
                                );
                            }
                            let head = Seq(g.entries.get(&stream).map_or(0, Vec::len) as u64);
                            let members = g
                                .room_members
                                .get(&id)
                                .cloned()
                                .unwrap_or_default()
                                .into_iter()
                                .collect();
                            Ok(WireReply::RoomEnsure(RoomInfo {
                                id,
                                origin,
                                topic: c.topic,
                                head,
                                members,
                            }))
                        }
                        RoomCommand::RoomJoin(c) => {
                            let id = c.room.resolve(&me)?;
                            let member = c.member.unwrap_or_else(|| me.clone());
                            let handle = match c.handle {
                                Some(h) => h,
                                None => match &member {
                                    Principal::Operator { seat } | Principal::Seat { seat } => {
                                        Handle::parse(seat.as_str())?
                                    }
                                    Principal::Worker { role, .. } => Handle::parse(role.as_str())?,
                                    Principal::System { part } => {
                                        Handle::parse(format!("{part:?}").to_lowercase())?
                                    }
                                },
                            };
                            g.room_members
                                .entry(id.clone())
                                .or_default()
                                .insert(handle.clone(), member.clone());
                            g.commit(
                                StreamId::Room { room: id },
                                me,
                                Event::Room(RoomEvent::MemberJoined { member, handle }),
                                &harness.frame_tx,
                            );
                            Ok(WireReply::RoomJoin(Ack))
                        }
                        RoomCommand::RoomPost(c) => {
                            let id = c.room.resolve(&me)?;
                            if let Some(idem) = &c.idem
                                && let Some(&seq) = g.room_posts.get(&(id.clone(), idem.clone()))
                            {
                                return Ok(WireReply::RoomPost(Posted {
                                    room: id,
                                    seq,
                                    mentions: Mentions::default(),
                                    re: None,
                                    org_id: None,
                                    delivery_notice: None,
                                }));
                            }
                            let map = g.room_members.get(&id).cloned().unwrap_or_default();
                            let mut principals = Vec::new();
                            let mut all = false;
                            for tok in c.body.as_str().split_whitespace() {
                                if let Some(raw) = tok.strip_prefix('@') {
                                    let clean = raw.trim_end_matches(|ch: char| {
                                        !ch.is_ascii_alphanumeric() && ch != '-' && ch != '_'
                                    });
                                    if clean == "all" {
                                        all = true;
                                    } else if let Ok(h) = Handle::parse(clean)
                                        && let Some(p) = map.get(&h)
                                        && !principals.contains(p)
                                    {
                                        principals.push(p.clone());
                                    }
                                }
                            }
                            let mentions = Mentions { principals, all };
                            let env = g.commit(
                                StreamId::Room { room: id.clone() },
                                me,
                                Event::Room(RoomEvent::Posted {
                                    body: c.body,
                                    mentions: mentions.clone(),
                                    re: c.re,
                                    after: c.after,
                                    labels: c.labels,
                                    task: c.task,
                                    idem: c.idem.clone(),
                                    origin: Default::default(),
                                }),
                                &harness.frame_tx,
                            );
                            if let Some(idem) = c.idem {
                                g.room_posts.insert((id.clone(), idem), env.seq);
                            }
                            Ok(WireReply::RoomPost(Posted {
                                room: id,
                                seq: env.seq,
                                mentions,
                                re: c.re,
                                org_id: None,
                                delivery_notice: None,
                            }))
                        }
                        RoomCommand::RoomLeave(_) => Ok(WireReply::RoomLeave(Ack)),
                        _ => Err(ApiError::Unavailable {
                            family: Family::Room,
                        }),
                    }
                }
                Routed::Board(BoardCommand::BoardEnsure(BoardEnsure { board, lanes })) => {
                    let mut g = harness.inner.lock().await;
                    g.boards.insert(board.clone());
                    g.commit(
                        StreamId::Board {
                            board: board.clone(),
                        },
                        me,
                        Event::Board(BoardEvent::Opened {
                            board: board.clone(),
                            lanes: lanes.clone().unwrap_or_default(),
                        }),
                        &harness.frame_tx,
                    );
                    Ok(WireReply::BoardEnsure(BoardInfo {
                        board,
                        lanes: lanes.unwrap_or_default(),
                        head: 1,
                    }))
                }
                Routed::Read(ReadCommand::Read(r)) => {
                    if matches!(r.stream, StreamId::Room { .. }) {
                        let up = harness.inner.lock().await.on_next_room_read.take();
                        if let Some(up) = up {
                            harness.bridge.handle_up(up);
                        }
                    }
                    let mut g = harness.inner.lock().await;
                    if matches!(r.stream, StreamId::Wave { .. }) && g.fail_next_wave_reads > 0 {
                        g.fail_next_wave_reads -= 1;
                        return Err(ApiError::Internal(
                            "injected wave stream read failure".into(),
                        ));
                    }
                    let limit = r.limit.unwrap_or(200) as usize;
                    let entries: Vec<Envelope> = g
                        .entries
                        .get(&r.stream)
                        .into_iter()
                        .flatten()
                        .filter(|e| e.seq > r.after)
                        .take(limit)
                        .cloned()
                        .collect();
                    let total_count = entries.len();
                    let last = entries.last().map_or(r.after, |e| e.seq);
                    Ok(WireReply::Read(Page {
                        entries,
                        cursor: Cursor::default().with(r.stream, last),
                        timed_out: false,
                        total_count,
                        truncated: false,
                    }))
                }
                Routed::Read(ReadCommand::ThreadPage(t)) => {
                    let limit = t.limit.unwrap_or(100);
                    Ok(WireReply::ThreadPage(
                        harness
                            .bridge
                            .page(&t.wave, &t.role, t.after, limit)
                            .await?,
                    ))
                }
                Routed::Read(ReadCommand::Wait(w)) => {
                    let (wtx, mut wrx) = mpsc::unbounded_channel();
                    let target_room = match &w.interest {
                        Interest::Room { room } => Some(room.resolve(&me)?),
                        _ => None,
                    };
                    {
                        let mut g = harness.inner.lock().await;
                        if let Some(room_id) = &target_room {
                            let stream = StreamId::Room {
                                room: room_id.clone(),
                            };
                            let since = w.after.at(&stream);
                            if let Some(log) = g.entries.get(&stream) {
                                let catchup: Vec<Envelope> =
                                    log.iter().filter(|e| e.seq > since).cloned().collect();
                                if !catchup.is_empty() {
                                    let total_count = catchup.len();
                                    let last = catchup.last().unwrap().seq;
                                    return Ok(WireReply::Wait(Page {
                                        entries: catchup,
                                        cursor: w.after.with(stream, last),
                                        timed_out: false,
                                        total_count,
                                        truncated: false,
                                    }));
                                }
                            }
                        }
                        g.waiters.push(wtx);
                    }
                    let deadline = Duration::from_millis(w.timeout_ms.unwrap_or(5_000));
                    loop {
                        match tokio::time::timeout(deadline, wrx.recv()).await {
                            Ok(Some(env)) => {
                                if let Some(room_id) = &target_room
                                    && env.stream
                                        == (StreamId::Room {
                                            room: room_id.clone(),
                                        })
                                {
                                    let cursor = w.after.clone().with(env.stream.clone(), env.seq);
                                    return Ok(WireReply::Wait(Page {
                                        entries: vec![env],
                                        cursor,
                                        timed_out: false,
                                        total_count: 1,
                                        truncated: false,
                                    }));
                                }
                            }
                            _ => {
                                return Ok(WireReply::Wait(Page {
                                    entries: vec![],
                                    cursor: w.after,
                                    timed_out: true,
                                    total_count: 0,
                                    truncated: false,
                                }));
                            }
                        }
                    }
                }
                _ => Err(ApiError::Unavailable {
                    family: Family::Mail,
                }),
            }
        }
    }

    fn watch(
        &self,
        interest: Interest,
        _from: Cursor,
    ) -> impl Future<Output = Result<FrameStream, ApiError>> + Send {
        let bridge = self.harness.bridge.clone();
        async move {
            match interest {
                Interest::Agent { wave, role }
                | Interest::Stage {
                    target: StageTarget::Agent { wave, role },
                } => bridge.live(&wave, &role).await,
                _ => Err(ApiError::Unavailable {
                    family: Family::Read,
                }),
            }
        }
    }
}

#[derive(Default)]
struct MockPluginLedger {
    ops: Vec<String>,
    kv: HashMap<String, String>,
    runtime_active: BTreeSet<String>,
    fail_next_retire: bool,
    spawned_args: Vec<serde_json::Value>,
    sends: Vec<(String, String, String)>,
    resolves: Vec<(String, String, serde_json::Value)>,
    watched: BTreeSet<String>,
    tool_results: Vec<(String, bool, String)>,
    events_by_thread: HashMap<String, Vec<serde_json::Value>>,
    events_page_calls: Vec<(Option<u64>, Option<u64>, u32, Option<protocol::EventsOrder>)>,
}

#[tokio::test]
async fn loopback_bb_plugin_e2e_spawn_resolve_doorbell_lease_cancel_reconnect_and_stop_before_archive()
 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let token = "tok_secret_pr3";

    let ledger = Arc::new(Mutex::new(MockPluginLedger::default()));
    let (push_up_tx, push_up_rx) = mpsc::unbounded_channel::<protocol::Up>();
    let (reload_tx, reload_rx) = mpsc::unbounded_channel::<()>();
    let (unwatch_notify_tx, mut unwatch_notify_rx) = mpsc::unbounded_channel::<String>();

    let server_ledger = ledger.clone();
    let server_task = tokio::spawn(async move {
        let mut push_up_rx = push_up_rx;
        let mut reload_rx = reload_rx;
        while let Ok((tcp, _)) = listener.accept().await {
            let Ok(ws) = ws::WsConn::accept(tcp, token).await else {
                continue;
            };
            let (mut ws_reader, mut ws_writer) = ws.into_split();
            if ws_writer
                .send_text(
                    &serde_json::to_string(&protocol::Up::Hello {
                        plugin_version: "0.1.0".into(),
                        sdk_version: "0.6.132".into(),
                    })
                    .unwrap(),
                )
                .await
                .is_err()
            {
                continue;
            }

            loop {
                tokio::select! {
                    Some(()) = reload_rx.recv() => {
                        let _ = ws_writer.send_close(1012, "plugin reload").await;
                        break;
                    }
                    Some(up) = push_up_rx.recv() => {
                        if ws_writer.send_text(&serde_json::to_string(&up).unwrap()).await.is_err() {
                            break;
                        }
                    }
                    inbound = ws_reader.recv() => {
                        let Ok(Some(ws::WsInbound::Text(raw))) = inbound else { break };
                        let down: protocol::Down = serde_json::from_str(&raw).unwrap();
                        let mut st = server_ledger.lock().await;
                        match down {
                            protocol::Down::FindByMeta { req_id, meta } => {
                                let key = format!("spawn:{}/{}/{}", meta.wave_id, meta.role, meta.attempt);
                                let found = st.kv.get(&key).cloned();
                                let reply = protocol::Up::Result {
                                    req_id,
                                    ok: true,
                                    value: serde_json::json!({ "thread_id": found }),
                                };
                                ws_writer.send_text(&serde_json::to_string(&reply).unwrap()).await.unwrap();
                            }
                            protocol::Down::Spawn { req_id, args } => {
                                st.spawned_args.push(args.clone());
                                let meta: protocol::WaveMeta =
                                    serde_json::from_value(args["pluginMetadata"]["rexWave"].clone()).unwrap();
                                let tid = format!("th_{}_{}", meta.wave_id, meta.role);
                                let key = format!("spawn:{}/{}/{}", meta.wave_id, meta.role, meta.attempt);
                                st.kv.insert(key, tid.clone());
                                st.runtime_active.insert(tid.clone());
                                st.ops.push(format!("spawn:{tid}"));
                                st.events_by_thread.insert(
                                    tid.clone(),
                                    vec![
                                        serde_json::json!({
                                            "seq": 1,
                                            "createdAt": 1001,
                                            "type": "turn/started",
                                            "data": {}
                                        }),
                                        serde_json::json!({
                                            "seq": 2,
                                            "createdAt": 1002,
                                            "type": "item/completed",
                                            "data": { "item": { "type": "agentMessage", "text": "Checking slice" } }
                                        }),
                                    ],
                                );
                                let reply = protocol::Up::Result {
                                    req_id,
                                    ok: true,
                                    value: serde_json::json!({ "thread_id": tid }),
                                };
                                ws_writer.send_text(&serde_json::to_string(&reply).unwrap()).await.unwrap();
                            }
                            protocol::Down::Send { req_id, thread_id, mode, text } => {
                                st.ops.push(format!("send:{thread_id}:{mode}"));
                                st.sends.push((thread_id, mode, text));
                                let reply = protocol::Up::Result {
                                    req_id,
                                    ok: true,
                                    value: serde_json::json!({ "delivery": "sent" }),
                                };
                                ws_writer.send_text(&serde_json::to_string(&reply).unwrap()).await.unwrap();
                            }
                            protocol::Down::Resolve { req_id, thread_id, interaction_id, resolution } => {
                                st.ops.push(format!("resolve:{thread_id}:{interaction_id}"));
                                st.resolves.push((thread_id, interaction_id, resolution));
                                let reply = protocol::Up::Result { req_id, ok: true, value: serde_json::Value::Null };
                                ws_writer.send_text(&serde_json::to_string(&reply).unwrap()).await.unwrap();
                            }
                            protocol::Down::Retire { req_id, thread_id } => {
                                if st.fail_next_retire {
                                    st.fail_next_retire = false;
                                    let reply = protocol::Up::Result {
                                        req_id,
                                        ok: false,
                                        value: serde_json::Value::String("thread remained stopping".into()),
                                    };
                                    ws_writer.send_text(&serde_json::to_string(&reply).unwrap()).await.unwrap();
                                    continue;
                                }
                                st.runtime_active.remove(&thread_id);
                                st.ops.push(format!("stop:{thread_id}"));
                                assert!(!st.runtime_active.contains(&thread_id));
                                st.ops.push(format!("archive:{thread_id}"));
                                let reply = protocol::Up::Result { req_id, ok: true, value: serde_json::Value::Null };
                                ws_writer.send_text(&serde_json::to_string(&reply).unwrap()).await.unwrap();
                            }
                            protocol::Down::EventsPage {
                                req_id,
                                thread_id,
                                after_seq,
                                before_seq,
                                limit,
                                order,
                            } => {
                                st.events_page_calls.push((after_seq, before_seq, limit, order));
                                let mut rows: Vec<serde_json::Value> = st
                                    .events_by_thread
                                    .get(&thread_id)
                                    .cloned()
                                    .unwrap_or_default()
                                    .into_iter()
                                    .filter(|r| {
                                        let s = r["seq"].as_u64().unwrap_or(0);
                                        after_seq.is_none_or(|a| s > a)
                                            && before_seq.is_none_or(|b| s < b)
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
                                ws_writer.send_text(&serde_json::to_string(&reply).unwrap()).await.unwrap();
                            }
                            protocol::Down::ThreadContext { req_id, .. } => {
                                let reply = protocol::Up::Result {
                                    req_id,
                                    ok: true,
                                    value: serde_json::json!({
                                        "used_tokens": 24_000,
                                        "model_context_window": 200_000,
                                        "estimated": false,
                                        "auto_compact_at_tokens": 160_000,
                                        "cost_usd": 0.18,
                                        "categories": [
                                            { "id": "messages", "label": "Messages", "kind": "used", "tokens": 24_000 }
                                        ]
                                    }),
                                };
                                ws_writer.send_text(&serde_json::to_string(&reply).unwrap()).await.unwrap();
                            }
                            protocol::Down::WatchThread { thread_id, .. } => {
                                st.ops.push(format!("watch:{thread_id}"));
                                st.watched.insert(thread_id);
                            }
                            protocol::Down::UnwatchThread { thread_id } => {
                                st.ops.push(format!("unwatch:{thread_id}"));
                                st.watched.remove(&thread_id);
                                let _ = unwatch_notify_tx.send(thread_id);
                            }
                            protocol::Down::ToolResult { call_id, ok, text } => {
                                st.tool_results.push((call_id, ok, text));
                            }
                            protocol::Down::Push { title, body } => {
                                st.ops.push(format!("push:{title}:{body}"));
                            }
                        }
                    }
                }
            }
        }
    });

    let bridge = BbBridge::new(BridgeConfig {
        url: format!("ws://{addr}/api/v1/plugins/rex-wave/http/bridge"),
        token: token.into(),
    });
    let (harness, mut frame_rx) = LoopbackHarness::new(bridge.clone());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let bridge_runner = tokio::spawn({
        let bridge = bridge.clone();
        let harness = harness.clone();
        async move { bridge.run_until(harness, shutdown_rx).await }
    });

    let mut conductor = WaveConductor::new(BbHost(bridge.clone()));
    let sys_conductor = harness.client(Principal::System {
        part: SystemPart::WaveConductor,
    });
    conductor
        .handle_frame(
            Frame::CaughtUp {
                cursor: Cursor::default(),
            },
            &sys_conductor,
        )
        .await
        .unwrap();

    let conductor_task = tokio::spawn(async move {
        while let Some(env) = frame_rx.recv().await {
            let _ = conductor
                .handle_frame(Frame::Committed(env), &sys_conductor)
                .await;
        }
    });

    let op = harness.client(Principal::Operator {
        seat: SeatName::parse("owner").unwrap(),
    });
    let wave = WaveSlug::parse("auth").unwrap();
    let role = RoleName::parse("verifier").unwrap();
    let spec = WaveSpec {
        slug: wave.clone(),
        project: BbProjectId::parse("proj_demo_main").unwrap(),
        goal: Body::parse("Verify OAuth refresh").unwrap(),
        defaults: AgentSpec {
            provider: ProviderId::parse("codex").unwrap(),
            model: Some(ModelId::parse("gpt-6.1-sol").unwrap()),
            account: None,
            reasoning: Some("xhigh".into()),
            service_tier: None,
            permission: PermissionMode::AcceptEdits,
            workspace: Workspace::ManagedWorktree {
                base: BaseBranch::Default,
            },
        },
        output_dir: None,
        workers: vec![WorkerSpec {
            role: role.clone(),
            brief: Body::parse("Audit token rotation").unwrap(),
            agent: None,
            output_dir: None,
            writes: Vec::new(),
            return_schema: None,
        }],
    };

    let started = op
        .call(WaveStart {
            spec,
            idem: None,
            config_defaults: Default::default(),
        })
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let snap = op.call(WaveView { wave: wave.clone() }).await.unwrap();
            if matches!(&snap.workers[0].2, WorkerPhase::Live { thread, .. } if thread.as_str() == "th_auth_verifier") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("worker spawned over real loopback RFC 6455 bridge");

    {
        let st = ledger.lock().await;
        assert_eq!(st.spawned_args.len(), 1);
        assert_eq!(st.spawned_args[0]["environment"]["type"], "host");
        assert_eq!(
            st.spawned_args[0]["environment"]["workspace"]["type"],
            "managed-worktree"
        );
        assert_eq!(
            st.spawned_args[0]["pluginMetadata"]["rexWave"]["role"],
            "verifier"
        );
    }

    let idempotent_tid = BbHost(bridge.clone())
        .spawn(SpawnRequest {
            wave: wave.clone(),
            role: role.clone(),
            attempt: 1,
            project: BbProjectId::parse("proj_demo_main").unwrap(),
            agent: AgentSpec {
                provider: ProviderId::parse("codex").unwrap(),
                model: Some(ModelId::parse("gpt-6.1-sol").unwrap()),
                account: None,
                reasoning: None,
                service_tier: None,
                permission: PermissionMode::AcceptEdits,
                workspace: Workspace::ProjectDefault,
            },
            room: started.room.clone(),
            prompt: Body::parse("retry").unwrap(),
            title: "[auth] @verifier".into(),
            run_stamp: "auth:verifier:attempt-1:seq-1".into(),
            output_dir: None,
            writes: Vec::new(),
            return_schema: None,
        })
        .await
        .unwrap();
    assert_eq!(idempotent_tid.as_str(), "th_auth_verifier");
    assert_eq!(
        ledger.lock().await.spawned_args.len(),
        1,
        "FindByMeta prevented duplicate spawn"
    );

    push_up_tx
        .send(protocol::Up::Interaction {
            thread_id: "th_auth_verifier".into(),
            meta: None,
            interaction: serde_json::json!({
                "id": "int_8f2",
                "payload": {
                    "kind": "approval",
                    "reason": "Run integration suite"
                }
            }),
            sequence: None,
        })
        .unwrap();

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let snap = op.call(WaveView { wave: wave.clone() }).await.unwrap();
            if matches!(&snap.workers[0].2, WorkerPhase::Live { activity: Activity::Blocked { interaction }, .. } if interaction.id.as_str() == "int_8f2") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("worker entered Blocked state on interaction.pending");

    op.call(WaveResolve {
        wave: wave.clone(),
        role: role.clone(),
        interaction: BbInteractionId::parse("int_8f2").unwrap(),
        resolution: InteractionResolution::AllowOnce {
            granted_permissions: None,
        },
    })
    .await
    .unwrap();

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if !ledger.lock().await.resolves.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("wave_resolve forwarded to BB interactions.resolve");
    assert_eq!(
        ledger.lock().await.resolves[0],
        (
            "th_auth_verifier".into(),
            "int_8f2".into(),
            serde_json::json!({ "decision": "allow_once", "grantedPermissions": null }),
        )
    );

    push_up_tx
        .send(protocol::Up::ToolCall {
            call_id: "call_wait_1".into(),
            thread_id: "th_auth_verifier".into(),
            project_id: "proj_demo_main".into(),
            meta: None,
            tool: "wait".into(),
            args: serde_json::to_value(Wait::room(started.room.clone(), Seq(4), false)).unwrap(),
        })
        .unwrap();

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let snap = op.call(WaveView { wave: wave.clone() }).await.unwrap();
            if matches!(
                &snap.workers[0].2,
                WorkerPhase::Live {
                    activity: Activity::Parked { .. },
                    ..
                }
            ) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("worker entered Parked state during rex_wait");

    op.call(RoomPost {
        room: RoomRef::Id {
            id: started.room.clone(),
        },
        body: Body::parse("@verifier slice A ready").unwrap(),
        re: None,
        after: None,
        labels: Vec::new(),
        task: None,
        idem: None,
        origin: Default::default(),
    })
    .await
    .unwrap();

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if ledger
                .lock()
                .await
                .tool_results
                .iter()
                .any(|(id, ok, _)| id == "call_wait_1" && *ok)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("rex_wait woke and returned catch-up slice");
    assert!(
        ledger.lock().await.sends.is_empty(),
        "Parked worker woke via ReadSide with zero doorbell sends"
    );

    push_up_tx
        .send(protocol::Up::Interaction {
            thread_id: "th_auth_verifier".into(),
            meta: None,
            interaction: serde_json::json!({
                "id": "int_perm_2",
                "payload": {
                    "kind": "approval",
                    "reason": "Run check"
                }
            }),
            sequence: None,
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let snap = op.call(WaveView { wave: wave.clone() }).await.unwrap();
            if matches!(
                &snap.workers[0].2,
                WorkerPhase::Live {
                    activity: Activity::Blocked { interaction },
                    ..
                } if interaction.id.as_str() == "int_perm_2"
            ) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("worker entered Blocked state on int_perm_2");

    {
        let mut st = ledger.lock().await;
        st.events_page_calls.clear();
        let list = st.events_by_thread.get_mut("th_auth_verifier").unwrap();
        for seq in 3..=249u64 {
            list.push(serde_json::json!({
                "seq": seq,
                "createdAt": 1000 + seq,
                "type": "turn/started",
                "data": {}
            }));
        }
    }
    bridge.observe_wave_event(
        wave.clone(),
        WaveEvent::WorkerRequested {
            role: role.clone(),
            agent: AgentSpec {
                provider: ProviderId::parse("codex").unwrap(),
                model: Some(ModelId::parse("gpt-6.1-sol").unwrap()),
                account: None,
                reasoning: None,
                service_tier: None,
                permission: PermissionMode::AcceptEdits,
                workspace: Workspace::ProjectDefault,
            },
            brief: Body::parse("verify").unwrap(),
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
                thread: BbThreadId::parse("th_auth_verifier").unwrap(),
            },
        },
    );
    bridge.observe_wave_event(
        wave.clone(),
        WaveEvent::WorkerObserved {
            role: role.clone(),
            observation: Observation::activity(Activity::Blocked {
                interaction: PendingInteraction {
                    id: BbInteractionId::parse("int_perm_2").unwrap(),
                    kind: InteractionKind::Permission,
                    summary: "Run check".into(),
                },
            }),
        },
    );
    bridge.reconcile_live_workers().await;
    {
        let calls = &ledger.lock().await.events_page_calls;
        assert_eq!(
            calls.len(),
            2,
            "cold reconcile paged descending through 249 rows to reach thread origin"
        );
        assert!(
            calls
                .iter()
                .all(|c| c.3 == Some(protocol::EventsOrder::Desc))
        );
    }
    let still_blocked = op.call(WaveView { wave: wave.clone() }).await.unwrap();
    assert!(
        matches!(
            &still_blocked.workers[0].2,
            WorkerPhase::Live {
                activity: Activity::Blocked { interaction },
                ..
            } if interaction.id.as_str() == "int_perm_2"
        ),
        "trailing turn/started during reconcile must never overwrite Blocked"
    );

    {
        let mut st = ledger.lock().await;
        st.events_by_thread
            .get_mut("th_auth_verifier")
            .unwrap()
            .push(serde_json::json!({
                "seq": 250,
                "createdAt": 1250,
                "type": "turn/completed",
                "data": {}
            }));
    }
    reload_tx.send(()).unwrap();

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let snap = op.call(WaveView { wave: wave.clone() }).await.unwrap();
            if matches!(
                &snap.workers[0].2,
                WorkerPhase::Live {
                    activity: Activity::Idle,
                    ..
                }
            ) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("reconnect cleared Blocked to Idle once turn/completed arrived");

    op.call(RoomPost {
        room: RoomRef::Id {
            id: started.room.clone(),
        },
        body: Body::parse("@verifier check #4").unwrap(),
        re: None,
        after: None,
        labels: Vec::new(),
        task: None,
        idem: None,
        origin: Default::default(),
    })
    .await
    .unwrap();

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if !ledger.lock().await.sends.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("idle @mention rang send(auto) doorbell");
    {
        let st = ledger.lock().await;
        assert_eq!(st.sends[0].0, "th_auth_verifier");
        assert_eq!(st.sends[0].1, "auto");
        assert!(st.sends[0].2.contains("@verifier check #4"));
    }

    let page = op
        .call(ThreadPage {
            wave: wave.clone(),
            role: role.clone(),
            after: Some(BbSeq(248)),
            limit: Some(50),
        })
        .await
        .unwrap();
    assert_eq!(page.events.len(), 2);
    assert_eq!(page.usage.as_ref().unwrap().used_tokens, 24_000);
    assert_eq!(page.usage.as_ref().unwrap().cost_usd, Some(0.18));

    let mut live_rx = bridge.open_live_channel(&wave, &role).await.unwrap();
    let stage_stream = op
        .watch(
            Interest::Stage {
                target: StageTarget::Agent {
                    wave: wave.clone(),
                    role: role.clone(),
                },
            },
            Cursor::live(),
        )
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if ledger.lock().await.watched.contains("th_auth_verifier") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("WatchThread sent on AgentInspector lease open");

    {
        let mut st = ledger.lock().await;
        st.events_by_thread
            .get_mut("th_auth_verifier")
            .unwrap()
            .push(serde_json::json!({
                "seq": 251,
                "createdAt": 1251,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "Slice #4 looks clean" } }
            }));
    }
    push_up_tx
        .send(protocol::Up::ThreadEvents {
            thread_id: "th_auth_verifier".into(),
            sequence: 251,
        })
        .unwrap();

    let live_frame = tokio::time::timeout(Duration::from_secs(2), live_rx.recv())
        .await
        .expect("received live agent frame")
        .unwrap()
        .unwrap();
    assert!(matches!(
        live_frame,
        Frame::Agent { event: AgentEvent { seq: HostSeq(251), kind: AgentEventKind::AssistantText { ref text }, .. }, .. }
            if text == "Slice #4 looks clean"
    ));

    drop(live_rx);
    drop(stage_stream);

    let unwatched = tokio::time::timeout(Duration::from_secs(2), unwatch_notify_rx.recv())
        .await
        .expect("dropping AgentInspector watch leases immediately sent UnwatchThread")
        .unwrap();
    assert_eq!(unwatched, "th_auth_verifier");

    ledger.lock().await.ops.clear();
    ledger.lock().await.fail_next_retire = true;
    op.call(WaveFinish {
        wave: wave.clone(),
        outcome: WaveOutcome::Completed {
            summary: Body::parse("Verified").unwrap(),
        },
        allow_incomplete: false,
    })
    .await
    .unwrap();

    tokio::time::sleep(Duration::from_millis(40)).await;
    let mid_snap = op.call(WaveView { wave: wave.clone() }).await.unwrap();
    assert!(
        matches!(&mid_snap.workers[0].2, WorkerPhase::Retiring { .. }),
        "rejected retire leaves worker Retiring until retry succeeds"
    );

    op.call(RoomPost {
        room: RoomRef::Id { id: started.room },
        body: Body::parse("nudge dirty reconcile").unwrap(),
        re: None,
        after: None,
        labels: Vec::new(),
        task: None,
        idem: None,
        origin: Default::default(),
    })
    .await
    .unwrap();

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let snap = op.call(WaveView { wave: wave.clone() }).await.unwrap();
            if matches!(&snap.workers[0].2, WorkerPhase::Retired { thread: Some(t), .. } if t.as_str() == "th_auth_verifier") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("worker retired cleanly on retry");

    assert_eq!(
        ledger.lock().await.ops,
        vec!["stop:th_auth_verifier", "archive:th_auth_verifier"],
        "stop executed and deactivated runtime before archive"
    );

    let _ = shutdown_tx.send(true);
    let _ = bridge_runner.await;
    conductor_task.abort();
    server_task.abort();
}

#[test]
fn extract_unposted_final_turn_picks_final_message_skips_room_posts_and_ignores_failures() {
    let unposted_rows = vec![
        serde_json::json!({ "seq": 10, "createdAt": 1000, "type": "turn/started", "data": {} }),
        serde_json::json!({
            "seq": 11,
            "createdAt": 1010,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "Reading files first..." } }
        }),
        serde_json::json!({
            "seq": 12,
            "createdAt": 1020,
            "type": "item/completed",
            "data": { "item": { "type": "commandExecution", "command": "cargo test", "status": "completed" } }
        }),
        serde_json::json!({
            "seq": 13,
            "createdAt": 1030,
            "type": "item/agentMessage/delta",
            "data": { "delta": "partial" }
        }),
        serde_json::json!({
            "seq": 14,
            "createdAt": 1040,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "Final audit: 0 regressions." } }
        }),
        serde_json::json!({
            "seq": 15,
            "createdAt": 1050,
            "type": "turn/completed",
            "data": { "status": "completed" }
        }),
        serde_json::json!({ "seq": 16, "createdAt": 1060, "type": "turn/started", "data": {} }),
        serde_json::json!({
            "seq": 17,
            "createdAt": 1070,
            "type": "item/agentMessage/delta",
            "data": { "delta": "queued next turn..." }
        }),
    ];
    let mut desc = unposted_rows.clone();
    desc.reverse();
    let extracted = extract_unposted_final_turn(&desc).expect("final turn extracted");
    assert_eq!(extracted.anchor, "e15");
    assert_eq!(extracted.turn_start_seq, Some(10));
    assert_eq!(extracted.turn_end_seq, 15);
    assert_eq!(extracted.turn_start_at, 1000);
    assert_eq!(extracted.text, "Final audit: 0 regressions.");

    let posted_rows = vec![
        serde_json::json!({ "seq": 20, "createdAt": 2000, "type": "turn/started", "data": {} }),
        serde_json::json!({
            "seq": 21,
            "createdAt": 2010,
            "type": "item/completed",
            "data": {
                "item": {
                    "type": "toolCall",
                    "tool": "rex_room_post",
                    "status": "completed",
                    "arguments": { "room": { "ref": "channel", "name": "wave-w1" } }
                }
            }
        }),
        serde_json::json!({
            "seq": 22,
            "createdAt": 2020,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "Posted the review to @dave." } }
        }),
        serde_json::json!({ "seq": 23, "createdAt": 2030, "type": "turn/completed", "data": {} }),
    ];
    assert_eq!(
        extract_unposted_final_turn(&posted_rows),
        None,
        "turn that already called rex_room_post to channel is not mirrored"
    );

    let failed_rows = vec![
        serde_json::json!({ "seq": 30, "createdAt": 3000, "type": "turn/started", "data": {} }),
        serde_json::json!({
            "seq": 31,
            "createdAt": 3010,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "Halfway through..." } }
        }),
        serde_json::json!({
            "seq": 32,
            "createdAt": 3020,
            "type": "turn/completed",
            "data": { "status": "failed" }
        }),
    ];
    assert_eq!(extract_unposted_final_turn(&failed_rows), None);
}

#[test]
fn local_bb_project_cache_loads_cleanly_with_offline_fallback() {
    let unique = format!(
        "rex-bb-cache-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let dir = std::env::temp_dir().join(unique);
    std::fs::create_dir_all(&dir).unwrap();

    assert!(
        load_bb_projects_from_dir(&dir).is_empty(),
        "missing cache files fall back cleanly to empty map"
    );

    std::fs::write(
        dir.join("projects.json"),
        r#"[{"id":"proj_demo_alpha","name":"demo-work"},{"id":"proj_demo_beta","name":"demo-house"}]"#,
    )
    .unwrap();
    let loaded = load_bb_projects_from_dir(&dir);
    assert_eq!(
        loaded
            .get(&BbProjectId::parse("proj_demo_alpha").unwrap())
            .map(String::as_str),
        Some("demo-work")
    );
    assert_eq!(
        loaded
            .get(&BbProjectId::parse("proj_demo_beta").unwrap())
            .map(String::as_str),
        Some("demo-house")
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn final_turn_mirroring_three_turn_sequence_and_project_names_work_end_to_end() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let token = "tok_mirror_e2e";

    let events_by_thread: Arc<Mutex<HashMap<String, Vec<serde_json::Value>>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let spawned_envs: Arc<Mutex<Vec<serde_json::Value>>> = Arc::new(Mutex::new(Vec::new()));
    let sends: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let (push_up_tx, mut push_up_rx) = mpsc::unbounded_channel::<protocol::Up>();

    let srv_events = events_by_thread.clone();
    let srv_envs = spawned_envs.clone();
    let srv_sends = sends.clone();
    let server_task = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let ws = ws::WsConn::accept(tcp, token).await.unwrap();
        let (mut ws_reader, mut ws_writer) = ws.into_split();
        ws_writer
            .send_text(
                &serde_json::to_string(&protocol::Up::Hello {
                    plugin_version: "0.1.0".into(),
                    sdk_version: "0.6.132".into(),
                })
                .unwrap(),
            )
            .await
            .unwrap();

        loop {
            tokio::select! {
                Some(up) = push_up_rx.recv() => {
                    if ws_writer.send_text(&serde_json::to_string(&up).unwrap()).await.is_err() {
                        break;
                    }
                }
                inbound = ws_reader.recv() => {
                    let Ok(Some(ws::WsInbound::Text(raw))) = inbound else { break };
                    let down: protocol::Down = serde_json::from_str(&raw).unwrap();
                    match down {
                        protocol::Down::FindByMeta { req_id, .. } => {
                            let reply = protocol::Up::Result {
                                req_id,
                                ok: true,
                                value: serde_json::json!({ "thread_id": null }),
                            };
                            let _ = ws_writer.send_text(&serde_json::to_string(&reply).unwrap()).await;
                        }
                        protocol::Down::Spawn { req_id, args } => {
                            srv_envs.lock().await.push(args["environment"].clone());
                            let role = args["pluginMetadata"]["rexWave"]["role"].as_str().unwrap();
                            let tid = format!("th_mirror_{role}");
                            let reply = protocol::Up::Result {
                                req_id,
                                ok: true,
                                value: serde_json::json!({ "thread_id": tid }),
                            };
                            let _ = ws_writer.send_text(&serde_json::to_string(&reply).unwrap()).await;
                        }
                        protocol::Down::EventsPage { req_id, thread_id, order, .. } => {
                            let mut rows = srv_events
                                .lock()
                                .await
                                .get(&thread_id)
                                .cloned()
                                .unwrap_or_default();
                            if order == Some(protocol::EventsOrder::Desc) {
                                rows.reverse();
                            }
                            let reply = protocol::Up::Result {
                                req_id,
                                ok: true,
                                value: serde_json::Value::Array(rows),
                            };
                            let _ = ws_writer.send_text(&serde_json::to_string(&reply).unwrap()).await;
                        }
                        protocol::Down::Send { req_id, thread_id, .. } => {
                            srv_sends.lock().await.push(thread_id);
                            let reply = protocol::Up::Result {
                                req_id,
                                ok: true,
                                value: serde_json::json!({ "delivery": "sent" }),
                            };
                            let _ = ws_writer.send_text(&serde_json::to_string(&reply).unwrap()).await;
                        }
                        protocol::Down::ToolResult { .. } => {}
                        _ => {}
                    }
                }
            }
        }
    });

    let tmp_dir = std::env::temp_dir().join(format!("rex-bb-mirror-{}", std::process::id()));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    std::fs::write(
        tmp_dir.join("projects.json"),
        r#"[{"id":"proj_demo_alpha","name":"demo-work"}]"#,
    )
    .unwrap();

    let bridge = BbBridge::with_data_dir(
        BridgeConfig {
            url: format!("ws://{addr}/bridge"),
            token: token.into(),
        },
        Some(tmp_dir.clone()),
    );
    let (harness, mut frame_rx) = LoopbackHarness::new(bridge.clone());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let bridge_runner = tokio::spawn({
        let bridge = bridge.clone();
        let harness = harness.clone();
        async move { bridge.run_until(harness, shutdown_rx).await }
    });

    let sys_conductor = harness.client(Principal::System {
        part: SystemPart::WaveConductor,
    });
    let mut conductor = WaveConductor::new(BbHost(bridge.clone()));
    conductor
        .handle_frame(
            Frame::CaughtUp {
                cursor: Cursor::default(),
            },
            &sys_conductor,
        )
        .await
        .unwrap();
    let conductor_task = tokio::spawn(async move {
        while let Some(env) = frame_rx.recv().await {
            let _ = conductor
                .handle_frame(Frame::Committed(env), &sys_conductor)
                .await;
        }
    });

    let op = harness.client(Principal::Operator {
        seat: SeatName::parse("dave").unwrap(),
    });
    let project = BbProjectId::parse("proj_demo_alpha").unwrap();
    let wave = WaveSlug::parse("demo-r2").unwrap();
    let role = RoleName::parse("council-claude").unwrap();
    let peer_role = RoleName::parse("council-gpt").unwrap();

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let names = bridge.project_names().unwrap().borrow().clone();
            if names.get(&project).map(String::as_str) == Some("demo-work") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("local BB cache populated human project name asynchronously");

    let started = op
        .call(WaveStart {
            spec: WaveSpec {
                slug: wave.clone(),
                project: project.clone(),
                goal: Body::parse("Review spec").unwrap(),
                defaults: AgentSpec {
                    provider: ProviderId::parse("claude-code").unwrap(),
                    model: Some(ModelId::parse("claude-opus-5-5").unwrap()),
                    account: None,
                    reasoning: None,
                    service_tier: None,
                    permission: PermissionMode::Full,
                    workspace: Workspace::ManagedWorktree {
                        base: BaseBranch::Default,
                    },
                },
                output_dir: None,
                workers: vec![
                    WorkerSpec {
                        role: role.clone(),
                        brief: Body::parse("Audit spec").unwrap(),
                        agent: None,
                        output_dir: None,
                        writes: Vec::new(),
                        return_schema: None,
                    },
                    WorkerSpec {
                        role: peer_role.clone(),
                        brief: Body::parse("Audit concurrency").unwrap(),
                        agent: None,
                        output_dir: None,
                        writes: Vec::new(),
                        return_schema: None,
                    },
                ],
            },
            idem: None,
            config_defaults: Default::default(),
        })
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let snap = op.call(WaveView { wave: wave.clone() }).await.unwrap();
            if snap
                .workers
                .iter()
                .all(|(_, _, p)| matches!(p, WorkerPhase::Live { .. }))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("workers spawned");

    {
        let envs = spawned_envs.lock().await;
        assert_eq!(envs[0]["type"], "host");
        assert!(envs[0].get("hostId").is_none());
        assert_eq!(envs[0]["workspace"]["type"], "managed-worktree");
    }

    let peer_meta = protocol::WaveMeta {
        wave_id: wave.to_string(),
        role: peer_role.to_string(),
        attempt: 1,
        room_id: serde_json::to_string(&started.room).unwrap(),
        run_stamp: None,
        output_dir: None,
        writes: Vec::new(),
        account: None,
    };
    push_up_tx
        .send(protocol::Up::Thread {
            signal: protocol::ThreadSignal::Idle,
            thread_id: "th_mirror_council-gpt".into(),
            project_id: project.to_string(),
            meta: Some(peer_meta),
            error: None,
            stop_reason: None,
            model: None,
            account: None,
            sequence: None,
            turn_id: None,
            request_id: None,
            input_accepted: None,
        })
        .unwrap();

    let meta = protocol::WaveMeta {
        wave_id: wave.to_string(),
        role: role.to_string(),
        attempt: 1,
        room_id: serde_json::to_string(&started.room).unwrap(),
        run_stamp: None,
        output_dir: None,
        writes: Vec::new(),
        account: None,
    };

    events_by_thread.lock().await.insert(
        "th_mirror_council-claude".into(),
        vec![
            serde_json::json!({ "seq": 1, "createdAt": 1_000, "type": "turn/started", "data": {} }),
            serde_json::json!({
                "seq": 2,
                "createdAt": 1_001,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "Checking files..." } }
            }),
            serde_json::json!({
                "seq": 3,
                "createdAt": 1_002,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "@dave Round 1 score: 8/10." } }
            }),
            serde_json::json!({ "seq": 4, "createdAt": 1_003, "type": "turn/completed", "data": { "status": "completed" } }),
        ],
    );
    for _ in 0..2 {
        push_up_tx
            .send(protocol::Up::Thread {
                signal: protocol::ThreadSignal::Idle,
                thread_id: "th_mirror_council-claude".into(),
                project_id: project.to_string(),
                meta: Some(meta.clone()),
                error: None,
                stop_reason: None,
                model: None,
                account: None,
                sequence: None,
                turn_id: None,
                request_id: None,
                input_accepted: None,
            })
            .unwrap();
    }

    let worker_p = Principal::Worker {
        wave: wave.clone(),
        role: role.clone(),
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let page = op
                .call(Read::stream(
                    StreamId::Room {
                        room: started.room.clone(),
                    },
                    Seq::ORIGIN,
                    Some(50),
                ))
                .await
                .unwrap();
            if page.entries.iter().any(|e| e.by == worker_p) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Turn 1 mirrored into wave room");

    let worker_client = harness.client(worker_p.clone());
    let explicit_t2 = worker_client
        .call(RoomPost {
            room: RoomRef::Id {
                id: started.room.clone(),
            },
            body: Body::parse("Explicit Turn 2 post").unwrap(),
            re: None,
            after: None,
            labels: Vec::new(),
            task: None,
            idem: None,
            origin: Default::default(),
        })
        .await
        .unwrap();
    let t2_start_at = 1_000 + explicit_t2.seq.0;
    {
        let mut map = events_by_thread.lock().await;
        let list = map.get_mut("th_mirror_council-claude").unwrap();
        list.push(serde_json::json!({ "seq": 5, "createdAt": t2_start_at, "type": "turn/started", "data": {} }));
        list.push(serde_json::json!({
            "seq": 7,
            "createdAt": t2_start_at + 1,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "Ack: posted Turn 2." } }
        }));
        list.push(serde_json::json!({ "seq": 8, "createdAt": t2_start_at + 2, "type": "turn/completed", "data": { "status": "completed" } }));
    }
    push_up_tx
        .send(protocol::Up::Thread {
            signal: protocol::ThreadSignal::Idle,
            thread_id: "th_mirror_council-claude".into(),
            project_id: project.to_string(),
            meta: Some(meta.clone()),
            error: None,
            stop_reason: None,
            model: None,
            account: None,
            sequence: None,
            turn_id: None,
            request_id: None,
            input_accepted: None,
        })
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    let fresh_bridge = BbBridge::with_data_dir(
        BridgeConfig {
            url: format!("ws://{addr}/bridge"),
            token: token.into(),
        },
        None,
    );
    let _ = fresh_bridge.backend.set(Arc::new(harness.clone()));
    let t3_rows = vec![
        serde_json::json!({ "seq": 9, "createdAt": t2_start_at + 10, "type": "turn/started", "data": {} }),
        serde_json::json!({
            "seq": 10,
            "createdAt": t2_start_at + 11,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "@council-gpt @dave Turn 3 unposted addendum." } }
        }),
        serde_json::json!({ "seq": 11, "createdAt": t2_start_at + 12, "type": "turn/completed", "data": { "status": "completed" } }),
    ];
    sends.lock().await.clear();
    fresh_bridge
        .mirror_completed_turn_from_rows(
            &wave,
            &role,
            &BbThreadId::parse("th_mirror_council-claude").unwrap(),
            &t3_rows,
        )
        .await;

    let t3_posts = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let page = op
                .call(Read::stream(
                    StreamId::Room {
                        room: started.room.clone(),
                    },
                    Seq::ORIGIN,
                    Some(50),
                ))
                .await
                .unwrap();
            let posts: Vec<String> = page
                .entries
                .iter()
                .filter(|e| e.by == worker_p)
                .filter_map(|e| match &e.event {
                    Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str().to_owned()),
                    _ => None,
                })
                .collect();
            if posts.len() == 3 {
                break posts;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Turn 3 unposted deliverable mirrored after Turn 2 tool post");

    assert_eq!(
        t3_posts,
        vec![
            "@dave Round 1 score: 8/10.".to_owned(),
            "Explicit Turn 2 post".to_owned(),
            "@council-gpt @dave Turn 3 unposted addendum.".to_owned(),
        ]
    );
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(
        sends.lock().await.is_empty(),
        "mirrored fallback turn must not wake idle peer @council-gpt"
    );

    let _ = shutdown_tx.send(true);
    let _ = bridge_runner.await;
    conductor_task.abort();
    server_task.abort();
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn bb_refusal_stop_reasons_runtime_meta_and_spawn_provenance_work() {
    // BB-shaped failed turn (provider/error policy + turn/completed status=failed with nested error.message)
    // must resolve to Refused, never Idle.
    let bb_refused_turn = vec![
        serde_json::json!({ "seq": 1, "type": "turn/started", "data": {} }),
        serde_json::json!({
            "seq": 2,
            "type": "provider/error",
            "data": {
                "message": "blocked by policy",
                "errorInfo": { "category": "policy", "providerCode": "cyber_safeguard", "httpStatusCode": 400 }
            }
        }),
        serde_json::json!({
            "seq": 3,
            "type": "turn/completed",
            "data": { "status": "failed", "error": { "message": "turn failed" } }
        }),
    ];
    assert_eq!(
        derive_latest_turn_activity(&bb_refused_turn),
        Some(Activity::Refused {
            reason: "cyber_safeguard: blocked by policy".into()
        })
    );
    assert_eq!(
        refusal_from_latest_turn(&bb_refused_turn).as_deref(),
        Some("cyber_safeguard: blocked by policy")
    );

    // BB-shaped generic failed turn (non-refusal) resolves to Errored with nested error.message.
    let bb_failed_turn = vec![
        serde_json::json!({ "seq": 1, "type": "turn/started", "data": {} }),
        serde_json::json!({
            "seq": 2,
            "type": "turn/completed",
            "data": { "status": "failed", "error": { "message": "upstream timeout" } }
        }),
    ];
    assert_eq!(
        derive_latest_turn_activity(&bb_failed_turn),
        Some(Activity::Errored {
            error: "upstream timeout".into()
        })
    );

    // A retrying provider/error (willRetry: true) in a turn that completes normally stays Idle.
    let retried_then_ok = vec![
        serde_json::json!({ "seq": 1, "type": "turn/started", "data": {} }),
        serde_json::json!({
            "seq": 2,
            "type": "provider/error",
            "data": {
                "message": "transient policy hiccup",
                "willRetry": true,
                "errorInfo": { "category": "policy", "providerCode": null, "httpStatusCode": null }
            }
        }),
        serde_json::json!({
            "seq": 3,
            "type": "turn/completed",
            "data": { "status": "completed" }
        }),
    ];
    assert_eq!(
        derive_latest_turn_activity(&retried_then_ok),
        Some(Activity::Idle)
    );
    assert_eq!(refusal_from_latest_turn(&retried_then_ok), None);

    // Runtime model extraction reads actual BB runtime events (contextWindowUsage.snapshot.model
    // and provider/modelFallback), ignoring request echoes in client/turn/start.
    let runtime_rows = vec![
        serde_json::json!({
            "seq": 1,
            "type": "client/turn/start",
            "data": { "execution": { "model": "requested-echo", "account": "echo-acct" } }
        }),
        serde_json::json!({
            "seq": 2,
            "type": "thread/contextWindowUsage/updated",
            "data": { "contextWindowUsage": { "snapshot": { "model": "claude-opus-5-5" } } }
        }),
        serde_json::json!({
            "seq": 3,
            "type": "provider/modelFallback",
            "data": { "originalModel": "claude-opus-5-5", "fallbackModel": "claude-sonnet-5-0", "reason": "refusal", "message": "fallback" }
        }),
    ];
    let (model, account) = extract_runtime_meta_from_rows(&runtime_rows);
    assert_eq!(
        model.as_ref().map(ModelId::as_str),
        Some("claude-sonnet-5-0")
    );
    assert_eq!(account, None);

    // Narrow missing-thread matching ignores unrelated "missing required field" errors.
    assert_eq!(
        classify_missing_or_archived_thread("missing required field: threadId"),
        None
    );
    assert!(matches!(
        classify_missing_or_archived_thread("thread not found"),
        Some(Observation::Activity {
            activity: Activity::Errored { ref error },
            ..
        }) if error.contains("missing after restart")
    ));

    // Spawn_args keeps account in pluginMetadata.rexWave, not provider sessionOptions.
    let room = rex_wave_waves::wave_room(
        &WaveSlug::parse("w-prov").unwrap(),
        &BbProjectId::parse("proj_1").unwrap(),
    );
    let args = spawn_args(&SpawnRequest {
        wave: WaveSlug::parse("w-prov").unwrap(),
        role: RoleName::parse("auditor").unwrap(),
        attempt: 1,
        project: BbProjectId::parse("proj_1").unwrap(),
        agent: AgentSpec {
            provider: ProviderId::parse("claude-code").unwrap(),
            model: Some(ModelId::parse("claude-opus-5-5").unwrap()),
            account: Some("enterprise".into()),
            reasoning: None,
            service_tier: None,
            permission: PermissionMode::Full,
            workspace: Workspace::ProjectDefault,
        },
        room,
        prompt: Body::parse("audit").unwrap(),
        title: "[w-prov] @auditor".into(),
        run_stamp: "w-prov:auditor:attempt-1:at-1000".into(),
        output_dir: Some(PathBuf::from("runs/w-prov/auditor")),
        writes: vec![PathBuf::from("reports/a.md")],
        return_schema: None,
    });
    assert!(
        args.get("sessionOptions").is_none(),
        "account must not be injected as an undeclared BB provider sessionOption"
    );
    assert_eq!(
        args["pluginMetadata"]["rexWave"]["runStamp"],
        "w-prov:auditor:attempt-1:at-1000"
    );
    assert_eq!(
        args["pluginMetadata"]["rexWave"]["outputDir"],
        "runs/w-prov/auditor"
    );
    assert_eq!(args["pluginMetadata"]["rexWave"]["account"], "enterprise");
}

#[tokio::test]
async fn bb_reconnect_reconcile_preserves_refused_and_flags_missing_threads() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let token = "tok_reconcile_honesty";
    let server_task = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let ws = ws::WsConn::accept(tcp, token).await.unwrap();
        let (mut ws_reader, mut ws_writer) = ws.into_split();
        ws_writer
            .send_text(
                &serde_json::to_string(&protocol::Up::Hello {
                    plugin_version: "0.1.0".into(),
                    sdk_version: "0.6.132".into(),
                })
                .unwrap(),
            )
            .await
            .unwrap();
        while let Ok(Some(ws::WsInbound::Text(raw))) = ws_reader.recv().await {
            let down: protocol::Down = serde_json::from_str(&raw).unwrap();
            if let protocol::Down::EventsPage {
                req_id, thread_id, ..
            } = down
            {
                let reply = if thread_id == "th_reconcile_refused" {
                    // Return newest-first BB-shaped failed refusal turn rows.
                    protocol::Up::Result {
                        req_id,
                        ok: true,
                        value: serde_json::json!([
                            {
                                "seq": 3,
                                "type": "turn/completed",
                                "data": { "status": "failed", "error": { "message": "turn failed" } }
                            },
                            {
                                "seq": 2,
                                "type": "provider/error",
                                "data": {
                                    "message": "policy refused",
                                    "errorInfo": { "category": "policy", "providerCode": "cyber_safeguard", "httpStatusCode": 400 }
                                }
                            },
                            {
                                "seq": 1,
                                "type": "turn/started",
                                "data": {}
                            }
                        ]),
                    }
                } else {
                    protocol::Up::Result {
                        req_id,
                        ok: false,
                        value: serde_json::Value::String("thread not found".into()),
                    }
                };
                let _ = ws_writer
                    .send_text(&serde_json::to_string(&reply).unwrap())
                    .await;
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
    let op = harness.client(Principal::Operator {
        seat: SeatName::parse("owner").unwrap(),
    });
    let sys = harness.client(Principal::System {
        part: SystemPart::BbBridge,
    });

    let wave = WaveSlug::parse("reconcile-honesty").unwrap();
    let ref_role = RoleName::parse("refused-w").unwrap();
    let gone_role = RoleName::parse("gone-w").unwrap();
    let spec = WaveSpec {
        slug: wave.clone(),
        project: BbProjectId::parse("proj_1").unwrap(),
        goal: Body::parse("reconcile").unwrap(),
        output_dir: None,
        defaults: AgentSpec {
            provider: ProviderId::parse("claude-code").unwrap(),
            model: None,
            account: None,
            reasoning: None,
            service_tier: None,
            permission: PermissionMode::Full,
            workspace: Workspace::ProjectDefault,
        },
        workers: vec![
            WorkerSpec {
                role: ref_role.clone(),
                brief: Body::parse("a").unwrap(),
                agent: None,
                output_dir: None,
                writes: Vec::new(),
                return_schema: None,
            },
            WorkerSpec {
                role: gone_role.clone(),
                brief: Body::parse("b").unwrap(),
                agent: None,
                output_dir: None,
                writes: Vec::new(),
                return_schema: None,
            },
        ],
    };
    op.call(WaveStart {
        spec,
        idem: None,
        config_defaults: Default::default(),
    })
    .await
    .unwrap();
    sys.call(WaveObserve {
        wave: wave.clone(),
        role: ref_role.clone(),
        observation: Observation::Spawned {
            attempt: 1,
            thread: BbThreadId::parse("th_reconcile_refused").unwrap(),
        },
    })
    .await
    .unwrap();
    sys.call(WaveObserve {
        wave: wave.clone(),
        role: gone_role.clone(),
        observation: Observation::Spawned {
            attempt: 1,
            thread: BbThreadId::parse("th_reconcile_gone").unwrap(),
        },
    })
    .await
    .unwrap();

    // Simulate restart: bridge learns live workers from journal replay (cursor_seq == None).
    bridge.observe_wave_event(
        wave.clone(),
        WaveEvent::WorkerObserved {
            role: ref_role.clone(),
            observation: Observation::Spawned {
                attempt: 1,
                thread: BbThreadId::parse("th_reconcile_refused").unwrap(),
            },
        },
    );
    bridge.observe_wave_event(
        wave.clone(),
        WaveEvent::WorkerObserved {
            role: gone_role.clone(),
            observation: Observation::Spawned {
                attempt: 1,
                thread: BbThreadId::parse("th_reconcile_gone").unwrap(),
            },
        },
    );

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let bridge_runner = tokio::spawn({
        let bridge = bridge.clone();
        let harness = harness.clone();
        async move { bridge.run_until(harness, shutdown_rx).await }
    });

    let snap = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let s = op.call(WaveView { wave: wave.clone() }).await.unwrap();
            let ref_ok = s
                .workers
                .iter()
                .find(|(r, _, _)| r == &ref_role)
                .is_some_and(|(_, _, p)| p.refusal().is_some());
            let gone_ok = s
                .workers
                .iter()
                .find(|(r, _, _)| r == &gone_role)
                .is_some_and(|(_, _, p)| {
                    p.error()
                        .is_some_and(|e| e.contains("missing after restart"))
                });
            if ref_ok && gone_ok {
                break s;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("reconcile_live_workers must observe BB-shaped Refused and missing-thread Errored");

    assert_eq!(snap.counts.refused, 1);
    assert_eq!(snap.counts.errored, 1);
    assert_eq!(snap.counts.idle, 0);

    let _ = shutdown_tx.send(true);
    let _ = bridge_runner.await;
    server_task.abort();
}

#[tokio::test]
async fn cancelled_run_code_wait_does_not_mark_still_waiting_worker_working() {
    #[derive(Clone)]
    struct RouterModeHarness(LoopbackHarness);
    impl BridgeBackend for RouterModeHarness {
        type C = HarnessClient;
        fn client(&self, me: Principal) -> HarnessClient {
            self.0.client(me)
        }
        fn handles_worker_wait_parking(&self) -> bool {
            true
        }
    }

    for router_owns_parking in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let ws_srv = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let ws = ws::WsConn::accept(tcp, "tok").await.unwrap();
            let (mut rd, mut wr) = ws.into_split();
            wr.send_text(
                &serde_json::to_string(&protocol::Up::Hello {
                    plugin_version: "0.1.0".into(),
                    sdk_version: "0.6.132".into(),
                })
                .unwrap(),
            )
            .await
            .unwrap();
            while let Ok(Some(_)) = rd.recv().await {}
        });

        let room_slot: Arc<std::sync::OnceLock<RoomId>> = Arc::new(std::sync::OnceLock::new());
        let runner_room = room_slot.clone();
        let runner: CodeRunner = Arc::new(move |client, args| {
            let room = runner_room.get().unwrap().clone();
            Box::pin(async move {
                let mode = args.get("mode").and_then(|v| v.as_str()).unwrap_or("hold");
                let room_stream = StreamId::Room { room: room.clone() };
                if mode == "repark_race" {
                    let c1 = client.clone();
                    let c2 = client;
                    let r1 = room.clone();
                    let r2 = room;
                    let rs1 = room_stream.clone();
                    let rs2 = room_stream;
                    let first = tokio::spawn(async move {
                        let w1 = rex_wave_api::read::Wait {
                            timeout_ms: Some(15),
                            ..rex_wave_api::read::Wait::new(
                                Interest::Room {
                                    room: RoomRef::Id { id: r1 },
                                },
                                Cursor::default().with(rs1, Seq(1)),
                            )
                        };
                        let _ = c1.call(w1).await;
                    });
                    tokio::time::sleep(Duration::from_millis(15)).await;
                    tokio::task::yield_now().await;
                    let second = tokio::spawn(async move {
                        let w2 = rex_wave_api::read::Wait {
                            timeout_ms: Some(5_000),
                            ..rex_wave_api::read::Wait::new(
                                Interest::Room {
                                    room: RoomRef::Id { id: r2 },
                                },
                                Cursor::default().with(rs2, Seq(1)),
                            )
                        };
                        let _ = c2.call(w2).await;
                    });
                    first.await.unwrap();
                    second.await.unwrap();
                    return Ok("reparked".into());
                }
                let w = rex_wave_api::read::Wait {
                    timeout_ms: Some(5_000),
                    ..rex_wave_api::read::Wait::new(
                        Interest::Room {
                            room: RoomRef::Id { id: room },
                        },
                        Cursor::default().with(room_stream, Seq(999)),
                    )
                };
                if mode == "abort" {
                    let fut = client.call(w);
                    let _ = tokio::time::timeout(Duration::from_millis(30), fut).await;
                    Err("script cancelled wait".into())
                } else {
                    let _ = client.call(w).await;
                    Ok("done".into())
                }
            })
        });

        let bridge = BbBridge::with_options(
            BridgeConfig {
                url: format!("ws://{addr}/bridge"),
                token: "tok".into(),
            },
            None,
            Some(runner),
        );
        let (harness, _frame_rx) = LoopbackHarness::new(bridge.clone());
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let bridge_runner = if router_owns_parking {
            let b = bridge.clone();
            let h = RouterModeHarness(harness.clone());
            tokio::spawn(async move { b.run_until(h, shutdown_rx).await })
        } else {
            let b = bridge.clone();
            let h = harness.clone();
            tokio::spawn(async move { b.run_until(h, shutdown_rx).await })
        };

        let op = harness.client(Principal::Operator {
            seat: SeatName::parse("owner").unwrap(),
        });
        let sys = harness.client(Principal::System {
            part: SystemPart::BbBridge,
        });
        let wave = WaveSlug::parse("w-cancel").unwrap();
        let role = RoleName::parse("coder").unwrap();
        let started = op
            .call(rex_wave_api::wave::WaveStart {
                spec: rex_wave_api::wave::WaveSpec {
                    slug: wave.clone(),
                    project: BbProjectId::parse("proj_cancel").unwrap(),
                    goal: Body::parse("cancel guard").unwrap(),
                    output_dir: None,
                    defaults: rex_wave_api::wave::AgentSpec {
                        provider: ProviderId::parse("claude").unwrap(),
                        model: None,
                        account: None,
                        reasoning: None,
                        service_tier: None,
                        permission: PermissionMode::Full,
                        workspace: Workspace::ProjectDefault,
                    },
                    workers: vec![rex_wave_api::wave::WorkerSpec {
                        role: role.clone(),
                        brief: Body::parse("test").unwrap(),
                        agent: None,
                        output_dir: None,
                        writes: Vec::new(),
                        return_schema: None,
                    }],
                },
                idem: None,
                config_defaults: Default::default(),
            })
            .await
            .unwrap();
        let _ = room_slot.set(started.room.clone());

        let thread = BbThreadId::parse("th_cancel_1").unwrap();
        sys.call(WaveObserve {
            wave: wave.clone(),
            role: role.clone(),
            observation: Observation::Spawned {
                attempt: 1,
                thread: thread.clone(),
            },
        })
        .await
        .unwrap();
        bridge.observe_wave_event(
            wave.clone(),
            WaveEvent::WorkerObserved {
                role: role.clone(),
                observation: Observation::Spawned {
                    attempt: 1,
                    thread: thread.clone(),
                },
            },
        );

        if router_owns_parking {
            let park_ev = Observation::activity(Activity::Parked {
                room: Some(started.room.clone()),
                since: Seq::ORIGIN,
            });
            sys.call(WaveObserve {
                wave: wave.clone(),
                role: role.clone(),
                observation: park_ev.clone(),
            })
            .await
            .unwrap();
            bridge.observe_wave_event(
                wave.clone(),
                WaveEvent::WorkerObserved {
                    role: role.clone(),
                    observation: park_ev,
                },
            );
        }

        let b1 = bridge.clone();
        let hold_handle = tokio::spawn(async move {
            b1.on_tool_call(
                "call_hold".into(),
                "th_cancel_1".into(),
                None,
                "run_code".into(),
                serde_json::json!({ "mode": "hold" }),
            )
            .await;
        });

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let s = op.call(WaveView { wave: wave.clone() }).await.unwrap();
                if matches!(
                    &s.workers[0].2,
                    WorkerPhase::Live {
                        activity: Activity::Parked { .. },
                        ..
                    }
                ) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("hold call parked worker");

        bridge
            .on_tool_call(
                "call_abort".into(),
                "th_cancel_1".into(),
                None,
                "run_code".into(),
                serde_json::json!({ "mode": "abort" }),
            )
            .await;

        tokio::time::sleep(Duration::from_millis(25)).await;
        let mid_snap = op.call(WaveView { wave: wave.clone() }).await.unwrap();
        assert!(
            matches!(
                &mid_snap.workers[0].2,
                WorkerPhase::Live {
                    activity: Activity::Parked { .. },
                    ..
                }
            ),
            "cancelling one run_code wait (router_owns_parking={router_owns_parking}) must not overwrite sibling parked wait: {:?}",
            mid_snap.workers[0].2
        );

        op.call(RoomPost {
            room: RoomRef::Id {
                id: started.room.clone(),
            },
            body: Body::parse("wake hold wait").unwrap(),
            re: None,
            after: None,
            labels: Vec::new(),
            task: None,
            idem: None,
            origin: Default::default(),
        })
        .await
        .unwrap();
        hold_handle.await.unwrap();
        if !router_owns_parking {
            let end_snap = op.call(WaveView { wave: wave.clone() }).await.unwrap();
            assert!(
                matches!(
                    &end_snap.workers[0].2,
                    WorkerPhase::Live {
                        activity: Activity::Working,
                        ..
                    }
                ),
                "finishing final fallback wait restores Working: {:?}",
                end_snap.workers[0].2
            );

            let b_race = bridge.clone();
            let race_handle = tokio::spawn(async move {
                b_race
                    .on_tool_call(
                        "call_repark".into(),
                        "th_cancel_1".into(),
                        None,
                        "run_code".into(),
                        serde_json::json!({ "mode": "repark_race" }),
                    )
                    .await;
            });
            tokio::time::sleep(Duration::from_millis(45)).await;
            let race_snap = op.call(WaveView { wave: wave.clone() }).await.unwrap();
            assert!(
                matches!(
                    &race_snap.workers[0].2,
                    WorkerPhase::Live {
                        activity: Activity::Parked { .. },
                        ..
                    }
                ),
                "new fallback wait parking during prior cleanup must stay Parked: {:?}",
                race_snap.workers[0].2
            );
            op.call(RoomPost {
                room: RoomRef::Id {
                    id: started.room.clone(),
                },
                body: Body::parse("wake repark wait").unwrap(),
                re: None,
                after: None,
                labels: Vec::new(),
                task: None,
                idem: None,
                origin: Default::default(),
            })
            .await
            .unwrap();
            race_handle.await.unwrap();
            assert!(
                bridge
                    .fallback_active_waits
                    .lock()
                    .unwrap()
                    .entries
                    .is_empty(),
                "completed fallback waits must reclaim per-worker gate entries"
            );

            // Obsolete gate queued across entry reclamation + recreation must never publish Working.
            let key = (wave.clone(), role.clone());
            let (e_old, g_old) = bridge.increment_fallback_wait(&key);
            assert_eq!(bridge.decrement_fallback_wait(&key), 0);
            let held_old = g_old.lock().await;
            let stale_cleanup = tokio::spawn({
                let b = bridge.clone();
                let k = key.clone();
                async move {
                    b.restore_fallback_working_if_idle(&k).await;
                }
            });
            tokio::task::yield_now().await;
            bridge.reclaim_idle_fallback_wait(&key, e_old, &g_old);

            let b_hold2 = bridge.clone();
            let hold2 = tokio::spawn(async move {
                b_hold2
                    .on_tool_call(
                        "call_hold_after_recreate".into(),
                        "th_cancel_1".into(),
                        None,
                        "run_code".into(),
                        serde_json::json!({ "mode": "hold" }),
                    )
                    .await;
            });
            tokio::time::sleep(Duration::from_millis(25)).await;
            drop(held_old);
            stale_cleanup.await.unwrap();
            let after_stale = op.call(WaveView { wave: wave.clone() }).await.unwrap();
            assert!(
                matches!(
                    &after_stale.workers[0].2,
                    WorkerPhase::Live {
                        activity: Activity::Parked { .. },
                        ..
                    }
                ),
                "obsolete gate cleanup must not overwrite recreated active wait: {:?}",
                after_stale.workers[0].2
            );
            op.call(RoomPost {
                room: RoomRef::Id {
                    id: started.room.clone(),
                },
                body: Body::parse("wake recreated hold").unwrap(),
                re: None,
                after: None,
                labels: Vec::new(),
                task: None,
                idem: None,
                origin: Default::default(),
            })
            .await
            .unwrap();
            hold2.await.unwrap();
            assert!(
                bridge
                    .fallback_active_waits
                    .lock()
                    .unwrap()
                    .entries
                    .is_empty()
            );

            // Cancelling a fallback wait after `Wait` returned while `Working` restoration is
            // in flight still completes `Working` and reclaims the map entry.
            #[derive(Clone)]
            struct SlowWorkingClient(HarnessClient);
            impl Client for SlowWorkingClient {
                fn me(&self) -> &Principal {
                    self.0.me()
                }
                fn call_wire(
                    &self,
                    cmd: WireCommand,
                ) -> impl Future<Output = Result<WireReply, ApiError>> + Send {
                    let inner = self.0.clone();
                    let delay_working = matches!(
                        &cmd,
                        WireCommand::WaveObserve(WaveObserve {
                            observation: Observation::Activity {
                                activity: Activity::Working,
                                ..
                            },
                            ..
                        })
                    );
                    async move {
                        if delay_working {
                            tokio::time::sleep(Duration::from_millis(40)).await;
                        }
                        inner.call_wire(cmd).await
                    }
                }
                fn watch(
                    &self,
                    interest: Interest,
                    from: Cursor,
                ) -> impl Future<Output = Result<FrameStream, ApiError>> + Send {
                    self.0.watch(interest, from)
                }
            }
            #[derive(Clone)]
            struct SlowWorkingBackend(LoopbackHarness);
            impl BridgeBackend for SlowWorkingBackend {
                type C = SlowWorkingClient;
                fn client(&self, me: Principal) -> SlowWorkingClient {
                    SlowWorkingClient(self.0.client(me))
                }
            }

            let bridge_slow = BbBridge::with_options(
                BridgeConfig {
                    url: "ws://127.0.0.1:1/disabled".into(),
                    token: "tok".into(),
                },
                None,
                None,
            );
            let _ = bridge_slow
                .backend
                .set(Arc::new(SlowWorkingBackend(harness.clone())));
            let slow_aborted = Arc::new(AtomicBool::new(false));
            let direct_client = WorkerToolClient {
                bridge: bridge_slow.clone(),
                backend: bridge_slow.backend.get().unwrap().clone(),
                me: Principal::Worker {
                    wave: wave.clone(),
                    role: role.clone(),
                },
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                aborted_wait: slow_aborted.clone(),
            };
            let short_wait = rex_wave_api::read::Wait {
                timeout_ms: Some(10),
                ..rex_wave_api::read::Wait::new(
                    Interest::Room {
                        room: RoomRef::Id {
                            id: started.room.clone(),
                        },
                    },
                    Cursor::default().with(
                        StreamId::Room {
                            room: started.room.clone(),
                        },
                        Seq(999),
                    ),
                )
            };
            let timed =
                tokio::time::timeout(Duration::from_millis(25), direct_client.call(short_wait))
                    .await;
            assert!(timed.is_err(), "cancelled mid-restoration");
            assert!(
                slow_aborted.load(Ordering::Relaxed),
                "mid-restoration cancel must mark aborted_wait"
            );
            tokio::time::sleep(Duration::from_millis(55)).await;
            let restored_snap = op.call(WaveView { wave }).await.unwrap();
            assert!(
                matches!(
                    &restored_snap.workers[0].2,
                    WorkerPhase::Live {
                        activity: Activity::Working,
                        ..
                    }
                ),
                "detached restoration must still transition worker back to Working: {:?}",
                restored_snap.workers[0].2
            );
            assert!(
                bridge_slow
                    .fallback_active_waits
                    .lock()
                    .unwrap()
                    .entries
                    .is_empty(),
                "detached restoration must reclaim fallback map entry"
            );

            // 16 concurrent OS-thread registrations where 15 cancel must always leave the
            // sole survivor live (`fallback_wait_is_live == true`) with monotonic epochs.
            for survivor_idx in 0..16usize {
                let barrier = std::sync::Barrier::new(16);
                let regs: Vec<(u64, Arc<tokio::sync::Mutex<()>>)> = std::thread::scope(|s| {
                    let mut handles = Vec::with_capacity(16);
                    for _ in 0..16 {
                        let b_ref = &bridge_slow;
                        let k_ref = &key;
                        let bar_ref = &barrier;
                        handles.push(s.spawn(move || {
                            bar_ref.wait();
                            b_ref.increment_fallback_wait(k_ref)
                        }));
                    }
                    handles.into_iter().map(|h| h.join().unwrap()).collect()
                });
                for i in 0..16 {
                    if i != survivor_idx {
                        bridge_slow.decrement_fallback_wait(&key);
                    }
                }
                let (surv_epoch, surv_gate) = &regs[survivor_idx];
                assert!(
                    bridge_slow.fallback_wait_is_live(&key, *surv_epoch, surv_gate),
                    "survivor {survivor_idx} (epoch={surv_epoch}) must remain live after 15 sibling cancellations"
                );
                assert_eq!(bridge_slow.decrement_fallback_wait(&key), 0);
                bridge_slow.restore_fallback_working_if_idle(&key).await;
            }
        }
        let _ = shutdown_tx.send(true);
        let _ = bridge_runner.await;
        ws_srv.abort();
    }
}

#[tokio::test]
async fn bb_bridge_ignores_non_bb_runner_threads_across_fold_lookup_and_reconcile() {
    let bridge = BbBridge::with_data_dir(
        BridgeConfig {
            url: "ws://127.0.0.1:9/unused".into(),
            token: String::new(),
        },
        None,
    );
    let (harness, _frame_rx) = LoopbackHarness::new(bridge.clone());
    let _ = bridge.backend.set(Arc::new(harness.clone()));

    let op = harness.client(Principal::Operator {
        seat: SeatName::parse("owner").unwrap(),
    });
    let sys = harness.client(Principal::System {
        part: SystemPart::WaveConductor,
    });
    let wave = WaveSlug::parse("cross-host").unwrap();
    let project = BbProjectId::parse("proj_demo_1").unwrap();
    let make_worker = |role: &str, provider: &str| rex_wave_api::wave::WorkerSpec {
        role: RoleName::parse(role).unwrap(),
        brief: Body::parse(format!("@{role} go")).unwrap(),
        agent: Some(rex_wave_api::wave::AgentSpec {
            provider: ProviderId::parse(provider).unwrap(),
            model: None,
            account: None,
            reasoning: None,
            service_tier: None,
            permission: rex_wave_api::wave::PermissionMode::Full,
            workspace: rex_wave_api::wave::Workspace::ProjectDefault,
        }),
        output_dir: None,
        writes: Vec::new(),
        return_schema: None,
    };
    op.call(rex_wave_api::wave::WaveStart {
        spec: rex_wave_api::wave::WaveSpec {
            slug: wave.clone(),
            project,
            goal: Body::parse("mixed runner wave").unwrap(),
            output_dir: None,
            defaults: rex_wave_api::wave::AgentSpec {
                provider: ProviderId::parse("pi").unwrap(),
                model: None,
                account: None,
                reasoning: None,
                service_tier: None,
                permission: rex_wave_api::wave::PermissionMode::Full,
                workspace: rex_wave_api::wave::Workspace::ProjectDefault,
            },
            workers: vec![
                make_worker("t3role", "antigravity"),
                make_worker("acprole", "acp:opencode"),
                make_worker("clrole", "claude:claude-code"),
                make_worker("cxrole", "codex:codex"),
                make_worker("bbrole", "pi"),
            ],
        },
        idem: None,
        config_defaults: Default::default(),
    })
    .await
    .unwrap();

    for (role_str, tid_str) in [
        ("t3role", "t3:cross-host:t3role:a1"),
        ("acprole", "acp:cross-host:acprole:a1"),
        ("clrole", "claude:cross-host:clrole:a1"),
        ("cxrole", "codex:cross-host:cxrole:a1"),
        ("bbrole", "th_bb_live_1"),
    ] {
        let role = RoleName::parse(role_str).unwrap();
        let thread = BbThreadId::parse(tid_str).unwrap();
        let obs = Observation::Spawned {
            attempt: 1,
            thread: thread.clone(),
        };
        sys.call(WaveObserve {
            wave: wave.clone(),
            role: role.clone(),
            observation: obs.clone(),
        })
        .await
        .unwrap();
        bridge.observe_wave_event(
            wave.clone(),
            WaveEvent::WorkerObserved {
                role,
                observation: obs,
            },
        );
    }

    let (list_tx, list_rx) = oneshot::channel();
    bridge
        .owner
        .send(OwnerMsg::ListLiveWorkers { reply: list_tx })
        .unwrap();
    let live = list_rx.await.unwrap();
    assert_eq!(live.len(), 1, "only BB threads may enter ListLiveWorkers");
    assert_eq!(live[0].3.as_str(), "th_bb_live_1");

    for non_bb_role in ["t3role", "acprole", "clrole", "cxrole"] {
        let role = RoleName::parse(non_bb_role).unwrap();
        assert!(
            matches!(
                bridge.lookup_worker(&wave, &role).await,
                Err(ApiError::NotFound { .. })
            ),
            "BbBridge::lookup_worker must return NotFound for {non_bb_role}"
        );
    }

    let spoof_meta = protocol::WaveMeta {
        wave_id: wave.to_string(),
        role: "t3role".into(),
        attempt: 1,
        room_id: String::new(),
        run_stamp: None,
        output_dir: None,
        writes: Vec::new(),
        account: None,
    };
    assert_eq!(
        bridge
            .resolve_worker_identity(
                &BbThreadId::parse("t3:cross-host:t3role:a1").unwrap(),
                Some(&spoof_meta),
            )
            .await,
        None,
        "BbBridge must reject non-BB thread IDs even with matching WaveMeta"
    );

    // Retiring BB worker must accept terminal Archived without re-entering ListLiveWorkers on Active.
    let bbrole = RoleName::parse("bbrole").unwrap();
    op.call(rex_wave_api::wave::WaveRetireWorker {
        wave: wave.clone(),
        role: bbrole.clone(),
        reason: Some("done".into()),
    })
    .await
    .unwrap();
    bridge.observe_wave_event(
        wave.clone(),
        WaveEvent::WorkerRetiring {
            role: bbrole.clone(),
            reason: Some("done".into()),
        },
    );
    let bb_meta = protocol::WaveMeta {
        wave_id: wave.to_string(),
        role: "bbrole".into(),
        attempt: 1,
        room_id: String::new(),
        run_stamp: None,
        output_dir: None,
        writes: Vec::new(),
        account: None,
    };
    bridge
        .on_thread_signal(protocol::Up::Thread {
            signal: protocol::ThreadSignal::Active,
            thread_id: "th_bb_live_1".into(),
            project_id: "proj_demo_1".into(),
            meta: Some(bb_meta.clone()),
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
    let (list_tx2, list_rx2) = oneshot::channel();
    bridge
        .owner
        .send(OwnerMsg::ListLiveWorkers { reply: list_tx2 })
        .unwrap();
    assert!(
        list_rx2.await.unwrap().is_empty(),
        "retiring worker must not re-enter ListLiveWorkers on Active signal"
    );
    bridge
        .on_thread_signal(protocol::Up::Thread {
            signal: protocol::ThreadSignal::Archived,
            thread_id: "th_bb_live_1".into(),
            project_id: "proj_demo_1".into(),
            meta: Some(bb_meta),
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
    let snap = op.call(WaveView { wave: wave.clone() }).await.unwrap();
    let bb_phase = &snap
        .workers
        .iter()
        .find(|(r, _, _)| r == &bbrole)
        .unwrap()
        .2;
    assert!(matches!(bb_phase, WorkerPhase::Retired { .. }));
}

#[tokio::test]
async fn pre_upgrade_truncated_bb_mirror_turn_does_not_duplicate_across_retries() {
    let bridge = BbBridge::with_data_dir(
        BridgeConfig {
            url: "ws://127.0.0.1:9/unused".into(),
            token: String::new(),
        },
        None,
    );
    let (harness, _frame_rx) = LoopbackHarness::new(bridge.clone());
    let _ = bridge.backend.set(Arc::new(harness.clone()));
    let sys = harness.client(Principal::System {
        part: SystemPart::WaveConductor,
    });
    let owner = harness.client(Principal::Operator {
        seat: SeatName::parse("owner").unwrap(),
    });
    let wave = WaveSlug::parse("long-mirror").unwrap();
    let proj = BbProjectId::parse("proj_mirror").unwrap();
    let role = RoleName::parse("writer").unwrap();
    let long_tid = BbThreadId::parse(format!("th_{}", "x".repeat(235))).unwrap();

    owner
        .call(rex_wave_api::wave::WaveStart {
            spec: rex_wave_api::wave::WaveSpec {
                slug: wave.clone(),
                project: proj.clone(),
                goal: Body::parse("test upgrade mirror dedupe").unwrap(),
                output_dir: None,
                defaults: rex_wave_api::wave::AgentSpec {
                    provider: ProviderId::parse("pi").unwrap(),
                    model: None,
                    account: None,
                    reasoning: None,
                    service_tier: None,
                    permission: rex_wave_api::wave::PermissionMode::Full,
                    workspace: rex_wave_api::wave::Workspace::ProjectDefault,
                },
                workers: vec![rex_wave_api::wave::WorkerSpec {
                    role: role.clone(),
                    agent: None,
                    brief: Body::parse("write").unwrap(),
                    output_dir: None,
                    writes: Vec::new(),
                    return_schema: None,
                }],
            },
            idem: None,
            config_defaults: Default::default(),
        })
        .await
        .unwrap();
    let spawned = Observation::Spawned {
        attempt: 1,
        thread: long_tid.clone(),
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

    let room = rex_wave_waves::wave_room(&wave, &proj);
    sys.call(RoomEnsure {
        room: RoomRef::Id { id: room.clone() },
        topic: None,
        origin: Some(RoomOrigin::Wave { wave: wave.clone() }),
    })
    .await
    .unwrap();
    let worker_principal = Principal::Worker {
        wave: wave.clone(),
        role: role.clone(),
    };
    sys.call(RoomJoin {
        room: RoomRef::Id { id: room.clone() },
        member: Some(worker_principal.clone()),
        handle: Handle::parse("writer").ok(),
    })
    .await
    .unwrap();

    let anchor = "s999999999";
    let start_idem = rex_wave_waves::mirror_idem_key(&wave, &role, &long_tid, anchor)
        .expect("hashed start-anchor idem key");
    let worker_client = harness.client(worker_principal);
    worker_client
        .call(RoomPost {
            room: RoomRef::Id { id: room.clone() },
            body: Body::parse("pre-upgrade mirrored turn").unwrap(),
            re: None,
            after: None,
            labels: Vec::new(),
            task: None,
            idem: Some(start_idem.clone()),
            origin: rex_wave_api::room::PostOrigin::Direct,
        })
        .await
        .unwrap();

    let rows = vec![
        serde_json::json!({
            "seq": 999_999_999u64,
            "createdAt": 900u64,
            "type": "turn/started",
            "data": {}
        }),
        serde_json::json!({
            "seq": 1_000_000_000u64,
            "createdAt": 950u64,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "pre-upgrade mirrored turn" } }
        }),
        serde_json::json!({
            "seq": 1_000_000_001u64,
            "createdAt": 990u64,
            "type": "turn/completed",
            "data": {}
        }),
    ];
    assert!(extract_unposted_final_turn(&rows).is_some());

    bridge
        .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &rows)
        .await;
    bridge
        .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &rows)
        .await;

    let page = owner
        .call(Read::stream(
            StreamId::Room { room: room.clone() },
            Seq::ORIGIN,
            Some(50),
        ))
        .await
        .unwrap();
    let posts: Vec<_> = page
        .entries
        .iter()
        .filter(|e| matches!(e.event, Event::Room(RoomEvent::Posted { .. })))
        .collect();
    assert_eq!(
        posts.len(),
        1,
        "pre-upgrade truncated mirror post must not duplicate on consecutive retries"
    );

    let cold_bridge = BbBridge::with_data_dir(
        BridgeConfig {
            url: "ws://127.0.0.1:9/unused".into(),
            token: String::new(),
        },
        None,
    );
    let _ = cold_bridge.backend.set(Arc::new(harness.clone()));
    cold_bridge.observe_wave_event(
        wave.clone(),
        WaveEvent::WorkerObserved {
            role: role.clone(),
            observation: Observation::Spawned {
                attempt: 1,
                thread: long_tid.clone(),
            },
        },
    );
    assert_ne!(
        rex_wave_waves::mirror_idem_key(&wave, &role, &long_tid, "s1000000002").ok(),
        Some(start_idem),
        "hashed canonical keys never collide across distinct anchors"
    );
    let second_turn_rows = vec![
        serde_json::json!({
            "seq": 1_000_000_002u64,
            "createdAt": 900u64,
            "type": "turn/started",
            "data": {}
        }),
        serde_json::json!({
            "seq": 1_000_000_003u64,
            "createdAt": 950u64,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "post-upgrade second turn" } }
        }),
        serde_json::json!({
            "seq": 1_000_000_004u64,
            "createdAt": 990u64,
            "type": "turn/completed",
            "data": {}
        }),
    ];
    assert!(extract_unposted_final_turn(&second_turn_rows).is_some());
    cold_bridge
        .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &second_turn_rows)
        .await;

    let third_cold_bridge = BbBridge::with_data_dir(
        BridgeConfig {
            url: "ws://127.0.0.1:9/unused".into(),
            token: String::new(),
        },
        None,
    );
    let _ = third_cold_bridge.backend.set(Arc::new(harness.clone()));
    third_cold_bridge.observe_wave_event(
        wave.clone(),
        WaveEvent::WorkerObserved {
            role: role.clone(),
            observation: Observation::Spawned {
                attempt: 1,
                thread: long_tid.clone(),
            },
        },
    );
    let third_turn_rows = vec![
        serde_json::json!({
            "seq": 1_000_000_005u64,
            "createdAt": 5_000u64,
            "type": "turn/started",
            "data": {}
        }),
        serde_json::json!({
            "seq": 1_000_000_006u64,
            "createdAt": 5_100u64,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "pre-upgrade mirrored turn" } }
        }),
        serde_json::json!({
            "seq": 1_000_000_007u64,
            "createdAt": 5_200u64,
            "type": "turn/completed",
            "data": {}
        }),
    ];
    assert!(extract_unposted_final_turn(&third_turn_rows).is_some());
    third_cold_bridge
        .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &third_turn_rows)
        .await;

    let fourth_cold_bridge = BbBridge::with_data_dir(
        BridgeConfig {
            url: "ws://127.0.0.1:9/unused".into(),
            token: String::new(),
        },
        None,
    );
    let _ = fourth_cold_bridge.backend.set(Arc::new(harness.clone()));
    fourth_cold_bridge.observe_wave_event(
        wave.clone(),
        WaveEvent::WorkerObserved {
            role: role.clone(),
            observation: Observation::Spawned {
                attempt: 1,
                thread: long_tid.clone(),
            },
        },
    );
    let full_page_turn4_rows = vec![
        serde_json::json!({
            "seq": 1_000_000_249u64,
            "createdAt": 8_000u64,
            "type": "turn/started",
            "data": {}
        }),
        serde_json::json!({
            "seq": 1_000_000_250u64,
            "createdAt": 8_100u64,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "pre-upgrade mirrored turn" } }
        }),
        serde_json::json!({
            "seq": 1_000_000_251u64,
            "createdAt": 8_200u64,
            "type": "turn/completed",
            "data": {}
        }),
    ];
    let partial_page_turn4_rows = vec![
        serde_json::json!({
            "seq": 1_000_000_250u64,
            "createdAt": 8_100u64,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "pre-upgrade mirrored turn" } }
        }),
        serde_json::json!({
            "seq": 1_000_000_251u64,
            "createdAt": 8_200u64,
            "type": "turn/completed",
            "data": {}
        }),
    ];
    let full_extracted =
        extract_unposted_final_turn(&full_page_turn4_rows).expect("unposted with start");
    let partial_extracted =
        extract_unposted_final_turn(&partial_page_turn4_rows).expect("unposted without start");
    assert_eq!(full_extracted.anchor, "e1000000251");
    assert_eq!(partial_extracted.anchor, "e1000000251");
    assert_eq!(partial_extracted.turn_start_at, 0);
    assert_eq!(partial_extracted.turn_end_at, 8_200);
    fourth_cold_bridge
        .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &full_page_turn4_rows)
        .await;
    fourth_cold_bridge
        .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &partial_page_turn4_rows)
        .await;

    let fifth_cold_bridge = BbBridge::with_data_dir(
        BridgeConfig {
            url: "ws://127.0.0.1:9/unused".into(),
            token: String::new(),
        },
        None,
    );
    let _ = fifth_cold_bridge.backend.set(Arc::new(harness.clone()));
    fifth_cold_bridge.observe_wave_event(
        wave.clone(),
        WaveEvent::WorkerObserved {
            role: role.clone(),
            observation: Observation::Spawned {
                attempt: 1,
                thread: long_tid.clone(),
            },
        },
    );
    fifth_cold_bridge
        .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &partial_page_turn4_rows)
        .await;

    let sixth_cold_bridge = BbBridge::with_data_dir(
        BridgeConfig {
            url: "ws://127.0.0.1:9/unused".into(),
            token: String::new(),
        },
        None,
    );
    let _ = sixth_cold_bridge.backend.set(Arc::new(harness.clone()));
    sixth_cold_bridge.observe_wave_event(
        wave.clone(),
        WaveEvent::WorkerObserved {
            role: role.clone(),
            observation: Observation::Spawned {
                attempt: 1,
                thread: long_tid.clone(),
            },
        },
    );
    let missing_start_turn5_rows = vec![
        serde_json::json!({
            "seq": 1_000_000_500u64,
            "createdAt": 9_100u64,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "pre-upgrade mirrored turn" } }
        }),
        serde_json::json!({
            "seq": 1_000_000_501u64,
            "createdAt": 9_200u64,
            "type": "turn/completed",
            "data": {}
        }),
    ];
    sixth_cold_bridge
        .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &missing_start_turn5_rows)
        .await;
    sixth_cold_bridge
        .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &missing_start_turn5_rows)
        .await;

    let page2 = owner
        .call(Read::stream(StreamId::Room { room }, Seq::ORIGIN, Some(50)))
        .await
        .unwrap();
    let posts2: Vec<_> = page2
        .entries
        .iter()
        .filter(|e| matches!(e.event, Event::Room(RoomEvent::Posted { .. })))
        .collect();
    assert_eq!(
        posts2.len(),
        5,
        "full-page-then-partial-page retry must not duplicate, while genuinely new missing-start turn mirrors"
    );
}

#[tokio::test]
async fn long_turn_backfills_start_seq_over_ws_for_delayed_legacy_s_keys() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let token = "tok_backfill_s_keys";

    let mut turn2_events = vec![
        serde_json::json!({ "seq": 10u64, "createdAt": 100u64, "type": "turn/started", "data": {} }),
        serde_json::json!({
            "seq": 11u64,
            "createdAt": 150u64,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "Identical verdict." } }
        }),
        serde_json::json!({ "seq": 15u64, "createdAt": 200u64, "type": "turn/completed", "data": { "status": "completed" } }),
        serde_json::json!({ "seq": 20u64, "createdAt": 300u64, "type": "turn/started", "data": {} }),
    ];
    for s in 21u64..240u64 {
        turn2_events.push(serde_json::json!({
            "seq": s,
            "createdAt": 300u64 + (s - 20),
            "type": "item/agentMessage/delta",
            "data": { "delta": "." }
        }));
    }
    turn2_events.push(serde_json::json!({
        "seq": 240u64,
        "createdAt": 890u64,
        "type": "item/completed",
        "data": { "item": { "type": "agentMessage", "text": "Identical verdict." } }
    }));
    turn2_events.push(serde_json::json!({
        "seq": 241u64,
        "createdAt": 999u64,
        "type": "turn/completed",
        "data": { "status": "completed" }
    }));

    let mut single_long_turn_events = vec![serde_json::json!({
        "seq": 300u64,
        "createdAt": 100u64,
        "type": "turn/started",
        "data": {}
    })];
    for s in 301u64..524u64 {
        single_long_turn_events.push(serde_json::json!({
            "seq": s,
            "createdAt": 100u64 + (s - 300),
            "type": "item/agentMessage/delta",
            "data": { "delta": "." }
        }));
    }
    single_long_turn_events.push(serde_json::json!({
        "seq": 524u64,
        "createdAt": 890u64,
        "type": "item/completed",
        "data": { "item": { "type": "agentMessage", "text": "Long single turn." } }
    }));
    single_long_turn_events.push(serde_json::json!({
        "seq": 525u64,
        "createdAt": 999u64,
        "type": "turn/completed",
        "data": { "status": "completed" }
    }));

    let mut early_msg_events = vec![
        serde_json::json!({ "seq": 600u64, "createdAt": 100u64, "type": "turn/started", "data": {} }),
        serde_json::json!({
            "seq": 601u64,
            "createdAt": 110u64,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "Early message before tool output." } }
        }),
    ];
    for s in 602u64..807u64 {
        early_msg_events.push(serde_json::json!({
            "seq": s,
            "createdAt": 110u64 + (s - 601),
            "type": "item/commandExecution/outputDelta",
            "data": { "delta": "log line\n" }
        }));
    }
    early_msg_events.push(serde_json::json!({
        "seq": 807u64,
        "createdAt": 999u64,
        "type": "turn/completed",
        "data": { "status": "completed" }
    }));

    let mut delta_disconnect_events = vec![
        serde_json::json!({ "seq": 900u64, "createdAt": 100u64, "type": "turn/started", "data": {} }),
        serde_json::json!({
            "seq": 901u64,
            "createdAt": 101u64,
            "type": "item/agentMessage/delta",
            "data": { "delta": "Prefix " }
        }),
    ];
    let mut full_delta_body = String::from("Prefix ");
    for s in 902u64..1125u64 {
        delta_disconnect_events.push(serde_json::json!({
            "seq": s,
            "createdAt": 101u64 + (s - 901),
            "type": "item/agentMessage/delta",
            "data": { "delta": "x" }
        }));
        full_delta_body.push('x');
    }
    delta_disconnect_events.push(serde_json::json!({
        "seq": 1125u64,
        "createdAt": 990u64,
        "type": "item/agentMessage/delta",
        "data": { "delta": " suffix" }
    }));
    full_delta_body.push_str(" suffix");
    delta_disconnect_events.push(serde_json::json!({
        "seq": 1126u64,
        "createdAt": 999u64,
        "type": "turn/completed",
        "data": { "status": "completed" }
    }));

    let wave = WaveSlug::parse("ws-backfill").unwrap();
    let proj = BbProjectId::parse("proj_backfill").unwrap();
    let role_a = RoleName::parse("delayed-turn2").unwrap();
    let role_b = RoleName::parse("same-turn1").unwrap();
    let role_e = RoleName::parse("early-msg").unwrap();
    let role_f = RoleName::parse("disc-delta").unwrap();

    let tid_a = BbThreadId::parse("th_backfill_delayed").unwrap();
    let tid_b = BbThreadId::parse("th_backfill_same").unwrap();
    let tid_e = BbThreadId::parse("th_backfill_early_msg").unwrap();
    let tid_f = BbThreadId::parse("th_backfill_disc_delta").unwrap();

    let drop_next_backfill = Arc::new(AtomicBool::new(false));
    let drop_srv = drop_next_backfill.clone();

    let server_task = tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                break;
            };
            let ws = ws::WsConn::accept(tcp, token).await.unwrap();
            let (mut ws_reader, mut ws_writer) = ws.into_split();
            ws_writer
                .send_text(
                    &serde_json::to_string(&protocol::Up::Hello {
                        plugin_version: "0.1.0".into(),
                        sdk_version: "0.6.132".into(),
                    })
                    .unwrap(),
                )
                .await
                .unwrap();
            while let Ok(Some(ws::WsInbound::Text(raw))) = ws_reader.recv().await {
                let down: protocol::Down = serde_json::from_str(&raw).unwrap();
                if let protocol::Down::EventsPage {
                    req_id,
                    thread_id,
                    before_seq,
                    limit,
                    order,
                    ..
                } = down
                {
                    if thread_id == "th_backfill_disc_delta"
                        && before_seq.is_some()
                        && drop_srv.swap(false, Ordering::SeqCst)
                    {
                        break;
                    }
                    let source = if thread_id == "th_backfill_delayed" {
                        &turn2_events
                    } else if thread_id == "th_backfill_early_msg" {
                        &early_msg_events
                    } else if thread_id == "th_backfill_disc_delta" {
                        &delta_disconnect_events
                    } else {
                        &single_long_turn_events
                    };
                    let mut filtered: Vec<serde_json::Value> = source
                        .iter()
                        .filter(|r| {
                            let seq = r.get("seq").and_then(|v| v.as_u64()).unwrap_or(0);
                            before_seq.is_none_or(|b| seq < b)
                        })
                        .cloned()
                        .collect();
                    if order == Some(protocol::EventsOrder::Desc) {
                        filtered.reverse();
                    }
                    filtered.truncate(limit as usize);
                    let reply = protocol::Up::Result {
                        req_id,
                        ok: true,
                        value: serde_json::Value::Array(filtered),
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
    wc_rx.await.unwrap();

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
                goal: Body::parse("test ws start backfill").unwrap(),
                output_dir: None,
                defaults: AgentSpec {
                    provider: ProviderId::parse("pi").unwrap(),
                    model: None,
                    account: None,
                    reasoning: None,
                    service_tier: None,
                    permission: PermissionMode::Full,
                    workspace: Workspace::ProjectDefault,
                },
                workers: [&role_a, &role_b, &role_e, &role_f]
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

    for (role, tid) in [
        (&role_a, &tid_a),
        (&role_b, &tid_b),
        (&role_e, &tid_e),
        (&role_f, &tid_f),
    ] {
        let obs = Observation::Spawned {
            attempt: 1,
            thread: tid.clone(),
        };
        sys.call(WaveObserve {
            wave: wave.clone(),
            role: role.clone(),
            observation: obs.clone(),
        })
        .await
        .unwrap();
        bridge.observe_wave_event(
            wave.clone(),
            WaveEvent::WorkerObserved {
                role: role.clone(),
                observation: obs,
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

    let worker_p = |r: &RoleName| Principal::Worker {
        wave: wave.clone(),
        role: r.clone(),
    };

    harness
        .client(worker_p(&role_a))
        .call(RoomPost {
            room: RoomRef::Id { id: room.clone() },
            body: Body::parse("Identical verdict.").unwrap(),
            re: None,
            after: None,
            labels: Vec::new(),
            task: None,
            idem: Some(rex_wave_waves::mirror_idem_key(&wave, &role_a, &tid_a, "s10").unwrap()),
            origin: rex_wave_api::room::PostOrigin::Direct,
        })
        .await
        .unwrap();

    harness
        .client(worker_p(&role_b))
        .call(RoomPost {
            room: RoomRef::Id { id: room.clone() },
            body: Body::parse("Long single turn.").unwrap(),
            re: None,
            after: None,
            labels: Vec::new(),
            task: None,
            idem: Some(rex_wave_waves::mirror_idem_key(&wave, &role_b, &tid_b, "s300").unwrap()),
            origin: rex_wave_api::room::PostOrigin::Direct,
        })
        .await
        .unwrap();

    harness
        .client(worker_p(&role_f))
        .call(RoomPost {
            room: RoomRef::Id { id: room.clone() },
            body: Body::parse(full_delta_body).unwrap(),
            re: None,
            after: None,
            labels: Vec::new(),
            task: None,
            idem: Some(rex_wave_waves::mirror_idem_key(&wave, &role_f, &tid_f, "s900").unwrap()),
            origin: rex_wave_api::room::PostOrigin::Direct,
        })
        .await
        .unwrap();

    for (role, tid) in [(&role_a, &tid_a), (&role_b, &tid_b), (&role_e, &tid_e)] {
        let page1 = bridge.fetch_recent_thread_rows(tid).await;
        assert_eq!(page1.len(), 200);
        bridge
            .mirror_completed_turn_from_rows(&wave, role, tid, &page1)
            .await;
        bridge
            .mirror_completed_turn_from_rows(&wave, role, tid, &page1)
            .await;
    }

    let page1_f = bridge.fetch_recent_thread_rows(&tid_f).await;
    assert_eq!(page1_f.len(), 200);
    drop_next_backfill.store(true, Ordering::SeqCst);
    bridge
        .mirror_completed_turn_from_rows(&wave, &role_f, &tid_f, &page1_f)
        .await;

    let (wc_tx2, wc_rx2) = oneshot::channel();
    bridge
        .owner
        .send(OwnerMsg::WaitConnected { reply: wc_tx2 })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), wc_rx2)
        .await
        .unwrap()
        .unwrap();
    bridge
        .mirror_completed_turn_from_rows(&wave, &role_f, &tid_f, &page1_f)
        .await;

    let read_page = owner
        .call(Read::stream(
            StreamId::Room { room },
            Seq::ORIGIN,
            Some(100),
        ))
        .await
        .unwrap();
    let count_for = |r: &RoleName| -> usize {
        let p = worker_p(r);
        read_page
            .entries
            .iter()
            .filter(|e| e.by == p && matches!(e.event, Event::Room(RoomEvent::Posted { .. })))
            .count()
    };

    assert_eq!(count_for(&role_a), 2, "untruncated s10 vs backfilled s20");
    assert_eq!(count_for(&role_b), 1, "untruncated s300 deduped");
    assert_eq!(
        count_for(&role_e),
        1,
        "final agentMessage outside newest 200 events backfills before Ignore"
    );
    assert_eq!(
        count_for(&role_f),
        1,
        "disconnect during older-page backfill never publishes partial delta suffix"
    );

    let _ = shutdown_tx.send(true);
    let _ = bridge_runner.await;
    server_task.abort();
}

#[tokio::test]
async fn reconnect_reconciles_unmirrored_turn_after_mid_backfill_disconnect() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let token = "tok_reconnect_mirror";
    let drop_backfill_f = Arc::new(AtomicBool::new(false));
    let drop_backfill_g = Arc::new(AtomicBool::new(false));
    let drop_srv_f = drop_backfill_f.clone();
    let drop_srv_g = drop_backfill_g.clone();

    let full_delta_body = "HEAD-FROM-OLDER-PAGE::TAIL-IN-NEWEST-PAGE";
    let build_long_turn_events = || {
        let mut events = Vec::with_capacity(235);
        events.push(serde_json::json!({
            "seq": 905u64,
            "createdAt": 1_000u64,
            "type": "turn/started",
            "data": {}
        }));
        events.push(serde_json::json!({
            "seq": 906u64,
            "createdAt": 1_001u64,
            "type": "item/agentMessage/delta",
            "data": { "delta": "HEAD-FROM-OLDER-PAGE::" }
        }));
        for i in 0..218u64 {
            events.push(serde_json::json!({
                "seq": 907 + i,
                "createdAt": 1_002 + i,
                "type": "tool/progress",
                "data": { "step": i }
            }));
        }
        events.push(serde_json::json!({
            "seq": 1125u64,
            "createdAt": 1_225u64,
            "type": "item/agentMessage/delta",
            "data": { "delta": "TAIL-IN-NEWEST-PAGE" }
        }));
        events.push(serde_json::json!({
            "seq": 1126u64,
            "createdAt": 1_226u64,
            "type": "turn/completed",
            "data": { "status": "completed" }
        }));
        events
    };
    let mut events_f = build_long_turn_events();
    let mut events_g = build_long_turn_events();

    let server_task = tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let Ok(ws) = ws::WsConn::accept(tcp, token).await else {
                continue;
            };
            let (mut ws_reader, mut ws_writer) = ws.into_split();
            let _ = ws_writer
                .send_text(
                    &serde_json::to_string(&protocol::Up::Hello {
                        plugin_version: "0.1.0".into(),
                        sdk_version: "0.6.132".into(),
                    })
                    .unwrap(),
                )
                .await;
            while let Ok(Some(ws::WsInbound::Text(raw))) = ws_reader.recv().await {
                let down: protocol::Down = serde_json::from_str(&raw).unwrap();
                match down {
                    protocol::Down::EventsPage {
                        req_id,
                        thread_id,
                        after_seq,
                        before_seq,
                        limit,
                        order,
                    } => {
                        if thread_id == "th_reconnect_f"
                            && before_seq.is_some()
                            && drop_srv_f.swap(false, Ordering::SeqCst)
                        {
                            events_f.extend([
                                serde_json::json!({
                                    "seq": 1127u64,
                                    "createdAt": 1_300u64,
                                    "type": "turn/started",
                                    "data": {}
                                }),
                                serde_json::json!({
                                    "seq": 1128u64,
                                    "createdAt": 1_301u64,
                                    "type": "item/agentMessage/delta",
                                    "data": { "delta": "second reply" }
                                }),
                                serde_json::json!({
                                    "seq": 1129u64,
                                    "createdAt": 1_302u64,
                                    "type": "turn/completed",
                                    "data": { "status": "completed" }
                                }),
                            ]);
                            break;
                        }
                        if thread_id == "th_reconnect_g"
                            && before_seq.is_some()
                            && drop_srv_g.swap(false, Ordering::SeqCst)
                        {
                            events_g.extend([
                                serde_json::json!({
                                    "seq": 1127u64,
                                    "createdAt": 1_300u64,
                                    "type": "turn/started",
                                    "data": {}
                                }),
                                serde_json::json!({
                                    "seq": 1128u64,
                                    "createdAt": 1_301u64,
                                    "type": "item/completed",
                                    "data": {
                                        "item": {
                                            "type": "agentMessage",
                                            "text": "second reply"
                                        }
                                    }
                                }),
                                serde_json::json!({
                                    "seq": 1129u64,
                                    "createdAt": 1_302u64,
                                    "type": "turn/completed",
                                    "data": { "status": "completed" }
                                }),
                            ]);
                            break;
                        }
                        let source = if thread_id == "th_reconnect_f" {
                            &events_f
                        } else {
                            &events_g
                        };
                        let mut filtered: Vec<serde_json::Value> = source
                            .iter()
                            .filter(|r| {
                                let seq = r.get("seq").and_then(|v| v.as_u64()).unwrap_or(0);
                                after_seq.is_none_or(|a| seq > a)
                                    && before_seq.is_none_or(|b| seq < b)
                            })
                            .cloned()
                            .collect();
                        if order == Some(protocol::EventsOrder::Desc) {
                            filtered.reverse();
                        }
                        filtered.truncate(limit as usize);
                        let reply = protocol::Up::Result {
                            req_id,
                            ok: true,
                            value: serde_json::Value::Array(filtered),
                        };
                        let _ = ws_writer
                            .send_text(&serde_json::to_string(&reply).unwrap())
                            .await;
                    }
                    protocol::Down::ThreadContext { req_id, .. } => {
                        let reply = protocol::Up::Result {
                            req_id,
                            ok: true,
                            value: serde_json::json!({}),
                        };
                        let _ = ws_writer
                            .send_text(&serde_json::to_string(&reply).unwrap())
                            .await;
                    }
                    _ => {}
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
    let _ = bridge.backend.set(Arc::new(harness.clone()));
    let sys = harness.client(Principal::System {
        part: SystemPart::WaveConductor,
    });
    let owner = harness.client(Principal::Operator {
        seat: SeatName::parse("owner").unwrap(),
    });
    let wave = WaveSlug::parse("reconnect-mirror").unwrap();
    let proj = BbProjectId::parse("proj_reconnect").unwrap();
    let role_f = RoleName::parse("reconcile-disc").unwrap();
    let role_g = RoleName::parse("signal-disc").unwrap();
    let tid_f = BbThreadId::parse("th_reconnect_f").unwrap();
    let tid_g = BbThreadId::parse("th_reconnect_g").unwrap();

    owner
        .call(WaveStart {
            spec: WaveSpec {
                slug: wave.clone(),
                project: proj.clone(),
                goal: Body::parse("test reconnect mirror recovery").unwrap(),
                output_dir: None,
                defaults: AgentSpec {
                    provider: ProviderId::parse("pi").unwrap(),
                    model: None,
                    account: None,
                    reasoning: None,
                    service_tier: None,
                    permission: PermissionMode::Full,
                    workspace: Workspace::ProjectDefault,
                },
                workers: [&role_f, &role_g]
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

    for (role, tid) in [(&role_f, &tid_f), (&role_g, &tid_g)] {
        let obs = Observation::Spawned {
            attempt: 1,
            thread: tid.clone(),
        };
        sys.call(WaveObserve {
            wave: wave.clone(),
            role: role.clone(),
            observation: obs.clone(),
        })
        .await
        .unwrap();
        bridge.observe_wave_event(
            wave.clone(),
            WaveEvent::WorkerObserved {
                role: role.clone(),
                observation: obs,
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
    bridge.reconcile_live_workers().await;

    let reset_for_probe = |r: &RoleName| Principal::Worker {
        wave: wave.clone(),
        role: r.clone(),
    };

    let _ = shutdown_tx.send(true);
    let _ = bridge_runner.await;

    let bridge2 = BbBridge::with_data_dir(
        BridgeConfig {
            url: format!("ws://{addr}/bridge"),
            token: token.into(),
        },
        None,
    );
    let (harness2, _frame_rx2) = LoopbackHarness::new(bridge2.clone());
    let _ = bridge2.backend.set(Arc::new(harness2.clone()));
    let sys2 = harness2.client(Principal::System {
        part: SystemPart::WaveConductor,
    });
    let owner2 = harness2.client(Principal::Operator {
        seat: SeatName::parse("owner").unwrap(),
    });
    owner2
        .call(WaveStart {
            spec: WaveSpec {
                slug: wave.clone(),
                project: proj.clone(),
                goal: Body::parse("test reconnect mirror recovery").unwrap(),
                output_dir: None,
                defaults: AgentSpec {
                    provider: ProviderId::parse("pi").unwrap(),
                    model: None,
                    account: None,
                    reasoning: None,
                    service_tier: None,
                    permission: PermissionMode::Full,
                    workspace: Workspace::ProjectDefault,
                },
                workers: [&role_f, &role_g]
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
    sys2.call(RoomEnsure {
        room: RoomRef::Id { id: room.clone() },
        topic: None,
        origin: Some(RoomOrigin::Wave { wave: wave.clone() }),
    })
    .await
    .unwrap();
    for (role, tid) in [(&role_f, &tid_f), (&role_g, &tid_g)] {
        let obs = Observation::Spawned {
            attempt: 1,
            thread: tid.clone(),
        };
        sys2.call(WaveObserve {
            wave: wave.clone(),
            role: role.clone(),
            observation: obs.clone(),
        })
        .await
        .unwrap();
        bridge2.observe_wave_event(
            wave.clone(),
            WaveEvent::WorkerObserved {
                role: role.clone(),
                observation: obs,
            },
        );
        sys2.call(RoomJoin {
            room: RoomRef::Id { id: room.clone() },
            member: Some(reset_for_probe(role)),
            handle: Handle::parse(role.as_str()).ok(),
        })
        .await
        .unwrap();
    }

    bridge2
        .owner
        .send(OwnerMsg::AdvanceSeq {
            thread: tid_f.clone(),
            seq: 925,
        })
        .unwrap();
    bridge2
        .owner
        .send(OwnerMsg::AdvanceSeq {
            thread: tid_g.clone(),
            seq: 1126,
        })
        .unwrap();
    drop_backfill_f.store(true, Ordering::SeqCst);

    let (shutdown_tx2, shutdown_rx2) = watch::channel(false);
    let bridge_runner2 = tokio::spawn({
        let b = bridge2.clone();
        let h = harness2.clone();
        async move { b.run_until(h, shutdown_rx2).await }
    });

    tokio::time::timeout(Duration::from_secs(5), async {
        while drop_backfill_f.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    let (wc_tx2, wc_rx2) = oneshot::channel();
    bridge2
        .owner
        .send(OwnerMsg::WaitConnected { reply: wc_tx2 })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), wc_rx2)
        .await
        .unwrap()
        .unwrap();

    let _ = AgentFeed::page(&*bridge2, &wave, &role_g, Some(BbSeq(1120)), 50)
        .await
        .unwrap();
    drop_backfill_g.store(true, Ordering::SeqCst);
    bridge2
        .on_thread_signal(protocol::Up::Thread {
            signal: protocol::ThreadSignal::Idle,
            thread_id: tid_g.to_string(),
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
    assert!(!drop_backfill_g.load(Ordering::SeqCst));

    let (wc_tx3, wc_rx3) = oneshot::channel();
    bridge2
        .owner
        .send(OwnerMsg::WaitConnected { reply: wc_tx3 })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), wc_rx3)
        .await
        .unwrap()
        .unwrap();
    bridge2.reconcile_live_workers().await;

    let read_page = owner2
        .call(Read::stream(
            StreamId::Room { room },
            Seq::ORIGIN,
            Some(100),
        ))
        .await
        .unwrap();
    for (label, role) in [("reconcile-disc", &role_f), ("signal-disc", &role_g)] {
        let p = reset_for_probe(role);
        let bodies: Vec<&str> = read_page
            .entries
            .iter()
            .filter(|e| e.by == p)
            .filter_map(|e| match &e.event {
                Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(
            bodies,
            vec![full_delta_body, "second reply"],
            "{label}: reconnect must publish all completed turns in sequence order"
        );
    }

    let _ = shutdown_tx2.send(true);
    let _ = bridge_runner2.await;
    server_task.abort();
}

#[tokio::test]
async fn late_mirror_from_replaced_thread_never_suppresses_replacement_replies() {
    let bridge = BbBridge::with_data_dir(
        BridgeConfig {
            url: "ws://127.0.0.1:9/unused".into(),
            token: String::new(),
        },
        None,
    );
    let (harness, _frame_rx) = LoopbackHarness::new(bridge.clone());
    let _ = bridge.backend.set(Arc::new(harness.clone()));
    let sys = harness.client(Principal::System {
        part: SystemPart::WaveConductor,
    });
    let owner = harness.client(Principal::Operator {
        seat: SeatName::parse("owner").unwrap(),
    });
    let wave = WaveSlug::parse("replaced-thread-mirror").unwrap();
    let proj = BbProjectId::parse("proj_replaced").unwrap();
    let role_a = RoleName::parse("writer").unwrap();
    let role_b = RoleName::parse("same-text").unwrap();
    let old_tid_a = BbThreadId::parse(format!("th_old_a_{}", "x".repeat(230))).unwrap();
    let new_tid_a = BbThreadId::parse("th_new_a").unwrap();
    let old_tid_b = BbThreadId::parse("th_old_b").unwrap();
    let new_tid_b = BbThreadId::parse("th_new_b").unwrap();

    owner
        .call(WaveStart {
            spec: WaveSpec {
                slug: wave.clone(),
                project: proj.clone(),
                goal: Body::parse("test replacement thread mirror isolation").unwrap(),
                output_dir: None,
                defaults: AgentSpec {
                    provider: ProviderId::parse("pi").unwrap(),
                    model: None,
                    account: None,
                    reasoning: None,
                    service_tier: None,
                    permission: PermissionMode::Full,
                    workspace: Workspace::ProjectDefault,
                },
                workers: [&role_a, &role_b]
                    .into_iter()
                    .map(|r| WorkerSpec {
                        role: r.clone(),
                        agent: None,
                        brief: Body::parse("write").unwrap(),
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

    for (role, old_tid, new_tid) in [
        (&role_a, &old_tid_a, &new_tid_a),
        (&role_b, &old_tid_b, &new_tid_b),
    ] {
        let spawned1 = Observation::Spawned {
            attempt: 1,
            thread: old_tid.clone(),
        };
        sys.call(WaveObserve {
            wave: wave.clone(),
            role: role.clone(),
            observation: spawned1.clone(),
        })
        .await
        .unwrap();
        bridge.observe_wave_event(
            wave.clone(),
            WaveEvent::WorkerObserved {
                role: role.clone(),
                observation: spawned1,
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
        bridge.observe_wave_event(
            wave.clone(),
            WaveEvent::WorkerObserved {
                role: role.clone(),
                observation: Observation::Spawned {
                    attempt: 2,
                    thread: new_tid.clone(),
                },
            },
        );
    }

    for (tid, start, body) in [
        (&old_tid_a, 701u64, "old reply"),
        (&new_tid_a, 1u64, "replacement reply"),
    ] {
        let rows = [
            serde_json::json!({ "seq": start, "type": "turn/started", "createdAt": 1_000 }),
            serde_json::json!({
                "seq": start + 1,
                "type": "item/completed",
                "createdAt": 1_001,
                "data": { "item": { "type": "agentMessage", "text": body } }
            }),
            serde_json::json!({
                "seq": start + 2,
                "type": "turn/completed",
                "createdAt": 1_002,
                "data": {}
            }),
        ];
        assert!(
            bridge
                .mirror_completed_turn_from_rows(&wave, &role_a, tid, &rows)
                .await
        );
    }

    for (tid, start) in [(&old_tid_b, 901u64), (&new_tid_b, 1u64)] {
        let rows = [
            serde_json::json!({ "seq": start, "type": "turn/started", "createdAt": 2_000 }),
            serde_json::json!({
                "seq": start + 1,
                "type": "item/completed",
                "createdAt": 2_001,
                "data": { "item": { "type": "agentMessage", "text": "Done." } }
            }),
            serde_json::json!({
                "seq": start + 2,
                "type": "turn/completed",
                "createdAt": 2_002,
                "data": {}
            }),
        ];
        assert!(
            bridge
                .mirror_completed_turn_from_rows(&wave, &role_b, tid, &rows)
                .await
        );
    }

    let locked = harness.inner.lock().await;
    let entries = &locked.entries[&StreamId::Room { room }];
    let pa = Principal::Worker {
        wave: wave.clone(),
        role: role_a.clone(),
    };
    let pb = Principal::Worker {
        wave: wave.clone(),
        role: role_b.clone(),
    };
    let bodies_a: Vec<&str> = entries
        .iter()
        .filter(|e| e.by == pa)
        .filter_map(|e| match &e.event {
            Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
            _ => None,
        })
        .collect();
    let bodies_b: Vec<&str> = entries
        .iter()
        .filter(|e| e.by == pb)
        .filter_map(|e| match &e.event {
            Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(bodies_a, vec!["old reply", "replacement reply"]);
    assert_eq!(bodies_b, vec!["Done.", "Done."]);
}

#[tokio::test]
async fn shared_legacy_key_survives_room_scan_past_8000_posts() {
    let bridge = BbBridge::with_data_dir(
        BridgeConfig {
            url: "ws://127.0.0.1:9/unused".into(),
            token: String::new(),
        },
        None,
    );
    let (harness, _frame_rx) = LoopbackHarness::new(bridge.clone());
    let _ = bridge.backend.set(Arc::new(harness.clone()));
    let sys = harness.client(Principal::System {
        part: SystemPart::WaveConductor,
    });
    let owner = harness.client(Principal::Operator {
        seat: SeatName::parse("owner").unwrap(),
    });
    let wave = WaveSlug::parse("long-mirror-scan").unwrap();
    let proj = BbProjectId::parse("proj_mirror").unwrap();
    let role = RoleName::parse("writer").unwrap();
    let long_tid = BbThreadId::parse(format!("th_{}", "x".repeat(235))).unwrap();

    owner
        .call(WaveStart {
            spec: WaveSpec {
                slug: wave.clone(),
                project: proj.clone(),
                goal: Body::parse("test legacy mirror dedupe across 8000+ room posts").unwrap(),
                output_dir: None,
                defaults: AgentSpec {
                    provider: ProviderId::parse("pi").unwrap(),
                    model: None,
                    account: None,
                    reasoning: None,
                    service_tier: None,
                    permission: PermissionMode::Full,
                    workspace: Workspace::ProjectDefault,
                },
                workers: vec![WorkerSpec {
                    role: role.clone(),
                    agent: None,
                    brief: Body::parse("write").unwrap(),
                    output_dir: None,
                    writes: Vec::new(),
                    return_schema: None,
                }],
            },
            idem: None,
            config_defaults: Default::default(),
        })
        .await
        .unwrap();
    let spawned = Observation::Spawned {
        attempt: 1,
        thread: long_tid.clone(),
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
            observation: spawned.clone(),
        },
    );

    let room = rex_wave_waves::wave_room(&wave, &proj);
    sys.call(RoomEnsure {
        room: RoomRef::Id { id: room.clone() },
        topic: None,
        origin: Some(RoomOrigin::Wave { wave: wave.clone() }),
    })
    .await
    .unwrap();
    let worker_principal = Principal::Worker {
        wave: wave.clone(),
        role: role.clone(),
    };
    sys.call(RoomJoin {
        room: RoomRef::Id { id: room.clone() },
        member: Some(worker_principal.clone()),
        handle: Handle::parse("writer").ok(),
    })
    .await
    .unwrap();

    let start_idem = rex_wave_waves::mirror_idem_key(&wave, &role, &long_tid, "s999999999")
        .expect("hashed start-anchor idem key");
    harness
        .client(worker_principal.clone())
        .call(RoomPost {
            room: RoomRef::Id { id: room.clone() },
            body: Body::parse("pre-upgrade mirrored turn").unwrap(),
            re: None,
            after: None,
            labels: Vec::new(),
            task: None,
            idem: Some(start_idem),
            origin: rex_wave_api::room::PostOrigin::Direct,
        })
        .await
        .unwrap();

    for _ in 0..1_100 {
        owner
            .call(RoomPost {
                room: RoomRef::Id { id: room.clone() },
                body: Body::parse("unrelated room traffic").unwrap(),
                re: None,
                after: None,
                labels: Vec::new(),
                task: None,
                idem: None,
                origin: rex_wave_api::room::PostOrigin::Direct,
            })
            .await
            .unwrap();
    }

    let turn1_rows = vec![
        serde_json::json!({
            "seq": 999_999_999u64,
            "createdAt": 900u64,
            "type": "turn/started",
            "data": {}
        }),
        serde_json::json!({
            "seq": 1_000_000_000u64,
            "createdAt": 950u64,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "pre-upgrade mirrored turn" } }
        }),
        serde_json::json!({
            "seq": 1_000_000_001u64,
            "createdAt": 990u64,
            "type": "turn/completed",
            "data": {}
        }),
    ];
    assert!(
        bridge
            .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &turn1_rows)
            .await
    );
    assert!(
        bridge
            .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &turn1_rows)
            .await
    );

    let count_mirrored = || async {
        let locked = harness.inner.lock().await;
        locked.entries[&StreamId::Room { room: room.clone() }]
            .iter()
            .filter(|e| {
                matches!(
                    &e.event,
                    Event::Room(RoomEvent::Posted { body, .. })
                        if body.as_str() == "pre-upgrade mirrored turn"
                )
            })
            .count()
    };
    assert_eq!(
        count_mirrored().await,
        1,
        "shared legacy key followed by 8,001 room posts must reconcile without duplicating"
    );

    let mut both_turns_rows = turn1_rows.clone();
    both_turns_rows.extend([
        serde_json::json!({
            "seq": 1_000_000_010u64,
            "createdAt": 2_000u64,
            "type": "turn/started",
            "data": {}
        }),
        serde_json::json!({
            "seq": 1_000_000_011u64,
            "createdAt": 2_050u64,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "pre-upgrade mirrored turn" } }
        }),
        serde_json::json!({
            "seq": 1_000_000_012u64,
            "createdAt": 2_090u64,
            "type": "turn/completed",
            "data": {}
        }),
    ]);
    let cold_bridge = BbBridge::with_data_dir(
        BridgeConfig {
            url: "ws://127.0.0.1:9/unused".into(),
            token: String::new(),
        },
        None,
    );
    let _ = cold_bridge.backend.set(Arc::new(harness.clone()));
    cold_bridge.observe_wave_event(
        wave.clone(),
        WaveEvent::WorkerObserved {
            role: role.clone(),
            observation: spawned,
        },
    );
    assert!(
        cold_bridge
            .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &both_turns_rows)
            .await
    );
    assert!(
        bridge
            .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &both_turns_rows)
            .await
    );
    assert_eq!(
        count_mirrored().await,
        2,
        "distinct second turn with identical text must still publish once past 8,001 room posts"
    );
}

#[tokio::test]
async fn failed_final_turn_still_mirrors_earlier_successful_reply_on_restart() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let token = "tok_failed_tail_restart";

    let mut short_fail_events = vec![
        serde_json::json!({ "seq": 905u64, "createdAt": 100u64, "type": "turn/started", "data": {} }),
        serde_json::json!({
            "seq": 906u64,
            "createdAt": 101u64,
            "type": "item/agentMessage/delta",
            "data": { "delta": "Prefix " }
        }),
    ];
    let mut full_delta_body = String::from("Prefix ");
    for s in 907u64..1125u64 {
        short_fail_events.push(serde_json::json!({
            "seq": s,
            "createdAt": 101u64 + (s - 906),
            "type": "item/agentMessage/delta",
            "data": { "delta": "x" }
        }));
        full_delta_body.push('x');
    }
    short_fail_events.push(serde_json::json!({
        "seq": 1125u64,
        "createdAt": 990u64,
        "type": "item/agentMessage/delta",
        "data": { "delta": " suffix" }
    }));
    full_delta_body.push_str(" suffix");
    short_fail_events.push(serde_json::json!({
        "seq": 1126u64,
        "createdAt": 999u64,
        "type": "turn/completed",
        "data": { "status": "completed" }
    }));
    let mut long_fail_events = short_fail_events.clone();
    let mut refused_page_events = short_fail_events.clone();
    refused_page_events.splice(
        0..0,
        [
            serde_json::json!({ "seq": 901u64, "createdAt": 80u64, "type": "turn/started", "data": {} }),
            serde_json::json!({
                "seq": 902u64,
                "createdAt": 81u64,
                "type": "item/agentMessage/delta",
                "data": { "delta": "First reply" }
            }),
            serde_json::json!({
                "seq": 903u64,
                "createdAt": 82u64,
                "type": "turn/completed",
                "data": { "status": "completed" }
            }),
        ],
    );
    let live_fail_events = {
        let mut v = short_fail_events.clone();
        v.push(serde_json::json!({
            "seq": 1127u64,
            "createdAt": 1_010u64,
            "type": "turn/started",
            "data": {}
        }));
        v.push(serde_json::json!({
            "seq": 1128u64,
            "createdAt": 1_011u64,
            "type": "item/agentMessage/delta",
            "data": { "delta": "failed turn partial" }
        }));
        v.push(serde_json::json!({
            "seq": 1129u64,
            "createdAt": 1_012u64,
            "type": "turn/completed",
            "data": { "status": "completed" }
        }));
        v.push(serde_json::json!({
            "seq": 1130u64,
            "createdAt": 1_013u64,
            "type": "thread/contextWindowUsage/updated",
            "data": {}
        }));
        v
    };
    short_fail_events.push(serde_json::json!({
        "seq": 1127u64,
        "createdAt": 1_010u64,
        "type": "turn/started",
        "data": {}
    }));
    short_fail_events.push(serde_json::json!({
        "seq": 1128u64,
        "createdAt": 1_012u64,
        "type": "turn/completed",
        "data": { "status": "failed", "error": { "message": "upstream timeout" } }
    }));

    long_fail_events.push(serde_json::json!({
        "seq": 1127u64,
        "createdAt": 1_010u64,
        "type": "turn/started",
        "data": {}
    }));
    for s in 1128u64..1330u64 {
        long_fail_events.push(serde_json::json!({
            "seq": s,
            "createdAt": 1_010u64 + (s - 1127),
            "type": "item/commandExecution/outputDelta",
            "data": { "delta": "stderr\n" }
        }));
    }
    long_fail_events.push(serde_json::json!({
        "seq": 1330u64,
        "createdAt": 1_300u64,
        "type": "turn/completed",
        "data": { "status": "failed", "error": { "message": "long turn crashed" } }
    }));

    refused_page_events.push(serde_json::json!({
        "seq": 1127u64,
        "createdAt": 1_010u64,
        "type": "turn/started",
        "data": {}
    }));
    for s in 1128u64..1975u64 {
        refused_page_events.push(serde_json::json!({
            "seq": s,
            "createdAt": 1_010u64 + (s - 1127),
            "type": "item/commandExecution/outputDelta",
            "data": { "delta": "stderr\n" }
        }));
    }
    refused_page_events.push(serde_json::json!({
        "seq": 1975u64,
        "createdAt": 1_999u64,
        "type": "item/agentMessage/delta",
        "data": { "delta": "refused draft that must never publish" }
    }));
    refused_page_events.push(serde_json::json!({
        "seq": 1976u64,
        "createdAt": 2_000u64,
        "type": "turn/completed",
        "data": { "status": "completed" }
    }));
    refused_page_events.push(serde_json::json!({
        "seq": 1977u64,
        "createdAt": 2_001u64,
        "type": "provider/error",
        "data": {
            "willRetry": false,
            "message": "blocked by policy",
            "errorInfo": { "category": "policy" }
        }
    }));
    for s in 1978u64..2828u64 {
        refused_page_events.push(serde_json::json!({
            "seq": s,
            "createdAt": 2_001u64 + (s - 1977),
            "type": "thread/contextWindowUsage/updated",
            "data": {}
        }));
    }

    let wave = WaveSlug::parse("failed-tail-restart").unwrap();
    let proj = BbProjectId::parse("proj_failed_tail").unwrap();
    let role_short = RoleName::parse("short-fail").unwrap();
    let role_long = RoleName::parse("long-fail").unwrap();
    let role_refused = RoleName::parse("refused-page").unwrap();
    let role_live = RoleName::parse("live-fail").unwrap();
    let tid_short = BbThreadId::parse("th_short_fail").unwrap();
    let tid_long = BbThreadId::parse("th_long_fail").unwrap();
    let tid_refused = BbThreadId::parse("th_refused_page").unwrap();
    let tid_live = BbThreadId::parse("th_live_fail").unwrap();

    let mut events_map: HashMap<String, Vec<serde_json::Value>> = HashMap::new();
    events_map.insert(tid_short.to_string(), short_fail_events);
    events_map.insert(tid_long.to_string(), long_fail_events);
    events_map.insert(tid_refused.to_string(), refused_page_events);
    events_map.insert(tid_live.to_string(), live_fail_events);
    let events_map = Arc::new(events_map);

    let server_task = tokio::spawn({
        let events_map = events_map.clone();
        async move {
            loop {
                let Ok((tcp, _)) = listener.accept().await else {
                    break;
                };
                let Ok(ws) = ws::WsConn::accept(tcp, token).await else {
                    continue;
                };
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
                        let mut rows: Vec<serde_json::Value> = events_map
                            .get(&thread_id)
                            .cloned()
                            .unwrap_or_default()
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
                goal: Body::parse("settle earlier reply before failed final turn").unwrap(),
                output_dir: None,
                defaults: AgentSpec {
                    provider: ProviderId::parse("pi").unwrap(),
                    model: None,
                    account: None,
                    reasoning: None,
                    service_tier: None,
                    permission: PermissionMode::Full,
                    workspace: Workspace::ProjectDefault,
                },
                workers: [&role_short, &role_long, &role_refused, &role_live]
                    .into_iter()
                    .map(|r| WorkerSpec {
                        role: r.clone(),
                        agent: None,
                        brief: Body::parse("reply").unwrap(),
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

    for (role, tid) in [
        (&role_short, &tid_short),
        (&role_long, &tid_long),
        (&role_refused, &tid_refused),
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

    bridge.reconcile_live_workers().await;
    bridge.reconcile_live_workers().await;

    let spawned_live = Observation::Spawned {
        attempt: 1,
        thread: tid_live.clone(),
    };
    sys.call(WaveObserve {
        wave: wave.clone(),
        role: role_live.clone(),
        observation: spawned_live.clone(),
    })
    .await
    .unwrap();
    bridge.observe_wave_event(
        wave.clone(),
        WaveEvent::WorkerObserved {
            role: role_live.clone(),
            observation: spawned_live,
        },
    );
    sys.call(RoomJoin {
        room: RoomRef::Id { id: room.clone() },
        member: Some(Principal::Worker {
            wave: wave.clone(),
            role: role_live.clone(),
        }),
        handle: Handle::parse(role_live.as_str()).ok(),
    })
    .await
    .unwrap();
    bridge
        .on_thread_signal(protocol::Up::Thread {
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
        })
        .await;
    bridge.reconcile_live_workers().await;

    let read_page = owner
        .call(Read::stream(
            StreamId::Room { room },
            Seq::ORIGIN,
            Some(100),
        ))
        .await
        .unwrap();
    let snap = owner.call(WaveView { wave: wave.clone() }).await.unwrap();
    for (label, role, expect_refused) in [
        ("short-fail", &role_short, false),
        ("long-fail", &role_long, false),
        ("refused-page", &role_refused, true),
        ("live-fail", &role_live, false),
    ] {
        let p = Principal::Worker {
            wave: wave.clone(),
            role: role.clone(),
        };
        let bodies: Vec<&str> = read_page
            .entries
            .iter()
            .filter(|e| e.by == p)
            .filter_map(|e| match &e.event {
                Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(
            bodies,
            if expect_refused {
                vec!["First reply", full_delta_body.as_str()]
            } else {
                vec![full_delta_body.as_str()]
            },
            "{label}: earlier completed replies must publish in order even when final turn failed"
        );
        let terminal_ok =
            snap.workers
                .iter()
                .find(|(r, _, _)| r == role)
                .is_some_and(|(_, _, phase)| {
                    if expect_refused {
                        phase.refusal().is_some()
                    } else {
                        phase.error().is_some()
                    }
                });
        assert!(
            terminal_ok,
            "{label}: worker must report terminal failure or refusal for final turn"
        );
    }

    let _ = shutdown_tx.send(true);
    let _ = bridge_runner.await;
    server_task.abort();
}

#[tokio::test]
async fn direct_post_during_second_turn_does_not_duplicate_when_first_turn_mirrors() {
    let bridge = BbBridge::with_data_dir(
        BridgeConfig {
            url: "ws://127.0.0.1:9/unused".into(),
            token: String::new(),
        },
        None,
    );
    let (harness, _frame_rx) = LoopbackHarness::new(bridge.clone());
    let _ = bridge.backend.set(Arc::new(harness.clone()));
    let sys = harness.client(Principal::System {
        part: SystemPart::WaveConductor,
    });
    let owner = harness.client(Principal::Operator {
        seat: SeatName::parse("owner").unwrap(),
    });
    let wave = WaveSlug::parse("direct-second-turn").unwrap();
    let proj = BbProjectId::parse("proj_direct_second").unwrap();
    let role_batch = RoleName::parse("batch-w").unwrap();
    let role_stream = RoleName::parse("stream-w").unwrap();
    let role_two_snap = RoleName::parse("two-snap-w").unwrap();
    let tid_batch = BbThreadId::parse("th_batch_w").unwrap();
    let tid_stream = BbThreadId::parse("th_stream_w").unwrap();
    let tid_two_snap = BbThreadId::parse("th_two_snap_w").unwrap();

    owner
        .call(WaveStart {
            spec: WaveSpec {
                slug: wave.clone(),
                project: proj.clone(),
                goal: Body::parse(
                    "preserve room watermark until all outstanding turns check direct posts",
                )
                .unwrap(),
                output_dir: None,
                defaults: AgentSpec {
                    provider: ProviderId::parse("pi").unwrap(),
                    model: None,
                    account: None,
                    reasoning: None,
                    service_tier: None,
                    permission: PermissionMode::Full,
                    workspace: Workspace::ProjectDefault,
                },
                workers: [&role_batch, &role_stream, &role_two_snap]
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

    for (role, tid) in [
        (&role_batch, &tid_batch),
        (&role_stream, &tid_stream),
        (&role_two_snap, &tid_two_snap),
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

    let p_batch = Principal::Worker {
        wave: wave.clone(),
        role: role_batch.clone(),
    };
    let direct_batch = harness
        .client(p_batch.clone())
        .call(RoomPost {
            room: RoomRef::Id { id: room.clone() },
            body: Body::parse("already sent via CLI").unwrap(),
            re: None,
            after: None,
            labels: Vec::new(),
            task: None,
            idem: None,
            origin: rex_wave_api::room::PostOrigin::Direct,
        })
        .await
        .unwrap();
    let start2_batch = {
        let locked = harness.inner.lock().await;
        locked.entries[&StreamId::Room { room: room.clone() }]
            .iter()
            .find(|e| e.seq == direct_batch.seq)
            .unwrap()
            .at
            .0
    };
    let batch_rows = vec![
        serde_json::json!({ "seq": 1u64, "createdAt": start2_batch - 5, "type": "turn/started", "data": {} }),
        serde_json::json!({
            "seq": 2u64,
            "createdAt": start2_batch - 4,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "first" } }
        }),
        serde_json::json!({
            "seq": 3u64,
            "createdAt": start2_batch - 3,
            "type": "turn/completed",
            "data": { "status": "completed" }
        }),
        serde_json::json!({ "seq": 4u64, "createdAt": start2_batch, "type": "turn/started", "data": {} }),
        serde_json::json!({
            "seq": 5u64,
            "createdAt": start2_batch + 1,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "second" } }
        }),
        serde_json::json!({
            "seq": 6u64,
            "createdAt": start2_batch + 2,
            "type": "turn/completed",
            "data": { "status": "completed" }
        }),
    ];
    assert!(
        bridge
            .mirror_outstanding_turns_from_tail(&wave, &role_batch, &tid_batch, &batch_rows)
            .await
    );

    let p_stream = Principal::Worker {
        wave: wave.clone(),
        role: role_stream.clone(),
    };
    let direct_stream = harness
        .client(p_stream.clone())
        .call(RoomPost {
            room: RoomRef::Id { id: room.clone() },
            body: Body::parse("already sent via CLI").unwrap(),
            re: None,
            after: None,
            labels: Vec::new(),
            task: None,
            idem: None,
            origin: rex_wave_api::room::PostOrigin::Direct,
        })
        .await
        .unwrap();
    let start2_stream = {
        let locked = harness.inner.lock().await;
        locked.entries[&StreamId::Room { room: room.clone() }]
            .iter()
            .find(|e| e.seq == direct_stream.seq)
            .unwrap()
            .at
            .0
    };
    let stream_pass1 = vec![
        serde_json::json!({ "seq": 1u64, "createdAt": start2_stream - 5, "type": "turn/started", "data": {} }),
        serde_json::json!({
            "seq": 2u64,
            "createdAt": start2_stream - 4,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "first" } }
        }),
        serde_json::json!({
            "seq": 3u64,
            "createdAt": start2_stream - 3,
            "type": "turn/completed",
            "data": { "status": "completed" }
        }),
        serde_json::json!({ "seq": 4u64, "createdAt": start2_stream, "type": "turn/started", "data": {} }),
    ];
    assert!(
        bridge
            .mirror_outstanding_turns_from_tail(&wave, &role_stream, &tid_stream, &stream_pass1)
            .await
    );
    let mut stream_pass2 = stream_pass1;
    stream_pass2.push(serde_json::json!({
        "seq": 5u64,
        "createdAt": start2_stream + 1,
        "type": "item/completed",
        "data": { "item": "unused" }
    }));
    let _ = stream_pass2.pop();
    stream_pass2.push(serde_json::json!({
        "seq": 5u64,
        "createdAt": start2_stream + 1,
        "type": "item/completed",
        "data": { "item": { "type": "agentMessage", "text": "second" } }
    }));
    stream_pass2.push(serde_json::json!({
        "seq": 6u64,
        "createdAt": start2_stream + 2,
        "type": "turn/completed",
        "data": { "status": "completed" }
    }));
    assert!(
        bridge
            .mirror_outstanding_turns_from_tail(&wave, &role_stream, &tid_stream, &stream_pass2)
            .await
    );

    let p_two_snap = Principal::Worker {
        wave: wave.clone(),
        role: role_two_snap.clone(),
    };
    let direct_two_snap = harness
        .client(p_two_snap.clone())
        .call(RoomPost {
            room: RoomRef::Id { id: room.clone() },
            body: Body::parse("already sent via CLI").unwrap(),
            re: None,
            after: None,
            labels: Vec::new(),
            task: None,
            idem: None,
            origin: rex_wave_api::room::PostOrigin::Direct,
        })
        .await
        .unwrap();
    let start2_two_snap = {
        let locked = harness.inner.lock().await;
        locked.entries[&StreamId::Room { room: room.clone() }]
            .iter()
            .find(|e| e.seq == direct_two_snap.seq)
            .unwrap()
            .at
            .0
    };
    let two_snap_full = vec![
        serde_json::json!({ "seq": 1u64, "createdAt": start2_two_snap - 5, "type": "turn/started", "data": {} }),
        serde_json::json!({
            "seq": 2u64,
            "createdAt": start2_two_snap - 4,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "first" } }
        }),
        serde_json::json!({
            "seq": 3u64,
            "createdAt": start2_two_snap - 3,
            "type": "turn/completed",
            "data": { "status": "completed" }
        }),
        serde_json::json!({ "seq": 4u64, "createdAt": start2_two_snap, "type": "turn/started", "data": {} }),
        serde_json::json!({
            "seq": 5u64,
            "createdAt": start2_two_snap + 1,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "second" } }
        }),
        serde_json::json!({
            "seq": 6u64,
            "createdAt": start2_two_snap + 2,
            "type": "turn/completed",
            "data": { "status": "completed" }
        }),
    ];
    assert!(
        bridge
            .mirror_outstanding_turns_from_tail(
                &wave,
                &role_two_snap,
                &tid_two_snap,
                &two_snap_full[..3]
            )
            .await
    );
    assert!(
        bridge
            .mirror_outstanding_turns_from_tail(
                &wave,
                &role_two_snap,
                &tid_two_snap,
                &two_snap_full
            )
            .await
    );

    let locked = harness.inner.lock().await;
    let entries = &locked.entries[&StreamId::Room { room }];
    for (label, p) in [
        ("batch", &p_batch),
        ("stream", &p_stream),
        ("two-snap", &p_two_snap),
    ] {
        let bodies: Vec<&str> = entries
            .iter()
            .filter(|e| &e.by == p)
            .filter_map(|e| match &e.event {
                Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(
            bodies,
            vec!["already sent via CLI", "first"],
            "{label}: turn 2 direct post must suppress turn 2 mirror even after turn 1 mirrors"
        );
    }
}

#[test]
fn positive_r34_reversed_ticket_idle() {
    for keys in [
        [
            SuppressionKey::host("fi:t1"),
            SuppressionKey::failure_ticket("ft:1:3:19"),
        ],
        [
            SuppressionKey::failure_ticket("ft:1:3:19"),
            SuppressionKey::host("fi:t1"),
        ],
    ] {
        let mut worker = TrackedWorker::new_empty(
            1,
            Some(BbThreadId::parse("th_s").unwrap()),
            true,
            Activity::Working,
        );
        for key in &keys {
            worker.fold_suppression_key(key);
        }
        assert_eq!(worker.open_tickets.len(), 1);
        let t = &worker.open_tickets[0];
        assert_eq!(
            (t.id, t.baseline_seq, t.min_match_seq, t.turns_started_after),
            (1, 3, 19, 1)
        );
        let ((id, ..), ..) = worker.allocate_or_merge_ticket(
            (Some(3), 25, None),
            Activity::Errored {
                error: "later".into(),
            },
            None,
            true,
        );
        assert_eq!(id, 2);
    }
}

#[tokio::test]
async fn bb_bridge_sequence_fencing_and_pending_archive_regressions() {
    let journal = rex_wave_store::Journal::in_memory().unwrap();
    let hub = rex_wave_runtime::Hub::new(256);
    let sidebar = rex_wave_runtime::SidebarProjection::spawn(journal.clone(), hub.clone());
    let router = Arc::new(Router {
        wave: rex_wave_runtime::Registry::<rex_wave_waves::Waves>::new(
            journal.clone(),
            hub.clone(),
        ),
        ..Router::unavailable_with(Arc::new(rex_wave_runtime::ReadSide {
            journal: journal.clone(),
            hub: hub.clone(),
            sidebar,
            agents: Arc::new(rex_wave_runtime::NoAgentFeed),
        }))
    });

    let op = LocalClient::new(
        router.clone(),
        Principal::Operator {
            seat: SeatName::parse("owner").unwrap(),
        },
    );
    let sys = LocalClient::new(
        router.clone(),
        Principal::System {
            part: SystemPart::BbBridge,
        },
    );

    let wave = WaveSlug::parse("w-r1-fencing").unwrap();
    let role_seq = RoleName::parse("seqw").unwrap();
    let role_late = RoleName::parse("latew").unwrap();
    let default_agent = AgentSpec {
        provider: ProviderId::parse("codex").unwrap(),
        model: None,
        account: None,
        reasoning: None,
        service_tier: None,
        permission: rex_wave_api::wave::PermissionMode::AcceptEdits,
        workspace: rex_wave_api::wave::Workspace::ProjectDefault,
    };
    let started = op
        .call(rex_wave_api::wave::WaveStart {
            spec: rex_wave_api::wave::WaveSpec {
                slug: wave.clone(),
                project: BbProjectId::parse("proj_r1").unwrap(),
                goal: rex_wave_api::room::Body::parse("fencing").unwrap(),
                defaults: default_agent,
                output_dir: None,
                workers: vec![
                    rex_wave_api::wave::WorkerSpec {
                        role: role_seq.clone(),
                        brief: rex_wave_api::room::Body::parse("seq worker").unwrap(),
                        agent: None,
                        output_dir: None,
                        writes: Vec::new(),
                        return_schema: None,
                    },
                    rex_wave_api::wave::WorkerSpec {
                        role: role_late.clone(),
                        brief: rex_wave_api::room::Body::parse("late worker").unwrap(),
                        agent: None,
                        output_dir: None,
                        writes: Vec::new(),
                        return_schema: None,
                    },
                ],
            },
            idem: None,
            config_defaults: Default::default(),
        })
        .await
        .unwrap();
    let room_str = format!("{:?}", started.room);
    let mk_meta = |w: &WaveSlug, r: &RoleName, attempt: u32| {
        Some(protocol::WaveMeta {
            wave_id: w.to_string(),
            role: r.to_string(),
            attempt,
            room_id: room_str.clone(),
            run_stamp: None,
            output_dir: None,
            writes: Vec::new(),
            account: None,
        })
    };
    let mk_sig = |signal: protocol::ThreadSignal,
                  tid: &BbThreadId,
                  meta: Option<protocol::WaveMeta>,
                  error: Option<&str>,
                  sequence: Option<u64>,
                  input_accepted: Option<bool>| {
        protocol::Up::Thread {
            signal,
            thread_id: tid.to_string(),
            project_id: "proj_r1".into(),
            meta,
            error: error.map(str::to_owned),
            stop_reason: None,
            model: None,
            account: None,
            sequence,
            turn_id: None,
            request_id: None,
            input_accepted,
        }
    };

    let bridge = BbBridge::with_data_dir(
        BridgeConfig {
            url: "ws://127.0.0.1:1/disabled".into(),
            token: "tok".into(),
        },
        None,
    );
    let _ = bridge.backend.set(Arc::new(router.clone()));

    let th_seq = BbThreadId::parse("th_r1_seq").unwrap();
    let meta_seq = mk_meta(&wave, &role_seq, 1);

    bridge
        .on_thread_signal(mk_sig(
            protocol::ThreadSignal::Active,
            &th_seq,
            meta_seq.clone(),
            None,
            Some(22),
            None,
        ))
        .await;
    bridge
        .on_thread_signal(mk_sig(
            protocol::ThreadSignal::Failed,
            &th_seq,
            meta_seq.clone(),
            Some("stale turn-1 failure"),
            Some(21),
            None,
        ))
        .await;
    bridge
        .on_thread_signal(mk_sig(
            protocol::ThreadSignal::Failed,
            &th_seq,
            meta_seq.clone(),
            Some("stale rejected input"),
            Some(20),
            Some(false),
        ))
        .await;

    let snap_after_s1 = op.call(WaveView { wave: wave.clone() }).await.unwrap();
    let seq_phase = &snap_after_s1
        .workers
        .iter()
        .find(|(r, _, _)| r == &role_seq)
        .unwrap()
        .2;
    assert_eq!(
        seq_phase,
        &WorkerPhase::Live {
            thread: th_seq.clone(),
            activity: Activity::Working,
        },
        "delayed Failed(21)/Failed(20, input_accepted=false) after Active(22) must not clobber Working"
    );

    // Fresh input_accepted=false failure at sequence 25 DOES apply!
    bridge
        .on_thread_signal(mk_sig(
            protocol::ThreadSignal::Failed,
            &th_seq,
            meta_seq.clone(),
            Some("queue rejected"),
            Some(25),
            Some(false),
        ))
        .await;
    let snap_after_25 = op.call(WaveView { wave: wave.clone() }).await.unwrap();
    assert!(matches!(
        snap_after_25
            .workers
            .iter()
            .find(|(r, _, _)| r == &role_seq)
            .unwrap()
            .2,
        WorkerPhase::Live {
            activity: Activity::Errored { .. },
            ..
        }
    ));

    sys.call(WaveObserve {
        wave: wave.clone(),
        role: role_seq.clone(),
        observation: Observation::activity_with_seq_and_bounds(
            Activity::Idle,
            th_seq.clone(),
            Some(100),
            Some(10),
            Vec::new(),
        ),
    })
    .await
    .unwrap();
    bridge.observe_wave_event(
        wave.clone(),
        WaveEvent::WorkerObserved {
            role: role_seq.clone(),
            observation: Observation::activity_with_seq_and_bounds(
                Activity::Idle,
                th_seq.clone(),
                Some(100),
                Some(10),
                Vec::new(),
            ),
        },
    );
    bridge
        .on_thread_signal(mk_sig(
            protocol::ThreadSignal::Active,
            &th_seq,
            meta_seq.clone(),
            None,
            Some(90),
            None,
        ))
        .await;
    let snap_after_s6 = op.call(WaveView { wave: wave.clone() }).await.unwrap();
    assert_eq!(
        snap_after_s6
            .workers
            .iter()
            .find(|(r, _, _)| r == &role_seq)
            .unwrap()
            .2,
        WorkerPhase::Live {
            thread: th_seq.clone(),
            activity: Activity::Idle,
        }
    );
    let tracked = bridge.lookup_worker(&wave, &role_seq).await.unwrap();
    assert_eq!(
        tracked.activity,
        Activity::Idle,
        "rejected Working(90) must not flip local BbBridge state away from Idle(100)"
    );

    op.call(rex_wave_api::wave::WaveRetireWorker {
        wave: wave.clone(),
        role: role_late.clone(),
        reason: Some("cancel early".into()),
    })
    .await
    .unwrap();
    let th_late = BbThreadId::parse("th_r1_late").unwrap();
    bridge
        .on_thread_signal(mk_sig(
            protocol::ThreadSignal::Created,
            &th_late,
            mk_meta(&wave, &role_late, 1),
            None,
            Some(1),
            None,
        ))
        .await;
    let snap_late = op.call(WaveView { wave: wave.clone() }).await.unwrap();
    assert_eq!(
        snap_late
            .workers
            .iter()
            .find(|(r, _, _)| r == &role_late)
            .unwrap()
            .2,
        WorkerPhase::Retiring {
            thread: th_late,
            errored: None,
            refused: None,
        },
        "late Created on Retired(thread: None) must transition worker to Retiring(thread)"
    );

    bridge
        .handle_thread_archived(
            WaveSlug::parse("nonexistent-wave").unwrap(),
            role_seq.clone(),
            BbThreadId::parse("th_ghost").unwrap(),
            1,
        )
        .await;
    assert!(
        bridge.pending_archives.lock().unwrap().is_empty(),
        "NotFound wave archive must not stay queued in pending_archives"
    );

    struct FaultTwiceBackend {
        inner: Arc<Router>,
        faults: std::sync::atomic::AtomicUsize,
    }
    impl ErasedBackend for FaultTwiceBackend {
        fn call_as(
            &self,
            me: Principal,
            cmd: WireCommand,
        ) -> BoxFut<'_, Result<WireReply, ApiError>> {
            let inner = self.inner.clone();
            let fail = matches!(cmd, WireCommand::WaveView(_))
                && self
                    .faults
                    .fetch_update(
                        std::sync::atomic::Ordering::SeqCst,
                        std::sync::atomic::Ordering::SeqCst,
                        |n| (n > 0).then(|| n - 1),
                    )
                    .is_ok();
            Box::pin(async move {
                if fail {
                    Err(ApiError::Internal("transient WaveView fault".into()))
                } else {
                    inner.dispatch(&me, cmd).await
                }
            })
        }
        fn call_worker(
            &self,
            me: Principal,
            thread: Option<BbThreadId>,
            cmd: WireCommand,
        ) -> BoxFut<'_, Result<WireReply, ApiError>> {
            let client = self.inner.worker_client(me, thread);
            Box::pin(async move { client.call_wire(cmd).await })
        }
        fn handles_worker_wait_parking(&self) -> bool {
            false
        }
        fn parked_scope(
            &self,
            _worker: &Principal,
            _wait: &rex_wave_api::read::Wait,
        ) -> Option<(Option<RoomId>, Seq)> {
            None
        }
    }

    let wave2 = WaveSlug::parse("w-r1-arch").unwrap();
    let role_a = RoleName::parse("archw").unwrap();
    op.call(rex_wave_api::wave::WaveStart {
        spec: rex_wave_api::wave::WaveSpec {
            slug: wave2.clone(),
            project: BbProjectId::parse("proj_r1").unwrap(),
            goal: rex_wave_api::room::Body::parse("arch").unwrap(),
            defaults: AgentSpec {
                provider: ProviderId::parse("codex").unwrap(),
                model: None,
                account: None,
                reasoning: None,
                service_tier: None,
                permission: rex_wave_api::wave::PermissionMode::AcceptEdits,
                workspace: rex_wave_api::wave::Workspace::ProjectDefault,
            },
            output_dir: None,
            workers: vec![rex_wave_api::wave::WorkerSpec {
                role: role_a.clone(),
                brief: rex_wave_api::room::Body::parse("arch worker").unwrap(),
                agent: None,
                output_dir: None,
                writes: Vec::new(),
                return_schema: None,
            }],
        },
        idem: None,
        config_defaults: Default::default(),
    })
    .await
    .unwrap();
    sys.call(WaveObserve {
        wave: wave2.clone(),
        role: role_a.clone(),
        observation: Observation::SpawnFailed {
            attempt: 1,
            error: "first failed".into(),
        },
    })
    .await
    .unwrap();
    let th_a1 = BbThreadId::parse("th_a1_stale").unwrap();
    let th_a2 = BbThreadId::parse("th_a2_live").unwrap();
    sys.call(WaveObserve {
        wave: wave2.clone(),
        role: role_a.clone(),
        observation: Observation::Spawned {
            attempt: 2,
            thread: th_a2.clone(),
        },
    })
    .await
    .unwrap();

    let bridge2 = BbBridge::with_data_dir(
        BridgeConfig {
            url: "ws://127.0.0.1:1/disabled".into(),
            token: "tok".into(),
        },
        None,
    );
    let _ = bridge2.backend.set(Arc::new(FaultTwiceBackend {
        inner: router.clone(),
        faults: std::sync::atomic::AtomicUsize::new(10),
    }));

    // Attempt-2 archive and delayed attempt-1 archive survive >8 transient WaveView faults.
    bridge2
        .on_thread_signal(mk_sig(
            protocol::ThreadSignal::Archived,
            &th_a2,
            mk_meta(&wave2, &role_a, 2),
            None,
            None,
            None,
        ))
        .await;
    bridge2
        .on_thread_signal(mk_sig(
            protocol::ThreadSignal::Archived,
            &th_a1,
            mk_meta(&wave2, &role_a, 1),
            None,
            None,
            None,
        ))
        .await;
    for _ in 0..4 {
        bridge2.drain_pending_archives().await;
    }
    assert_eq!(bridge2.pending_archives.lock().unwrap().len(), 2);

    bridge2.drain_pending_archives().await;
    assert!(bridge2.pending_archives.lock().unwrap().is_empty());
    let snap_arch = op.call(WaveView { wave: wave2 }).await.unwrap();
    assert_eq!(
        snap_arch.workers[0].2,
        WorkerPhase::Retired {
            thread: Some(th_a2),
            errored: None,
            refused: None,
        },
        "attempt-2 archive must survive >8 read faults alongside delayed attempt-1 archive"
    );

    // Stale sequenced Up::Interaction (seq 95 < Idle 100) must not reopen Blocked.
    bridge
        .on_thread_signal(protocol::Up::Interaction {
            thread_id: th_seq.to_string(),
            meta: meta_seq.clone(),
            interaction: serde_json::json!({
                "id": "int_stale_95",
                "payload": { "kind": "approval", "reason": "stale approval" }
            }),
            sequence: Some(95),
        })
        .await;
    let snap_after_stale_int = op.call(WaveView { wave: wave.clone() }).await.unwrap();
    assert_eq!(
        snap_after_stale_int
            .workers
            .iter()
            .find(|(r, _, _)| r == &role_seq)
            .unwrap()
            .2,
        WorkerPhase::Live {
            thread: th_seq.clone(),
            activity: Activity::Idle,
        },
        "stale Up::Interaction(95) after Idle(100) must not reopen Blocked"
    );

    // Cold journal hydration after Idle(100) + delayed TurnsSuppressed(90, ft+fe)
    // must preserve host_seq=90 and never mark needs_activity_commit=true.
    sys.call(WaveObserve {
        wave: wave.clone(),
        role: role_seq.clone(),
        observation: Observation::turns_suppressed_with_seq(
            th_seq.clone(),
            Some(90),
            vec![
                SuppressionKey::failure_ticket("ft:1:0:1"),
                SuppressionKey::errored("t1", "stale_err"),
            ],
        ),
    })
    .await
    .unwrap();
    let cold_bridge = BbBridge::with_data_dir(
        BridgeConfig {
            url: "ws://127.0.0.1:1/disabled".into(),
            token: "tok".into(),
        },
        None,
    );
    let _ = cold_bridge.backend.set(Arc::new(router.clone()));
    cold_bridge.observe_wave_event(
        wave.clone(),
        WaveEvent::WorkerObserved {
            role: role_seq.clone(),
            observation: Observation::Spawned {
                attempt: 1,
                thread: th_seq.clone(),
            },
        },
    );
    // Hydrate BEFORE the journal watcher folds Idle(100): hydration must sync
    // cold_tracked.activity to Idle alongside last_activity_host_seq=100.
    let _ = cold_bridge
        .ensure_bb_journal_suppressions_hydrated(&wave, &role_seq, &th_seq)
        .await;
    let cold_tracked = cold_bridge.lookup_worker(&wave, &role_seq).await.unwrap();
    assert_eq!(
        cold_tracked.activity,
        Activity::Idle,
        "cold hydration advancing last_activity_host_seq to 100 must also sync activity to Idle"
    );
    assert!(
        cold_tracked
            .open_tickets
            .iter()
            .all(|t| !t.needs_activity_commit),
        "hydrated stale failure ticket (seq 90 <= Idle 100) must not arm needs_activity_commit"
    );
    assert!(cold_tracked.unsaved_failure.is_none());

    // Pending late-spawn queue survives both transient WaveView read faults and
    // transient WaveObserve(Spawned) write faults, while ignoring stale-attempt metadata.
    let wave_late = WaveSlug::parse("w-r3-latespawn").unwrap();
    let role_late = RoleName::parse("latesp").unwrap();
    op.call(rex_wave_api::wave::WaveStart {
        spec: rex_wave_api::wave::WaveSpec {
            slug: wave_late.clone(),
            project: BbProjectId::parse("proj_r1").unwrap(),
            goal: rex_wave_api::room::Body::parse("late spawn").unwrap(),
            defaults: AgentSpec {
                provider: ProviderId::parse("codex").unwrap(),
                model: None,
                account: None,
                reasoning: None,
                service_tier: None,
                permission: rex_wave_api::wave::PermissionMode::AcceptEdits,
                workspace: rex_wave_api::wave::Workspace::ProjectDefault,
            },
            output_dir: None,
            workers: vec![rex_wave_api::wave::WorkerSpec {
                role: role_late.clone(),
                brief: rex_wave_api::room::Body::parse("late worker").unwrap(),
                agent: None,
                output_dir: None,
                writes: Vec::new(),
                return_schema: None,
            }],
        },
        idem: None,
        config_defaults: Default::default(),
    })
    .await
    .unwrap();
    sys.call(WaveObserve {
        wave: wave_late.clone(),
        role: role_late.clone(),
        observation: Observation::SpawnFailed {
            attempt: 1,
            error: "retry".into(),
        },
    })
    .await
    .unwrap();
    op.call(rex_wave_api::wave::WaveRetireWorker {
        wave: wave_late.clone(),
        role: role_late.clone(),
        reason: Some("cancel before spawn".into()),
    })
    .await
    .unwrap();

    struct FaultReadAndWriteBackend {
        inner: Arc<Router>,
        read_faults: std::sync::atomic::AtomicUsize,
        write_faults: std::sync::atomic::AtomicUsize,
    }
    impl ErasedBackend for FaultReadAndWriteBackend {
        fn call_as<'a>(
            &'a self,
            me: Principal,
            cmd: WireCommand,
        ) -> BoxFut<'a, Result<WireReply, ApiError>> {
            if matches!(cmd, WireCommand::WaveView(_))
                && self
                    .read_faults
                    .fetch_update(
                        std::sync::atomic::Ordering::SeqCst,
                        std::sync::atomic::Ordering::SeqCst,
                        |n| n.checked_sub(1),
                    )
                    .is_ok()
            {
                return Box::pin(async { Err(ApiError::Internal("read fault".into())) });
            }
            if matches!(cmd, WireCommand::WaveObserve(_))
                && self
                    .write_faults
                    .fetch_update(
                        std::sync::atomic::Ordering::SeqCst,
                        std::sync::atomic::Ordering::SeqCst,
                        |n| n.checked_sub(1),
                    )
                    .is_ok()
            {
                return Box::pin(async { Err(ApiError::Internal("write fault".into())) });
            }
            let client = rex_wave_runtime::LocalClient::new(self.inner.clone(), me);
            Box::pin(async move { client.call_wire(cmd).await })
        }
        fn call_worker<'a>(
            &'a self,
            me: Principal,
            thread: Option<BbThreadId>,
            cmd: WireCommand,
        ) -> BoxFut<'a, Result<WireReply, ApiError>> {
            let client = self.inner.worker_client(me, thread);
            Box::pin(async move { client.call_wire(cmd).await })
        }
        fn handles_worker_wait_parking(&self) -> bool {
            false
        }
        fn parked_scope(
            &self,
            _worker: &Principal,
            _wait: &rex_wave_api::read::Wait,
        ) -> Option<(Option<RoomId>, Seq)> {
            None
        }
    }

    let late_bridge = BbBridge::with_data_dir(
        BridgeConfig {
            url: "ws://127.0.0.1:1/disabled".into(),
            token: "tok".into(),
        },
        None,
    );
    let _ = late_bridge.backend.set(Arc::new(FaultReadAndWriteBackend {
        inner: router.clone(),
        read_faults: std::sync::atomic::AtomicUsize::new(2),
        write_faults: std::sync::atomic::AtomicUsize::new(1),
    }));
    let th_late_stale = BbThreadId::parse("th_late_a1").unwrap();
    let th_late_real = BbThreadId::parse("th_late_a2").unwrap();

    // Both signals hit transient WaveView read faults on arrival and queue in pending_late_spawns.
    late_bridge
        .on_thread_signal(mk_sig(
            protocol::ThreadSignal::Created,
            &th_late_stale,
            mk_meta(&wave_late, &role_late, 1),
            None,
            Some(1),
            None,
        ))
        .await;
    late_bridge
        .on_thread_signal(mk_sig(
            protocol::ThreadSignal::Created,
            &th_late_real,
            mk_meta(&wave_late, &role_late, 2),
            None,
            Some(2),
            None,
        ))
        .await;
    assert_eq!(late_bridge.pending_late_spawns.lock().unwrap().len(), 2);

    // First drain: stale attempt-1 is dropped on WaveView check; attempt-2 hits the 1 write fault and stays queued.
    late_bridge.drain_pending_archives().await;
    assert_eq!(late_bridge.pending_late_spawns.lock().unwrap().len(), 1);

    // Second drain: attempt-2 WaveObserve(Spawned) succeeds, transitioning Retired{None} -> Retiring{th_late_a2}.
    late_bridge.drain_pending_archives().await;
    assert!(late_bridge.pending_late_spawns.lock().unwrap().is_empty());
    let snap_late = op.call(WaveView { wave: wave_late }).await.unwrap();
    assert_eq!(
        snap_late.workers[0].2,
        WorkerPhase::Retiring {
            thread: th_late_real,
            errored: None,
            refused: None,
        }
    );
}
