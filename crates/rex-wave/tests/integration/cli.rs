use rex_wave_api::{Client, SeatName, WireCommand, WireReply};
use rex_wave_runtime::{
    BoxFut, DecideCtx, Hub, NoAgentFeed, ReadSide, Router, Service, SidebarProjection,
};
use rex_wave_store::Journal;
use rex_wave_transport::{
    Authenticator, PrincipalAuthenticator, PrincipalTokenTable, bind_unix, serve_listener,
};
use rex_wave_tui::demo::DemoClient;
use std::sync::Arc;

use crate::common;
use common::{ChildGuard, fresh_dir, rex_wave, rex_wave_at};

struct DemoForwardService<C>(DemoClient, std::marker::PhantomData<C>);

impl<C> Service<C> for DemoForwardService<C>
where
    C: Into<WireCommand> + Send + Sync + 'static,
{
    fn dispatch(
        &self,
        cmd: C,
        _ctx: DecideCtx,
    ) -> BoxFut<'_, Result<WireReply, rex_wave_api::ApiError>> {
        let wire: WireCommand = cmd.into();
        let demo = self.0.clone();
        Box::pin(async move { demo.call_wire(wire).await })
    }
}

#[test]
fn tui_self_test_and_schema_flags_run_standalone_zero_daemon() {
    let env_dir = fresh_dir("cli-zero");
    let self_test = rex_wave(&env_dir.0)
        .args(["tui", "--self-test"])
        .output()
        .expect("spawn rex-wave tui --self-test");
    assert!(
        self_test.status.success(),
        "tui --self-test stderr: {}",
        String::from_utf8_lossy(&self_test.stderr)
    );
    let stdout = String::from_utf8_lossy(&self_test.stdout);
    assert!(stdout.contains("SELF-TEST PASSED"));
    assert!(stdout.contains("Org Tree"));

    let schema = rex_wave(&env_dir.0)
        .args(["schema", "--bb"])
        .output()
        .expect("spawn rex-wave schema --bb");
    assert!(schema.status.success());
    let tools: serde_json::Value = serde_json::from_slice(&schema.stdout).expect("valid json");
    let arr = tools.as_array().expect("tool array");
    assert!(
        arr.iter()
            .any(|t| t.get("name").and_then(|n| n.as_str()) == Some("room_post"))
    );
    assert!(
        arr.iter()
            .any(|t| t.get("name").and_then(|n| n.as_str()) == Some("run_code"))
    );
}

#[tokio::test]
async fn all_cli_verbs_round_trip_over_real_unix_socket() {
    let dir_guard = fresh_dir("cli-uds");
    let dir = dir_guard.0.clone();
    let sock_path = dir.join("daemon.sock");
    let journal_path = dir.join("journal.sqlite3");
    let goal_path = dir.join("goal.md");
    std::fs::write(&goal_path, "Ship two-pane TUI and CLI").unwrap();

    let journal = Journal::open(&journal_path).unwrap();
    let hub = Hub::new(128);
    let sidebar = SidebarProjection::spawn(journal.clone(), hub.clone());
    let demo = DemoClient::new();

    let router = Arc::new(Router {
        room: Arc::new(DemoForwardService(demo.clone(), std::marker::PhantomData)),
        wave: Arc::new(DemoForwardService(demo.clone(), std::marker::PhantomData)),
        board: Arc::new(DemoForwardService(demo.clone(), std::marker::PhantomData)),
        inbox: Arc::new(DemoForwardService(demo.clone(), std::marker::PhantomData)),
        mail: Arc::new(DemoForwardService(demo.clone(), std::marker::PhantomData)),
        presence: Arc::new(DemoForwardService(demo.clone(), std::marker::PhantomData)),
        config: Arc::new(DemoForwardService(demo, std::marker::PhantomData)),
        read: Arc::new(ReadSide {
            journal,
            hub,
            sidebar,
            agents: Arc::new(NoAgentFeed),
        }),
    });

    let (listener, daemon_uid) = bind_unix(&sock_path).unwrap();
    let auth: Arc<dyn Authenticator> = Arc::new(PrincipalAuthenticator {
        operator: SeatName::parse("owner").unwrap(),
        daemon_uid: Some(daemon_uid),
        peer_uid_policy: Default::default(),
        tokens: PrincipalTokenTable::new(),
    });
    let server = tokio::spawn(serve_listener(listener, router, auth));

    let sock_str = sock_path.to_str().unwrap().to_owned();
    let goal_str = goal_path.to_str().unwrap().to_owned();

    let run_verb = move |args: Vec<String>| -> serde_json::Value {
        let mut full = vec!["--socket".to_owned(), sock_str.clone(), "--json".to_owned()];
        full.extend(args);
        let out = rex_wave_at(&sock_str)
            .args(&full)
            .output()
            .expect("run rex-wave");
        assert!(
            out.status.success(),
            "cmd {full:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice(&out.stdout).expect("json reply")
    };

    let sock_for_tok = sock_path.to_str().unwrap().to_owned();
    let tok_val = tokio::task::spawn_blocking(move || {
        let out = rex_wave_at(&sock_for_tok)
            .args(["--socket", &sock_for_tok, "token", "--seat", "sam"])
            .output()
            .unwrap();
        assert!(out.status.success());
        String::from_utf8(out.stdout).unwrap().trim().to_owned()
    })
    .await
    .unwrap();
    assert!(tok_val.starts_with("rw_"));

    let r_wave_start = run_verb.clone();
    let ws_json = tokio::task::spawn_blocking(move || {
        r_wave_start(vec![
            "wave".into(),
            "start".into(),
            "auth-v2".into(),
            "--project".into(),
            "p_123".into(),
            "--goal-file".into(),
            goal_str,
            "--worker".into(),
            "author-jwt=codex/gpt-6.1-sol".into(),
        ])
    })
    .await
    .unwrap();
    assert_eq!(ws_json["reply"], "wave_start");

    let sock_for_wait = sock_path.to_str().unwrap().to_owned();
    let wait_out = tokio::task::spawn_blocking(move || {
        rex_wave_at(&sock_for_wait)
            .args([
                "--socket",
                &sock_for_wait,
                "--json",
                "wait",
                "#p_123/wave-auth-v2",
                "--since",
                "0",
                "--timeout",
                "0",
            ])
            .output()
            .expect("run rex-wave wait")
    })
    .await
    .unwrap();
    assert_eq!(wait_out.status.code(), Some(124));
    let wait_json: serde_json::Value =
        serde_json::from_slice(&wait_out.stdout).expect("wait json reply");
    assert_eq!(wait_json["reply"], "wait");
    assert_eq!(wait_json["value"]["timed_out"], true);

    let cases: Vec<(&str, Vec<&str>)> = vec![
        (
            "room_post",
            vec!["post", "#p_123/wave-auth-v2", "@verifier check #4"],
        ),
        (
            "room_post",
            vec!["post", "@sam", "can you take the migration?"],
        ),
        (
            "wave_add_worker",
            vec![
                "wave",
                "add-worker",
                "auth-v2",
                "verifier=claude-code/claude-opus-5-5",
                "--brief",
                "Verify slice",
            ],
        ),
        (
            "wave_resolve",
            vec!["wave", "approve", "auth-v2", "migrator", "int_8f2"],
        ),
        (
            "wave_resolve",
            vec!["wave", "deny", "auth-v2", "migrator", "int_8f2"],
        ),
        (
            "wave_tell",
            vec!["wave", "steer", "auth-v2", "author-jwt", "continue"],
        ),
        (
            "wave_retire_worker",
            vec!["wave", "retire", "auth-v2", "migrator"],
        ),
        ("wave_view", vec!["wave", "status", "auth-v2"]),
        (
            "card_upsert",
            vec![
                "task",
                "add",
                "Wire OAuth refresh",
                "--board",
                "project:p_123",
                "--lane",
                "todo",
                "--assign",
                "@auth-v2/author-jwt",
            ],
        ),
        (
            "card_upsert",
            vec!["task", "move", "project:p_123", "1", "doing"],
        ),
        (
            "board_view",
            vec!["task", "list", "--board", "project:p_123"],
        ),
        (
            "promote_to_letter",
            vec![
                "promote",
                "#p_123/wave-auth-v2",
                "40..44",
                "--to",
                "owner",
                "--subject",
                "auth-v2 ruling",
                "--topic",
                "auth-v2-ruling",
            ],
        ),
        (
            "room_post",
            vec![
                "call",
                "room_post",
                r#"{"room":{"ref":"dm","with":{"kind":"seat","seat":"alice"}},"body":"lgtm"}"#,
            ],
        ),
    ];

    for (expected_reply, raw_args) in cases {
        let runner = run_verb.clone();
        let owned: Vec<String> = raw_args.into_iter().map(str::to_owned).collect();
        let reply = tokio::task::spawn_blocking(move || runner(owned))
            .await
            .unwrap();
        assert_eq!(reply["reply"], expected_reply);
    }

    server.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn cli_watch_streams_live_room_frames_over_uds() {
    let dir = fresh_dir("cli-watch");
    let sock = dir.0.join("daemon.sock");
    let journal = Journal::in_memory().unwrap();
    let hub = Hub::new(64);
    let sidebar = SidebarProjection::spawn(journal.clone(), hub.clone());
    let router = Arc::new(Router {
        room: rex_wave_runtime::Registry::<rex_wave_rooms::Rooms>::new(
            journal.clone(),
            hub.clone(),
        ),
        ..Router::unavailable_with(Arc::new(ReadSide {
            journal,
            hub,
            sidebar,
            agents: Arc::new(NoAgentFeed),
        }))
    });

    let (listener, daemon_uid) = bind_unix(&sock).unwrap();
    let auth: Arc<dyn Authenticator> = Arc::new(PrincipalAuthenticator {
        operator: SeatName::parse("owner").unwrap(),
        daemon_uid: Some(daemon_uid),
        peer_uid_policy: Default::default(),
        tokens: PrincipalTokenTable::new(),
    });
    let server = tokio::spawn(serve_listener(listener, router, auth));

    let mut watcher = rex_wave_at(&sock)
        .args([
            "--socket",
            sock.to_str().unwrap(),
            "--json",
            "watch",
            "#general",
        ])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn rex-wave watch");
    let stdout = watcher.stdout.take().expect("piped stdout");
    let _guard = ChildGuard(watcher);

    let (line_tx, mut line_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    std::thread::spawn(move || {
        use std::io::{BufRead, BufReader};
        let reader = BufReader::new(stdout);
        for line in reader.lines().map_while(Result::ok) {
            if line_tx.send(line).is_err() {
                break;
            }
        }
    });

    // Wait for initial caught_up frame so the live tap is registered.
    let first = tokio::time::timeout(std::time::Duration::from_secs(5), line_rx.recv())
        .await
        .expect("watch emitted initial frame")
        .expect("watch stdout remained open");
    assert!(
        first.contains("caught_up") || first.contains("frame"),
        "unexpected initial watch line: {first}"
    );

    // Post a message over a separate CLI process and verify `watch` streams it live.
    let sock_post = sock.clone();
    let post_out = tokio::task::spawn_blocking(move || {
        rex_wave_at(&sock_post)
            .args([
                "--socket",
                sock_post.to_str().unwrap(),
                "post",
                "#general",
                "hello-from-watch-test",
            ])
            .output()
            .expect("spawn rex-wave post")
    })
    .await
    .unwrap();
    assert!(
        post_out.status.success(),
        "post failed: {}",
        String::from_utf8_lossy(&post_out.stderr)
    );

    let live = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while let Some(line) = line_rx.recv().await {
            if line.contains("hello-from-watch-test") {
                return Some(line);
            }
        }
        None
    })
    .await
    .expect("timed out waiting for live room frame")
    .expect("watch closed before delivering room frame");
    let parsed: serde_json::Value = serde_json::from_str(&live).expect("valid watch JSON");
    assert_eq!(parsed["frame"], "committed");

    server.abort();
}

#[test]
fn daemon_fails_fast_when_wake_bell_port_is_already_in_use_without_leaving_socket() {
    let dir = fresh_dir("bell-busy");
    let sock = dir.0.join("daemon.sock");
    let sandbox = dir.0.join("sb");
    std::fs::create_dir_all(&sandbox).unwrap();
    std::fs::write(sandbox.join(".rex-wave-sandbox"), b"ok\n").unwrap();

    // Hold a loopback TCP port open so the daemon's wake-bell pre-bind must fail.
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let busy_addr = held.local_addr().unwrap();

    let out = rex_wave(&dir.0)
        .args([
            "--socket",
            sock.to_str().unwrap(),
            "daemon",
            "--mail-sandbox",
            sandbox.to_str().unwrap(),
            "--runner",
            "bb",
            "--bb-url",
            "ws://127.0.0.1:1/disabled",
            "--wake-bell",
            &busy_addr.to_string(),
        ])
        .output()
        .expect("spawn rex-wave daemon with busy wake-bell port");
    drop(held);

    assert!(
        !out.status.success(),
        "daemon must fail fast when --wake-bell cannot bind"
    );
    assert!(
        !sock.exists(),
        "failed --wake-bell pre-bind must not leave a stale UDS socket at {}",
        sock.display()
    );
}
