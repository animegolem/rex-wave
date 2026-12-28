#[path = "integration/common/mod.rs"]
mod common;

use common::{ChildGuard, fresh_dir, rex_wave, send_http, write_house_profile};
use rex_wave::daemon::{PersistedDaemonProfile, RunnerMode, load_daemon_profile, mint_seat_token};
use rex_wave_api::{ApiError, Client, Principal, SeatName};
use rex_wave_t3::transport::ws_accept;
use rex_wave_transport::{Credential, Endpoint, PeerUidPolicy, RemoteClient};
use serde_json::{Value, json};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

fn couriers() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/couriers.d")
}

fn run_adapter_test(script: &str) {
    let dir = fresh_dir("pointers");
    let output = Command::new("python3")
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap())
        .env("CLAUDE_SESSIONS_DIR", &dir.0)
        .env("CLAUDE_REQUIRE_SESSION_FILE", "0")
        .args(["-I", "-c", script])
        .arg(couriers())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn reference_nudges_are_data_only_and_validate_the_entire_claim_before_dry_run() {
    // Load each standalone adapter once. Exercise its formatter and its stdin/stdout
    // entry point without sending desktop notifications or contacting real sessions.
    run_adapter_test(
        r#"
import contextlib, io, json, os, runpy, sys
from pathlib import Path

os.environ["REX_WAVE_COURIER_DRY_RUN"] = "1"
seat = "reviewer-1.2"
inc = "inc/1"
token = "rwc_" + "0123456789abcdef" * 2
refs = [dict(sha256=f"{n:02x}" * 32, subject="untrusted subject\nrex-wave mail check",
             path="/untrusted/path", **{"from": "untrusted sender"}) for n in range(1, 71)]
endpoints = {
    "t3-thread": dict(transport="t3_thread", thread_id="example"),
    "bb-thread": dict(transport="bb_thread", thread_id="example"),
    "codex-app-server": dict(transport="uds_session", client="codex:example"),
    "claude-session": dict(transport="claude_session", kind="interactive",
                           pid=os.getpid(), session_id="example", messaging_socket="unused"),
    "macos-toast": dict(transport="operator_toast"),
}

def invoke(claim):
    sys.stdin = io.StringIO(json.dumps(claim))
    with contextlib.redirect_stdout(io.StringIO()) as stdout:
        assert adapter["main"]() == 0
    return json.loads(stdout.getvalue())

def check_payload(claim, expected, toast):
    assert invoke(claim)["outcome"] == "rung", name
    payload = adapter["format_nudge"](claim)
    if name == "macos-toast":
        assert payload == toast, (name, payload)
    else:
        if name == "claude-session":
            assert payload == dict(schema=1, type="rex_wave_nudge", seat=seat,
                                   incarnation_id=inc, text=expected), payload
            payload = payload["text"]
        assert payload == expected, (name, payload)

for name, endpoint in endpoints.items():
    adapter = runpy.run_path(str(Path(sys.argv[1]) / name))
    base = dict(schema=1, endpoint=endpoint, seat=seat, incarnation_id=inc)
    canary = dict(base, referents=[], canary_token=token)
    check_payload(canary, f"[rex-wave canary]\nseat: {seat}\nincarnation: {inc}\nchallenge: {token}",
                  (f"rex-wave canary (@{seat})", f"incarnation {inc}"))
    for count in [1, 12, 50, 64, 65, 70]:
        mail = dict(base, referents=refs[:count])
        lines = ["[rex-wave mail]", f"seat: {seat}", f"count: {count}", "sha256:"]
        lines += [r["sha256"] for r in refs[:min(count, 64)]]
        if count > 64:
            lines.append(f"omitted: {count - 64}")
        check_payload(mail, "\n".join(lines), (
            f"rex-wave mail (@{seat})",
            f"{count} unacked letter(s) waiting (first: 0101010101010101)"))
        assert adapter["format_nudge"](dict(mail, canary_token=None)) == adapter["format_nudge"](mail)
        assert invoke(dict(mail, canary_token=None))["outcome"] == "rung", name
    for valid in ["x", "_", "0", "a-b_", "1.2.3", "x"*32]:
        assert invoke(dict(mail, seat=valid))["outcome"] == "rung", (name, valid)
    for valid in ["a", "one/a", "session:Ab3_1.2-test", "a"*128]:
        for claim in (mail, canary):
            assert invoke(dict(claim, incarnation_id=valid))["outcome"] == "rung", (name, valid)
    bad = [base, dict(base, referents=[]), dict(base, referents={}), dict(base, referents=[None]),
           dict(canary, referents=refs[:1]), dict(canary, referents=None)]
    bad += [dict(mail, seat=s) for s in ["", "x"*33, "a b", "a\n", "a\x00", "A", "@a", 2,
                                         "-x", "a.b", "1..2", ".1", "1.", "１.2", "1.٢"]]
    bad += [dict(canary, canary_token=t) for t in [None, "", 3, token[:-1], token.upper(), token+"\n"]]
    bad += [dict(mail, canary_token=t) for t in ["", "wrong", 0]]
    bad += [dict(claim, incarnation_id=i) for claim in (mail, canary)
            for i in ["", "a"*129, "a b", "é", "a@b", "a;run", inc+"\n", "a\rb",
                      "\0", "\t", "\x7f", "\x80", None]]
    bad += [dict(mail, referents=refs[:64] + [dict(sha256=d)])
            for d in [None, 1, "a"*63, "a"*65, "F"*64, "a"*64+"\n"]]
    for invalid in bad:
        reply = invoke(invalid)
        assert reply == {"outcome":"refused", "reason":"invalid-pointer"}, (name, invalid, reply)
"#,
    );
}

#[test]
fn couriers_retry_missing_configuration_and_failed_writes() {
    run_adapter_test(
        r#"
import contextlib, io, json, os, runpy, socket, sys
from pathlib import Path
from urllib.error import URLError
from unittest.mock import patch

def check(name, endpoint, reason, outcome="deferred"):
    adapter = runpy.run_path(str(Path(sys.argv[1]) / name))
    claim = dict(schema=1, seat="a", incarnation_id="inc/1", endpoint=endpoint,
                 referents=[dict(sha256="ab"*32)], canary_token=None)
    sys.stdin = io.StringIO(json.dumps(claim))
    with contextlib.redirect_stdout(io.StringIO()) as stdout:
        assert adapter["main"]() == 0
    reply = json.loads(stdout.getvalue())
    assert (reply["outcome"], reply["reason"]) == (outcome, reason), (name, reply)

check("codex-app-server", dict(transport="uds_session", client="codex"), "missing-codex-thread-id")
check("codex-app-server", dict(transport="uds_session", client="codex:example"), "missing-app-server-socket")
os.environ["T3_BIN"] = str(Path(os.environ["CLAUDE_SESSIONS_DIR"]) / "missing")
check("t3-thread", dict(transport="t3_thread", thread_id="example"), "cli-missing")
bb = dict(transport="bb_thread", thread_id="example")
os.environ["BB_URL"] = "no-scheme"
check("bb-thread", bb, "invalid-request")
os.environ["BB_URL"] = "http://127.0.0.1:1"
with patch("urllib.request.urlopen", side_effect=URLError(TimeoutError())):
    check("bb-thread", bb, "bb-offline")
with patch("urllib.request.urlopen", side_effect=TimeoutError()):
    check("bb-thread", bb, "timeout", "unknown")

path = str(Path(os.environ["CLAUDE_SESSIONS_DIR"]) / "session.sock")
endpoint = dict(transport="claude_session", kind="interactive", pid=os.getpid(),
                session_id="example", messaging_socket=path)
with socket.socket(socket.AF_UNIX) as server:
    server.bind(path)
    server.listen()
    with patch.object(socket.socket, "sendall", side_effect=BrokenPipeError()):
        check("claude-session", endpoint, "socket-error")
"#,
    );
}

#[test]
fn codex_uses_one_deadline_through_the_last_pre_dispatch_rpc() {
    run_adapter_test(
        r#"
import contextlib, io, json, runpy, socket, sys
from pathlib import Path
from unittest.mock import patch

adapter = runpy.run_path(str(Path(sys.argv[1]) / "codex-app-server"))
responses = iter([
    {},
    {"thread":{"id":"example", "status":"active"}},
    {"data":[{"id":"latest", "status":"inProgress"}]},
])

# Every RPC succeeds within six seconds individually. Together they consume
# the entire budget, so the turn must never be sent.
def recv(sock, n):
    assert sock.gettimeout() == 106.0 - clock.return_value
    clock.return_value += 2.0
    frame = json.dumps(dict(id=int((clock.return_value-100)/2), result=next(responses))).encode()
    return bytes([0x81, len(frame)]) + frame

with patch("time.monotonic", return_value=100.0) as clock, \
     patch.object(socket.socket, "connect"), \
     patch.object(adapter["WsConnection"], "handshake", return_value=(101, "")), \
     patch.object(socket.socket, "recv", recv), \
     patch.object(socket.socket, "sendall") as send, \
     contextlib.redirect_stdout(io.StringIO()) as stdout:
    assert adapter["send_jsonrpc_ws"]("unix://unused", "example", "mail") == 0
reply = json.loads(stdout.getvalue())
assert (reply["outcome"], reply["reason"]) == ("deferred", "connect-timeout"), reply
assert send.call_count == 4, send.call_args_list
"#,
    );
}

const THREAD: &str = "example-thread";
const TURN: &str = "current-turn";

async fn upgrade(stream: TcpStream, reject: bool) -> BufReader<TcpStream> {
    let mut socket = BufReader::new(stream);
    let mut key = None;
    let mut line = String::new();
    loop {
        line.clear();
        assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        if let Some(value) = line.strip_prefix("Sec-WebSocket-Key: ") {
            key = Some(ws_accept(value.trim()));
        }
    }
    let accept = key.expect("missing Sec-WebSocket-Key");
    if reject {
        socket
            .write_all(b"HTTP/1.1 403 Forbidden\r\n\r\n")
            .await
            .unwrap();
        return socket;
    }
    let reply = format!(
        "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
    );
    socket.write_all(reply.as_bytes()).await.unwrap();
    socket
}

async fn read_rpc(socket: &mut BufReader<TcpStream>) -> Option<Value> {
    let opcode = match socket.read_u8().await {
        Ok(opcode) => opcode,
        Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => return None,
        Err(err) => panic!("reading WebSocket frame: {err}"),
    };
    let len = socket.read_u8().await.unwrap();
    assert_ne!(len & 0x80, 0, "unmasked client frame");
    let len = match len & 0x7f {
        126 => usize::from(socket.read_u16().await.unwrap()),
        127 => panic!("unexpectedly large request"),
        n => usize::from(n),
    };
    let mut mask = [0; 4];
    socket.read_exact(&mut mask).await.unwrap();
    let mut bytes = vec![0; len];
    socket.read_exact(&mut bytes).await.unwrap();
    if opcode == 0x88 {
        return None;
    }
    assert_eq!(opcode, 0x81);
    for (i, b) in bytes.iter_mut().enumerate() {
        *b ^= mask[i % 4];
    }
    let msg: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(msg["jsonrpc"], "2.0");
    Some(msg)
}

async fn write_rpc(socket: &mut BufReader<TcpStream>, reply: Value) {
    let bytes = serde_json::to_vec(&reply).unwrap();
    let mut frame = vec![0x81];
    if bytes.len() < 126 {
        frame.push(bytes.len() as u8);
    } else {
        frame.push(126);
        frame.extend(u16::try_from(bytes.len()).unwrap().to_be_bytes());
    }
    frame.extend(bytes);
    socket.write_all(&frame).await.unwrap();
}

enum Reply {
    Result(Value),
    Error(&'static str),
    RejectUpgrade,
    Reset,
    BadJson,
    Oversized,
    Eof,
    Timeout,
}

fn thread_status(status: Value) -> Reply {
    Reply::Result(json!({"thread":{"id":THREAD, "status":status}}))
}

fn in_progress() -> Reply {
    Reply::Result(json!({"data":[{"id":TURN, "status":"inProgress"}]}))
}

async fn codex_exchange(steps: &[(&str, Reply)], outcome: &str, reason: Option<&str>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let digest = "ae".repeat(32);
    let claim = json!({
        "schema":1, "seat":"alice", "incarnation_id":"inc/1",
        "endpoint":{"transport":"uds_session", "client":format!("codex:{THREAD}")},
        "referents":[{"sha256": digest, "subject":"untrusted text"}]
    });
    let mut child = tokio::process::Command::new(couriers().join("codex-app-server"))
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap())
        .env("CODEX_APP_SERVER_URL", url)
        .env(
            "CODEX_APP_SERVER_TIMEOUT_SECS",
            if matches!(steps.last(), Some((_, Reply::Timeout))) {
                "0.25"
            } else {
                "3"
            },
        )
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(claim.to_string().as_bytes())
        .await
        .unwrap();

    let server = async {
        let (stream, _) = listener.accept().await.unwrap();
        let reject = matches!(steps, [("upgrade", Reply::RejectUpgrade)]);
        let mut socket = upgrade(stream, reject).await;
        if reject {
            assert!(read_rpc(&mut socket).await.is_none());
            return;
        }
        let init = read_rpc(&mut socket).await.unwrap();
        assert_eq!(init["method"], "initialize");
        if let [("initialize", Reply::Error(detail))] = steps {
            write_rpc(
                &mut socket,
                json!({"jsonrpc":"2.0","id":init["id"],
                "error":{"code":-32000,"message":detail}}),
            )
            .await;
            assert!(read_rpc(&mut socket).await.is_none());
            return;
        }
        write_rpc(
            &mut socket,
            json!({"jsonrpc":"2.0","id":init["id"],"result":{}}),
        )
        .await;
        let ack = read_rpc(&mut socket).await.unwrap();
        assert_eq!(ack["method"], "initialized");
        assert!(ack.get("id").is_none());
        let input = json!([{"type":"text", "text":format!("[rex-wave mail]\nseat: alice\ncount: 1\nsha256:\n{digest}")}]);
        for (expected, reply) in steps {
            let req = read_rpc(&mut socket).await.expect("early close");
            assert_eq!(req["method"], *expected);
            let params = match *expected {
                "thread/read" => json!({"threadId":THREAD, "includeTurns":false}),
                "thread/turns/list" => {
                    json!({"threadId":THREAD, "sortDirection":"desc", "limit":1, "itemsView":"notLoaded"})
                }
                "turn/start" => json!({"threadId":THREAD, "input":input}),
                "turn/steer" => json!({"threadId":THREAD, "expectedTurnId":TURN, "input":input}),
                _ => unreachable!(),
            };
            assert_eq!(req["params"], params);
            let mut msg = json!({"jsonrpc":"2.0","id":req["id"]});
            match reply {
                Reply::Result(data) => msg["result"] = data.clone(),
                Reply::Error(detail) => msg["error"] = json!({"code":-32000,"message":detail}),
                Reply::RejectUpgrade => unreachable!(),
                Reply::Reset => {
                    socket.get_ref().set_zero_linger().unwrap();
                    return;
                }
                Reply::BadJson => {
                    socket.write_all(b"\x81\x01{").await.unwrap();
                    break;
                }
                Reply::Oversized => {
                    socket
                        .write_all(&[0x81, 127, 0, 0, 0, 0, 0, 64, 0, 1])
                        .await
                        .unwrap();
                    break;
                }
                Reply::Eof => return,
                Reply::Timeout => break,
            }
            write_rpc(&mut socket, msg).await;
        }
        assert!(
            read_rpc(&mut socket).await.is_none(),
            "unexpected additional request"
        );
    };
    let ((), output) = timeout(Duration::from_secs(8), async {
        tokio::join!(server, child.wait_with_output())
    })
    .await
    .expect("Codex exchange did not finish");
    let output = output.unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let reply: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(reply["outcome"], outcome, "{reply}");
    assert_eq!(reply["reason"].as_str(), reason, "{reply}");
}

#[tokio::test]
async fn codex_starts_idle_threads_and_steers_only_the_latest_active_turn() {
    for status in [json!("idle"), json!({"type":"idle"})] {
        codex_exchange(
            &[
                ("thread/read", thread_status(status)),
                (
                    "turn/start",
                    Reply::Result(json!({"turn":{"id":"new-turn"}})),
                ),
            ],
            "rung",
            None,
        )
        .await;
    }
    for status in [
        json!({"type":"active","activeFlags":[]}),
        json!({"type":"active"}),
    ] {
        codex_exchange(
            &[
                ("thread/read", thread_status(status)),
                ("thread/turns/list", in_progress()),
                ("turn/steer", Reply::Result(json!({"turnId":TURN}))),
            ],
            "rung",
            None,
        )
        .await;
    }
}

#[tokio::test]
async fn codex_does_not_dispatch_to_a_missing_blocked_or_transitioning_thread() {
    for message in [
        "thread not found",
        "thread example-thread not found",
        "no rollout found for thread id example-thread",
        "unknown thread",
        "no such thread",
        "thread is archived",
        "thread deleted",
        "invalid thread id",
    ] {
        codex_exchange(
            &[("thread/read", Reply::Error(message))],
            "refused",
            Some("address-gone"),
        )
        .await;
    }
    for result in [
        Value::Null,
        json!({}),
        json!({"thread":[]}),
        json!({"thread":{"status":"idle"}}),
        json!({"thread":{"id":"other","status":"idle"}}),
        json!({"thread":{"id":THREAD}}),
        json!({"thread":{"id":THREAD,"status":{}}}),
        json!({"thread":{"id":THREAD,"status":null}}),
    ] {
        codex_exchange(
            &[("thread/read", Reply::Result(result))],
            "deferred",
            Some("malformed-thread-read"),
        )
        .await;
    }
    for read in [
        thread_status(json!({"type":"active","activeFlags":["waitingOnApproval"]})),
        Reply::Result(
            json!({"thread":{"id":THREAD,"status":"active","activeFlags":["waitingOnUserInput"]}}),
        ),
        thread_status(json!("notLoaded")),
        Reply::Error("server busy"),
        Reply::Error("unknown thread status"),
        Reply::Error("thread state unavailable: model not found"),
    ] {
        codex_exchange(
            &[("thread/read", read)],
            "deferred",
            Some("thread-unavailable"),
        )
        .await;
    }
    for page in [
        Reply::Result(json!({"data":[]})),
        Reply::Result(json!({"data":[{"id":TURN,"status":"completed"}]})),
        Reply::Result(json!({"data":[{"id":"","status":"inProgress"}]})),
        Reply::Error("turn not available"),
    ] {
        codex_exchange(
            &[
                ("thread/read", thread_status(json!("active"))),
                ("thread/turns/list", page),
            ],
            "deferred",
            Some("turn-transition"),
        )
        .await;
    }
    codex_exchange(
        &[
            ("thread/read", thread_status(json!("active"))),
            ("thread/turns/list", in_progress()),
            ("turn/steer", Reply::Error("expected turn id mismatch")),
        ],
        "deferred",
        Some("steer-rejected"),
    )
    .await;
    for (message, outcome, reason) in [
        ("thread has an active turn", "deferred", "turn-active"),
        ("request rejected", "deferred", "start-rejected"),
        ("thread not found", "refused", "address-gone"),
    ] {
        codex_exchange(
            &[
                ("thread/read", thread_status(json!("idle"))),
                ("turn/start", Reply::Error(message)),
            ],
            outcome,
            Some(reason),
        )
        .await;
    }
}

#[tokio::test]
async fn codex_lost_replies_are_unknown_only_after_dispatch() {
    for (method, reply, reason) in [
        ("upgrade", Reply::RejectUpgrade, "ws-http-403"),
        ("initialize", Reply::Error("busy"), "rpc-init-failed"),
        ("thread/read", Reply::Eof, "server-closed"),
        ("thread/read", Reply::Reset, "socket-error"),
        ("thread/read", Reply::BadJson, "invalid-rpc-frame"),
        ("thread/read", Reply::Oversized, "invalid-rpc-frame"),
        ("thread/read", Reply::Timeout, "connect-timeout"),
    ] {
        codex_exchange(&[(method, reply)], "deferred", Some(reason)).await;
    }
    for active in [false, true] {
        for (reply, reason) in [
            (Reply::Eof, "eof-after-dispatch"),
            (Reply::Timeout, "timeout"),
            (Reply::Reset, "socket-io-after-dispatch"),
            (Reply::BadJson, "invalid-rpc-frame"),
        ] {
            let steps = if active {
                vec![
                    ("thread/read", thread_status(json!("active"))),
                    ("thread/turns/list", in_progress()),
                    ("turn/steer", reply),
                ]
            } else {
                vec![
                    ("thread/read", thread_status(json!("idle"))),
                    ("turn/start", reply),
                ]
            };
            codex_exchange(&steps, "unknown", Some(reason)).await;
        }
    }
}

struct Daemon {
    _guard: ChildGuard,
    sock: PathBuf,
    http: SocketAddr,
}

impl Daemon {
    fn launch(root: &Path, args: &[&str], env_policy: Option<&str>) -> Self {
        let sock = root.join("state/daemon.sock");
        let log = root.join("daemon.log");
        let mut cmd = rex_wave(root);
        cmd.env_remove("REX_WAVE_PEER_UID_POLICY");
        if let Some(policy) = env_policy {
            cmd.env("REX_WAVE_PEER_UID_POLICY", policy);
        }
        let child = cmd
            .arg("--socket")
            .arg(&sock)
            .args([
                "daemon",
                "--http",
                "127.0.0.1:0",
                "--wake-bell",
                "127.0.0.1:0",
            ])
            .args(args)
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .unwrap();
        let mut guard = ChildGuard(child);
        let read_log = || rex_wave_fs::read_regular_string(&log, 64 * 1024).unwrap();
        let start = std::time::Instant::now();
        while std::os::unix::net::UnixStream::connect(&sock).is_err() {
            assert!(
                guard.0.try_wait().unwrap().is_none() && start.elapsed() < Duration::from_secs(10),
                "daemon failed to start: {}",
                read_log()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        let log = read_log();
        let http = log
            .lines()
            .find_map(|line| line.strip_prefix("rex-wave daemon: http listening on "))
            .unwrap_or_else(|| panic!("missing http address: {log}"))
            .parse()
            .unwrap();
        Self {
            _guard: guard,
            sock,
            http,
        }
    }

    fn profile(&self) -> PersistedDaemonProfile {
        load_daemon_profile(self.sock.parent().unwrap())
            .unwrap()
            .unwrap()
    }

    async fn hello(&self, label: &str, credential: Credential) -> Result<Principal, ApiError> {
        RemoteClient::connect(Endpoint::Unix(self.sock.clone()), credential, label)
            .await
            .map(|client| client.me().clone())
    }

    async fn assert_tokens_work(&self) {
        let seat = SeatName::parse("alice").unwrap();
        let token = mint_seat_token(&self.sock, &seat).unwrap();
        let principal = self
            .hello(
                "cli",
                Credential::Token {
                    token: token.clone(),
                },
            )
            .await
            .unwrap();
        assert_eq!(principal, Principal::Seat { seat });
        let header = format!("Bearer {token}");
        let health = send_http(
            self.http,
            "GET",
            "/v1/health",
            &[("Authorization", &header)],
            None,
        )
        .await;
        assert_eq!(health.status, 200);
        assert_eq!(health.json()["principal"], json!(principal));
        let invalid = send_http(
            self.http,
            "GET",
            "/v1/health",
            &[("Authorization", "Bearer invalid")],
            None,
        )
        .await;
        assert_eq!(invalid.status, 401);
    }

    async fn assert_http_requires_token(&self) {
        for path in ["/v1/health", "/v1/presence", "/v1/events"] {
            let reply = timeout(
                Duration::from_secs(3),
                send_http(self.http, "GET", path, &[], None),
            )
            .await
            .unwrap();
            assert_eq!(reply.status, 401, "{path}");
            assert_eq!(
                reply.json()["detail"],
                "Authorization: Bearer <token> required"
            );
        }
        let write = send_http(
            self.http,
            "POST",
            "/v1/mail",
            &[("Content-Type", "application/json")],
            Some("{}"),
        )
        .await;
        assert_eq!(write.status, 401);
    }
}

#[tokio::test]
async fn tui_only_applies_to_unix_and_http_from_flag_or_house_profile() {
    for use_house in [false, true] {
        let dir = fresh_dir("tui-only");
        let mut args = vec!["--runner", "none"];
        if use_house {
            write_house_profile(&dir.0, &json!({"peer_uid_tui_only":true}));
        } else {
            args.extend(["--peer-uid-policy", "tui-only"]);
        }
        let daemon = Daemon::launch(&dir.0, &args, None);
        let profile = daemon.profile();
        assert_eq!(
            profile.peer_uid_policy,
            (!use_house).then_some(PeerUidPolicy::TuiOnly)
        );
        assert!(
            daemon
                .hello("tui", Credential::PeerUid)
                .await
                .unwrap()
                .is_operator()
        );
        for label in ["cli", "mcp", "TUI", "tui ", ""] {
            assert!(
                matches!(daemon.hello(label, Credential::PeerUid).await,
                    Err(ApiError::Denied { action, .. }) if action.contains("restricted to rex-wave tui") && action.contains("REX_WAVE_TOKEN")
                ),
                "{label:?}"
            );
        }
        daemon.assert_http_requires_token().await;
        daemon.assert_tokens_work().await;
    }
}

#[tokio::test]
async fn explicit_policy_overrides_environment_which_overrides_the_house() {
    let dir = fresh_dir("no-uid");
    write_house_profile(&dir.0, &json!({"peer_uid_tui_only":true}));
    let daemon = Daemon::launch(&dir.0, &["--runner", "none"], Some("disabled"));
    assert_eq!(
        daemon.profile().peer_uid_policy,
        Some(PeerUidPolicy::Disabled)
    );
    for label in ["cli", "tui"] {
        assert!(matches!(daemon.hello(label, Credential::PeerUid).await,
            Err(ApiError::Denied { action, .. }) if action.contains("peer-uid login is disabled")
        ));
    }
    daemon.assert_http_requires_token().await;
    daemon.assert_tokens_work().await;

    let dir = fresh_dir("all");
    write_house_profile(&dir.0, &json!({"peer_uid_tui_only":true}));
    let daemon = Daemon::launch(
        &dir.0,
        &["--runner", "none", "--peer-uid-policy", "all"],
        Some("disabled"),
    );
    assert_eq!(daemon.profile().peer_uid_policy, Some(PeerUidPolicy::All));
    assert!(
        daemon
            .hello("cli", Credential::PeerUid)
            .await
            .unwrap()
            .is_operator()
    );
    let health = send_http(daemon.http, "GET", "/v1/health", &[], None).await;
    assert_eq!(health.status, 200);
    assert_eq!(health.json()["principal"]["kind"], "operator");
}

#[tokio::test]
async fn runner_none_never_dials_configured_bridges_and_health_reports_revision() {
    let bb = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let t3 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bb_url = format!("ws://{}/bridge", bb.local_addr().unwrap());
    let t3_url = format!("http://{}", t3.local_addr().unwrap());
    let launch = |root: &Path, mode: &str| {
        Daemon::launch(
            root,
            &[
                "--runner",
                mode,
                "--bb-url",
                &bb_url,
                "--t3-url",
                &t3_url,
                "--t3-token",
                "test-token",
            ],
            None,
        )
    };

    let dir = fresh_dir("no-hosts");
    let daemon = launch(&dir.0, "none");
    let profile = daemon.profile();
    assert_eq!(profile.runner, Some(RunnerMode::None));
    assert_eq!(profile.runner.unwrap().as_cli_str(), "none");
    assert_eq!(profile.peer_uid_policy, None);
    let health = send_http(daemon.http, "GET", "/v1/health", &[], None).await;
    assert_eq!(health.status, 200);
    let body = health.json();
    assert_eq!(body["version"], env!("CARGO_PKG_VERSION"));
    let sha = body["git_sha"].as_str().unwrap();
    assert!(!sha.is_empty());
    assert_eq!(sha, env!("REX_WAVE_GIT_SHA"));
    if let Ok(head) = Command::new("git")
        .args(["rev-parse", "--short=7", "HEAD"])
        .output()
        && head.status.success()
    {
        assert_eq!(
            sha.trim_end_matches("-dirty"),
            String::from_utf8_lossy(&head.stdout).trim()
        );
    }
    assert_eq!(
        env!("REX_WAVE_VERSION"),
        format!("{} ({sha})", env!("CARGO_PKG_VERSION"))
    );
    let ver_out = rex_wave(&dir.0).arg("--version").output().unwrap();
    assert!(ver_out.status.success());
    assert_eq!(
        String::from_utf8_lossy(&ver_out.stdout).trim(),
        format!("rex-wave {}", env!("REX_WAVE_VERSION"))
    );
    assert_eq!(
        send_http(daemon.http, "GET", "/v1/presence", &[], None)
            .await
            .status,
        200
    );
    tokio::select! {
        result = bb.accept() => panic!("BB dialed in none mode: {result:?}"),
        result = t3.accept() => panic!("T3 dialed in none mode: {result:?}"),
        () = tokio::time::sleep(Duration::from_millis(350)) => {}
    }
    drop(daemon);

    // A positive control verifies that both endpoints can detect real bridge startup.
    let control_dir = fresh_dir("both");
    let _control = launch(&control_dir.0, "both");
    timeout(Duration::from_secs(5), async {
        tokio::try_join!(bb.accept(), t3.accept()).unwrap();
    })
    .await
    .expect("the control daemon should dial both bridges");
}
