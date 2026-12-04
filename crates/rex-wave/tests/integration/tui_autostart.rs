//! End-to-end regression tests for `rex-wave tui` background daemon auto-start:
//! - stale dead Unix sockets (`ECONNREFUSED` / `os error 61`) + controlling-TTY
//!   `SIGHUP` survival when the launching terminal closes (`setsid`),
//! - cold missing `$XDG_STATE_HOME/rex-wave` (`ENOENT`),
//! - `daemon-profile.json` non-secret argument preservation across daemon restarts
//!   without ever persisting bearer tokens,
//! - `--token` / `REX_WAVE_TOKEN` `PeerUid` gate,
//! - concurrent 2-TUI cold-start lock race,
//! - early daemon startup failure surfacing `daemon.log` tail,
//! - symlink/protected-root refusal, and `SIGTERM` runtime file cleanup.

use crate::common::{self, ChildGuard, free_loopback_port, fresh_dir, hermetic, rex_wave};
use std::os::unix::fs::{FileTypeExt as _, PermissionsExt as _, symlink};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

/// Runs the TUI inside a real controlling PTY (`setsid` + `TIOCSCTTY` in the
/// child), replies to crossterm's `\x1b[6n` DSR cursor position query, sends `q`
/// once the TUI renders `Org Tree` + `Inbox` + `connected`, and immediately
/// closes `master_fd` when the TUI exits so the kernel delivers `SIGHUP` to any
/// process that failed to detach from the controlling terminal session!
const PTY_DRIVER_PY: &str = r#"
import errno
import fcntl
import os
import pty
import select
import struct
import subprocess
import sys
import termios
import time

cmd = sys.argv[1:]
master_fd, slave_fd = pty.openpty()
winsize = struct.pack("HHHH", 36, 124, 0, 0)
fcntl.ioctl(slave_fd, termios.TIOCSWINSZ, winsize)

def setup_ctty():
    os.setsid()
    if hasattr(termios, "TIOCSCTTY"):
        try:
            fcntl.ioctl(0, termios.TIOCSCTTY, 0)
        except OSError:
            pass

proc = subprocess.Popen(
    cmd,
    stdin=slave_fd,
    stdout=slave_fd,
    stderr=slave_fd,
    close_fds=True,
    preexec_fn=setup_ctty,
)
os.close(slave_fd)

buf = bytearray()
cpr_answered = 0
sent_quit = False
deadline = time.monotonic() + 14.0

while time.monotonic() < deadline:
    rc = proc.poll()
    rlist, _, _ = select.select([master_fd], [], [], 0.04)
    eof = False
    if rlist:
        try:
            chunk = os.read(master_fd, 8192)
        except OSError as exc:
            if exc.errno == errno.EIO:
                chunk = b""
            else:
                raise
        if chunk:
            buf.extend(chunk)
            cpr_total = buf.count(b"\x1b[6n")
            while cpr_answered < cpr_total:
                os.write(master_fd, b"\x1b[1;1R")
                cpr_answered += 1
        else:
            eof = True
    text = buf.decode("utf-8", errors="replace")
    if (not sent_quit) and ("Org Tree" in text) and ("Inbox" in text) and ("connected" in text):
        os.write(master_fd, b"q")
        sent_quit = True
    if rc is not None and (not rlist or eof):
        break

if proc.poll() is None:
    proc.kill()
    proc.wait(timeout=3.0)
    os.close(master_fd)
    sys.stderr.write("PTY timeout waiting for TUI render/quit\n")
    sys.stdout.buffer.write(bytes(buf))
    sys.exit(124)

while True:
    rlist, _, _ = select.select([master_fd], [], [], 0.02)
    if not rlist:
        break
    try:
        chunk = os.read(master_fd, 8192)
    except OSError:
        break
    if not chunk:
        break
    buf.extend(chunk)

# Closing master_fd revokes the controlling terminal and sends SIGHUP to any
# process still in the PTY session.
os.close(master_fd)
sys.stdout.buffer.write(bytes(buf))
if not sent_quit:
    sys.stderr.write(f"TUI exited ({proc.returncode}) before rendering Org Tree + Inbox\n")
    sys.exit(proc.returncode if proc.returncode != 0 else 125)
sys.exit(proc.returncode)
"#;

/// Plants a real dead Unix domain socket file on disk (`AF_UNIX` bind with no
/// listening process and without unlinking), reproducing `Connection refused`
/// (`os error 61` on macOS, `os error 111` on Linux).
fn plant_stale_unix_socket(sock_path: &Path) {
    let out = Command::new("python3")
        .args([
            "-c",
            "import socket, sys; s = socket.socket(socket.AF_UNIX); s.bind(sys.argv[1]); s.close()",
            sock_path.to_str().expect("utf8 socket path"),
        ])
        .output()
        .expect("spawn python3 to plant stale AF_UNIX socket");
    assert!(
        out.status.success(),
        "failed planting stale socket {}: {}",
        sock_path.display(),
        String::from_utf8_lossy(&out.stderr)
    );
    let meta = std::fs::symlink_metadata(sock_path).expect("stale socket inode exists");
    assert!(
        meta.file_type().is_socket(),
        "expected socket file at {}",
        sock_path.display()
    );
}

fn pid_is_rex_wave(pid_str: &str) -> bool {
    let Ok(out) = Command::new("ps")
        .args(["-p", pid_str, "-o", "state=,comm="])
        .output()
    else {
        return false;
    };
    if !out.status.success() {
        return false;
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let trimmed = text.trim();
    !trimmed.starts_with('Z') && trimmed.contains("rex-wave")
}

fn stop_daemon_from_pid_file(state_dir: &Path) {
    let pid_file = state_dir.join("daemon.pid");
    let Ok(raw) = std::fs::read_to_string(&pid_file) else {
        return;
    };
    let Ok(pid) = raw.trim().parse::<u32>() else {
        return;
    };
    let pid_str = pid.to_string();
    if !pid_is_rex_wave(&pid_str) {
        return;
    }
    let _ = Command::new("kill").args(["-TERM", &pid_str]).status();
    let deadline = Instant::now() + Duration::from_secs(4);
    while Instant::now() < deadline {
        if !pid_is_rex_wave(&pid_str) {
            return;
        }
        std::thread::sleep(Duration::from_millis(40));
    }
    if pid_is_rex_wave(&pid_str) {
        let _ = Command::new("kill").args(["-KILL", &pid_str]).status();
    }
}

struct AutoDaemonCleanup(PathBuf);

impl Drop for AutoDaemonCleanup {
    fn drop(&mut self) {
        stop_daemon_from_pid_file(&self.0);
    }
}

fn build_tui_pty_cmd(root: &Path, extra_args: &[&str]) -> Command {
    let mut py = Command::new("python3");
    hermetic(&mut py, root);
    py.env("REX_WAVE_BB_URL", "ws://127.0.0.1:1/disabled")
        .env("REX_WAVE_RUNNER", "bb")
        .env("REX_WAVE_WAKE_BELL", "127.0.0.1:0")
        .env("TERM", "xterm-256color")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .arg("-c")
        .arg(PTY_DRIVER_PY)
        .arg(env!("CARGO_BIN_EXE_rex-wave"));
    py.args(extra_args);
    py
}

fn run_tui_in_pty(root: &Path, extra_args: &[&str]) -> std::process::Output {
    build_tui_pty_cmd(root, extra_args)
        .output()
        .expect("run python3 PTY harness")
}

#[test]
fn tui_autostarts_daemon_over_stale_socket_survives_ctty_sighup_and_cleans_up_on_sigterm() {
    let env_dir = fresh_dir("tui-stale");
    let root = env_dir.0.clone();
    let state_dir = root.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let sock = state_dir.join("daemon.sock");
    let sock_str = sock.to_str().unwrap();

    plant_stale_unix_socket(&sock);
    let _cleanup = AutoDaemonCleanup(state_dir.clone());

    // 1. With `--no-autostart`, the stale socket reproduces `Connection refused`
    // and names the socket path + start hint.
    let refused = rex_wave(&root)
        .args(["--socket", sock_str, "tui", "--no-autostart"])
        .output()
        .expect("run tui --no-autostart");
    assert!(
        !refused.status.success(),
        "tui --no-autostart should fail against stale socket"
    );
    let refused_err = String::from_utf8_lossy(&refused.stderr);
    assert!(
        refused_err.contains("Connection refused") || refused_err.contains("connection refused"),
        "expected Connection refused diagnostic, got: {refused_err}"
    );
    assert!(
        refused_err.contains(sock_str),
        "expected socket path in diagnostic, got: {refused_err}"
    );

    // 2. Non-TUI CLI verbs also name the socket path and `rex-wave tui` / `rex-wave daemon`.
    let cli_down = rex_wave(&root)
        .args(["--socket", sock_str, "inbox"])
        .output()
        .expect("run inbox while daemon down");
    assert!(!cli_down.status.success());
    let cli_err = String::from_utf8_lossy(&cli_down.stderr);
    assert!(
        cli_err.contains(sock_str) && cli_err.contains("rex-wave tui"),
        "expected socket path and `rex-wave tui` hint, got: {cli_err}"
    );

    // 3. Running `rex-wave tui` over a real controlling PTY unlinks the stale
    // socket, initializes `<state_dir>/mail-sandbox/.rex-wave-sandbox`, boots the
    // detached daemon (`setsid`) with logs routed to `daemon.log`, renders the
    // TUI, exits 0 on `q`, and survives PTY master hangup (`SIGHUP`).
    assert!(!state_dir.join("mail-sandbox").exists());
    let pty_out = run_tui_in_pty(&root, &["--socket", sock_str, "tui"]);
    assert!(
        pty_out.status.success(),
        "PTY rex-wave tui failed (status={:?})\nstderr: {}\nstdout: {}",
        pty_out.status.code(),
        String::from_utf8_lossy(&pty_out.stderr),
        String::from_utf8_lossy(&pty_out.stdout)
    );
    let screen_stream = String::from_utf8_lossy(&pty_out.stdout);
    assert!(
        !screen_stream.contains("rex-wave daemon: starting"),
        "daemon stderr must be routed to daemon.log, never onto the TUI terminal"
    );

    // Allow any PTY hangup signal delivery to settle, then verify daemon is alive.
    std::thread::sleep(Duration::from_millis(100));
    assert!(state_dir.join("mail-sandbox/.rex-wave-sandbox").is_file());
    for priv_file in ["daemon.log", "daemon.pid", "wake-bell.addr"] {
        let meta = std::fs::symlink_metadata(state_dir.join(priv_file))
            .unwrap_or_else(|e| panic!("missing {priv_file}: {e}"));
        assert_eq!(meta.permissions().mode() & 0o777, 0o600, "{priv_file} mode");
    }
    assert!(
        !state_dir.join("daemon-profile.json").exists(),
        "--detached auto-start must not ratchet transient TUI env vars into daemon-profile.json"
    );

    let cfg = rex_wave(&root)
        .args(["--socket", sock_str, "--json", "config", "show"])
        .output()
        .expect("run config show against auto-started daemon");
    assert!(
        cfg.status.success(),
        "auto-started daemon must survive controlling-TTY hangup: {}",
        String::from_utf8_lossy(&cfg.stderr)
    );
    let parsed: serde_json::Value = serde_json::from_slice(&cfg.stdout).unwrap();
    assert!(parsed["value"]["config"].is_object());

    // 4. Graceful `SIGTERM` removes `daemon.sock`, `daemon.pid`, and `wake-bell.addr`.
    stop_daemon_from_pid_file(&state_dir);
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline && sock.exists() {
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(!sock.exists(), "SIGTERM must unlink daemon.sock");
    assert!(
        !state_dir.join("daemon.pid").exists(),
        "SIGTERM must remove daemon.pid"
    );
    assert!(
        !state_dir.join("wake-bell.addr").exists(),
        "SIGTERM must remove wake-bell.addr"
    );
}

#[test]
fn tui_autostarts_default_xdg_socket_honors_xdg_config_and_handles_concurrent_launches() {
    let env_dir = fresh_dir("tui-cold");
    let root = env_dir.0.clone();
    let default_state_dir = root.join("xdg-state/rex-wave");
    let _cleanup = AutoDaemonCleanup(default_state_dir.clone());

    // Seed `$XDG_CONFIG_HOME/rex-wave/config.toml` before cold start to verify
    // bare `rex-wave tui` loads the operator's XDG config rather than `<state_dir>/config.toml`.
    let xdg_cfg_path = common::config_home(&root).join("rex-wave/config.toml");
    std::fs::write(&xdg_cfg_path, "[mail]\nreconnect_grace_ms = 42000\n").unwrap();
    std::fs::set_permissions(&xdg_cfg_path, std::fs::Permissions::from_mode(0o600)).unwrap();

    // Launch TWO bare `rex-wave tui` processes concurrently against a cold missing
    // `$XDG_STATE_HOME/rex-wave`: one wins `daemon.sock.lock`, the other exits 75
    // and waits on the winner's socket without failing.
    let c1 = build_tui_pty_cmd(&root, &["tui"]).spawn().unwrap();
    let c2 = build_tui_pty_cmd(&root, &["tui"]).spawn().unwrap();
    let out1 = c1.wait_with_output().unwrap();
    let out2 = c2.wait_with_output().unwrap();
    for (idx, out) in [(1, &out1), (2, &out2)] {
        assert!(
            out.status.success(),
            "concurrent cold `rex-wave tui` #{idx} failed (status={:?})\nstderr: {}\nstdout: {}",
            out.status.code(),
            String::from_utf8_lossy(&out.stderr),
            String::from_utf8_lossy(&out.stdout)
        );
    }

    assert!(default_state_dir.join("daemon.sock").exists());
    assert!(default_state_dir.join("journal.sqlite3").is_file());
    assert!(
        default_state_dir
            .join("mail-sandbox/.rex-wave-sandbox")
            .is_file()
    );
    assert!(
        !default_state_dir.join("config.toml").exists(),
        "bare rex-wave tui must use $XDG_CONFIG_HOME/rex-wave/config.toml, not <state_dir>/config.toml"
    );

    let grace_get = rex_wave(&root)
        .args(["--json", "config", "get", "mail.reconnect_grace_ms"])
        .output()
        .expect("query config get on default XDG socket");
    assert!(
        grace_get.status.success(),
        "config get failed: {}",
        String::from_utf8_lossy(&grace_get.stderr)
    );
    let grace_val: serde_json::Value = serde_json::from_slice(&grace_get.stdout).unwrap();
    assert_eq!(grace_val["value"]["value"], serde_json::json!("42000"));

    let inbox = rex_wave(&root)
        .args(["--json", "inbox"])
        .output()
        .expect("query inbox on default XDG socket after TUI exit");
    assert!(
        inbox.status.success(),
        "default daemon should answer `rex-wave inbox`: {}",
        String::from_utf8_lossy(&inbox.stderr)
    );
    let val: serde_json::Value = serde_json::from_slice(&inbox.stdout).unwrap();
    assert_eq!(val["reply"], serde_json::json!("inbox_list"));
}

#[test]
fn tui_autostart_replays_persisted_daemon_profile_without_storing_tokens_and_refuses_seat_tokens() {
    let env_dir = fresh_dir("tui-prof");
    let root = env_dir.0.clone();
    let state_dir = root.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let sock = state_dir.join("daemon.sock");
    let sock_str = sock.to_str().unwrap();
    let custom_sb = root.join("custom-sb");
    std::fs::create_dir_all(&custom_sb).unwrap();
    std::fs::write(custom_sb.join(".rex-wave-sandbox"), b"ok\n").unwrap();
    let http_port = free_loopback_port();
    let http_addr = format!("127.0.0.1:{http_port}");

    let _cleanup = AutoDaemonCleanup(state_dir.clone());

    // 1. Start an explicit daemon with custom `--operator`, `--mail-sandbox`, `--http`,
    // and secret tokens (`--bb-token`, `--t3-token`).
    let secret_bb_tok = "rw_secret_bb_never_persist";
    let secret_t3_tok = "rw_secret_t3_never_persist";
    let explicit = ChildGuard(
        rex_wave(&root)
            .args([
                "--socket",
                sock_str,
                "daemon",
                "--operator",
                "ops",
                "--mail-sandbox",
                custom_sb.to_str().unwrap(),
                "--bb-url",
                "ws://user:url_pass_never_persist@127.0.0.1:1/bridge?token=query_secret_never_persist",
                "--bb-token",
                secret_bb_tok,
                "--t3-token",
                secret_t3_tok,
                "--runner",
                "bb",
                "--wake-bell",
                "127.0.0.1:0",
                "--http",
                &http_addr,
            ])
            .spawn()
            .unwrap(),
    );
    common::wait_for_socket(&sock, Duration::from_secs(5));

    // Mint a seat token while live, and verify `daemon-profile.json` omits tokens, userinfo, and `--http`.
    let sam_tok_out = rex_wave(&root)
        .args(["--socket", sock_str, "token", "--seat", "sam"])
        .output()
        .unwrap();
    assert!(sam_tok_out.status.success());
    let sam_tok = String::from_utf8_lossy(&sam_tok_out.stdout)
        .trim()
        .to_owned();

    let raw_profile = std::fs::read_to_string(state_dir.join("daemon-profile.json")).unwrap();
    assert!(
        !raw_profile.contains(secret_bb_tok),
        "bb_token leaked to profile"
    );
    assert!(
        !raw_profile.contains(secret_t3_tok),
        "t3_token leaked to profile"
    );
    assert!(
        !raw_profile.contains("query_secret_never_persist"),
        "URL query secret leaked to profile"
    );
    assert!(
        !raw_profile.contains("url_pass_never_persist"),
        "URL userinfo leaked to profile"
    );
    assert!(
        !raw_profile.contains(&http_addr),
        "--http must not be persisted in daemon-profile.json"
    );

    // Stop the explicit daemon cleanly (`SIGTERM`), reap the direct child, and plant a stale socket.
    let mut explicit = explicit;
    let explicit_pid = explicit.0.id().to_string();
    let _ = Command::new("kill").args(["-TERM", &explicit_pid]).status();
    let _ = explicit.0.wait();
    let sock_gone_deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < sock_gone_deadline && sock.exists() {
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(!sock.exists(), "explicit daemon SIGTERM must unlink socket");
    plant_stale_unix_socket(&sock);

    // 2. Non-PeerUid (`--token`) MUST NOT auto-start a daemon!
    let mut tok_pty = build_tui_pty_cmd(&root, &["--socket", sock_str, "--token", &sam_tok, "tui"]);
    let tok_out = tok_pty.output().unwrap();
    assert!(
        !tok_out.status.success(),
        "--token session must never auto-start a local operator daemon"
    );
    assert!(
        !state_dir.join("daemon.pid").exists(),
        "--token must not have spawned a daemon"
    );

    // 3. Operator `rex-wave tui` auto-restarts using `daemon-profile.json` (`--operator ops`,
    // `--mail-sandbox custom-sb`, `--http 127.0.0.1:<http_port>`) without creating `<state_dir>/mail-sandbox`!
    let pty_out = run_tui_in_pty(&root, &["--socket", sock_str, "tui"]);
    assert!(
        pty_out.status.success(),
        "profile-restored PTY TUI failed: {}\n{}",
        String::from_utf8_lossy(&pty_out.stderr),
        String::from_utf8_lossy(&pty_out.stdout)
    );
    assert!(
        !state_dir.join("mail-sandbox").exists(),
        "must keep custom mail-sandbox from daemon-profile.json instead of diverting to state_dir/mail-sandbox"
    );
    assert_eq!(
        std::fs::read_to_string(state_dir.join("operator-seat"))
            .unwrap()
            .trim(),
        "ops"
    );
    // Verify `--http` was NOT silently reopened on auto-start!
    assert!(
        std::net::TcpStream::connect(&http_addr).is_err(),
        "auto-start must not silently reopen unauthenticated --http {http_addr}"
    );
}

#[test]
fn tui_autostart_fails_closed_on_missing_protected_roots_symlink_log_and_corrupt_profile() {
    let env_dir = fresh_dir("tui-noprot");
    let root = env_dir.0.clone();

    // 1. Missing `protected-roots` fails closed before creating state dir.
    let mut py = build_tui_pty_cmd(&root, &["tui"]);
    let cfg_roots = common::config_home(&root).join("rex-wave/protected-roots");
    std::fs::remove_file(&cfg_roots).unwrap();
    let out = py
        .output()
        .expect("run rex-wave tui without protected-roots");
    assert!(!out.status.success());
    let combined = format!(
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        combined.contains("protected-roots"),
        "expected protected-roots diagnostic, got: {combined}"
    );
    assert!(
        !root.join("xdg-state/rex-wave").exists(),
        "must not create state dir or daemon.log when protected-roots check fails"
    );

    // Restore protected-roots for remaining checks.
    std::fs::write(&cfg_roots, "").unwrap();

    // 2. Non-TTY `rex-wave tui` fails fast without hanging or auto-starting.
    let non_tty = rex_wave(&root).args(["tui"]).output().unwrap();
    assert!(!non_tty.status.success());
    assert!(
        String::from_utf8_lossy(&non_tty.stderr).contains("interactive terminal"),
        "expected interactive terminal error"
    );
    assert!(!root.join("xdg-state/rex-wave").exists());

    // 3. Symlink `daemon.log` is refused without writing through to victim.
    let state_dir = root.join("xdg-state/rex-wave");
    std::fs::create_dir_all(&state_dir).unwrap();
    let victim = root.join("victim.txt");
    std::fs::write(&victim, b"untouched").unwrap();
    symlink(&victim, state_dir.join("daemon.log")).unwrap();
    let sym_out = run_tui_in_pty(&root, &["tui"]);
    assert!(!sym_out.status.success());
    assert_eq!(std::fs::read(&victim).unwrap(), b"untouched");
    std::fs::remove_file(state_dir.join("daemon.log")).unwrap();

    // 4. Corrupt `daemon-profile.json` fails closed (and early daemon startup error
    // surfaces `daemon.log` tail when `journal.sqlite3` is a directory).
    let profile_path = state_dir.join("daemon-profile.json");
    std::fs::write(&profile_path, b"{not-json").unwrap();
    std::fs::set_permissions(&profile_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    let bad_prof = run_tui_in_pty(&root, &["tui"]);
    assert!(!bad_prof.status.success());
    let bad_prof_txt = format!(
        "{}\n{}",
        String::from_utf8_lossy(&bad_prof.stdout),
        String::from_utf8_lossy(&bad_prof.stderr)
    );
    assert!(
        bad_prof_txt.contains("daemon-profile.json"),
        "expected corrupt daemon-profile.json diagnostic, got: {bad_prof_txt}"
    );
    std::fs::remove_file(&profile_path).unwrap();

    // Plant a directory at `journal.sqlite3` so spawned daemon exits early with an error,
    // and verify `connect_or_autostart_tui` surfaces `daemon.log` immediately instead of hanging 10s!
    std::fs::create_dir(state_dir.join("journal.sqlite3")).unwrap();
    let started = Instant::now();
    let early_fail = run_tui_in_pty(&root, &["tui"]);
    assert!(!early_fail.status.success());
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "early daemon exit must fail immediately rather than waiting full 10s deadline"
    );
    let early_txt = format!(
        "{}\n{}",
        String::from_utf8_lossy(&early_fail.stdout),
        String::from_utf8_lossy(&early_fail.stderr)
    );
    assert!(
        early_txt.contains("exited prematurely") && early_txt.contains("open journal"),
        "expected daemon.log tail in error, got: {early_txt}"
    );
}
