//! Shared hermetic fixtures for `rex-wave` integration tests: short Unix socket
//! directories and subprocess environments isolated from the developer's live
//! house (`~/.t3`, `~/.bb`, `~/.config/rex-wave`, ambient tokens).
#![allow(dead_code)]
#![allow(clippy::disallowed_methods)]

use serde_json::Value;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::time::{Duration, Instant};
use tempfile::{Builder, TempDir};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// macOS `sockaddr_un.sun_path` holds 104 bytes; keep every test directory
/// short enough that `<dir>/<name>.sock` always fits, whatever `TMPDIR` says.
pub const MAX_TEST_DIR_LEN: usize = 64;

/// Ambient variables that would point a spawned `rex-wave` at live state or
/// impersonate a seat/worker.
pub const SCRUBBED_ENV: &[&str] = &[
    "T3CODE_THREAD_ID",
    "REX_WAVE_SOCKET",
    "REX_WAVE_WORKER_THREAD_ID",
    "REX_WAVE_TOKEN",
    "REX_WAVE_ACP_AGY_BIN",
    "REX_WAVE_ACP_OPENCODE_BIN",
    "REX_WAVE_T3_HOME",
    "REX_WAVE_T3_URL",
    "REX_WAVE_T3_TOKEN",
    "REX_WAVE_BB_URL",
    "REX_WAVE_BB_TOKEN",
    "REX_WAVE_RUNNER",
    "REX_WAVE_WAKE_BELL",
    "REX_WAVE_OPERATOR",
    "REX_WAVE_MACHINE_ID",
    "REX_WAVE_INTERCHANGE_DIR",
    "REX_WAVE_LIVE_INTERCHANGE_TEST_DIR",
    "CLAUDE_PID",
];

/// A private `O_EXCL` (`0700`) temporary directory short enough for Unix
/// domain sockets on macOS, removed on drop via [`TempDir`].
pub struct DirGuard(pub PathBuf, TempDir);

pub fn fresh_dir(label: &str) -> DirGuard {
    let short: String = label
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-')
        .take(10)
        .collect();
    let ambient = std::env::temp_dir();
    let base = if ambient.as_os_str().len() < 36 && ambient.is_dir() {
        ambient
    } else {
        PathBuf::from("/tmp")
    };
    let prefix = format!("rw-{short}-");
    let mut builder = Builder::new();
    builder.prefix(&prefix);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o700));
    }
    let guard = builder
        .tempdir_in(&base)
        .expect("create private short test temp dir");
    let p = guard.path().to_path_buf();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::symlink_metadata(&p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700, "test dir {} must be 0700", p.display());
    }
    assert!(
        p.as_os_str().len() < MAX_TEST_DIR_LEN,
        "test dir {} must stay under {MAX_TEST_DIR_LEN} bytes",
        p.display()
    );
    DirGuard(p, guard)
}

/// `<root>/config`, holding an empty `rex-wave/protected-roots` (the daemon
/// refuses to start without one).
pub fn config_home(root: &Path) -> PathBuf {
    let cfg = root.join("config");
    std::fs::create_dir_all(cfg.join("rex-wave")).unwrap();
    let roots = cfg.join("rex-wave/protected-roots");
    if !roots.exists() {
        std::fs::write(&roots, "").unwrap();
    }
    cfg
}

/// `<root>/t3-home`, an empty T3 Code home for `--t3-home`.
pub fn t3_home(root: &Path) -> PathBuf {
    let home = root.join("t3-home");
    std::fs::create_dir_all(&home).unwrap();
    home
}

/// Applies the hermetic environment rooted at `root` to `cmd`.
pub fn hermetic<'a>(cmd: &'a mut Command, root: &Path) -> &'a mut Command {
    for key in SCRUBBED_ENV {
        cmd.env_remove(key);
    }
    let home = root.join("home");
    let state = root.join("xdg-state");
    let bb = root.join("bb-data");
    for d in [&home, &state, &bb] {
        std::fs::create_dir_all(d).unwrap();
    }
    cmd.env("HOME", &home)
        .env("XDG_CONFIG_HOME", config_home(root))
        .env("XDG_STATE_HOME", &state)
        .env("BB_DATA_DIR", &bb)
}

/// A `rex-wave` subprocess whose environment is isolated under `root`.
pub fn rex_wave(root: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_rex-wave"));
    hermetic(&mut cmd, root);
    cmd
}

/// A hermetic `rex-wave` subprocess for a daemon socket that sits directly in
/// its test root (`<root>/<name>.sock`).
pub fn rex_wave_at(sock: impl AsRef<Path>) -> Command {
    let root = sock
        .as_ref()
        .parent()
        .expect("test socket lives inside its test root");
    rex_wave(root)
}

/// Writes `<root>/config/rex-wave/house.json`, the optional house profile a
/// hermetic `rex-wave` subprocess rooted at `root` loads.
pub fn write_house_profile(root: &Path, profile: &serde_json::Value) {
    let path = config_home(root).join("rex-wave/house.json");
    std::fs::write(&path, serde_json::to_vec_pretty(profile).unwrap()).unwrap();
}

/// Kills and reaps a spawned child process on drop so test failures never leak
/// background daemons or helper processes.
pub struct ChildGuard(pub Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Polls until a Unix domain socket accepts a connection, panicking on timeout.
pub fn wait_for_socket(sock: &Path, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if std::os::unix::net::UnixStream::connect(sock).is_ok() {
            return;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    panic!("daemon socket {} never became connectable", sock.display());
}

/// Allocates an ephemeral loopback TCP port for test listeners.
pub fn free_loopback_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

pub struct HttpReply {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl HttpReply {
    pub fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap_or_else(|e| {
            panic!(
                "invalid json (status={}): {e}: {}",
                self.status,
                String::from_utf8_lossy(&self.body)
            )
        })
    }

    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

pub fn build_http_request(
    method: &str,
    path: &str,
    addr: SocketAddr,
    extra_headers: &[(&str, &str)],
    body: Option<&str>,
) -> String {
    let mut out = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\n");
    for (k, v) in extra_headers {
        out.push_str(&format!("{k}: {v}\r\n"));
    }
    if let Some(b) = body {
        out.push_str(&format!("Content-Length: {}\r\n", b.len()));
        out.push_str("\r\n");
        out.push_str(b);
    } else {
        out.push_str("\r\n");
    }
    out
}

pub async fn send_raw_http(addr: SocketAddr, raw: &str) -> HttpReply {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(raw.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();

    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    let sep = buf
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("HTTP response header terminator");
    let head = std::str::from_utf8(&buf[..sep]).unwrap();
    let body = buf[sep + 4..].to_vec();

    let mut lines = head.split("\r\n");
    let status_line = lines.next().unwrap();
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let mut headers = Vec::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.push((k.trim().to_owned(), v.trim().to_owned()));
        }
    }
    HttpReply {
        status,
        headers,
        body,
    }
}

pub async fn send_http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    extra_headers: &[(&str, &str)],
    body: Option<&str>,
) -> HttpReply {
    let raw = build_http_request(method, path, addr, extra_headers, body);
    send_raw_http(addr, &raw).await
}
