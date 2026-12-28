//! # rex-wave-transport
//!
//! The only crate that knows bytes. Everything above it speaks `api::Client`.
//!
//! Wire: one multiplexed connection per client, frames are
//! `u32-BE length || JSON`. Calls and watches carry a client-chosen `id`, so
//! many watches (sidebar tree, stage) share one socket and a stage retarget or
//! drop is `Unwatch{old}` + `Watch{new}` with no reconnect.
//!
//! Auth happens once per connection, in `Hello`, and yields the session
//! [`Principal`]:
//! * matching Unix peer uid, subject to [`PeerUidPolicy`] -> `Operator{seat}`;
//! * `Token` minted by `rex-wave token --seat sam` -> `Seat{sam}` (MCP);
//! * the BB bridge runs in-process and never uses this crate.
//!
//! [`RemoteClient`] outlives its socket. When the connection drops (a daemon
//! restart unlinks and rebinds the socket), it redials with backoff, sends
//! `Hello` again, and re-opens every live watch from the last cursor it
//! delivered, so callers keep one `FrameStream` across the restart. Calls in
//! flight at the drop fail with the cause, since the daemon may or may not have
//! run them.

mod auth;
mod client;
mod server;
mod wire;
pub mod worker_tokens;

pub use auth::{
    Authenticator, Credential, PeerUidPolicy, PrincipalAuthenticator, PrincipalTokenTable,
    StateDirAuthenticator, read_private_file,
};
pub use client::{ConnectError, RemoteClient};
pub use server::{
    ConnectionHooks, FnConnectionHooks, NoopHooks, bind_unix, bind_unix_prepared, serve,
    serve_listener, serve_listener_with_hooks, serve_with_hooks,
};
pub use worker_tokens::{
    ProvisionedWorkerToken, StateTokenLockGuard, T3_WORKER_THREAD_ENV, WORKER_THREAD_ENV,
    WORKER_TOKENS_DIR, WorkerTokenFile, is_safe_worker_token_id, lock_state_dir_tokens,
    mint_random_token, parse_worker_token_file, provision_worker_token_in_state_dir,
    provision_worker_token_locked, read_worker_token_file, remove_worker_token_file,
    worker_token_path, worker_tokens_dir, write_worker_token_file, write_worker_token_record,
};

use std::path::PathBuf;
use std::time::Duration;

pub(crate) const HELLO_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const WATCH_BUFFER: usize = 128;
pub(crate) const REDIAL_MIN: Duration = Duration::from_millis(50);
pub(crate) const REDIAL_MAX: Duration = Duration::from_secs(2);
const MAX_LOG_LINE: usize = 512;

pub(crate) fn log_daemon(args: std::fmt::Arguments<'_>) {
    let line = args.to_string();
    if line.len() <= MAX_LOG_LINE {
        eprintln!("rex-wave daemon: {line}");
    } else {
        eprintln!(
            "rex-wave daemon: {}...",
            rex_wave_api::truncate_utf8_prefix(&line, MAX_LOG_LINE)
        );
    }
}

/// Daemon-side log line on stderr. Only the serving half logs: a client may be
/// drawing a full-screen TUI on the same terminal.
macro_rules! daemon_log {
    ($($arg:tt)*) => {
        $crate::log_daemon(format_args!($($arg)*))
    };
}
pub(crate) use daemon_log;

/// Where the daemon listens.
#[derive(Clone, Debug)]
pub enum Endpoint {
    /// Default: `$XDG_STATE_HOME/rex-wave/daemon.sock` (mode 0600).
    Unix(PathBuf),
    /// Reserved for a browser / embedded GUI over loopback with a token.
    WebSocket(String),
}

impl Endpoint {
    pub fn default_unix() -> Self {
        let base = std::env::var_os("XDG_STATE_HOME")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
            .or_else(|| {
                std::env::var_os("HOME")
                    .filter(|h| !h.is_empty())
                    .map(|h| PathBuf::from(h).join(".local/state"))
            })
            .unwrap_or_else(std::env::temp_dir);
        Endpoint::Unix(base.join("rex-wave/daemon.sock"))
    }
}
