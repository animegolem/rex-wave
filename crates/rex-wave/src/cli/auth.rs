use super::format::CliError;
use rex_wave::daemon;
use rex_wave_api::{ApiError, RunnerKind};
use rex_wave_transport::{ConnectError, Credential, Endpoint, PeerUidPolicy, RemoteClient};
use std::io::IsTerminal as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const MAX_DAEMON_LOG_BYTES: u64 = 4 * 1024 * 1024;
const MAX_DAEMON_LOG_TAIL_BYTES: usize = 8 * 1024;
const AUTOSTART_DEADLINE: Duration = Duration::from_secs(10);
const AUTOSTART_NOTICE_DELAY: Duration = Duration::from_millis(300);

/// Resolves CLI credentials in precedence order:
/// 1. Explicit `--token` / `REX_WAVE_TOKEN`.
/// 2. `<state_dir>/worker-tokens/$REX_WAVE_WORKER_THREAD_ID` when `REX_WAVE_WORKER_THREAD_ID` is set (always fails closed on missing/invalid file).
/// 3. `<state_dir>/worker-tokens/$T3CODE_THREAD_ID` when `T3CODE_THREAD_ID` is set (fails closed for wave worker schemes `t3:`, `acp:`, `claude:`, `codex:`).
/// 4. Unix `Credential::PeerUid`.
pub fn resolve_cli_credential(
    sock_path: &Path,
    explicit_token: Option<&str>,
) -> Result<Credential, String> {
    if let Some(tok) = explicit_token.map(str::trim).filter(|t| !t.is_empty()) {
        return Ok(Credential::Token {
            token: tok.to_owned(),
        });
    }
    if let Some(raw_os) = std::env::var_os(rex_wave_transport::WORKER_THREAD_ENV) {
        let Some(raw_str) = raw_os.to_str() else {
            return Err(format!(
                "{} contains non-UTF-8 bytes; refusing PeerUid fallback",
                rex_wave_transport::WORKER_THREAD_ENV
            ));
        };
        let tid = raw_str.trim();
        if tid.is_empty() {
            return Err(format!(
                "{} is set to an empty value; refusing PeerUid fallback",
                rex_wave_transport::WORKER_THREAD_ENV
            ));
        }
        let state_dir = daemon::state_dir_for(sock_path);
        return match rex_wave_transport::read_worker_token_file(&state_dir, tid) {
            Ok(Some(token)) => Ok(Credential::Token { token }),
            Ok(None) => Err(format!(
                "wave worker token missing or retired for {}={tid}; refusing PeerUid fallback",
                rex_wave_transport::WORKER_THREAD_ENV
            )),
            Err(e) => Err(format!(
                "failed reading worker token for {}={tid}: {e}",
                rex_wave_transport::WORKER_THREAD_ENV
            )),
        };
    }
    if let Some(raw_os) = std::env::var_os(rex_wave_transport::T3_WORKER_THREAD_ENV) {
        let Some(raw_str) = raw_os.to_str() else {
            return Err(format!(
                "{} contains non-UTF-8 bytes; refusing PeerUid fallback",
                rex_wave_transport::T3_WORKER_THREAD_ENV
            ));
        };
        let tid = raw_str.trim();
        if !tid.is_empty() {
            let has_worker_prefix = RunnerKind::from_thread_str(tid) != RunnerKind::Bb;
            let state_dir = daemon::state_dir_for(sock_path);
            match rex_wave_transport::read_worker_token_file(&state_dir, tid) {
                Ok(Some(token)) => return Ok(Credential::Token { token }),
                Ok(None) if has_worker_prefix => {
                    return Err(format!(
                        "T3 wave worker token missing or retired for thread {tid}; refusing PeerUid fallback"
                    ));
                }
                Ok(None) => {}
                Err(e) if !has_worker_prefix && e.kind() == std::io::ErrorKind::InvalidInput => {}
                Err(e) => {
                    return Err(format!(
                        "failed reading worker token for T3CODE_THREAD_ID={tid}: {e}"
                    ));
                }
            }
        }
    }
    Ok(Credential::PeerUid)
}

fn not_running_api_error(sock_path: &Path, detail: &str) -> ApiError {
    ApiError::Transport(format!(
        "{detail} (no daemon listening on {}; run 'rex-wave tui' or 'rex-wave daemon')",
        sock_path.display()
    ))
}

/// Resolves credentials and connects a [`RemoteClient`] to `sock_path`.
pub async fn connect_cli(
    sock_path: &Path,
    explicit_token: Option<&str>,
    label: &str,
) -> Result<RemoteClient, CliError> {
    let cred = resolve_cli_credential(sock_path, explicit_token)?;
    let endpoint = Endpoint::Unix(sock_path.to_path_buf());
    RemoteClient::try_connect(endpoint, cred, label)
        .await
        .map_err(|err| match err {
            ConnectError::NotRunning { detail } => {
                CliError::Api(not_running_api_error(sock_path, &detail))
            }
            ConnectError::Api(api) => CliError::Api(api),
        })
}

struct SpawnedDaemonGuard(Option<Child>);

impl SpawnedDaemonGuard {
    fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        match self.0.as_mut() {
            Some(child) => child.try_wait(),
            None => Ok(None),
        }
    }

    fn hand_off_to_reaper(mut self) {
        let Some(mut child) = self.0.take() else {
            return;
        };
        if matches!(child.try_wait(), Ok(Some(_))) {
            return;
        }
        let _ = std::thread::Builder::new()
            .name("rex-wave-daemon-reaper".into())
            .spawn(move || {
                let _ = child.wait();
            });
    }
}

impl Drop for SpawnedDaemonGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn read_daemon_log_tail(log_path: &Path, start_offset: u64) -> String {
    let Ok(bytes) =
        rex_wave_fs::read_regular_tail(log_path, start_offset, MAX_DAEMON_LOG_TAIL_BYTES)
    else {
        return String::new();
    };
    let text = String::from_utf8_lossy(&bytes);
    let lines: Vec<&str> = text
        .lines()
        .map(str::trim_end)
        .filter(|l| !l.is_empty())
        .collect();
    let keep = lines.len().saturating_sub(8);
    lines[keep..].join("\n")
}

fn daemon_working_dir() -> PathBuf {
    if let Some(home) = std::env::var_os("HOME").map(PathBuf::from)
        && rex_wave_fs::entry_kind(&home).is_ok_and(|k| k == rex_wave_fs::EntryKind::Dir)
    {
        return home;
    }
    PathBuf::from("/")
}

/// Connects to `sock_path` for `rex-wave tui`, spawning a detached background
/// daemon when the socket is absent (`ENOENT`) or stale (`ECONNREFUSED`),
/// authenticated via `Credential::PeerUid`, and `!no_autostart`.
pub async fn connect_or_autostart_tui(
    sock_path: &Path,
    socket_override: Option<&Path>,
    explicit_token: Option<&str>,
    no_autostart: bool,
) -> Result<RemoteClient, CliError> {
    if !no_autostart && (!std::io::stdin().is_terminal() || !std::io::stdout().is_terminal()) {
        return Err(CliError::Msg(
            "rex-wave tui requires an interactive terminal (stdin and stdout must be a TTY)"
                .to_owned(),
        ));
    }

    let cred = resolve_cli_credential(sock_path, explicit_token)?;
    let endpoint = Endpoint::Unix(sock_path.to_path_buf());
    let initial_not_running = match RemoteClient::try_connect(endpoint, cred.clone(), "tui").await {
        Ok(client) => return Ok(client),
        Err(ConnectError::Api(api)) => return Err(CliError::Api(api)),
        Err(ConnectError::NotRunning { detail }) => detail,
    };

    if no_autostart || !matches!(cred, Credential::PeerUid) {
        return Err(CliError::Api(not_running_api_error(
            sock_path,
            &initial_not_running,
        )));
    }

    let abs_sock = daemon::absolutize_non_empty_path(sock_path);
    let state_dir = daemon::state_dir_for(&abs_sock);
    let protection = rex_wave_mailbridge::load_protected_roots()
        .map_err(|e| CliError::Msg(format!("autostart daemon: mail sandbox: {e}")))?;
    let guard = rex_wave_fs::ProtectedRootsGuard::resolve(&protection)
        .map_err(|e| CliError::Msg(format!("autostart daemon: mail sandbox: {e}")))?;
    guard
        .verify_target_path(&state_dir)
        .map_err(|e| CliError::Msg(format!("autostart daemon: mail sandbox: {e}")))?;

    let stdout_log =
        rex_wave_fs::open_verified_private_log(&state_dir, "daemon.log", MAX_DAEMON_LOG_BYTES)
            .map_err(|e| {
                CliError::Msg(format!(
                    "autostart daemon: open {}/daemon.log: {e}",
                    state_dir.display()
                ))
            })?;
    let log_offset = stdout_log.metadata().map(|m| m.len()).unwrap_or(0);
    let stderr_log = stdout_log
        .try_clone()
        .map_err(|e| CliError::Msg(format!("autostart daemon: dup daemon.log: {e}")))?;
    let log_path = state_dir.join("daemon.log");

    let profile_path = daemon::daemon_profile_path(&state_dir);
    let profile = daemon::load_daemon_profile(&state_dir)
        .map_err(|e| CliError::Msg(format!("autostart daemon: {e}")))?
        .unwrap_or_default();
    match profile.mail_sandbox.as_ref() {
        Some(custom_sb) => {
            rex_wave_mailbridge::SandboxRoot::verify_with(custom_sb, &protection).map_err(|e| {
                CliError::Msg(format!(
                    "autostart daemon: mail sandbox {} (from {}): {e}",
                    custom_sb.display(),
                    profile_path.display()
                ))
            })?;
        }
        None => {
            let default_sb = state_dir.join("mail-sandbox");
            guard
                .verify_target_path(&default_sb)
                .map_err(|e| CliError::Msg(format!("autostart daemon: mail sandbox: {e}")))?;
        }
    }

    let exe = std::env::current_exe()
        .map_err(|e| CliError::Msg(format!("autostart daemon: resolve executable: {e}")))?;
    let operator = profile.operator.clone().unwrap_or_else(|| {
        daemon::resolve_effective_operator(&abs_sock)
            .as_str()
            .to_owned()
    });

    let mut cmd = Command::new(exe);
    for env_key in [
        "REX_WAVE_SOCKET",
        "REX_WAVE_TOKEN",
        rex_wave_transport::WORKER_THREAD_ENV,
        rex_wave_transport::T3_WORKER_THREAD_ENV,
    ] {
        cmd.env_remove(env_key);
    }
    // Only pass `--socket` when the caller explicitly requested a socket override
    // (or when `sock_path` is relative); omitting `--socket` on default XDG paths
    // ensures `daemon_config_file_path` resolves `$XDG_CONFIG_HOME/rex-wave/config.toml`.
    if socket_override.is_some() || !sock_path.is_absolute() {
        cmd.arg("--socket").arg(&abs_sock);
    }
    cmd.arg("daemon")
        .arg("--detached")
        .arg("--operator")
        .arg(&operator);
    if let Some(ref journal) = profile.journal {
        cmd.arg("--journal").arg(journal);
    }
    if let Some(ref config) = profile.config {
        cmd.arg("--config").arg(config);
    }
    if let Some(ref sb) = profile.mail_sandbox {
        cmd.arg("--mail-sandbox").arg(sb);
    }
    if let Some(ref bb_url) = profile.bb_url {
        cmd.env_remove("REX_WAVE_BB_URL");
        cmd.arg("--bb-url").arg(bb_url);
    }
    if let Some(runner) = profile.runner {
        cmd.env_remove("REX_WAVE_RUNNER");
        cmd.arg("--runner").arg(runner.as_cli_str());
    }
    if let Some(policy) = profile.peer_uid_policy {
        cmd.env_remove("REX_WAVE_PEER_UID_POLICY");
        cmd.arg("--peer-uid-policy").arg(match policy {
            PeerUidPolicy::All => "all",
            PeerUidPolicy::TuiOnly => "tui-only",
            PeerUidPolicy::Disabled => "disabled",
        });
    }
    if let Some(ref t3_home) = profile.t3_home {
        cmd.env_remove("REX_WAVE_T3_HOME");
        cmd.arg("--t3-home").arg(t3_home);
    }
    if let Some(ref t3_url) = profile.t3_url {
        cmd.env_remove("REX_WAVE_T3_URL");
        cmd.arg("--t3-url").arg(t3_url);
    }
    if let Some(ref machine_id) = profile.machine_id {
        cmd.env_remove("REX_WAVE_MACHINE_ID");
        cmd.arg("--machine-id").arg(machine_id);
    }
    if let Some(wake_bell) = profile.wake_bell {
        cmd.env_remove("REX_WAVE_WAKE_BELL");
        cmd.arg("--wake-bell").arg(wake_bell.to_string());
    }
    cmd.current_dir(daemon_working_dir())
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout_log))
        .stderr(Stdio::from(stderr_log));

    let child = cmd
        .spawn()
        .map_err(|e| CliError::Msg(format!("autostart daemon: spawn failed: {e}")))?;
    let mut child_guard = SpawnedDaemonGuard(Some(child));
    let mut lost_lock_race = false;

    let started = Instant::now();
    let deadline = started + AUTOSTART_DEADLINE;
    let mut printed_notice = false;
    let mut backoff = Duration::from_millis(25);

    loop {
        let last_err_detail = match RemoteClient::try_connect(
            Endpoint::Unix(abs_sock.clone()),
            Credential::PeerUid,
            "tui",
        )
        .await
        {
            Ok(client) => {
                child_guard.hand_off_to_reaper();
                return Ok(client);
            }
            Err(ConnectError::Api(err @ ApiError::Denied { .. })) => {
                return Err(CliError::Api(err));
            }
            Err(ConnectError::Api(err)) => err.to_string(),
            Err(ConnectError::NotRunning { detail }) => detail,
        };

        if !lost_lock_race && let Ok(Some(status)) = child_guard.try_wait() {
            if status.code() == Some(i32::from(daemon::EXIT_DAEMON_LOCK_CONTENDED)) {
                lost_lock_race = true;
            } else {
                if let Ok(client) = RemoteClient::try_connect(
                    Endpoint::Unix(abs_sock.clone()),
                    Credential::PeerUid,
                    "tui",
                )
                .await
                {
                    child_guard.hand_off_to_reaper();
                    return Ok(client);
                }
                let tail = read_daemon_log_tail(&log_path, log_offset);
                let detail = if tail.is_empty() {
                    format!(
                        "background daemon exited prematurely ({status}); see {}",
                        log_path.display()
                    )
                } else {
                    format!(
                        "background daemon exited prematurely ({status}): {tail} (log: {})",
                        log_path.display()
                    )
                };
                return Err(CliError::Msg(detail));
            }
        }

        let now = Instant::now();
        if now >= deadline {
            // Never SIGKILL a live background daemon that is still reconciling a large
            // mailbox or journal; hand it off cleanly so it finishes starting.
            child_guard.hand_off_to_reaper();
            let tail = read_daemon_log_tail(&log_path, log_offset);
            let suffix = if tail.is_empty() {
                format!("see {}", log_path.display())
            } else {
                format!("{tail} (log: {})", log_path.display())
            };
            return Err(CliError::Msg(format!(
                "background daemon is still starting on {} ({last_err_detail}); re-run 'rex-wave tui' shortly ({suffix})",
                abs_sock.display()
            )));
        }

        if !printed_notice && started.elapsed() >= AUTOSTART_NOTICE_DELAY {
            eprintln!(
                "rex-wave: starting background daemon on {}...",
                abs_sock.display()
            );
            printed_notice = true;
        }

        let wait_dur = backoff.min(deadline.saturating_duration_since(now));
        tokio::time::sleep(wait_dur).await;
        backoff = (backoff * 2).min(Duration::from_millis(100));
    }
}
