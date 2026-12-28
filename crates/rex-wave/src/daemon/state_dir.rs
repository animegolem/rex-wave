use super::args::{DEFAULT_BB_URL, DaemonArgs, RunnerMode};
use rex_wave_api::{HostThreadId, Principal, RoleName, SeatName, WaveSlug};
use rex_wave_mailbridge::{default_machine_id, sanitize_machine_id};
use rex_wave_transport::{
    Endpoint, PeerUidPolicy, PrincipalTokenTable, is_safe_worker_token_id, mint_random_token,
    read_private_file,
};
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

pub const DAEMON_PROFILE_MAX_BYTES: u64 = 16 * 1024;

/// Non-secret launch arguments persisted in `<state_dir>/daemon-profile.json` (`0600`)
/// by explicit `rex-wave daemon` runs so `rex-wave tui` auto-restart preserves custom
/// paths and runner selection without writing credentials or silently re-enabling
/// unauthenticated loopback `--http`.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PersistedDaemonProfile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub journal: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mail_sandbox: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bb_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runner: Option<RunnerMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub t3_home: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub t3_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_uid_policy: Option<PeerUidPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wake_bell: Option<SocketAddr>,
}

pub fn absolutize_non_empty_path(path: &Path) -> PathBuf {
    if path.as_os_str().is_empty() || path.is_absolute() {
        return path.to_path_buf();
    }
    match std::env::current_dir() {
        Ok(cwd) => cwd.join(path),
        Err(_) => path.to_path_buf(),
    }
}

pub fn sanitize_persisted_url(raw: &str) -> String {
    let no_frag = raw.split('#').next().unwrap_or(raw);
    let no_query = no_frag.split('?').next().unwrap_or(no_frag);
    let Some((scheme, rest)) = no_query.split_once("://") else {
        return no_query.to_owned();
    };
    let (authority, path_tail) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    let host_port = match authority.rfind('@') {
        Some(idx) => &authority[idx + 1..],
        None => authority,
    };
    format!("{scheme}://{host_port}{path_tail}")
}

impl PersistedDaemonProfile {
    pub fn from_daemon_args(args: &DaemonArgs, operator: &SeatName) -> Self {
        let clean_bb = sanitize_persisted_url(&args.bb_url);
        Self {
            journal: args.journal.as_deref().map(absolutize_non_empty_path),
            config: args.config.as_deref().map(absolutize_non_empty_path),
            mail_sandbox: args.mail_sandbox.as_deref().map(absolutize_non_empty_path),
            bb_url: (clean_bb != DEFAULT_BB_URL).then_some(clean_bb),
            runner: args.runner,
            t3_home: args.t3_home.as_deref().map(absolutize_non_empty_path),
            t3_url: args
                .t3_url
                .as_deref()
                .map(sanitize_persisted_url)
                .filter(|s| !s.is_empty()),
            operator: Some(operator.as_str().to_owned()),
            peer_uid_policy: args.peer_uid_policy,
            machine_id: args.machine_id.as_deref().and_then(sanitize_machine_id),
            wake_bell: args.wake_bell,
        }
    }
}

pub fn daemon_profile_path(state_dir: &Path) -> PathBuf {
    state_dir.join("daemon-profile.json")
}

pub(super) fn persist_daemon_profile(
    state_dir: &Path,
    profile: &PersistedDaemonProfile,
) -> io::Result<()> {
    let mut bytes = serde_json::to_vec_pretty(profile)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    bytes.push(b'\n');
    rex_wave_fs::write_atomic_path(&daemon_profile_path(state_dir), &bytes, 0o600, false)
}

pub fn load_daemon_profile(state_dir: &Path) -> io::Result<Option<PersistedDaemonProfile>> {
    let path = daemon_profile_path(state_dir);
    let euid = rex_wave_fs::current_process_uid()?;
    let bytes = match rex_wave_fs::read_private_regular(&path, Some(euid), DAEMON_PROFILE_MAX_BYTES)
    {
        Ok(b) => b,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let profile: PersistedDaemonProfile = serde_json::from_slice(&bytes).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid {}: {e}", path.display()),
        )
    })?;
    Ok(Some(profile))
}

/// Publishes `<state_dir>/daemon.pid` and `<state_dir>/wake-bell.addr` (`0600`)
/// while holding the exclusive socket startup lock, removing both on drop
/// before the socket lock is released.
pub(super) struct DaemonRuntimeFilesGuard {
    pid_path: PathBuf,
    wake_bell_path: PathBuf,
    pid_text: String,
}

impl DaemonRuntimeFilesGuard {
    pub(super) fn publish(
        state_dir: &Path,
        wake_bell_addr: Option<SocketAddr>,
    ) -> io::Result<Self> {
        let pid_path = state_dir.join("daemon.pid");
        let wake_bell_path = state_dir.join("wake-bell.addr");
        let pid_text = std::process::id().to_string();
        rex_wave_fs::write_atomic_path(
            &pid_path,
            format!("{pid_text}\n").as_bytes(),
            0o600,
            false,
        )?;
        if let Some(addr) = wake_bell_addr {
            rex_wave_fs::write_atomic_path(
                &wake_bell_path,
                format!("{addr}\n").as_bytes(),
                0o600,
                false,
            )?;
        }
        Ok(Self {
            pid_path,
            wake_bell_path,
            pid_text,
        })
    }
}

impl Drop for DaemonRuntimeFilesGuard {
    fn drop(&mut self) {
        let owns_pid = rex_wave_fs::read_regular_string(&self.pid_path, 64)
            .is_ok_and(|raw| raw.trim() == self.pid_text);
        if owns_pid {
            let _ = std::fs::remove_file(&self.pid_path);
            let _ = std::fs::remove_file(&self.wake_bell_path);
        }
    }
}

pub fn resolve_socket_path(override_path: Option<&Path>) -> PathBuf {
    match override_path {
        Some(p) => p.to_path_buf(),
        None => match Endpoint::default_unix() {
            Endpoint::Unix(p) => p,
            Endpoint::WebSocket(_) => std::env::temp_dir().join("rex-wave/daemon.sock"),
        },
    }
}

pub fn state_dir_for(sock_path: &Path) -> PathBuf {
    sock_path
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."))
}

pub fn tokens_path_for(sock_path: &Path) -> PathBuf {
    sock_path.with_file_name("tokens.json")
}

fn lock_token_store(tokens_path: &Path) -> io::Result<rex_wave_transport::StateTokenLockGuard> {
    let state_dir = tokens_path.parent().unwrap_or_else(|| Path::new("."));
    rex_wave_transport::lock_state_dir_tokens(state_dir)
}

pub(super) fn operator_seat_path(state_dir: &Path) -> PathBuf {
    state_dir.join("operator-seat")
}

pub(super) fn persist_operator_seat(state_dir: &Path, operator: &SeatName) -> io::Result<()> {
    let path = operator_seat_path(state_dir);
    rex_wave_fs::write_atomic_path(&path, format!("{operator}\n").as_bytes(), 0o600, false)
}

fn machine_id_path(state_dir: &Path) -> PathBuf {
    state_dir.join("machine-id")
}

/// Resolves `--machine-id` / `REX_WAVE_MACHINE_ID` when explicitly provided; otherwise
/// loads or persists `<state_dir>/machine-id` (`0600`) so transient DHCP/network hostname
/// changes across daemon restarts never orphan existing local Presence bindings.
pub fn resolve_or_persist_machine_id(state_dir: &Path, explicit: Option<&str>) -> String {
    if let Some(clean) = explicit.and_then(sanitize_machine_id) {
        return clean;
    }
    if let Ok(env_id) = std::env::var("REX_WAVE_MACHINE_ID")
        && let Some(clean) = sanitize_machine_id(&env_id)
    {
        return clean;
    }
    let path = machine_id_path(state_dir);
    if let Ok(text) = rex_wave_fs::read_regular_string(&path, 256)
        && let Some(saved) = sanitize_machine_id(&text)
    {
        return saved;
    }
    let generated = default_machine_id();
    let _ =
        rex_wave_fs::write_atomic_path(&path, format!("{generated}\n").as_bytes(), 0o600, false);
    generated
}

/// Resolves the effective operator seat for `sock_path` using the same source
/// of truth as the daemon: `<state_dir>/operator-seat` when written by a daemon
/// on `sock_path`, then `REX_WAVE_OPERATOR`, then `"owner"`.
pub fn resolve_effective_operator(sock_path: &Path) -> SeatName {
    let env_val = std::env::var("REX_WAVE_OPERATOR").ok();
    resolve_effective_operator_with_env(sock_path, env_val.as_deref())
}

pub(super) fn resolve_effective_operator_with_env(
    sock_path: &Path,
    env_val: Option<&str>,
) -> SeatName {
    let state_dir = state_dir_for(sock_path);
    if let Ok(Some(bytes)) =
        read_private_file(&operator_seat_path(&state_dir), None, "operator-seat")
        && let Ok(text) = std::str::from_utf8(&bytes)
        && let Ok(seat) = SeatName::parse(text.trim())
    {
        return seat;
    }
    if let Some(raw) = env_val
        && let Ok(seat) = SeatName::parse(raw.trim())
    {
        return seat;
    }
    SeatName::parse("owner").expect("valid default operator seat")
}

/// Mints a random 256-bit capability token for `principal` via [`PrincipalTokenTable`].
///
/// - When `thread_id` is `Some`, persists a mode-`0600` [`WorkerTokenFile`] under
///   `<state_dir>/worker-tokens/<thread_id>` (reusing an existing valid file for the
///   same principal idempotently) so unlinking that file revokes access immediately.
/// - Otherwise persists the token atomically to `<state_dir>/tokens.json` (`0600`)
///   under a cross-process `tokens.json.lock` guard.
pub fn mint_principal_token(
    sock_path: &Path,
    principal: &Principal,
    thread_id: Option<&str>,
) -> io::Result<String> {
    let effective_operator = resolve_effective_operator(sock_path);
    mint_principal_token_for_operator(sock_path, principal, thread_id, &effective_operator)
}

pub(super) fn mint_principal_token_for_operator(
    sock_path: &Path,
    principal: &Principal,
    thread_id: Option<&str>,
    effective_operator: &SeatName,
) -> io::Result<String> {
    if principal.is_operator_or_system() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "cannot mint bearer token for Operator or System principals",
        ));
    }
    if let Principal::Seat { seat } = principal
        && seat == effective_operator
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "cannot mint a Seat token for operator seat '{seat}'; the operator authenticates via PeerUid or an Operator entry"
            ),
        ));
    }

    let prefix = match principal {
        Principal::Worker { .. } => "rw_w_",
        _ => "rw_",
    };

    let tokens_path = tokens_path_for(sock_path);
    let guard = lock_token_store(&tokens_path)?;

    if let Some(tid) = thread_id {
        let Principal::Worker { wave, role } = principal else {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "thread-scoped worker token files only allow Principal::Worker",
            ));
        };
        if !is_safe_worker_token_id(tid) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "worker token thread id must be a single safe filename",
            ));
        }
        let parsed_tid = HostThreadId::parse(tid)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
        let state_dir = state_dir_for(sock_path);
        let provisioned = rex_wave_transport::provision_worker_token_locked(
            &guard,
            &state_dir,
            wave,
            role,
            &parsed_tid,
        )?;
        return Ok(provisioned.token);
    }

    let mut table = PrincipalTokenTable::load_tokens_file(&tokens_path, None)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    let token = mint_random_token(prefix)?;
    table.remove_principal(principal);
    table
        .insert(token.clone(), principal.clone())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
    table.save_tokens_file(&tokens_path)?;
    Ok(token)
}

/// Mints a random 256-bit capability token for `seat` and atomically writes it
/// into `<state_dir>/tokens.json` with `0600` permissions.
pub fn mint_seat_token(sock_path: &Path, seat: &SeatName) -> io::Result<String> {
    mint_principal_token(sock_path, &Principal::Seat { seat: seat.clone() }, None)
}

/// Mints a random 256-bit capability token for `Principal::Worker { wave, role }`.
/// When `thread_id` is `Some`, writes `<state_dir>/worker-tokens/<thread_id>` (`0600`);
/// otherwise stores the principal-scoped token in `<state_dir>/tokens.json` (`0600`).
pub fn mint_worker_token(
    sock_path: &Path,
    wave: &WaveSlug,
    role: &RoleName,
    thread_id: Option<&str>,
) -> io::Result<String> {
    mint_principal_token(
        sock_path,
        &Principal::Worker {
            wave: wave.clone(),
            role: role.clone(),
        },
        thread_id,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mint_seat_token_tracks_configured_operator_seat() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("state/daemon.sock");
        let owner = SeatName::parse("owner").unwrap();
        let ops = SeatName::parse("ops").unwrap();
        let alice = SeatName::parse("alice").unwrap();

        let eff_default = resolve_effective_operator_with_env(&sock, None);
        assert_eq!(eff_default, owner);
        assert!(
            mint_principal_token_for_operator(
                &sock,
                &Principal::Seat {
                    seat: owner.clone()
                },
                None,
                &eff_default,
            )
            .is_err()
        );
        assert!(
            mint_principal_token_for_operator(
                &sock,
                &Principal::Seat { seat: ops.clone() },
                None,
                &eff_default,
            )
            .is_ok()
        );

        let eff_env = resolve_effective_operator_with_env(&sock, Some("ops"));
        assert_eq!(eff_env, ops);

        let state_dir = state_dir_for(&sock);
        persist_operator_seat(&state_dir, &ops).unwrap();
        assert_eq!(resolve_effective_operator_with_env(&sock, None), ops);
        assert!(mint_seat_token(&sock, &ops).is_err());
        assert!(mint_seat_token(&sock, &owner).is_ok());
        assert!(mint_seat_token(&sock, &alice).is_ok());
    }
}
