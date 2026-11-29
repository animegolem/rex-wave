//! Canonical mode-`0600` per-worker token storage under `<state_dir>/worker-tokens/<thread_id>`
//! and OS-CSPRNG capability token minting shared by the daemon, CLI, T3 bridge, and native runners.

use crate::PrincipalTokenTable;
use rex_wave_api::{HostThreadId, Principal, RoleName, WaveSlug};
use serde::{Deserialize, Serialize};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

pub const WORKER_TOKENS_DIR: &str = "worker-tokens";
pub const WORKER_THREAD_ENV: &str = "REX_WAVE_WORKER_THREAD_ID";
pub const T3_WORKER_THREAD_ENV: &str = "T3CODE_THREAD_ID";

/// The largest worker token file read.
const MAX_WORKER_TOKEN_FILE_BYTES: u64 = 16 * 1024;

fn state_token_store_mutex() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

/// Cross-process and in-process lock guard over `<state_dir>/tokens.json.lock`
/// shared by CLI token minting and bridge worker-token provisioning.
pub struct StateTokenLockGuard {
    _in_proc: std::sync::MutexGuard<'static, ()>,
    _lock_file: std::fs::File,
}

pub fn lock_state_dir_tokens(state_dir: &Path) -> io::Result<StateTokenLockGuard> {
    let in_proc = state_token_store_mutex()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    rex_wave_fs::create_missing_private_dir(state_dir)?;
    let lock_path = state_dir.join("tokens.json.lock");
    let lock_file = rex_wave_fs::open_lock_nofollow(&lock_path)?;
    lock_file.lock()?;
    Ok(StateTokenLockGuard {
        _in_proc: in_proc,
        _lock_file: lock_file,
    })
}

/// On-disk JSON payload for one per-worker token file under `<state_dir>/worker-tokens/`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerTokenFile {
    pub token: String,
    pub principal: Principal,
}

/// Validates a single safe filename for `<state_dir>/worker-tokens/<id>`.
pub fn is_safe_worker_token_id(id: &str) -> bool {
    rex_wave_fs::SafeName::parse_plain(id).is_ok()
}

pub fn worker_tokens_dir(state_dir: &Path) -> PathBuf {
    state_dir.join(WORKER_TOKENS_DIR)
}

pub fn worker_token_path(state_dir: &Path, thread_id: &str) -> io::Result<PathBuf> {
    rex_wave_fs::SafeName::parse_plain(thread_id).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid worker thread filename: {e}"),
        )
    })?;
    Ok(worker_tokens_dir(state_dir).join(thread_id))
}

/// Mints a random 256-bit hex capability token prefixed with `prefix` via the OS CSPRNG.
pub fn mint_random_token(prefix: &str) -> io::Result<String> {
    let mut entropy = [0u8; 32];
    getrandom::fill(&mut entropy)
        .map_err(|e| io::Error::other(format!("OS CSPRNG getrandom failed: {e}")))?;
    let mut token = String::with_capacity(prefix.len() + 64);
    token.push_str(prefix);
    for byte in entropy {
        use std::fmt::Write as _;
        let _ = write!(token, "{byte:02x}");
    }
    Ok(token)
}

/// Parses a structured [`WorkerTokenFile`] JSON payload, validating the trimmed
/// bearer token has no control characters. Returns `Ok(None)` for whitespace-only
/// files.
pub fn parse_worker_token_file(bytes: &[u8]) -> io::Result<Option<WorkerTokenFile>> {
    let raw =
        std::str::from_utf8(bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let mut record: WorkerTokenFile =
        serde_json::from_str(trimmed).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let tok = record.token.trim();
    if tok.is_empty() || tok.chars().any(char::is_control) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "empty or invalid token in worker token JSON",
        ));
    }
    record.token = tok.to_owned();
    Ok(Some(record))
}

/// Atomically writes one mode-`0600` per-worker token file under `dir/<id>`.
pub fn write_worker_token_file(
    dir: &Path,
    id: &str,
    token: &str,
    principal: &Principal,
) -> io::Result<PathBuf> {
    if !is_safe_worker_token_id(id) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "worker token file id must be a single safe filename",
        ));
    }
    if token.is_empty() || token.chars().any(char::is_control) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "worker token must be non-empty without control characters",
        ));
    }
    if !matches!(principal, Principal::Worker { .. }) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "worker token file only allows Principal::Worker",
        ));
    }

    rex_wave_fs::ensure_private_dir(dir)?;

    let payload = WorkerTokenFile {
        token: token.to_owned(),
        principal: principal.clone(),
    };
    let mut encoded = serde_json::to_vec_pretty(&payload)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    encoded.push(b'\n');

    let dest = dir.join(id);
    rex_wave_fs::write_atomic_path(&dest, &encoded, 0o600, false)?;
    Ok(dest)
}

/// Atomically writes a structured [`WorkerTokenFile`] JSON record (`{token, principal}`)
/// under `<state_dir>/worker-tokens/<thread_id>`.
pub fn write_worker_token_record(
    state_dir: &Path,
    thread_id: &str,
    token: &str,
    principal: &Principal,
) -> io::Result<PathBuf> {
    write_worker_token_file(&worker_tokens_dir(state_dir), thread_id, token, principal)
}

/// Reads `<state_dir>/worker-tokens/<thread_id>`, refusing symlinks or non-`0600` files.
pub fn read_worker_token_file(state_dir: &Path, thread_id: &str) -> io::Result<Option<String>> {
    let path = worker_token_path(state_dir, thread_id)?;
    let bytes = match rex_wave_fs::read_private_regular(&path, None, MAX_WORKER_TOKEN_FILE_BYTES) {
        Ok(b) => b,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("worker token file must be a regular mode-0600 file: {e}"),
            ));
        }
    };
    Ok(parse_worker_token_file(&bytes)?.map(|rec| rec.token))
}

/// Unlinks `<state_dir>/worker-tokens/<thread_id>`, ignoring missing files.
pub fn remove_worker_token_file(state_dir: &Path, thread_id: &str) -> io::Result<()> {
    let path = worker_token_path(state_dir, thread_id)?;
    match std::fs::remove_file(&path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Result of provisioning a worker token file on spawn.
#[derive(Clone, PartialEq, Eq)]
pub struct ProvisionedWorkerToken {
    pub path: PathBuf,
    pub token: String,
    pub created: bool,
}

impl std::fmt::Debug for ProvisionedWorkerToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProvisionedWorkerToken")
            .field("path", &self.path)
            .field("token", &"<redacted>")
            .field("created", &self.created)
            .finish()
    }
}

/// Ensures `<state_dir>/worker-tokens/<thread_id>` exists with mode `0600` as a
/// structured [`WorkerTokenFile`] JSON record for `Principal::Worker { wave, role }`,
/// reusing an existing valid `0600` file for that same principal idempotently
/// under the shared `<state_dir>/tokens.json.lock` guard.
pub fn provision_worker_token_in_state_dir(
    state_dir: &Path,
    wave: &WaveSlug,
    role: &RoleName,
    thread: &HostThreadId,
) -> io::Result<ProvisionedWorkerToken> {
    let guard = lock_state_dir_tokens(state_dir)?;
    provision_worker_token_locked(&guard, state_dir, wave, role, thread)
}

/// Same as [`provision_worker_token_in_state_dir`] when the caller already holds
/// [`StateTokenLockGuard`].
pub fn provision_worker_token_locked(
    _guard: &StateTokenLockGuard,
    state_dir: &Path,
    wave: &WaveSlug,
    role: &RoleName,
    thread: &HostThreadId,
) -> io::Result<ProvisionedWorkerToken> {
    let principal = Principal::Worker {
        wave: wave.clone(),
        role: role.clone(),
    };
    let path = worker_token_path(state_dir, thread.as_str())?;
    match rex_wave_fs::read_private_regular(&path, None, MAX_WORKER_TOKEN_FILE_BYTES) {
        Ok(bytes) => {
            if let Ok(Some(rec)) = parse_worker_token_file(&bytes) {
                let tokens_path = state_dir.join("tokens.json");
                let table = PrincipalTokenTable::load_tokens_file(&tokens_path, None)
                    .map_err(|e| io::Error::new(io::ErrorKind::PermissionDenied, e.to_string()))?;
                if rec.principal == principal && table.get(&rec.token).is_none() {
                    return Ok(ProvisionedWorkerToken {
                        path,
                        token: rec.token,
                        created: false,
                    });
                }
            }
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }

    let token = mint_random_token("rw_w_")?;
    let path = write_worker_token_record(state_dir, thread.as_str(), &token, &principal)?;
    Ok(ProvisionedWorkerToken {
        path,
        token,
        created: true,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn provision_propagates_bad_permissions_and_reuses_valid_structured_token() {
        let dir = tempfile::tempdir().unwrap();
        let wave = WaveSlug::parse("w1").unwrap();
        let role = RoleName::parse("coder").unwrap();
        let thread = HostThreadId::parse("claude:w1:coder:a1").unwrap();

        let first = provision_worker_token_in_state_dir(dir.path(), &wave, &role, &thread).unwrap();
        assert!(first.created);
        assert_eq!(
            read_worker_token_file(dir.path(), thread.as_str()).unwrap(),
            Some(first.token.clone())
        );

        let second =
            provision_worker_token_in_state_dir(dir.path(), &wave, &role, &thread).unwrap();
        assert!(!second.created);
        assert_eq!(second.token, first.token);

        // Loosening mode to 0644 must fail closed instead of silently rotating over it.
        std::fs::set_permissions(&first.path, std::fs::Permissions::from_mode(0o644)).unwrap();
        let err = provision_worker_token_in_state_dir(dir.path(), &wave, &role, &thread)
            .expect_err("non-0600 existing worker token file must fail closed");
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);

        // Unlinking removes cleanly and allows fresh provisioning.
        remove_worker_token_file(dir.path(), thread.as_str()).unwrap();
        assert_eq!(
            read_worker_token_file(dir.path(), thread.as_str()).unwrap(),
            None
        );
    }
}
