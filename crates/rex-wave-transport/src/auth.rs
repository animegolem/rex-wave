use crate::daemon_log;
use crate::worker_tokens::{is_safe_worker_token_id, parse_worker_token_file, worker_tokens_dir};
use rex_wave_api::http_guard::constant_time_eq;
use rex_wave_api::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};

/// The largest token store or worker token file read.
const MAX_TOKEN_FILE_BYTES: u64 = 4 * 1024 * 1024;

/// Which clients may use a matching Unix peer UID for operator access.
/// The Hello client label is self-reported. Use Disabled to require tokens
/// even from processes that claim to be the TUI.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PeerUidPolicy {
    #[default]
    All,
    TuiOnly,
    Disabled,
}

/// How a client proves who it is. Sent once, in `Hello`.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Credential {
    /// Trust the Unix peer uid (operator on the same account).
    PeerUid,
    /// A capability token naming one seat, minted by the daemon.
    Token { token: String },
}

/// Maps a credential (plus the kernel-verified peer uid, on Unix) to a principal.
pub trait Authenticator: Send + Sync + 'static {
    /// Loopback HTTP may assume the operator only under the legacy All policy.
    fn peer_uid_policy(&self) -> PeerUidPolicy {
        PeerUidPolicy::All
    }

    fn authenticate(
        &self,
        peer_uid: Option<u32>,
        credential: &Credential,
    ) -> Result<Principal, ApiError>;

    fn authenticate_session(
        &self,
        peer_uid: Option<u32>,
        credential: &Credential,
    ) -> Result<(Principal, Option<BbThreadId>), ApiError> {
        self.authenticate(peer_uid, credential).map(|p| (p, None))
    }

    fn authenticate_client_session(
        &self,
        peer_uid: Option<u32>,
        credential: &Credential,
        _client: &str,
    ) -> Result<(Principal, Option<BbThreadId>), ApiError> {
        self.authenticate_session(peer_uid, credential)
    }
}

fn validate_token_principal(token: &str, principal: &Principal) -> Result<(), ApiError> {
    if token.is_empty() || token.chars().any(char::is_control) {
        return Err(ApiError::Invalid(InvalidId {
            what: "token".into(),
            reason: "must be non-empty without control characters".into(),
        }));
    }
    if matches!(principal, Principal::System { .. }) {
        return Err(ApiError::Denied {
            principal: "anonymous".into(),
            action: "bearer tokens may not authenticate as system".into(),
        });
    }
    Ok(())
}

/// Read a private token file: a regular file (never through a symlink),
/// mode `0600`, owned by `expected_uid` when given, judged by the opened
/// handle. A missing file is `None`; any other refusal is `Denied`.
pub fn read_private_file(
    path: &Path,
    expected_uid: Option<u32>,
    what: &str,
) -> Result<Option<Vec<u8>>, ApiError> {
    match rex_wave_fs::read_private_regular(path, expected_uid, MAX_TOKEN_FILE_BYTES) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::InvalidInput | io::ErrorKind::PermissionDenied
            ) =>
        {
            Err(ApiError::Denied {
                principal: "anonymous".into(),
                action: format!("{what}: {e}"),
            })
        }
        Err(e) => Err(ApiError::Internal(format!("{what}: {e}"))),
    }
}

/// Refuse a directory of private files unless it is a real directory (not a
/// symlink), owned by `expected_uid` when given, with no group/other bits.
fn verify_private_dir(dir: &Path, expected_uid: Option<u32>) -> Result<bool, ApiError> {
    let denied = |why: &str| ApiError::Denied {
        principal: "anonymous".into(),
        action: why.into(),
    };
    let meta = match rex_wave_fs::dir_metadata_nofollow(dir) {
        Ok(m) => m,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(e) if e.kind() == io::ErrorKind::InvalidInput => {
            return Err(denied("worker-tokens path must be a real directory"));
        }
        Err(e) => return Err(ApiError::Internal(format!("worker-tokens metadata: {e}"))),
    };
    if let Some(uid) = expected_uid
        && meta.uid() != uid
    {
        return Err(denied("worker-tokens directory owned by another uid"));
    }
    if meta.permissions().mode() & 0o077 != 0 {
        return Err(denied("worker-tokens directory must be mode 0700"));
    }
    Ok(true)
}

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum TokenMapValue {
    Seat(SeatName),
    Principal(Principal),
}

impl TokenMapValue {
    fn from_principal(principal: &Principal) -> Result<Self, ApiError> {
        match principal {
            Principal::Seat { seat } => Ok(TokenMapValue::Seat(seat.clone())),
            Principal::Operator { .. } | Principal::Worker { .. } => {
                Ok(TokenMapValue::Principal(principal.clone()))
            }
            Principal::System { .. } => Err(ApiError::Denied {
                principal: "anonymous".into(),
                action: "bearer tokens may not authenticate as system".into(),
            }),
        }
    }

    fn into_principal(self) -> Principal {
        match self {
            TokenMapValue::Seat(seat) => Principal::Seat { seat },
            TokenMapValue::Principal(p) => p,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct TokenEntry {
    principal: Principal,
    worker_thread: Option<BbThreadId>,
}

/// Principal-scoped capability token table supporting `Seat`, `Worker`, and
/// `Operator` tokens while refusing `System` tokens.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PrincipalTokenTable {
    entries: BTreeMap<String, TokenEntry>,
}

impl PrincipalTokenTable {
    pub fn new() -> Self {
        Self::default()
    }

    fn insert_entry(
        &mut self,
        token: String,
        principal: Principal,
        worker_thread: Option<BbThreadId>,
    ) -> Result<(), ApiError> {
        validate_token_principal(&token, &principal)?;
        if let Some(existing) = self.entries.get(&token)
            && existing.principal != principal
        {
            return Err(ApiError::conflict(
                "duplicate token bound to different principals",
            ));
        }
        let merged_thread = self
            .entries
            .get(&token)
            .and_then(|e| e.worker_thread.clone())
            .or(worker_thread);
        self.entries.insert(
            token,
            TokenEntry {
                principal,
                worker_thread: merged_thread,
            },
        );
        Ok(())
    }

    pub fn insert(
        &mut self,
        token: impl Into<String>,
        principal: Principal,
    ) -> Result<(), ApiError> {
        self.insert_entry(token.into(), principal, None)
    }

    pub fn insert_seat(
        &mut self,
        token: impl Into<String>,
        seat: SeatName,
    ) -> Result<(), ApiError> {
        self.insert(token, Principal::Seat { seat })
    }

    pub fn insert_worker(
        &mut self,
        token: impl Into<String>,
        wave: WaveSlug,
        role: RoleName,
    ) -> Result<(), ApiError> {
        self.insert(token, Principal::Worker { wave, role })
    }

    pub fn insert_operator(
        &mut self,
        token: impl Into<String>,
        seat: SeatName,
    ) -> Result<(), ApiError> {
        self.insert(token, Principal::Operator { seat })
    }

    pub fn extend_seats(&mut self, seats: BTreeMap<String, SeatName>) -> Result<(), ApiError> {
        for (token, seat) in seats {
            self.insert_seat(token, seat)?;
        }
        Ok(())
    }

    pub fn merge(&mut self, other: PrincipalTokenTable) -> Result<(), ApiError> {
        for (token, entry) in other.entries {
            self.insert_entry(token, entry.principal, entry.worker_thread)?;
        }
        Ok(())
    }

    fn find_entry(&self, candidate: &str) -> Option<&TokenEntry> {
        let mut matched: Option<&TokenEntry> = None;
        for (stored, entry) in &self.entries {
            if constant_time_eq(stored.as_bytes(), candidate.as_bytes()) {
                matched = Some(entry);
            }
        }
        matched
    }

    pub fn get(&self, candidate: &str) -> Option<&Principal> {
        self.find_entry(candidate).map(|e| &e.principal)
    }

    pub fn worker_thread_id(&self, candidate: &str) -> Option<BbThreadId> {
        self.find_entry(candidate)
            .and_then(|e| e.worker_thread.clone())
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &Principal)> {
        self.entries.iter().map(|(k, v)| (k.as_str(), &v.principal))
    }

    pub fn remove_principal(&mut self, principal: &Principal) {
        self.entries
            .retain(|_, existing| &existing.principal != principal);
    }

    /// Atomically persists the table to `tokens.json` with mode `0600`.
    /// Seats serialize as bare strings while workers and operators serialize as
    /// tagged [`Principal`] objects; `System` is refused.
    pub fn save_tokens_file(&self, path: &Path) -> io::Result<()> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            rex_wave_fs::create_missing_private_dir(parent)?;
        }
        let mut out: BTreeMap<&str, TokenMapValue> = BTreeMap::new();
        for (tok, entry) in &self.entries {
            validate_token_principal(tok, &entry.principal)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
            let val = TokenMapValue::from_principal(&entry.principal)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
            out.insert(tok.as_str(), val);
        }
        let encoded = serde_json::to_vec_pretty(&out)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        rex_wave_fs::write_atomic_path(path, &encoded, 0o600, false)?;
        Ok(())
    }

    /// Loads `tokens.json` in `{token: "seat"}` or `{token: {kind: ...}}` form,
    /// enforcing mode `0600` and matching UID.
    pub fn load_tokens_file(path: &Path, expected_uid: Option<u32>) -> Result<Self, ApiError> {
        let Some(raw) = read_private_file(path, expected_uid, "token store")? else {
            return Ok(Self::new());
        };
        let decoded: BTreeMap<String, TokenMapValue> = serde_json::from_slice(&raw)
            .map_err(|e| ApiError::Internal(format!("decode tokens: {e}")))?;
        let mut table = Self::new();
        for (token, entry) in decoded {
            table.insert(token, entry.into_principal())?;
        }
        Ok(table)
    }

    /// Loads mode-`0600` per-worker token files from `<state_dir>/worker-tokens/`
    /// when present. Missing directory yields an empty table.
    pub fn load_worker_tokens_dir(dir: &Path, expected_uid: Option<u32>) -> Result<Self, ApiError> {
        if !verify_private_dir(dir, expected_uid)? {
            return Ok(Self::new());
        }
        let entries = std::fs::read_dir(dir)
            .map_err(|e| ApiError::Internal(format!("read worker-tokens dir: {e}")))?;
        let mut paths = Vec::new();
        for entry in entries {
            let entry =
                entry.map_err(|e| ApiError::Internal(format!("iterate worker-tokens dir: {e}")))?;
            let fname = entry.file_name();
            if fname.to_string_lossy().starts_with('.') {
                continue;
            }
            paths.push(entry.path());
        }
        paths.sort();

        let mut table = Self::new();
        for path in paths {
            let label = format!("worker token {}", path.display());
            let raw = match read_private_file(&path, expected_uid, &label) {
                Ok(Some(bytes)) => bytes,
                Ok(None) => continue,
                Err(e) => {
                    daemon_log!("skipping {label}: {e}");
                    continue;
                }
            };
            let file = match parse_worker_token_file(&raw) {
                Ok(Some(parsed)) => parsed,
                Ok(None) => {
                    daemon_log!("skipping {label}: empty worker token file");
                    continue;
                }
                Err(e) => {
                    daemon_log!("skipping {label}: invalid WorkerTokenFile JSON: {e}");
                    continue;
                }
            };
            if !matches!(file.principal, Principal::Worker { .. }) {
                daemon_log!(
                    "skipping {label}: worker-tokens directory only allows Principal::Worker"
                );
                continue;
            }
            let worker_thread = path
                .file_name()
                .and_then(|s| s.to_str())
                .filter(|s| is_safe_worker_token_id(s))
                .and_then(|s| BbThreadId::parse(s).ok());
            if let Err(e) = table.insert_entry(file.token, file.principal, worker_thread) {
                daemon_log!("skipping {label}: {e}");
                continue;
            }
        }
        Ok(table)
    }

    /// Loads both `tokens.json` and `<state_dir>/worker-tokens/` into one table.
    /// A malformed or non-`0700` `worker-tokens/` directory is logged and skipped
    /// so `tokens.json` seat handshakes remain available while worker tokens stay denied.
    pub fn load_state_dir(
        tokens_path: &Path,
        worker_tokens_dir: &Path,
        expected_uid: Option<u32>,
    ) -> Result<Self, ApiError> {
        let mut table = Self::load_tokens_file(tokens_path, expected_uid)?;
        match Self::load_worker_tokens_dir(worker_tokens_dir, expected_uid) {
            Ok(workers) => table.merge(workers)?,
            Err(e) => {
                daemon_log!(
                    "skipping worker-tokens directory {}: {e}",
                    worker_tokens_dir.display()
                );
            }
        }
        Ok(table)
    }
}

/// Authenticator backed by an in-memory [`PrincipalTokenTable`].
pub struct PrincipalAuthenticator {
    pub operator: SeatName,
    pub daemon_uid: Option<u32>,
    pub peer_uid_policy: PeerUidPolicy,
    pub tokens: PrincipalTokenTable,
}

impl Authenticator for PrincipalAuthenticator {
    fn peer_uid_policy(&self) -> PeerUidPolicy {
        self.peer_uid_policy
    }

    fn authenticate(
        &self,
        peer_uid: Option<u32>,
        credential: &Credential,
    ) -> Result<Principal, ApiError> {
        self.authenticate_session(peer_uid, credential)
            .map(|(p, _)| p)
    }

    fn authenticate_session(
        &self,
        peer_uid: Option<u32>,
        credential: &Credential,
    ) -> Result<(Principal, Option<BbThreadId>), ApiError> {
        self.authenticate_client_session(peer_uid, credential, "")
    }

    fn authenticate_client_session(
        &self,
        peer_uid: Option<u32>,
        credential: &Credential,
        client: &str,
    ) -> Result<(Principal, Option<BbThreadId>), ApiError> {
        match credential {
            Credential::PeerUid if self.peer_uid_policy == PeerUidPolicy::Disabled => {
                Err(ApiError::Denied {
                    principal: "anonymous".into(),
                    action: "peer-uid login is disabled; pass --token or REX_WAVE_TOKEN".into(),
                })
            }
            Credential::PeerUid if self.peer_uid_policy == PeerUidPolicy::TuiOnly && client != "tui" => {
                Err(ApiError::Denied {
                    principal: "anonymous".into(),
                    action: "tokenless peer-uid operator login is restricted to rex-wave tui; pass --token or REX_WAVE_TOKEN".into(),
                })
            }
            Credential::PeerUid => match (peer_uid, self.daemon_uid) {
                (Some(peer), Some(daemon)) if peer == daemon => Ok((
                    Principal::Operator {
                        seat: self.operator.clone(),
                    },
                    None,
                )),
                _ => Err(ApiError::Denied {
                    principal: "anonymous".into(),
                    action: "peer-uid hello".into(),
                }),
            },
            Credential::Token { token } => match self.tokens.find_entry(token) {
                Some(entry)
                    if !matches!(entry.principal, Principal::System { .. })
                        && !matches!(
                            &entry.principal,
                            Principal::Seat { seat } if seat == &self.operator
                        ) =>
                {
                    let worker_thread = match &entry.principal {
                        Principal::Worker { .. } => entry.worker_thread.clone(),
                        _ => None,
                    };
                    Ok((entry.principal.clone(), worker_thread))
                }
                _ => Err(ApiError::Denied {
                    principal: "anonymous".into(),
                    action: "invalid token".into(),
                }),
            },
        }
    }
}

/// Reloading authenticator reading both `<state_dir>/tokens.json` and
/// `<state_dir>/worker-tokens/` on each `Token` handshake.
pub struct StateDirAuthenticator {
    pub operator: SeatName,
    pub daemon_uid: Option<u32>,
    pub peer_uid_policy: PeerUidPolicy,
    pub tokens_path: PathBuf,
    pub worker_tokens_dir: PathBuf,
}

impl StateDirAuthenticator {
    pub fn from_state_dir(operator: SeatName, daemon_uid: Option<u32>, state_dir: &Path) -> Self {
        Self {
            operator,
            daemon_uid,
            peer_uid_policy: PeerUidPolicy::All,
            tokens_path: state_dir.join("tokens.json"),
            worker_tokens_dir: worker_tokens_dir(state_dir),
        }
    }

    pub fn with_peer_uid_policy(mut self, policy: PeerUidPolicy) -> Self {
        self.peer_uid_policy = policy;
        self
    }
}

impl Authenticator for StateDirAuthenticator {
    fn peer_uid_policy(&self) -> PeerUidPolicy {
        self.peer_uid_policy
    }

    fn authenticate(
        &self,
        peer_uid: Option<u32>,
        credential: &Credential,
    ) -> Result<Principal, ApiError> {
        self.authenticate_session(peer_uid, credential)
            .map(|(p, _)| p)
    }

    fn authenticate_session(
        &self,
        peer_uid: Option<u32>,
        credential: &Credential,
    ) -> Result<(Principal, Option<BbThreadId>), ApiError> {
        self.authenticate_client_session(peer_uid, credential, "")
    }

    fn authenticate_client_session(
        &self,
        peer_uid: Option<u32>,
        credential: &Credential,
        client: &str,
    ) -> Result<(Principal, Option<BbThreadId>), ApiError> {
        let tokens = match credential {
            Credential::PeerUid => PrincipalTokenTable::new(),
            Credential::Token { .. } => PrincipalTokenTable::load_state_dir(
                &self.tokens_path,
                &self.worker_tokens_dir,
                self.daemon_uid,
            )?,
        };
        let auth = PrincipalAuthenticator {
            operator: self.operator.clone(),
            daemon_uid: self.daemon_uid,
            peer_uid_policy: self.peer_uid_policy,
            tokens,
        };
        auth.authenticate_client_session(peer_uid, credential, client)
    }
}
