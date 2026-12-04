//! `Family::Presence` decider (`StreamId::Presence`), explicit opt-in Claude
//! session hook parser, safe `ps`-backed process liveness verification,
//! `in_reply_to` incarnation affinity, and sender-first delivery notices.

mod decider;
mod proc_probe;
mod routing;
mod seeder;

pub use decider::{DropRecord, Presence, PresenceService, PresenceState};
pub use proc_probe::{
    ClaudeSessionFile, current_process_start, is_process_alive, load_claude_session_file,
    load_claude_session_file_from, normalize_proc_start, parse_claude_session_json,
    proc_start_matches, query_process_start, try_query_process_start,
};
pub use routing::{
    DeliveryRouteDecision, DeliveryStatus, IncarnationAffinity, format_delivery_status,
    route_binding_for_delivery_on_machine, select_binding_for_delivery,
    select_binding_for_delivery_on_machine, select_winning_binding_from_slice,
    sender_delivery_notice,
};
pub use seeder::{
    HOUSE_PROFILE_MAX_BYTES, SeedInterchangePlan, house_profile_path_from, load_house_profile,
    load_house_profile_from, seed_records_from_interchange_with_options,
    seed_records_from_interchange_with_profile,
};

use rex_wave_api::{ApiError, InvalidId};
use std::process::Command;

/// Default lease TTL (10 minutes) for `ProcessAndLease` and `LeaseOnly` bindings
/// when `PresenceBind.ttl_ms` or `PresenceHeartbeat.ttl_ms` is omitted.
pub const DEFAULT_LEASE_TTL_MS: u64 = 600_000;

/// Fallback machine identifier used when neither `REX_WAVE_MACHINE_ID` nor the
/// host name resolves to a non-empty valid identifier.
pub const DEFAULT_MACHINE_ID: &str = "local";

/// Sanitizes an arbitrary host or env string into a bounded machine identifier
/// (`1..=64` ASCII `[A-Za-z0-9._-]`).
pub fn sanitize_machine_id(raw: &str) -> Option<String> {
    let mut out = String::new();
    for ch in raw.trim().chars() {
        if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-') {
            out.push(ch);
            if out.len() >= 64 {
                break;
            }
        }
    }
    let trimmed = out.trim_matches(|c| c == '.' || c == '-');
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_owned())
    }
}

/// Resolves the local machine identifier (`REX_WAVE_MACHINE_ID`, then `HOSTNAME`,
/// then `hostname -s`, falling back to [`DEFAULT_MACHINE_ID`]).
pub fn default_machine_id() -> String {
    if let Ok(env_id) = std::env::var("REX_WAVE_MACHINE_ID")
        && let Some(clean) = sanitize_machine_id(&env_id)
    {
        return clean;
    }
    if let Ok(env_host) = std::env::var("HOSTNAME")
        && let Some(clean) = sanitize_machine_id(&env_host)
    {
        return clean;
    }
    if let Ok(out) = Command::new("hostname").arg("-s").output()
        && out.status.success()
        && let Ok(text) = String::from_utf8(out.stdout)
        && let Some(clean) = sanitize_machine_id(&text)
    {
        return clean;
    }
    DEFAULT_MACHINE_ID.to_owned()
}

pub(crate) fn invalid(what: &str, reason: impl Into<String>) -> ApiError {
    ApiError::Invalid(InvalidId {
        what: what.into(),
        reason: reason.into(),
    })
}

pub(crate) fn validate_machine_id(raw: &str) -> Result<String, ApiError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 64
        || trimmed.chars().any(|c| c.is_control() || c.is_whitespace())
    {
        return Err(invalid(
            "machine_id",
            "must be 1..=64 printable non-whitespace characters",
        ));
    }
    Ok(trimmed.to_owned())
}

pub(crate) fn mint_canary_token() -> Result<String, ApiError> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes)
        .map_err(|e| ApiError::Internal(format!("mint canary token: {e}")))?;
    let mut out = String::with_capacity(4 + 32);
    out.push_str("rwc_");
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    Ok(out)
}

/// Read a UTF-8 regular file of at most `max_bytes` through an `O_NOFOLLOW`
/// handle. Missing is `None`; a symlink or non-regular file is `Denied`; an
/// oversized or non-UTF-8 file is invalid `what`.
pub(crate) fn read_text_nofollow(
    path: &std::path::Path,
    max_bytes: u64,
    what: &str,
    label: &str,
) -> Result<Option<String>, ApiError> {
    match rex_wave_fs::read_regular_string(path, max_bytes) {
        Ok(raw) => Ok(Some(raw)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) if e.kind() == std::io::ErrorKind::InvalidInput => Err(ApiError::Denied {
            principal: "presence".into(),
            action: format!("read non-regular {label} {}", path.display()),
        }),
        Err(e) if e.kind() == std::io::ErrorKind::InvalidData => Err(invalid(what, e.to_string())),
        Err(e) => Err(ApiError::Internal(format!("read {}: {e}", path.display()))),
    }
}
