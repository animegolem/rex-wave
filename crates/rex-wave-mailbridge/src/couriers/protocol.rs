//! Body-blind courier wire protocol (`DeliveryClaim`, `DeliveryReferent`,
//! `CourierReply`), stdout parsing/redaction, and transport-to-adapter mapping.

use crate::mail::{CommittedMailEntry, DEFAULT_COURIER_DEGRADED_THRESHOLD};
use rex_wave_api::mail::*;
use rex_wave_api::presence::{SeatBinding, TransportEndpoint};
use rex_wave_api::*;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

/// Wire schema version for body-blind [`DeliveryClaim`] payloads sent on courier stdin.
pub const COURIER_CLAIM_SCHEMA: u8 = 1;
/// Default consecutive `"unknown"` outcomes before marking a courier degraded (`MailMachines.tla` `K`).
pub const DEFAULT_DEGRADED_THRESHOLD: u32 = DEFAULT_COURIER_DEGRADED_THRESHOLD;
/// Default maximum `"deferred"` retries before loud `GiveUp` (`MailHub.tla` `MaxTries`).
pub const DEFAULT_MAX_DEFER_TRIES: u32 = rex_wave_api::config::DEFAULT_MAIL_MAX_DEFER_TRIES;
/// Default base backoff before retrying a `"deferred"` ring (30 seconds).
pub const DEFAULT_DEFER_BACKOFF_MS: u64 = rex_wave_api::config::DEFAULT_MAIL_DEFER_BACKOFF_MS;
/// Per-step cap on exponential `"deferred"` retry delay (5 minutes, unless base is larger).
pub(super) const MAX_DEFER_STEP_DELAY_MS: u64 = 300_000;
/// Maximum letter referents batched in one courier ring claim.
pub const DEFAULT_MAX_REFERENTS_PER_RING: usize = 32;
/// Default wall-clock timeout enforced per courier script invocation.
pub const DEFAULT_COURIER_TIMEOUT_MS: u64 = 10_000;
/// Grace window between process-group `SIGTERM` and `SIGKILL` on timeout.
pub(super) const KILL_GRACE_MS: u64 = 200;
/// Post-exit grace window for stdout/stderr pipes before reaping lingering descendants.
pub(super) const PIPE_DRAIN_GRACE_MS: u64 = 100;
/// Maximum adapter binary/script size staged for execution (16 MiB).
pub(super) const MAX_COURIER_EXECUTABLE_BYTES: u64 = 16 * 1024 * 1024;
/// Hard cap on stdout bytes read from a courier script.
pub const MAX_COURIER_STDOUT_BYTES: usize = 64 * 1024;
/// Hard cap on stderr bytes captured for failure diagnostics.
pub(super) const MAX_COURIER_STDERR_BYTES: usize = 8 * 1024;
/// Sender address stamped on system delivery-failure notices committed by [`CourierHub`].
pub const COURIER_HUB_SENDER_ADDRESS: &str = "system/courier_hub";

static DISPATCH_NONCE: AtomicU64 = AtomicU64::new(1);

pub(super) fn next_dispatch_id(machine_id: &str) -> String {
    let n = DISPATCH_NONCE.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let ts = rex_wave_runtime::now().0;
    format!("disp-{machine_id}-{pid}-{ts}-{n}")
}

/// Body-blind metadata referent for one letter in a [`DeliveryClaim`].
/// Never contains raw letter bodies.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeliveryReferent {
    pub sha256: Sha256Hex,
    pub id: String,
    pub from: String,
    pub subject: String,
    pub path: PathBuf,
    pub priority: LetterPriority,
    pub created_at_ms: u64,
}

impl DeliveryReferent {
    pub fn from_entry(entry: &CommittedMailEntry) -> Self {
        let m = &entry.message;
        Self {
            sha256: m.sha256.clone(),
            id: m.id.clone(),
            from: m.from.clone(),
            subject: m.subject.clone(),
            path: m.path.clone(),
            priority: m.priority,
            created_at_ms: m.created_at.0,
        }
    }
}

/// Body-blind JSON payload written to a `couriers.d/<adapter>` process's `stdin`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeliveryClaim {
    pub schema: u8,
    pub seat: SeatName,
    pub machine_id: String,
    pub incarnation_id: IncarnationId,
    pub endpoint: TransportEndpoint,
    pub referents: Vec<DeliveryReferent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub canary_token: Option<String>,
}

impl DeliveryClaim {
    /// Builds a body-blind mail delivery claim bounded to `max_referents`.
    pub fn for_mail(
        binding: &SeatBinding,
        machine_id: impl Into<String>,
        entries: &[&CommittedMailEntry],
        max_referents: usize,
    ) -> Self {
        let cap = max_referents.max(1);
        let referents = entries
            .iter()
            .take(cap)
            .map(|e| DeliveryReferent::from_entry(e))
            .collect();
        Self {
            schema: COURIER_CLAIM_SCHEMA,
            seat: binding.seat.clone(),
            machine_id: machine_id.into(),
            incarnation_id: binding.incarnation_id.clone(),
            endpoint: binding.endpoint.clone(),
            referents,
            canary_token: None,
        }
    }

    /// Builds a body-blind canary verification claim for a `PendingCanary` binding.
    pub fn for_canary(binding: &SeatBinding, machine_id: impl Into<String>) -> Self {
        Self {
            schema: COURIER_CLAIM_SCHEMA,
            seat: binding.seat.clone(),
            machine_id: machine_id.into(),
            incarnation_id: binding.incarnation_id.clone(),
            endpoint: binding.endpoint.clone(),
            referents: Vec::new(),
            canary_token: binding.canary_token.clone(),
        }
    }
}

/// Parsed reply returned by a `couriers.d/<adapter>` process on `stdout`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CourierReply {
    pub outcome: CourierOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// `true` when the failure occurred before spawning any child process, so normal
    /// mail retains push eligibility rather than burning `(seat, sha256)` (`Opus S2`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pre_spawn: bool,
}

pub(super) fn redact_raw_secret(text: String, secret: Option<&str>) -> String {
    match secret.map(str::trim).filter(|s| !s.is_empty()) {
        Some(tok) => text.replace(tok, "[REDACTED_CANARY]"),
        None => text,
    }
}

impl CourierReply {
    pub fn unknown(reason: impl Into<String>, detail: Option<String>) -> Self {
        Self {
            outcome: CourierOutcome::Unknown,
            reason: Some(reason.into()),
            detail,
            pre_spawn: false,
        }
    }

    pub fn pre_spawn_unknown(reason: impl Into<String>, detail: Option<String>) -> Self {
        Self {
            outcome: CourierOutcome::Unknown,
            reason: Some(reason.into()),
            detail,
            pre_spawn: true,
        }
    }

    pub(super) fn redact_secret(mut self, secret: Option<&str>) -> Self {
        let Some(tok) = secret.map(str::trim).filter(|s| !s.is_empty()) else {
            return self;
        };
        if let Some(r) = self.reason.take() {
            self.reason = clean_opt_text(Some(r.replace(tok, "[REDACTED_CANARY]")), 128);
        }
        if let Some(d) = self.detail.take() {
            self.detail = clean_opt_text(Some(d.replace(tok, "[REDACTED_CANARY]")), 512);
        }
        self
    }
}

#[derive(Deserialize)]
struct RawCourierReply {
    outcome: CourierOutcome,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    detail: Option<String>,
}

pub(super) fn clean_opt_text(raw: Option<String>, max_len: usize) -> Option<String> {
    let s = raw?.trim().to_owned();
    if s.is_empty() {
        return None;
    }
    let cleaned: String = s
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .take(max_len)
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_owned())
    }
}

/// Parses courier `stdout` into a [`CourierReply`]. Malformed JSON, empty output,
/// or unrecognized outcome values fail safe to [`CourierOutcome::Unknown`] so an
/// ambiguous delivery is never double-rung.
pub fn parse_courier_stdout(raw: &[u8]) -> CourierReply {
    parse_courier_stdout_redacted(raw, None)
}

pub(super) fn parse_courier_stdout_redacted(raw: &[u8], secret: Option<&str>) -> CourierReply {
    let Ok(text) = std::str::from_utf8(raw) else {
        return CourierReply::unknown(
            "malformed-stdout",
            Some("stdout was not valid UTF-8".into()),
        );
    };
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return CourierReply::unknown("empty-stdout", Some("adapter produced empty stdout".into()));
    }
    let parsed = serde_json::from_str::<RawCourierReply>(trimmed).or_else(|first_err| {
        let last_line = trimmed
            .lines()
            .rev()
            .find(|l| !l.trim().is_empty())
            .unwrap_or(trimmed);
        serde_json::from_str::<RawCourierReply>(last_line.trim()).map_err(|_| first_err)
    });
    match parsed {
        Ok(reply) => CourierReply {
            outcome: reply.outcome,
            reason: clean_opt_text(reply.reason.map(|r| redact_raw_secret(r, secret)), 128),
            detail: clean_opt_text(reply.detail.map(|d| redact_raw_secret(d, secret)), 512),
            pre_spawn: false,
        },
        Err(err) => CourierReply::unknown(
            "malformed-stdout",
            clean_opt_text(
                Some(redact_raw_secret(
                    format!("invalid courier JSON reply: {err}"),
                    secret,
                )),
                512,
            ),
        ),
    }
}

/// Maps a [`TransportEndpoint`] to its `couriers.d/` executable adapter name.
///
/// [`TransportEndpoint::SelfWatcher`] (`own_knocker`) always returns `None` so
/// self-watching seats age unacked mail without invoking external push couriers.
pub fn resolve_adapter_name(endpoint: &TransportEndpoint) -> Option<&'static str> {
    match endpoint {
        TransportEndpoint::T3Thread { .. } => Some("t3-thread"),
        TransportEndpoint::ClaudeSession { .. } => Some("claude-session"),
        TransportEndpoint::BbThread { .. } => Some("bb-thread"),
        TransportEndpoint::OperatorToast { .. } => Some("macos-toast"),
        TransportEndpoint::SelfWatcher { .. } => None,
        TransportEndpoint::UdsSession { client, .. } => {
            let norm = client.trim().to_ascii_lowercase();
            if norm == "codex-app-server"
                || norm == "codex"
                || norm.starts_with("codex-app-server:")
                || norm.starts_with("codex:")
            {
                Some("codex-app-server")
            } else {
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_courier_stdout_fails_safe_to_unknown() {
        assert_eq!(
            parse_courier_stdout(br#"{"outcome":"rung"}"#),
            CourierReply {
                outcome: CourierOutcome::Rung,
                reason: None,
                detail: None,
                pre_spawn: false,
            }
        );
        assert_eq!(
            parse_courier_stdout(
                br#"{"outcome":"refused","reason":"address-gone","detail":"thread archived"}"#
            ),
            CourierReply {
                outcome: CourierOutcome::Refused,
                reason: Some("address-gone".into()),
                detail: Some("thread archived".into()),
                pre_spawn: false,
            }
        );
        assert_eq!(
            parse_courier_stdout(b"not json at all").outcome,
            CourierOutcome::Unknown
        );
        assert_eq!(parse_courier_stdout(b"").outcome, CourierOutcome::Unknown);
        assert_eq!(
            parse_courier_stdout(br#"{"outcome":"bogus"}"#).outcome,
            CourierOutcome::Unknown
        );
    }

    #[test]
    fn canary_secret_is_redacted_from_reason_and_detail() {
        let raw = CourierReply {
            outcome: CourierOutcome::Unknown,
            reason: Some("bad token rwc_secret123".into()),
            detail: Some("stdin had canary_token=rwc_secret123 on failure".into()),
            pre_spawn: false,
        };
        let clean = raw.redact_secret(Some("rwc_secret123"));
        assert!(!clean.reason.as_deref().unwrap().contains("rwc_secret123"));
        assert!(!clean.detail.as_deref().unwrap().contains("rwc_secret123"));
        assert!(
            clean
                .detail
                .as_deref()
                .unwrap()
                .contains("[REDACTED_CANARY]")
        );

        // Also verify boundary-straddling canary token (>512 chars) is redacted BEFORE truncation (`Astra S12`)!
        let boundary_json = format!(
            r#"{{"outcome":"unknown","reason":"{}rwc_boundary_tok_99","detail":"{}rwc_boundary_tok_99"}}"#,
            "r".repeat(120),
            "d".repeat(505),
        );
        let parsed =
            parse_courier_stdout_redacted(boundary_json.as_bytes(), Some("rwc_boundary_tok_99"));
        assert!(
            !parsed
                .reason
                .as_deref()
                .unwrap_or_default()
                .contains("rwc_boundary"),
            "reason leaked truncated canary prefix: {:?}",
            parsed.reason
        );
        assert!(
            !parsed
                .detail
                .as_deref()
                .unwrap_or_default()
                .contains("rwc_boundary"),
            "detail leaked truncated canary prefix: {:?}",
            parsed.detail
        );
    }

    #[test]
    fn self_watcher_never_maps_to_external_push_courier() {
        assert_eq!(
            resolve_adapter_name(&TransportEndpoint::SelfWatcher {
                harness: "custom-knocker".into(),
                thread_id: None,
                pid: None,
                proc_start: None,
            }),
            None
        );
        assert_eq!(
            resolve_adapter_name(&TransportEndpoint::T3Thread {
                thread_id: T3ThreadId::parse("thr-1").unwrap(),
            }),
            Some("t3-thread")
        );
        assert_eq!(
            resolve_adapter_name(&TransportEndpoint::BbThread {
                thread_id: BbThreadId::parse("bb-1").unwrap(),
            }),
            Some("bb-thread")
        );
        assert_eq!(
            resolve_adapter_name(&TransportEndpoint::UdsSession {
                conn_id: 1,
                client: "codex-app-server".into(),
            }),
            Some("codex-app-server")
        );
        assert_eq!(
            resolve_adapter_name(&TransportEndpoint::UdsSession {
                conn_id: 2,
                client: "codex:thr_abc123".into(),
            }),
            Some("codex-app-server")
        );
    }
}
