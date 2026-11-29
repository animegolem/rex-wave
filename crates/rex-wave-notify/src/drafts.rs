//! Notification draft builders, ranking policy, and explicit draft-lifecycle
//! classification shared by [`crate::inbox`] and [`crate::herald`].

use rex_wave_api::notify::*;
use rex_wave_api::*;

const DECAY_STEP_MS: u64 = 60_000;
const MAX_DECAY: u16 = 900;

/// Reconnect grace window (`15 s`) before raising `MailUnrung` after a
/// reconnectable seat binding drops (`0 s` when the seat was never bound).
pub const RECONNECT_GRACE_MS: u64 = 15_000;

/// Explicit lifecycle policy for a [`NotificationDraft`], replacing ad-hoc
/// sentinel checks scattered across [`crate::inbox`] and [`crate::herald`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DraftPolicy {
    /// Monotonic worker failure card (`WorkerStuck` / `WorkerRefused`), deduplicated
    /// per `(wave, role)` and only updated when `seq` advances.
    MonotonicWorker { seq: Seq },
    /// Interactive prompt card; terminal once `Done | Dismissed`, auto-resolved
    /// when `actions` is empty.
    Interaction { resolved: bool },
    /// Level-triggered status card (`MailUnrung` / `TransportDown` / `OrgConflict`);
    /// reopens on `Done`, conditionally reopens on `Dismissed`, and auto-marks `Done`
    /// when `resolved` is true.
    Status { resolved: bool },
    /// Ordinary notification updated in place without state transitions.
    Standard,
}

impl DraftPolicy {
    pub(crate) const fn is_resolved_only(self) -> bool {
        matches!(
            self,
            DraftPolicy::Interaction { resolved: true } | DraftPolicy::Status { resolved: true }
        )
    }
}

pub(crate) fn draft_policy(draft: &NotificationDraft) -> DraftPolicy {
    match &draft.kind {
        NotifyKind::WorkerStuck { seq, .. } | NotifyKind::WorkerRefused { seq, .. } => {
            DraftPolicy::MonotonicWorker { seq: *seq }
        }
        NotifyKind::Interaction { .. } => DraftPolicy::Interaction {
            resolved: draft.actions.is_empty(),
        },
        NotifyKind::MailUnrung { unread_count, .. } => DraftPolicy::Status {
            resolved: *unread_count == 0,
        },
        NotifyKind::TransportDown { detail, .. } | NotifyKind::OrgConflict { detail, .. } => {
            DraftPolicy::Status {
                resolved: detail.is_empty(),
            }
        }
        _ => DraftPolicy::Standard,
    }
}

/// Stable lowercase transport slug used in `TransportDown` cards and dedupe keys.
pub fn transport_kind_slug(kind: presence::TransportKind) -> &'static str {
    match kind {
        presence::TransportKind::UdsSession => "uds_session",
        presence::TransportKind::ClaudeSession => "claude_session",
        presence::TransportKind::BbThread => "bb_thread",
        presence::TransportKind::T3Thread => "t3_thread",
        presence::TransportKind::SelfWatcher => "self_watcher",
        presence::TransportKind::OperatorToast => "operator_toast",
    }
}

/// Returns `true` when `binding` uses a reconnectable socket or bridge transport
/// that qualifies for the [`RECONNECT_GRACE_MS`] grace window after a drop.
pub fn is_reconnectable_binding(binding: &presence::SeatBinding) -> bool {
    matches!(binding.liveness, presence::LivenessMode::SocketLifetime)
        || matches!(
            binding.endpoint,
            presence::TransportEndpoint::UdsSession { .. }
                | presence::TransportEndpoint::BbThread { .. }
                | presence::TransportEndpoint::T3Thread { .. }
        )
}

/// Builds the single per-seat informational `MailUnrung` Operator status card.
/// Phrased strictly as a status notice with zero decision prompts or buttons.
pub fn mail_unrung_draft(
    seat: &SeatName,
    unread_count: u32,
    oldest_at: UnixMs,
) -> NotificationDraft {
    let dedupe = format!("mail-unrung:{seat}");
    if unread_count == 0 {
        return mail_unrung_resolved_draft(seat);
    }
    let noun = if unread_count == 1 {
        "letter"
    } else {
        "letters"
    };
    let oldest_iso = oldest_at.to_rfc3339_sec();
    NotificationDraft {
        kind: NotifyKind::MailUnrung {
            seat: seat.clone(),
            unread_count,
            oldest_at,
        },
        title: format!("@{seat} has {unread_count} unrung {noun}"),
        preview: format!(
            "Banked with no live binding for @{seat}; will ring on rebind (oldest banked at {oldest_iso})."
        ),
        actions: Vec::new(),
        dedupe,
    }
}

/// Builds the resolution draft that auto-marks an existing `mail-unrung:<seat>`
/// card `Done` once the seat rebinds and ACKs pending digests (or becomes non-Active).
pub fn mail_unrung_resolved_draft(seat: &SeatName) -> NotificationDraft {
    NotificationDraft {
        kind: NotifyKind::MailUnrung {
            seat: seat.clone(),
            unread_count: 0,
            oldest_at: UnixMs(0),
        },
        title: format!("@{seat} unrung mail cleared"),
        preview: format!("Pending mail for @{seat} has been acknowledged."),
        actions: Vec::new(),
        dedupe: format!("mail-unrung:{seat}"),
    }
}

/// Builds the deduped informational `TransportDown` Operator status card.
pub fn transport_down_draft(
    transport: presence::TransportKind,
    detail: Option<&str>,
) -> NotificationDraft {
    let slug = transport_kind_slug(transport);
    let trimmed = detail
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("provider health check failed");
    NotificationDraft {
        kind: NotifyKind::TransportDown {
            transport: slug.to_owned(),
            detail: trimmed.to_owned(),
        },
        title: format!("Transport {slug} offline"),
        preview: format!(
            "Status notice: {slug} bindings are paused until recovery ({}).",
            snippet(trimmed, 120)
        ),
        actions: Vec::new(),
        dedupe: format!("transport-down:{slug}"),
    }
}

/// Builds the recovery draft that auto-marks an existing `transport-down:<kind>` card `Done`.
pub fn transport_recovered_draft(transport: presence::TransportKind) -> NotificationDraft {
    let slug = transport_kind_slug(transport);
    NotificationDraft {
        kind: NotifyKind::TransportDown {
            transport: slug.to_owned(),
            detail: String::new(),
        },
        title: format!("Transport {slug} recovered"),
        preview: format!("Status notice: {slug} transport health is restored."),
        actions: Vec::new(),
        dedupe: format!("transport-down:{slug}"),
    }
}

/// Builds a deduped informational `OrgConflict` Operator status card.
pub fn org_conflict_draft(
    path: impl Into<String>,
    org_id: OrgId,
    detail: impl Into<String>,
) -> NotificationDraft {
    let path = path.into();
    let raw_detail = detail.into();
    let trimmed = raw_detail.trim();
    let effective_detail = if trimmed.is_empty() {
        "stale :REX_REV: revision during two-way .org sync".to_owned()
    } else {
        trimmed.to_owned()
    };
    let dedupe = format!("org-conflict:{path}:{org_id}");
    NotificationDraft {
        kind: NotifyKind::OrgConflict {
            path: path.clone(),
            org_id: org_id.clone(),
            detail: effective_detail.clone(),
        },
        title: format!("Org revision conflict on {org_id}"),
        preview: format!(
            "Status notice: write-back deferred for {path} ({}).",
            snippet(&effective_detail, 120)
        ),
        actions: Vec::new(),
        dedupe,
    }
}

/// Builds the resolution draft that auto-marks an existing `org-conflict:<path>:<org_id>` card `Done`.
pub fn org_conflict_resolved_draft(path: impl Into<String>, org_id: OrgId) -> NotificationDraft {
    let path = path.into();
    let dedupe = format!("org-conflict:{path}:{org_id}");
    NotificationDraft {
        kind: NotifyKind::OrgConflict {
            path: path.clone(),
            org_id: org_id.clone(),
            detail: String::new(),
        },
        title: format!("Org revision conflict cleared on {org_id}"),
        preview: format!("Status notice: {path} reconciled cleanly."),
        actions: Vec::new(),
        dedupe,
    }
}

pub(crate) fn worker_refused_draft(
    wave: &WaveSlug,
    role: &RoleName,
    reason: &str,
    seq: Seq,
) -> NotificationDraft {
    NotificationDraft {
        kind: NotifyKind::WorkerRefused {
            wave: wave.clone(),
            role: role.clone(),
            reason: reason.to_owned(),
            seq,
        },
        title: format!("@{wave}/{role} refused"),
        preview: snippet(reason, 160),
        actions: Vec::new(),
        dedupe: format!("worker-refused:{wave}:{role}"),
    }
}

pub(crate) fn worker_stuck_draft(
    wave: &WaveSlug,
    role: &RoleName,
    why: &str,
    seq: Seq,
) -> NotificationDraft {
    NotificationDraft {
        kind: NotifyKind::WorkerStuck {
            wave: wave.clone(),
            role: role.clone(),
            why: why.to_owned(),
            seq,
        },
        title: format!("@{wave}/{role} stuck"),
        preview: snippet(why, 160),
        actions: Vec::new(),
        dedupe: format!("worker-stuck:{wave}:{role}"),
    }
}

pub(crate) fn snippet(text: &str, max_chars: usize) -> String {
    let trimmed = text.trim();
    let total_chars = trimmed.chars().count();
    if total_chars <= max_chars {
        return trimmed
            .chars()
            .map(|ch| if ch == '\n' || ch == '\r' { ' ' } else { ch })
            .collect();
    }
    let mut out: String = trimmed
        .chars()
        .take(max_chars)
        .map(|ch| if ch == '\n' || ch == '\r' { ' ' } else { ch })
        .collect();
    out.push_str(&format!("… [{max_chars} of {total_chars} chars shown]"));
    out
}

pub(crate) fn room_slug(room: &room::RoomId) -> String {
    match room {
        room::RoomId::Channel {
            scope: room::RoomScope::Global,
            name,
        } => format!("global:{name}"),
        room::RoomId::Channel {
            scope: room::RoomScope::Project { project },
            name,
        } => format!("project:{project}:{name}"),
        room::RoomId::Direct { pair } => {
            let (a, b): (Principal, Principal) = pair.clone().into();
            format!("dm:{a}:{b}")
        }
    }
}

pub(crate) fn room_label(room: &room::RoomId) -> String {
    match room {
        room::RoomId::Channel {
            scope: room::RoomScope::Global,
            name,
        } => format!("#{name}"),
        room::RoomId::Channel {
            scope: room::RoomScope::Project { project },
            name,
        } => format!("#{project}/{name}"),
        room::RoomId::Direct { pair } => {
            let (a, b): (Principal, Principal) = pair.clone().into();
            format!("DM({a},{b})")
        }
    }
}

pub(crate) fn mark_read_action(room: &room::RoomId, upto: Seq) -> NotifyAction {
    NotifyAction {
        label: "Mark read".into(),
        key: Some('r'),
        run: Box::new(WireCommand::InboxMarkRead(InboxMarkRead {
            room: room.clone(),
            upto,
        })),
    }
}

pub(crate) fn interaction_actions(
    wave: &WaveSlug,
    role: &RoleName,
    interaction: &wave::PendingInteraction,
) -> Vec<NotifyAction> {
    let deny = NotifyAction {
        label: "Deny".into(),
        key: Some('d'),
        run: Box::new(WireCommand::WaveResolve(wave::WaveResolve {
            wave: wave.clone(),
            role: role.clone(),
            interaction: interaction.id.clone(),
            resolution: wave::InteractionResolution::Deny,
        })),
    };
    match &interaction.kind {
        wave::InteractionKind::Permission => vec![
            NotifyAction {
                label: "Allow once".into(),
                key: Some('a'),
                run: Box::new(WireCommand::WaveResolve(wave::WaveResolve {
                    wave: wave.clone(),
                    role: role.clone(),
                    interaction: interaction.id.clone(),
                    resolution: wave::InteractionResolution::AllowOnce {
                        granted_permissions: None,
                    },
                })),
            },
            NotifyAction {
                label: "Allow for session".into(),
                key: Some('s'),
                run: Box::new(WireCommand::WaveResolve(wave::WaveResolve {
                    wave: wave.clone(),
                    role: role.clone(),
                    interaction: interaction.id.clone(),
                    resolution: wave::InteractionResolution::AllowForSession {
                        granted_permissions: None,
                    },
                })),
            },
            deny,
        ],
        wave::InteractionKind::Question { .. } | wave::InteractionKind::Extension => vec![deny],
    }
}

fn is_blocking_mail(item: &mail::MailboxItem) -> bool {
    matches!(item.kind.as_str(), "blocker" | "approval")
        || item
            .label
            .as_deref()
            .is_some_and(|l| l.starts_with("[blocking]"))
}

pub fn rank(kind: &NotifyKind, age_ms: u64) -> Rank {
    let base: u16 = match kind {
        NotifyKind::Interaction { .. } => 9_000,
        NotifyKind::WorkerRefused { .. } => 8_500,
        NotifyKind::Mail { item } if is_blocking_mail(item) => 8_000,
        NotifyKind::LetterBanked { letter } if is_blocking_mail(&letter.item) => 8_000,
        NotifyKind::DirectMessage { .. } => 7_000,
        NotifyKind::Mention { .. } => 6_000,
        NotifyKind::WorkerStuck { .. } => 5_000,
        NotifyKind::TransportDown { .. } => 5_500,
        NotifyKind::MailDeliveryFailed { .. } => 5_200,
        NotifyKind::OrgConflict { .. } => 4_800,
        NotifyKind::LetterBanked { .. } | NotifyKind::Mail { .. } => 4_500,
        NotifyKind::MailUnrung { .. } => 4_200,
        NotifyKind::Reminder { .. } => 4_000,
        NotifyKind::CardAssigned { .. } => 3_500,
        NotifyKind::WaveFinished { .. } => 3_000,
    };
    let decay = (age_ms / DECAY_STEP_MS).min(u64::from(MAX_DECAY)) as u16;
    Rank(base.saturating_sub(decay))
}
