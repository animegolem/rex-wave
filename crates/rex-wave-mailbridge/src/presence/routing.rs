//! Incarnation thread affinity, sender-first delivery notices, and single-winner
//! machine-scoped binding selection (`MailMachines.tla` `OneMachineRings`).

use super::PresenceState;
use rex_wave_api::presence::{SeatBinding, SeatStatus};
use rex_wave_api::{IncarnationId, SeatName, UnixMs};
use std::collections::BTreeMap;

/// Tracks which seat incarnation authored each letter id so replies carrying
/// `in_reply_to` ring the originating session when multiple lanes are live.
#[derive(Clone, Debug, Default)]
pub struct IncarnationAffinity {
    by_letter_id: BTreeMap<String, (SeatName, IncarnationId)>,
}

impl IncarnationAffinity {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_authored(
        &mut self,
        letter_id: impl Into<String>,
        seat: SeatName,
        incarnation_id: IncarnationId,
    ) {
        let key = letter_id.into();
        let trimmed = key.trim();
        if !trimmed.is_empty() {
            self.by_letter_id
                .insert(trimmed.to_owned(), (seat, incarnation_id));
        }
    }

    pub fn lookup(&self, in_reply_to: &str) -> Option<(&SeatName, &IncarnationId)> {
        let trimmed = in_reply_to.trim();
        self.by_letter_id
            .get(trimmed)
            .map(|(seat, inc)| (seat, inc))
    }
}

/// Synchronous sender-first delivery verdict returned when banking or posting to a seat.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeliveryStatus {
    Live {
        binding: SeatBinding,
    },
    Dormant {
        seat: SeatName,
        notice: String,
    },
    Retired {
        seat: SeatName,
        notice: String,
    },
    Offline {
        seat: SeatName,
        since: Option<UnixMs>,
        notice: String,
    },
}

/// Evaluates whether a seat can be rung now or what synchronous notice the
/// sender should receive immediately after banking.
pub fn format_delivery_status(
    state: &PresenceState,
    seat: &SeatName,
    now: UnixMs,
) -> DeliveryStatus {
    if let Some(binding) = select_binding_for_delivery(
        state,
        seat,
        None,
        None,
        &IncarnationAffinity::default(),
        now,
    ) {
        return DeliveryStatus::Live {
            binding: binding.redacted(),
        };
    }

    let status = state
        .seat(seat)
        .map_or(SeatStatus::Active, |record| record.status);
    match status {
        SeatStatus::Retired => DeliveryStatus::Retired {
            seat: seat.clone(),
            notice: format!("banked; {seat} is retired; no ring scheduled"),
        },
        SeatStatus::Dormant => DeliveryStatus::Dormant {
            seat: seat.clone(),
            notice: format!("banked; no live binding for {seat} (dormant); will ring on rebind"),
        },
        SeatStatus::Active => {
            let since = state.last_live_at(seat);
            let since_str = match since {
                Some(ts) => ts.to_rfc3339_sec(),
                None => "never".to_owned(),
            };
            DeliveryStatus::Offline {
                seat: seat.clone(),
                since,
                notice: format!(
                    "banked; no live binding for {seat} since {since_str}; will ring on rebind"
                ),
            }
        }
    }
}

/// Returns `Some(notice)` for the sender when `seat` cannot be rung immediately,
/// or `None` when a live binding is reachable.
pub fn sender_delivery_notice(
    state: &PresenceState,
    seat: &SeatName,
    now: UnixMs,
) -> Option<String> {
    match format_delivery_status(state, seat, now) {
        DeliveryStatus::Live { .. } => None,
        DeliveryStatus::Dormant { notice, .. }
        | DeliveryStatus::Retired { notice, .. }
        | DeliveryStatus::Offline { notice, .. } => Some(notice),
    }
}

fn binding_selection_key<'a>(
    b: &'a SeatBinding,
    default_machine_id: &'a str,
) -> (u64, UnixMs, &'a str, &'a IncarnationId) {
    (
        b.epoch,
        b.bound_at,
        b.machine_id.as_deref().unwrap_or(default_machine_id),
        &b.incarnation_id,
    )
}

/// Picks the single global winning live binding from an already-filtered list of
/// live bindings for one seat (unlaned preferred, then highest `(epoch, bound_at,
/// machine_id, incarnation_id)`). Used by both [`select_binding_for_delivery`]
/// and `CourierHub`'s authoritative pre-dispatch check without replaying events.
pub fn select_winning_binding_from_slice<'a>(
    live: &'a [SeatBinding],
    default_machine_id: &str,
) -> Option<&'a SeatBinding> {
    if live.is_empty() {
        return None;
    }
    live.iter()
        .filter(|b| b.lane.is_none())
        .max_by_key(|b| binding_selection_key(b, default_machine_id))
        .or_else(|| {
            live.iter()
                .max_by_key(|b| binding_selection_key(b, default_machine_id))
        })
}

/// Selects the preferred live binding for `seat` across all machines and lanes:
/// 1. Thread-affinity match (`in_reply_to` authored by a still-live incarnation of `seat`).
/// 2. Explicit `lane` filter (when requested).
/// 3. Unlaned (`lane == None`) primary binding, breaking ties deterministically by
///    `(epoch, bound_at, machine_id, incarnation_id)`.
/// 4. Highest `(epoch, bound_at, machine_id, incarnation_id)` live binding on any lane.
///
/// Never selects [`rex_wave_api::presence::BindingStatus::PendingCanary`] bindings
/// (`RightSeat` / `MailHub.tla`).
pub fn select_binding_for_delivery<'a>(
    state: &'a PresenceState,
    seat: &SeatName,
    lane: Option<&str>,
    in_reply_to: Option<&str>,
    affinity: &IncarnationAffinity,
    now: UnixMs,
) -> Option<&'a SeatBinding> {
    let live = state.live_bindings_for_machine(seat, None, None, now);
    if live.is_empty() {
        return None;
    }

    let default_machine = state.local_machine_id();
    if let Some(parent_id) = in_reply_to
        && let Some((aff_seat, aff_inc)) = affinity.lookup(parent_id)
        && aff_seat == seat
        && let Some(found) = live.iter().find(|b| &b.incarnation_id == aff_inc)
    {
        return Some(*found);
    }

    if let Some(want_lane) = lane {
        return live
            .iter()
            .filter(|b| b.lane.as_deref() == Some(want_lane))
            .max_by_key(|b| binding_selection_key(b, default_machine))
            .copied();
    }

    live.iter()
        .filter(|b| b.lane.is_none())
        .max_by_key(|b| binding_selection_key(b, default_machine))
        .copied()
        .or_else(|| {
            live.iter()
                .max_by_key(|b| binding_selection_key(b, default_machine))
                .copied()
        })
}

/// Outcome of global binding selection scoped to `local_machine_id`, distinguishing
/// "local machine owns the winner", "another machine owns the winner", and "no live
/// binding anywhere" in a single selection pass.
#[derive(Clone, Copy, Debug)]
pub enum DeliveryRouteDecision<'a> {
    Local(&'a SeatBinding),
    Remote(&'a SeatBinding),
    NoRoute,
}

/// Single-pass machine-scoped delivery selection enforcing `MailMachines.tla`
/// `OneMachineRings`.
pub fn route_binding_for_delivery_on_machine<'a>(
    state: &'a PresenceState,
    seat: &SeatName,
    lane: Option<&str>,
    in_reply_to: Option<&str>,
    affinity: &IncarnationAffinity,
    local_machine_id: Option<&str>,
    now: UnixMs,
) -> DeliveryRouteDecision<'a> {
    let Some(winner) = select_binding_for_delivery(state, seat, lane, in_reply_to, affinity, now)
    else {
        return DeliveryRouteDecision::NoRoute;
    };
    if let Some(want_machine) = local_machine_id {
        let actual_machine = winner
            .machine_id
            .as_deref()
            .unwrap_or(state.local_machine_id());
        if actual_machine != want_machine {
            return DeliveryRouteDecision::Remote(winner);
        }
    }
    DeliveryRouteDecision::Local(winner)
}

/// Machine-scoped variant of [`select_binding_for_delivery`] enforcing `MailMachines.tla`
/// `OneMachineRings`: resolves the single global winning binding across ALL machines and lanes
/// first, then returns `Some(winner)` only when `winner`'s effective `machine_id` matches
/// `local_machine_id`. Two hubs consuming the same `Presence` log can therefore never both ring
/// the same seat. Never selects [`rex_wave_api::presence::BindingStatus::PendingCanary`] bindings.
pub fn select_binding_for_delivery_on_machine<'a>(
    state: &'a PresenceState,
    seat: &SeatName,
    lane: Option<&str>,
    in_reply_to: Option<&str>,
    affinity: &IncarnationAffinity,
    local_machine_id: Option<&str>,
    now: UnixMs,
) -> Option<&'a SeatBinding> {
    match route_binding_for_delivery_on_machine(
        state,
        seat,
        lane,
        in_reply_to,
        affinity,
        local_machine_id,
        now,
    ) {
        DeliveryRouteDecision::Local(winner) => Some(winner),
        DeliveryRouteDecision::Remote(_) | DeliveryRouteDecision::NoRoute => None,
    }
}
