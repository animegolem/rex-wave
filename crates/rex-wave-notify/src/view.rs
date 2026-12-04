//! Pure notification projection (`HeraldView`) and event classifier (`classify`).

use crate::drafts::{
    RECONNECT_GRACE_MS, interaction_actions, is_reconnectable_binding, mail_unrung_draft,
    mail_unrung_resolved_draft, mark_read_action, room_label, room_slug, snippet,
    transport_down_draft, transport_recovered_draft, worker_refused_draft, worker_stuck_draft,
};
use rex_wave_api::notify::*;
use rex_wave_api::*;
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

#[derive(Clone, Debug)]
struct PendingLetter {
    path: PathBuf,
    at: UnixMs,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct DropRecord {
    dropped_at: UnixMs,
    reconnectable: bool,
}

/// Pure verdict for whether an Operator `MailUnrung` card should be raised,
/// held inside the 15 s reconnect grace window, suppressed, or auto-resolved.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MailUnrungEval {
    Suppress,
    WithinGrace {
        ready_at: UnixMs,
        unread_count: u32,
        oldest_at: UnixMs,
    },
    Raise {
        unread_count: u32,
        oldest_at: UnixMs,
    },
    Resolve,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RaisedMailUnrungState {
    pub(crate) unread_count: u32,
    pub(crate) oldest_at: UnixMs,
    pub(crate) operators: BTreeSet<Principal>,
}

/// One `MailUnrung` state transition emitted by `HeraldView::observe` or grace flush.
/// Carrying `prev_state` lets `Herald::react` roll back BOTH failed raises and
/// failed resolutions cleanly on transient RPC errors.
#[derive(Clone, Debug)]
pub(crate) struct MailUnrungTransition {
    pub(crate) seat: SeatName,
    pub(crate) prev_state: Option<RaisedMailUnrungState>,
    pub(crate) next_state: Option<RaisedMailUnrungState>,
    pub(crate) unread_count: u32,
    pub(crate) oldest_at: UnixMs,
}

/// Per-event side effects computed during [`HeraldView::observe`], explicitly
/// grouped instead of scattered across mutable scratchpad vectors.
#[derive(Clone, Debug, Default)]
pub(crate) struct ObservedEffects {
    pub(crate) cleared_interactions: Vec<(WaveSlug, RoleName, BbInteractionId, String)>,
    pub(crate) mail_unrung_transitions: Vec<MailUnrungTransition>,
    pub(crate) transport_emits: Vec<(presence::TransportKind, bool, Option<String>)>,
}

impl ObservedEffects {
    fn clear(&mut self) {
        self.cleared_interactions.clear();
        self.mail_unrung_transitions.clear();
        self.transport_emits.clear();
    }
}

/// Reconnect grace window a [`HeraldView`] applies; defaults to
/// [`RECONNECT_GRACE_MS`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct GraceMs(pub(crate) u64);

impl Default for GraceMs {
    fn default() -> Self {
        GraceMs(RECONNECT_GRACE_MS)
    }
}

#[derive(Default)]
pub struct HeraldView {
    pub(crate) grace: GraceMs,
    /// The house's operator surface seat; `None` means
    /// [`presence::DEFAULT_OPERATOR_SURFACE_SEAT`].
    pub(crate) operator_surface_seat: Option<SeatName>,
    pub(crate) latest_at: UnixMs,
    members: BTreeMap<room::RoomId, BTreeSet<Principal>>,
    wave_owners: BTreeMap<WaveSlug, Principal>,
    operators: BTreeSet<Principal>,
    operator_seats: BTreeSet<SeatName>,
    resident_seats: BTreeSet<SeatName>,
    blocked: BTreeMap<(WaveSlug, RoleName), (BbInteractionId, String)>,
    seat_status: BTreeMap<SeatName, presence::SeatStatus>,
    seat_mail_horizon: BTreeMap<SeatName, UnixMs>,
    live_bindings: BTreeMap<SeatName, BTreeMap<IncarnationId, presence::SeatBinding>>,
    pending_canary_bindings: BTreeMap<SeatName, BTreeMap<IncarnationId, presence::SeatBinding>>,
    ever_bound: BTreeSet<SeatName>,
    last_bound_at: BTreeMap<SeatName, UnixMs>,
    last_drop: BTreeMap<SeatName, DropRecord>,
    down_transports: BTreeSet<presence::TransportKind>,
    pending_mail: BTreeMap<SeatName, BTreeMap<Sha256Hex, PendingLetter>>,
    unrung_mail: BTreeMap<SeatName, BTreeMap<Sha256Hex, PendingLetter>>,
    acked_mail: BTreeSet<(SeatName, Sha256Hex)>,
    mail_meta_by_sha: BTreeMap<Sha256Hex, (String, PathBuf, bool)>,
    failed_mail: BTreeMap<(SeatName, Sha256Hex), (Option<IncarnationId>, Option<u64>)>,
    pub(crate) raised_mail_unrung: BTreeMap<SeatName, RaisedMailUnrungState>,
    persisted_inbox_by_id: BTreeMap<(Principal, NotificationId), String>,
    persisted_inbox_dedupes: BTreeSet<(Principal, String)>,
    last_effects: ObservedEffects,
}

fn box_seat_from_path(path: &std::path::Path) -> Option<SeatName> {
    let raw = path.to_string_lossy();
    let trimmed = raw
        .trim_start_matches("./")
        .trim_start_matches('/')
        .trim_start_matches("interchange/");
    let first = trimmed.split('/').next()?;
    let seat_raw = first.strip_prefix("to-")?;
    SeatName::parse(seat_raw).ok()
}

impl HeraldView {
    pub(crate) fn with_grace_ms(grace_ms: u64) -> Self {
        Self {
            grace: GraceMs(grace_ms),
            ..Self::default()
        }
    }

    pub fn observe(&mut self, entry: &Envelope) {
        self.observe_inner(entry, true);
    }

    pub(crate) fn observe_replay(&mut self, entry: &Envelope) {
        self.observe_inner(entry, false);
    }

    pub(crate) fn last_mail_unrung_transitions(&self) -> &[MailUnrungTransition] {
        &self.last_effects.mail_unrung_transitions
    }

    pub(crate) fn restore_mail_unrung_state(
        &mut self,
        seat: SeatName,
        state: Option<RaisedMailUnrungState>,
    ) {
        match state {
            Some(prev) => {
                self.raised_mail_unrung.insert(seat, prev);
            }
            None => {
                self.raised_mail_unrung.remove(&seat);
            }
        }
    }

    fn clear_blocked(&mut self, wave: &WaveSlug, role: &RoleName) {
        if let Some((old_id, old_summary)) = self.blocked.remove(&(wave.clone(), role.clone())) {
            self.last_effects.cleared_interactions.push((
                wave.clone(),
                role.clone(),
                old_id,
                old_summary,
            ));
        }
    }

    fn mark_binding_live(
        &mut self,
        seat: &SeatName,
        incarnation_id: &IncarnationId,
        epoch: u64,
        at: UnixMs,
    ) {
        self.last_drop.remove(seat);
        self.last_bound_at
            .entry(seat.clone())
            .and_modify(|prev| *prev = (*prev).max(at))
            .or_insert(at);
        self.rearm_failed_mail_on_live_rebind(seat, incarnation_id, epoch, at);
    }

    fn rearm_failed_mail_on_live_rebind(
        &mut self,
        seat: &SeatName,
        new_inc: &IncarnationId,
        new_epoch: u64,
        rebound_at: UnixMs,
    ) {
        let mut rearmed: Vec<Sha256Hex> = Vec::new();
        self.failed_mail
            .retain(|(s, sha), (failed_inc, failed_ep)| {
                if s == seat
                    && (failed_inc.as_ref(), *failed_ep) != (Some(new_inc), Some(new_epoch))
                {
                    rearmed.push(sha.clone());
                    false
                } else {
                    true
                }
            });
        if rearmed.is_empty() {
            return;
        }
        let horizon = self.seat_mail_horizon.get(seat).copied();
        for sha in rearmed {
            if self.acked_mail.contains(&(seat.clone(), sha.clone())) {
                continue;
            }
            if let Some((sender_norm, path, non_ringable)) =
                self.mail_meta_by_sha.get(&sha).cloned()
                && !non_ringable
                && seat.as_str() != sender_norm
                && horizon.is_none_or(|h| rebound_at >= h)
            {
                self.pending_mail
                    .entry(seat.clone())
                    .or_default()
                    .entry(sha)
                    .or_insert(PendingLetter {
                        path,
                        at: rebound_at,
                    });
            }
        }
    }

    fn observe_inner(&mut self, entry: &Envelope, emit_mail_unrung: bool) {
        self.latest_at = self.latest_at.max(entry.at);
        self.last_effects.clear();
        self.record_principal(&entry.by);

        let mut check_seats: BTreeSet<SeatName> = BTreeSet::new();

        match (&entry.stream, &entry.event) {
            (StreamId::Room { room }, Event::Room(ev)) => {
                if let room::RoomId::Direct { pair } = room {
                    let (a, b): (Principal, Principal) = pair.clone().into();
                    self.record_principal(&a);
                    self.record_principal(&b);
                    let set = self.members.entry(room.clone()).or_default();
                    set.insert(a);
                    set.insert(b);
                }
                match ev {
                    room::RoomEvent::MemberJoined { member, .. } => {
                        self.record_principal(member);
                        self.members
                            .entry(room.clone())
                            .or_default()
                            .insert(member.clone());
                    }
                    room::RoomEvent::MemberLeft { member } => {
                        if let Some(set) = self.members.get_mut(room) {
                            set.remove(member);
                        }
                    }
                    room::RoomEvent::Opened { .. }
                    | room::RoomEvent::Posted { .. }
                    | room::RoomEvent::TopicSet { .. }
                    | room::RoomEvent::Labeled { .. }
                    | room::RoomEvent::TaskClaimed { .. }
                    | room::RoomEvent::TaskHeartbeat { .. }
                    | room::RoomEvent::TaskTransitioned { .. }
                    | room::RoomEvent::TaskUpdated { .. } => {}
                }
            }
            (StreamId::Wave { wave }, Event::Wave(ev)) => match ev {
                wave::WaveEvent::Started { .. } => {
                    if entry.by.is_operator() {
                        self.wave_owners.insert(wave.clone(), entry.by.clone());
                    }
                }
                wave::WaveEvent::WorkerObserved { role, observation } => match observation {
                    wave::Observation::Activity {
                        activity: wave::Activity::Blocked { interaction },
                        ..
                    } => {
                        let key = (wave.clone(), role.clone());
                        if let Some((old_id, old_summary)) = self.blocked.remove(&key)
                            && old_id != interaction.id
                        {
                            self.last_effects.cleared_interactions.push((
                                wave.clone(),
                                role.clone(),
                                old_id,
                                old_summary,
                            ));
                        }
                        self.blocked
                            .insert(key, (interaction.id.clone(), interaction.summary.clone()));
                    }
                    wave::Observation::RuntimeMeta { .. } => {}
                    wave::Observation::TurnsSuppressed { keys, .. } => {
                        if wave::failure_activity_from_suppression_keys(keys).is_some() {
                            self.clear_blocked(wave, role);
                        }
                    }
                    _ => self.clear_blocked(wave, role),
                },
                wave::WaveEvent::InteractionResolved {
                    role, interaction, ..
                } => {
                    let key = (wave.clone(), role.clone());
                    let summary = match self.blocked.get(&key) {
                        Some((id, s)) if id == interaction => {
                            let s = s.clone();
                            self.blocked.remove(&key);
                            s
                        }
                        _ => "Resolved".into(),
                    };
                    self.last_effects.cleared_interactions.push((
                        wave.clone(),
                        role.clone(),
                        interaction.clone(),
                        summary,
                    ));
                }
                wave::WaveEvent::WorkerRetiring { role, .. } => self.clear_blocked(wave, role),
                wave::WaveEvent::Finished { .. } => {
                    let keys: Vec<(WaveSlug, RoleName)> = self
                        .blocked
                        .keys()
                        .filter(|(w, _)| w == wave)
                        .cloned()
                        .collect();
                    for (w, r) in keys {
                        self.clear_blocked(&w, &r);
                    }
                }
                wave::WaveEvent::WorkerRequested { .. } | wave::WaveEvent::Told { .. } => {}
            },
            (StreamId::Presence, Event::Presence(ev)) => match ev {
                presence::PresenceEvent::SeatClaimed { record } => {
                    self.seat_status.insert(record.seat.clone(), record.status);
                    if let Some(horizon) = record.mail_horizon_at {
                        self.seat_mail_horizon.insert(record.seat.clone(), horizon);
                        if let Some(map) = self.pending_mail.get_mut(&record.seat) {
                            map.retain(|_, letter| letter.at >= horizon);
                        }
                        if let Some(map) = self.unrung_mail.get_mut(&record.seat) {
                            map.retain(|_, letter| letter.at >= horizon);
                        }
                    } else {
                        self.seat_mail_horizon.remove(&record.seat);
                    }
                    check_seats.insert(record.seat.clone());
                }
                presence::PresenceEvent::SeatStatusSet { seat, status, .. } => {
                    self.seat_status.insert(seat.clone(), *status);
                    check_seats.insert(seat.clone());
                }
                presence::PresenceEvent::Bound {
                    binding,
                    superseded,
                } => {
                    let seat = binding.seat.clone();
                    let seat_bindings = self.live_bindings.entry(seat.clone()).or_default();
                    let pending_canaries = self
                        .pending_canary_bindings
                        .entry(seat.clone())
                        .or_default();
                    for old_id in superseded {
                        seat_bindings.remove(old_id);
                        pending_canaries.remove(old_id);
                    }
                    self.ever_bound.insert(seat.clone());
                    let became_live = match binding.status {
                        presence::BindingStatus::Live | presence::BindingStatus::TransportDown => {
                            pending_canaries.remove(&binding.incarnation_id);
                            seat_bindings.insert(binding.incarnation_id.clone(), binding.clone());
                            binding.status == presence::BindingStatus::Live
                                && !self.down_transports.contains(&binding.endpoint.kind())
                        }
                        presence::BindingStatus::PendingCanary => {
                            seat_bindings.remove(&binding.incarnation_id);
                            pending_canaries
                                .insert(binding.incarnation_id.clone(), binding.clone());
                            false
                        }
                        _ => {
                            seat_bindings.remove(&binding.incarnation_id);
                            pending_canaries.remove(&binding.incarnation_id);
                            false
                        }
                    };
                    if became_live {
                        self.mark_binding_live(
                            &seat,
                            &binding.incarnation_id,
                            binding.epoch,
                            entry.at,
                        );
                    }
                    check_seats.insert(seat);
                }
                presence::PresenceEvent::CanaryConfirmed {
                    seat,
                    incarnation_id,
                    epoch,
                } => {
                    if let Some(mut binding) = self
                        .pending_canary_bindings
                        .get_mut(seat)
                        .and_then(|m| m.remove(incarnation_id))
                        && binding.epoch == *epoch
                    {
                        binding.canary_token = None;
                        binding.status = if self.down_transports.contains(&binding.endpoint.kind())
                        {
                            presence::BindingStatus::TransportDown
                        } else {
                            presence::BindingStatus::Live
                        };
                        let became_live = binding.status == presence::BindingStatus::Live;
                        self.live_bindings
                            .entry(seat.clone())
                            .or_default()
                            .insert(incarnation_id.clone(), binding);
                        if became_live {
                            self.mark_binding_live(seat, incarnation_id, *epoch, entry.at);
                        }
                    }
                    check_seats.insert(seat.clone());
                }
                presence::PresenceEvent::Heartbeated {
                    seat,
                    incarnation_id,
                    expires_at,
                } => {
                    if let Some(binding) = self
                        .live_bindings
                        .get_mut(seat)
                        .and_then(|m| m.get_mut(incarnation_id))
                    {
                        binding.expires_at = *expires_at;
                    }
                    if let Some(binding) = self
                        .pending_canary_bindings
                        .get_mut(seat)
                        .and_then(|m| m.get_mut(incarnation_id))
                    {
                        binding.expires_at = *expires_at;
                    }
                }
                presence::PresenceEvent::Unbound {
                    seat,
                    incarnation_id,
                    status,
                    ..
                } => {
                    if let Some(map) = self.pending_canary_bindings.get_mut(seat) {
                        map.remove(incarnation_id);
                    }
                    let dropped = self
                        .live_bindings
                        .get_mut(seat)
                        .and_then(|m| m.remove(incarnation_id));
                    let reconnectable = dropped.as_ref().is_some_and(|b| {
                        *status == presence::BindingStatus::Unbound && is_reconnectable_binding(b)
                    });
                    if dropped.is_some() && !self.has_live_binding(seat, entry.at) {
                        self.last_drop.insert(
                            seat.clone(),
                            DropRecord {
                                dropped_at: entry.at,
                                reconnectable,
                            },
                        );
                        if emit_mail_unrung && let Some(pending) = self.pending_mail.get(seat) {
                            let unrung = self.unrung_mail.entry(seat.clone()).or_default();
                            for (sha, letter) in pending {
                                unrung.entry(sha.clone()).or_insert_with(|| letter.clone());
                            }
                        }
                    }
                    check_seats.insert(seat.clone());
                }
                presence::PresenceEvent::TransportHealthChanged {
                    transport,
                    down,
                    detail,
                } => {
                    if *down {
                        self.down_transports.insert(*transport);
                        for (seat, map) in &mut self.live_bindings {
                            let mut affected = false;
                            for b in map.values_mut() {
                                if b.endpoint.kind() == *transport
                                    && b.status == presence::BindingStatus::Live
                                {
                                    b.status = presence::BindingStatus::TransportDown;
                                    affected = true;
                                }
                            }
                            if affected {
                                check_seats.insert(seat.clone());
                            }
                        }
                    } else {
                        self.down_transports.remove(transport);
                        for (seat, map) in &mut self.live_bindings {
                            let mut restored = false;
                            for b in map.values_mut() {
                                if b.endpoint.kind() == *transport
                                    && b.status == presence::BindingStatus::TransportDown
                                {
                                    b.status = presence::BindingStatus::Live;
                                    restored = true;
                                }
                            }
                            if restored {
                                self.last_drop.remove(seat);
                                self.last_bound_at
                                    .entry(seat.clone())
                                    .and_modify(|prev| *prev = (*prev).max(entry.at))
                                    .or_insert(entry.at);
                                check_seats.insert(seat.clone());
                            }
                        }
                    }
                    self.last_effects
                        .transport_emits
                        .push((*transport, *down, detail.clone()));
                }
            },
            (StreamId::Mail, Event::Mail(ev)) => match ev {
                mail::MailEvent::Banked { letter, .. } => {
                    let sender_norm = normalize_sender(&letter.item.from);
                    self.mail_meta_by_sha
                        .entry(letter.sha256.clone())
                        .or_insert_with(|| (sender_norm, letter.path.clone(), false));
                    if let Ok(seat) = SeatName::parse(&letter.item.to) {
                        self.record_incoming_mail(
                            seat.clone(),
                            letter.sha256.clone(),
                            letter.path.clone(),
                            entry.at,
                            emit_mail_unrung,
                        );
                        check_seats.insert(seat);
                    }
                }
                mail::MailEvent::Projected { item } => {
                    if item.state != "acked" {
                        let sender_norm = normalize_sender(&item.from);
                        self.mail_meta_by_sha
                            .entry(item.reference.sha256.clone())
                            .or_insert_with(|| (sender_norm, item.reference.path.clone(), false));
                        if let Ok(seat) = SeatName::parse(&item.to) {
                            self.record_incoming_mail(
                                seat.clone(),
                                item.reference.sha256.clone(),
                                item.reference.path.clone(),
                                entry.at,
                                emit_mail_unrung,
                            );
                            check_seats.insert(seat);
                        }
                    }
                }
                mail::MailEvent::MessageCommitted {
                    message,
                    mutated_after_ack,
                    ..
                } => {
                    let is_system_courier_notice = entry.by
                        == (Principal::System {
                            part: SystemPart::CourierHub,
                        })
                        && message.from == "system/courier_hub";
                    let non_ringable =
                        *mutated_after_ack || message.receipt_only || is_system_courier_notice;
                    let sender_norm = normalize_sender(&message.from);
                    self.mail_meta_by_sha.insert(
                        message.sha256.clone(),
                        (sender_norm.clone(), message.path.clone(), non_ringable),
                    );
                    // MailStore.tla EditNeverRingable: post-ack edits, receipt-only messages,
                    // sender self-copies, and system courier-hub failure notices never trigger
                    // Operator MailUnrung alerts.
                    if !non_ringable {
                        for seat in message.to.iter().chain(message.cc.iter()) {
                            if seat.as_str() == sender_norm {
                                continue;
                            }
                            self.record_incoming_mail(
                                seat.clone(),
                                message.sha256.clone(),
                                message.path.clone(),
                                entry.at,
                                emit_mail_unrung,
                            );
                            check_seats.insert(seat.clone());
                        }
                    }
                }
                mail::MailEvent::RecipientsAdded { sha256, to } => {
                    if let Some((sender_norm, path, non_ringable)) =
                        self.mail_meta_by_sha.get(sha256).cloned()
                        && !non_ringable
                    {
                        for seat in to {
                            if seat.as_str() == sender_norm {
                                continue;
                            }
                            self.record_incoming_mail(
                                seat.clone(),
                                sha256.clone(),
                                path.clone(),
                                entry.at,
                                emit_mail_unrung,
                            );
                            check_seats.insert(seat.clone());
                        }
                    }
                }
                mail::MailEvent::PathHeadUpdated { .. } => {}
                mail::MailEvent::Acked {
                    path,
                    sha256,
                    seat: explicit_seat,
                    ..
                } => {
                    let seats_to_ack = match explicit_seat {
                        Some(s) => vec![s.clone()],
                        None => self.seats_for_ack(&entry.by, path, sha256),
                    };
                    for seat in seats_to_ack {
                        self.acked_mail.insert((seat.clone(), sha256.clone()));
                        if let Some(map) = self.pending_mail.get_mut(&seat) {
                            map.remove(sha256);
                        }
                        if let Some(map) = self.unrung_mail.get_mut(&seat) {
                            map.remove(sha256);
                        }
                        check_seats.insert(seat);
                    }
                }
                mail::MailEvent::DeliveryFailed {
                    kind,
                    seat,
                    incarnation_id,
                    expected_epoch,
                    sha256s,
                    ..
                } => {
                    // Loud courier failures escalate to hub_owner_seat + sender and appear
                    // passively in the TUI, never raising Operator MailUnrung cards.
                    if matches!(
                        kind,
                        mail::DeliveryFailureKind::Refused | mail::DeliveryFailureKind::GiveUp
                    ) {
                        for sha in sha256s {
                            self.failed_mail.insert(
                                (seat.clone(), sha.clone()),
                                (incarnation_id.clone(), *expected_epoch),
                            );
                            if let Some(map) = self.pending_mail.get_mut(seat) {
                                map.remove(sha);
                            }
                            if let Some(map) = self.unrung_mail.get_mut(seat) {
                                map.remove(sha);
                            }
                        }
                        check_seats.insert(seat.clone());
                    }
                }
                mail::MailEvent::RingDispatched { .. }
                | mail::MailEvent::RingAttempted { .. }
                | mail::MailEvent::DeliveryFailureReconciled { .. }
                | mail::MailEvent::BellRang { .. } => {}
            },
            (StreamId::Inbox { owner }, Event::Inbox(ev)) => match ev {
                InboxEvent::Raised { id, draft, .. } | InboxEvent::Updated { id, draft, .. } => {
                    if let Some(old_dedupe) = self
                        .persisted_inbox_by_id
                        .insert((owner.clone(), *id), draft.dedupe.clone())
                        && old_dedupe != draft.dedupe
                    {
                        self.persisted_inbox_dedupes
                            .remove(&(owner.clone(), old_dedupe));
                    }
                    self.persisted_inbox_dedupes
                        .insert((owner.clone(), draft.dedupe.clone()));
                    if let NotifyKind::MailUnrung {
                        seat,
                        unread_count,
                        oldest_at,
                    } = &draft.kind
                    {
                        if *unread_count > 0 {
                            let state =
                                self.raised_mail_unrung
                                    .entry(seat.clone())
                                    .or_insert_with(|| RaisedMailUnrungState {
                                        unread_count: *unread_count,
                                        oldest_at: *oldest_at,
                                        operators: BTreeSet::new(),
                                    });
                            state.unread_count = *unread_count;
                            state.oldest_at = *oldest_at;
                            state.operators.insert(owner.clone());
                        } else if let Some(state) = self.raised_mail_unrung.get_mut(seat) {
                            state.operators.remove(owner);
                            if state.operators.is_empty() {
                                self.raised_mail_unrung.remove(seat);
                            }
                        }
                    }
                }
                InboxEvent::StateSet { .. }
                | InboxEvent::CursorAdvanced { .. }
                | InboxEvent::ArchivedSet { .. } => {}
            },
            _ => {}
        }

        if !emit_mail_unrung {
            return;
        }

        // Also sweep any seats waiting on reconnect grace whose deadline has now elapsed.
        for seat in self.unrung_mail.keys() {
            check_seats.insert(seat.clone());
        }
        for seat in self.raised_mail_unrung.keys() {
            check_seats.insert(seat.clone());
        }

        let transitions = self.compute_mail_unrung_transitions(check_seats, entry.at);
        for tr in &transitions {
            self.restore_mail_unrung_state(tr.seat.clone(), tr.next_state.clone());
        }
        self.last_effects.mail_unrung_transitions = transitions;
    }

    pub(crate) fn reconcile_unrung_after_replay(&mut self) {
        let now = self.latest_at;
        let seats: Vec<SeatName> = self.pending_mail.keys().cloned().collect();
        for seat in seats {
            let Some(pending) = self.pending_mail.get(&seat) else {
                continue;
            };
            if pending.is_empty() {
                continue;
            }
            if !self.has_live_binding(&seat, now) {
                let unrung = self.unrung_mail.entry(seat).or_default();
                for (sha, letter) in pending {
                    unrung.entry(sha.clone()).or_insert_with(|| letter.clone());
                }
            } else if self.raised_mail_unrung.contains_key(&seat) {
                // Seat already had an open MailUnrung card before restart and has
                // since rebound: only count letters that arrived before the live bind
                // so letters received while live never inflate a raised/dismissed card.
                let bound_at = self.last_bound_at.get(&seat).copied().unwrap_or(UnixMs(0));
                let unrung = self.unrung_mail.entry(seat).or_default();
                for (sha, letter) in pending {
                    if letter.at <= bound_at {
                        unrung.entry(sha.clone()).or_insert_with(|| letter.clone());
                    }
                }
            }
        }
    }

    fn record_incoming_mail(
        &mut self,
        seat: SeatName,
        sha256: Sha256Hex,
        path: PathBuf,
        at: UnixMs,
        track_unrung: bool,
    ) {
        if self.acked_mail.contains(&(seat.clone(), sha256.clone()))
            || self
                .failed_mail
                .contains_key(&(seat.clone(), sha256.clone()))
        {
            return;
        }
        if self
            .seat_mail_horizon
            .get(&seat)
            .is_some_and(|&horizon| at < horizon)
        {
            return;
        }
        let letter = PendingLetter { path, at };
        self.pending_mail
            .entry(seat.clone())
            .or_default()
            .entry(sha256.clone())
            .or_insert_with(|| letter.clone());
        if track_unrung && !self.has_live_binding(&seat, at) {
            self.unrung_mail
                .entry(seat)
                .or_default()
                .entry(sha256)
                .or_insert(letter);
        }
    }

    fn seats_for_ack(
        &self,
        by: &Principal,
        path: &std::path::Path,
        sha256: &Sha256Hex,
    ) -> Vec<SeatName> {
        if let Some(box_seat) = box_seat_from_path(path) {
            return vec![box_seat];
        }
        match by {
            Principal::Seat { seat } | Principal::Operator { seat } => vec![seat.clone()],
            Principal::System { .. } | Principal::Worker { .. } => self
                .pending_mail
                .iter()
                .filter(|(_, map)| {
                    map.get(sha256)
                        .is_some_and(|pending| path.as_os_str().is_empty() || pending.path == path)
                })
                .map(|(seat, _)| seat.clone())
                .collect(),
        }
    }

    fn is_operator_seat(&self, seat: &SeatName) -> bool {
        self.operator_seats.contains(seat)
            || (self.operator_seats.is_empty() && seat.as_str() == "owner")
    }

    fn is_operator_surface_seat(&self, seat: &SeatName) -> bool {
        match &self.operator_surface_seat {
            Some(surface) => surface == seat,
            None => presence::is_default_operator_surface_seat(seat.as_str()),
        }
    }

    /// The reconnect grace window (ms) this view applies.
    pub fn grace_ms(&self) -> u64 {
        self.grace.0
    }

    fn has_live_binding(&self, seat: &SeatName, now: UnixMs) -> bool {
        self.live_bindings
            .get(seat)
            .is_some_and(|m| m.values().any(|b| b.is_live_at(now, &self.down_transports)))
    }

    fn has_only_transport_down_bindings(&self, seat: &SeatName, now: UnixMs) -> bool {
        self.live_bindings.get(seat).is_some_and(|m| {
            let mut saw_unexpired = false;
            for b in m.values() {
                if b.expires_at.is_some_and(|exp| exp <= now) {
                    continue;
                }
                saw_unexpired = true;
                if b.is_live_at(now, &self.down_transports) {
                    return false;
                }
            }
            saw_unexpired
        })
    }

    /// Evaluates whether `seat` should raise, hold in reconnect grace, suppress,
    /// or resolve a `MailUnrung` Operator card at `now` using this view's grace
    /// window ([`RECONNECT_GRACE_MS`] unless the [`crate::Herald`] was built with
    /// [`crate::Herald::with_grace`]).
    pub fn evaluate_mail_unrung(&self, seat: &SeatName, now: UnixMs) -> MailUnrungEval {
        self.evaluate_mail_unrung_with_grace(seat, now, self.grace.0)
    }

    /// Evaluates `MailUnrung` policy for `seat` at `now` with an explicit grace duration.
    pub fn evaluate_mail_unrung_with_grace(
        &self,
        seat: &SeatName,
        now: UnixMs,
        grace_ms: u64,
    ) -> MailUnrungEval {
        let suppress_or_resolve = || {
            if self.raised_mail_unrung.contains_key(seat) {
                MailUnrungEval::Resolve
            } else {
                MailUnrungEval::Suppress
            }
        };

        if self.is_operator_seat(seat)
            || self.is_operator_surface_seat(seat)
            || presence::is_non_seat_target(seat.as_str())
        {
            return suppress_or_resolve();
        }
        let status = self
            .seat_status
            .get(seat)
            .copied()
            .unwrap_or(presence::SeatStatus::Active);
        if matches!(
            status,
            presence::SeatStatus::Dormant | presence::SeatStatus::Retired
        ) {
            return suppress_or_resolve();
        }

        let Some(unrung) = self.unrung_mail.get(seat).filter(|m| !m.is_empty()) else {
            return suppress_or_resolve();
        };

        let unread_count = unrung.len() as u32;
        let oldest_at = unrung.values().map(|l| l.at).min().unwrap_or(now);

        if self.has_live_binding(seat, now) {
            // Rebinding alone does not clear an already-raised card until pending
            // digests are ACKed; a fast reconnect before any card was raised
            // suppresses alerting cleanly.
            return if self.raised_mail_unrung.contains_key(seat) {
                MailUnrungEval::Raise {
                    unread_count,
                    oldest_at,
                }
            } else {
                MailUnrungEval::Suppress
            };
        }

        // During a provider-level TransportDown outage, the deduped TransportDown
        // card owns alerting instead of raising per-seat MailUnrung cards.
        if self.has_only_transport_down_bindings(seat, now)
            && !self.raised_mail_unrung.contains_key(seat)
        {
            return MailUnrungEval::Suppress;
        }

        if !self.ever_bound.contains(seat) {
            return MailUnrungEval::Raise {
                unread_count,
                oldest_at,
            };
        }

        if let Some(drop_rec) = self.last_drop.get(seat)
            && drop_rec.reconnectable
        {
            let ready_at = UnixMs(drop_rec.dropped_at.0.saturating_add(grace_ms));
            if now < ready_at {
                return MailUnrungEval::WithinGrace {
                    ready_at,
                    unread_count,
                    oldest_at,
                };
            }
        }

        MailUnrungEval::Raise {
            unread_count,
            oldest_at,
        }
    }

    /// Returns the earliest reconnect-grace expiry timestamp across all seats
    /// currently held inside the 15 s grace window.
    pub fn next_grace_deadline(&self, now: UnixMs) -> Option<UnixMs> {
        let mut earliest: Option<UnixMs> = None;
        for seat in self.unrung_mail.keys() {
            if let MailUnrungEval::WithinGrace { ready_at, .. } =
                self.evaluate_mail_unrung(seat, now)
            {
                earliest = Some(match earliest {
                    Some(prev) => prev.min(ready_at),
                    None => ready_at,
                });
            }
        }
        earliest
    }

    fn compute_mail_unrung_transitions(
        &self,
        seats: impl IntoIterator<Item = SeatName>,
        now: UnixMs,
    ) -> Vec<MailUnrungTransition> {
        let operator_set: BTreeSet<Principal> = self.all_operators().into_iter().collect();
        let mut out = Vec::new();
        for seat in seats {
            let prev_state = self.raised_mail_unrung.get(&seat).cloned();
            match self.evaluate_mail_unrung_with_grace(&seat, now, self.grace.0) {
                MailUnrungEval::Raise {
                    unread_count,
                    oldest_at,
                } => {
                    let next = RaisedMailUnrungState {
                        unread_count,
                        oldest_at,
                        operators: operator_set.clone(),
                    };
                    if prev_state.as_ref() != Some(&next) {
                        out.push(MailUnrungTransition {
                            seat,
                            prev_state,
                            next_state: Some(next),
                            unread_count,
                            oldest_at,
                        });
                    }
                }
                MailUnrungEval::Resolve => {
                    if prev_state.is_some() {
                        out.push(MailUnrungTransition {
                            seat,
                            prev_state,
                            next_state: None,
                            unread_count: 0,
                            oldest_at: UnixMs(0),
                        });
                    }
                }
                MailUnrungEval::Suppress | MailUnrungEval::WithinGrace { .. } => {}
            }
        }
        out
    }

    pub(crate) fn pending_mail_unrung_transitions(
        &self,
        now: UnixMs,
    ) -> Vec<(MailUnrungTransition, Vec<(Principal, NotificationDraft)>)> {
        let seats: BTreeSet<SeatName> = self
            .unrung_mail
            .keys()
            .chain(self.raised_mail_unrung.keys())
            .cloned()
            .collect();
        let operators = self.all_operators();
        self.compute_mail_unrung_transitions(seats, now)
            .into_iter()
            .map(|tr| {
                let draft = if tr.unread_count == 0 {
                    mail_unrung_resolved_draft(&tr.seat)
                } else {
                    mail_unrung_draft(&tr.seat, tr.unread_count, tr.oldest_at)
                };
                let raises = operators
                    .iter()
                    .map(|op| (op.clone(), draft.clone()))
                    .collect();
                (tr, raises)
            })
            .collect()
    }

    pub(crate) fn has_due_mail_unrung(&self, now: UnixMs) -> bool {
        let seats: BTreeSet<SeatName> = self
            .unrung_mail
            .keys()
            .chain(self.raised_mail_unrung.keys())
            .cloned()
            .collect();
        !self.compute_mail_unrung_transitions(seats, now).is_empty()
    }

    /// Flushes any `MailUnrung` alerts whose 15 s reconnect grace window has
    /// expired by `now`, returning `(operator, draft)` pairs ready for `InboxRaise`.
    pub fn due_mail_unrung(&mut self, now: UnixMs) -> Vec<(Principal, NotificationDraft)> {
        let transitions = self.pending_mail_unrung_transitions(now);
        let mut out = Vec::new();
        for (tr, raises) in transitions {
            self.restore_mail_unrung_state(tr.seat, tr.next_state);
            out.extend(raises);
        }
        out
    }

    fn all_operators(&self) -> Vec<Principal> {
        if !self.operators.is_empty() {
            return self.operators.iter().cloned().collect();
        }
        vec![Principal::Operator {
            seat: SeatName::parse("owner").expect("default operator seat is valid"),
        }]
    }

    fn record_principal(&mut self, p: &Principal) {
        match p {
            Principal::Operator { seat } => {
                self.operator_seats.insert(seat.clone());
                self.operators.insert(p.clone());
            }
            Principal::Seat { seat } => {
                self.resident_seats.insert(seat.clone());
            }
            Principal::Worker { .. } | Principal::System { .. } => {}
        }
    }

    fn members_of(&self, room: &room::RoomId) -> Option<&BTreeSet<Principal>> {
        self.members.get(room)
    }

    fn operators_for_wave(&self, wave: &WaveSlug) -> Vec<Principal> {
        if let Some(owner) = self.wave_owners.get(wave) {
            return vec![owner.clone()];
        }
        self.all_operators()
    }

    fn principals_for_seat(&self, seat: &SeatName) -> Vec<Principal> {
        let mut out = Vec::new();
        if self.operator_seats.contains(seat) {
            out.push(Principal::Operator { seat: seat.clone() });
        }
        if self.resident_seats.contains(seat) {
            out.push(Principal::Seat { seat: seat.clone() });
        }
        if out.is_empty() {
            if seat.as_str() == "owner" {
                out.push(Principal::Operator { seat: seat.clone() });
            } else {
                out.push(Principal::Seat { seat: seat.clone() });
            }
        }
        out
    }

    fn principal_for_assignee(&self, raw: &str) -> Option<Principal> {
        let trimmed = raw.trim().trim_start_matches('@');
        if let Some((w, r)) = trimmed.split_once('/')
            && let (Ok(wave), Ok(role)) = (WaveSlug::parse(w), RoleName::parse(r))
        {
            return Some(Principal::Worker { wave, role });
        }
        let seat = SeatName::parse(trimmed).ok()?;
        self.principals_for_seat(&seat).into_iter().next()
    }

    pub(crate) fn has_persisted_inbox_card(&self, owner: &Principal, dedupe: &str) -> bool {
        self.persisted_inbox_dedupes
            .contains(&(owner.clone(), dedupe.to_owned()))
    }
}

fn normalize_sender(raw: &str) -> String {
    raw.trim().trim_start_matches('@').to_ascii_lowercase()
}

fn push_worker_failure_drafts(
    out: &mut Vec<(Principal, NotificationDraft)>,
    view: &HeraldView,
    wave: &WaveSlug,
    role: &RoleName,
    activity: &wave::Activity,
    seq: Seq,
) {
    let draft = match activity {
        wave::Activity::Refused { reason } => worker_refused_draft(wave, role, reason, seq),
        wave::Activity::Errored { error } => worker_stuck_draft(wave, role, error, seq),
        _ => return,
    };
    for op in view.operators_for_wave(wave) {
        out.push((op, draft.clone()));
    }
}

pub fn classify(entry: &Envelope, view: &HeraldView) -> Vec<(Principal, NotificationDraft)> {
    let mut out = Vec::new();

    for (wave, role, interaction_id, summary) in &view.last_effects.cleared_interactions {
        for op in view.operators_for_wave(wave) {
            out.push((
                op,
                NotificationDraft {
                    kind: NotifyKind::Interaction {
                        wave: wave.clone(),
                        role: role.clone(),
                        interaction: interaction_id.clone(),
                    },
                    title: format!("@{wave}/{role} interaction resolved"),
                    preview: snippet(summary, 160),
                    actions: Vec::new(),
                    dedupe: format!("interaction:{wave}:{role}:{interaction_id}"),
                },
            ));
        }
    }

    for (transport, down, detail) in &view.last_effects.transport_emits {
        let draft = if *down {
            transport_down_draft(*transport, detail.as_deref())
        } else {
            transport_recovered_draft(*transport)
        };
        for op in view.all_operators() {
            out.push((op, draft.clone()));
        }
    }

    for tr in &view.last_effects.mail_unrung_transitions {
        let draft = if tr.unread_count == 0 {
            mail_unrung_resolved_draft(&tr.seat)
        } else {
            mail_unrung_draft(&tr.seat, tr.unread_count, tr.oldest_at)
        };
        for op in view.all_operators() {
            out.push((op, draft.clone()));
        }
    }

    match (&entry.stream, &entry.event) {
        (StreamId::Room { room }, Event::Room(room::RoomEvent::Posted { body, mentions, .. })) => {
            match room {
                room::RoomId::Direct { pair } => {
                    let (a, b): (Principal, Principal) = pair.clone().into();
                    let mut recipients = BTreeSet::new();
                    for side in [a, b] {
                        match side {
                            Principal::Seat { seat } => {
                                recipients.extend(view.principals_for_seat(&seat));
                            }
                            other => {
                                recipients.insert(other);
                            }
                        }
                    }
                    for recipient in recipients {
                        if !recipient.same_actor(&entry.by)
                            && !matches!(recipient, Principal::System { .. })
                        {
                            out.push((
                                recipient,
                                NotificationDraft {
                                    kind: NotifyKind::DirectMessage {
                                        room: room.clone(),
                                        seq: entry.seq,
                                    },
                                    title: format!("Direct message from {}", entry.by),
                                    preview: snippet(body.as_str(), 160),
                                    actions: vec![mark_read_action(room, entry.seq)],
                                    dedupe: format!("dm:{}:{}", room_slug(room), entry.seq.0),
                                },
                            ));
                        }
                    }
                }
                room::RoomId::Channel { .. } => {
                    let is_system_post = matches!(entry.by, Principal::System { .. });
                    let mut recipients: BTreeSet<Principal> =
                        mentions.principals.iter().cloned().collect();
                    if mentions.all
                        && let Some(room_members) = view.members_of(room)
                    {
                        recipients.extend(room_members.iter().cloned());
                    }
                    recipients.retain(|p| {
                        p != &entry.by
                            && !matches!(p, Principal::System { .. })
                            && !(is_system_post && p.is_operator())
                    });
                    for recipient in recipients {
                        out.push((
                            recipient,
                            NotificationDraft {
                                kind: NotifyKind::Mention {
                                    room: room.clone(),
                                    seq: entry.seq,
                                },
                                title: format!("Mention from {} in {}", entry.by, room_label(room)),
                                preview: snippet(body.as_str(), 160),
                                actions: vec![mark_read_action(room, entry.seq)],
                                dedupe: format!("mention:{}:{}", room_slug(room), entry.seq.0),
                            },
                        ));
                    }
                }
            }
        }

        (StreamId::Wave { wave }, Event::Wave(ev)) => match ev {
            wave::WaveEvent::WorkerObserved { role, observation } => match observation {
                wave::Observation::Activity {
                    activity: wave::Activity::Blocked { interaction },
                    ..
                } => {
                    let actions = interaction_actions(wave, role, interaction);
                    for op in view.operators_for_wave(wave) {
                        out.push((
                            op,
                            NotificationDraft {
                                kind: NotifyKind::Interaction {
                                    wave: wave.clone(),
                                    role: role.clone(),
                                    interaction: interaction.id.clone(),
                                },
                                title: format!("@{wave}/{role} waiting on interaction"),
                                preview: snippet(&interaction.summary, 160),
                                actions: actions.clone(),
                                dedupe: format!("interaction:{wave}:{role}:{}", interaction.id),
                            },
                        ));
                    }
                }
                wave::Observation::Activity { activity, .. }
                    if matches!(
                        activity,
                        wave::Activity::Refused { .. } | wave::Activity::Errored { .. }
                    ) =>
                {
                    push_worker_failure_drafts(&mut out, view, wave, role, activity, entry.seq);
                }
                wave::Observation::SpawnFailed { error, .. } => {
                    let draft = worker_stuck_draft(wave, role, error, entry.seq);
                    for op in view.operators_for_wave(wave) {
                        out.push((op, draft.clone()));
                    }
                }
                wave::Observation::TurnsSuppressed { keys, .. } => {
                    if let Some(activity) = wave::failure_activity_from_suppression_keys(keys) {
                        push_worker_failure_drafts(
                            &mut out, view, wave, role, &activity, entry.seq,
                        );
                    }
                }
                wave::Observation::Spawned { .. }
                | wave::Observation::Activity { .. }
                | wave::Observation::RuntimeMeta { .. }
                | wave::Observation::Archived { .. } => {}
            },
            wave::WaveEvent::Finished { outcome } => {
                let detail = match outcome {
                    wave::WaveOutcome::Completed { summary } => summary.as_str(),
                    wave::WaveOutcome::Cancelled { reason }
                    | wave::WaveOutcome::Failed { reason } => reason.as_str(),
                };
                for op in view.operators_for_wave(wave) {
                    out.push((
                        op,
                        NotificationDraft {
                            kind: NotifyKind::WaveFinished { wave: wave.clone() },
                            title: format!("Wave {wave} finished"),
                            preview: snippet(detail, 160),
                            actions: Vec::new(),
                            dedupe: format!("wave-finished:{wave}"),
                        },
                    ));
                }
            }
            wave::WaveEvent::Started { .. }
            | wave::WaveEvent::WorkerRequested { .. }
            | wave::WaveEvent::Told { .. }
            | wave::WaveEvent::InteractionResolved { .. }
            | wave::WaveEvent::WorkerRetiring { .. } => {}
        },

        (StreamId::Board { board }, Event::Board(ev)) => match ev {
            board::BoardEvent::CardCreated { card } => {
                if let Some(assignee) = &card.assignee
                    && let Some(to) = view.principal_for_assignee(assignee.as_str())
                    && to != entry.by
                {
                    out.push((
                        to,
                        NotificationDraft {
                            kind: NotifyKind::CardAssigned {
                                card: board::CardRef {
                                    board: board.clone(),
                                    no: card.no,
                                    revision: card.revision,
                                },
                            },
                            title: format!("Card #{} assigned in {board}", card.no.0),
                            preview: snippet(card.title.as_str(), 160),
                            actions: Vec::new(),
                            dedupe: format!(
                                "card-assigned:{board}:{}:{}",
                                card.no.0, card.revision.0
                            ),
                        },
                    ));
                }
            }
            board::BoardEvent::CardPatched {
                no,
                revision,
                patch,
            } => {
                if let Some(board::Assign::To { who }) = &patch.assignee
                    && let Some(to) = view.principal_for_assignee(who.as_str())
                    && to != entry.by
                {
                    let preview = patch
                        .title
                        .as_ref()
                        .map_or_else(|| format!("Card #{}", no.0), |t| snippet(t.as_str(), 160));
                    out.push((
                        to,
                        NotificationDraft {
                            kind: NotifyKind::CardAssigned {
                                card: board::CardRef {
                                    board: board.clone(),
                                    no: *no,
                                    revision: *revision,
                                },
                            },
                            title: format!("Card #{} assigned in {board}", no.0),
                            preview,
                            actions: Vec::new(),
                            dedupe: format!("card-assigned:{board}:{}:{}", no.0, revision.0),
                        },
                    ));
                }
            }
            board::BoardEvent::Opened { .. } | board::BoardEvent::CardArchived { .. } => {}
        },

        (StreamId::Mail, Event::Mail(ev)) => match ev {
            mail::MailEvent::Banked { letter, .. } => {
                if let Ok(seat) = SeatName::parse(&letter.item.to) {
                    let ack_action = NotifyAction {
                        label: "Acknowledge letter".into(),
                        key: Some('k'),
                        run: Box::new(WireCommand::MailAck(mail::MailAck::for_path_and_sha(
                            letter.path.clone(),
                            letter.sha256.clone(),
                        ))),
                    };
                    let preview = letter
                        .item
                        .label
                        .as_deref()
                        .map_or_else(|| letter.path.display().to_string(), |l| snippet(l, 160));
                    for to in view.principals_for_seat(&seat) {
                        out.push((
                            to,
                            NotificationDraft {
                                kind: NotifyKind::LetterBanked {
                                    letter: letter.clone(),
                                },
                                title: format!("Letter banked from {}", letter.item.from),
                                preview: preview.clone(),
                                actions: vec![ack_action.clone()],
                                dedupe: format!("letter-banked:{}", letter.wake_id.0),
                            },
                        ));
                    }
                }
            }
            mail::MailEvent::Projected { item } => {
                if item.state != "acked"
                    && let Ok(seat) = SeatName::parse(&item.to)
                {
                    let ack_action = NotifyAction {
                        label: "Acknowledge letter".into(),
                        key: Some('k'),
                        run: Box::new(WireCommand::MailAck(mail::MailAck::for_path_and_sha(
                            item.reference.path.clone(),
                            item.reference.sha256.clone(),
                        ))),
                    };
                    let preview = item
                        .label
                        .as_deref()
                        .map_or_else(|| item.id.clone(), |l| snippet(l, 160));
                    for to in view.principals_for_seat(&seat) {
                        out.push((
                            to,
                            NotificationDraft {
                                kind: NotifyKind::Mail { item: item.clone() },
                                title: format!("Mail from {}", item.from),
                                preview: preview.clone(),
                                actions: vec![ack_action.clone()],
                                dedupe: format!("mail:{}:{}", item.id, item.reference.sha256),
                            },
                        ));
                    }
                }
            }
            mail::MailEvent::BellRang { .. }
            | mail::MailEvent::Acked { .. }
            | mail::MailEvent::MessageCommitted { .. }
            | mail::MailEvent::RecipientsAdded { .. }
            | mail::MailEvent::PathHeadUpdated { .. }
            | mail::MailEvent::RingDispatched { .. }
            | mail::MailEvent::RingAttempted { .. }
            | mail::MailEvent::DeliveryFailed { .. }
            | mail::MailEvent::DeliveryFailureReconciled { .. } => {}
        },

        _ => {}
    }

    out
}
