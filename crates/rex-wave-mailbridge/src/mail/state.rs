//! Deterministic in-memory `StreamId::Mail` projection (`MailState`).

use super::*;
use crate::acks::{letter_paths_match, normalize_letter_path, normalize_seat_token};
use crate::presence::{DeliveryStatus, PresenceState, format_delivery_status};
use rex_wave_api::mail::*;
use rex_wave_api::room::{RoomEvent, RoomId};
use rex_wave_api::*;
use rex_wave_store::Journal;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::{Path, PathBuf};

/// Original caller `--id` binding preserved independently of later `RecipientsAdded` events.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SendBinding {
    pub idem: IdemKey,
    pub by: Principal,
    pub orig_to: Vec<SeatName>,
    pub orig_cc: Vec<SeatName>,
}

/// One committed dissolved mail entry stored in [`MailState`].
#[derive(Clone, Debug)]
pub struct CommittedMailEntry {
    pub seq: Seq,
    pub committed_by: Principal,
    pub message: MailMessage,
    pub mutated_after_ack: bool,
    pub prior_ack_sha: Option<String>,
    pub send_bindings: Vec<SendBinding>,
    pub historical_audiences: Vec<(Vec<SeatName>, Vec<SeatName>)>,
}

impl CommittedMailEntry {
    /// Emits all provenance records needed to reconstruct this message's audience
    /// progression, author, flags, and every committed caller `--id` binding on rebuild.
    pub fn mirror_index_records(&self) -> Vec<MirrorIndexRecord> {
        let norm_path = normalize_letter_path(&self.message.path.to_string_lossy())
            .map(|n| n.canonical)
            .unwrap_or_else(|| self.message.path.to_string_lossy().into_owned());
        let default_send_by = (self.message.origin == MailOrigin::Send
            || !self.send_bindings.is_empty())
        .then(|| self.committed_by.clone());

        let mut records = Vec::new();
        let mut covered_audiences: Vec<(Vec<SeatName>, Vec<SeatName>)> = Vec::new();

        for b in &self.send_bindings {
            records.push(MirrorIndexRecord {
                schema: 1,
                sha256: self.message.sha256.clone(),
                path: norm_path.clone(),
                to: b.orig_to.clone(),
                cc: b.orig_cc.clone(),
                created_at_ms: self.message.created_at.0,
                mutated_after_ack: self.mutated_after_ack,
                prior_ack_sha: self.prior_ack_sha.clone(),
                origin: self.message.origin,
                send_idem: Some(b.idem.clone()),
                send_by: Some(b.by.clone()),
            });
            let pair = (b.orig_to.clone(), b.orig_cc.clone());
            if !covered_audiences.contains(&pair) {
                covered_audiences.push(pair);
            }
        }

        let mut all_audiences = self.historical_audiences.clone();
        let final_pair = (self.message.to.clone(), self.message.cc.clone());
        if !all_audiences.contains(&final_pair) {
            all_audiences.push(final_pair);
        }

        for (aud_to, aud_cc) in all_audiences {
            let pair = (aud_to.clone(), aud_cc.clone());
            if covered_audiences.contains(&pair) {
                continue;
            }
            covered_audiences.push(pair);
            records.push(MirrorIndexRecord {
                schema: 1,
                sha256: self.message.sha256.clone(),
                path: norm_path.clone(),
                to: aud_to,
                cc: aud_cc,
                created_at_ms: self.message.created_at.0,
                mutated_after_ack: self.mutated_after_ack,
                prior_ack_sha: self.prior_ack_sha.clone(),
                origin: self.message.origin,
                send_idem: None,
                send_by: default_send_by.clone(),
            });
        }

        if records.is_empty() {
            records.push(MirrorIndexRecord {
                schema: 1,
                sha256: self.message.sha256.clone(),
                path: norm_path,
                to: self.message.to.clone(),
                cc: self.message.cc.clone(),
                created_at_ms: self.message.created_at.0,
                mutated_after_ack: self.mutated_after_ack,
                prior_ack_sha: self.prior_ack_sha.clone(),
                origin: self.message.origin,
                send_idem: None,
                send_by: default_send_by,
            });
        }
        records
    }
}

/// Resolution of an ACK target against [`MailState`], allowing authorization
/// checks to run strictly BEFORE conflict or ambiguity details are returned.
#[derive(Clone, Debug)]
pub enum AckTargetResolution {
    Found {
        entry: CommittedMailEntry,
        expected_sha_mismatch: Option<Sha256Hex>,
        path_mismatch: Option<PathBuf>,
    },
    AmbiguousPath {
        raw_path: PathBuf,
        candidates: Vec<CommittedMailEntry>,
    },
    NotDissolved,
}

/// Append-only mirror provenance row stored in `<mirror>/state/mail-index.jsonl`
/// so offline `rebuild` reproduces 100% of recipients, historical paths,
/// `mutated_after_ack` flags, `created_at` ms, `origin`, and caller `--id` keys.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MirrorIndexRecord {
    pub schema: u8,
    pub sha256: Sha256Hex,
    pub path: String,
    pub to: Vec<SeatName>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cc: Vec<SeatName>,
    pub created_at_ms: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub mutated_after_ack: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prior_ack_sha: Option<String>,
    #[serde(default)]
    pub origin: MailOrigin,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub send_idem: Option<IdemKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub send_by: Option<Principal>,
}

/// One committed ACK record stored in [`MailState`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommittedAckRecord {
    pub seq: Seq,
    pub seat: SeatName,
    pub sha256: Sha256Hex,
    pub path: PathBuf,
    pub note: Option<String>,
    pub at: UnixMs,
}

const MAX_STORED_DELIVERY_FAILURES: usize = 200;

/// Pre-dispatch courier claim folded from `MailEvent::RingDispatched` and cleared by
/// `MailEvent::RingAttempted` (`NoDoubleRing` crash recovery).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InflightRingDispatch {
    pub dispatch_id: String,
    pub courier: String,
    pub seat: SeatName,
    pub machine_id: String,
    pub incarnation_id: Option<IncarnationId>,
    pub expected_epoch: Option<u64>,
    pub sha256s: Vec<Sha256Hex>,
    pub is_canary: bool,
    pub at: UnixMs,
}

/// Durable retry counter and timestamp folded from `MailEvent::RingAttempted` so
/// exponential backoff and `MaxTries` survive daemon restarts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeferAttemptRecord {
    pub tries: u32,
    pub last_at: UnixMs,
}

/// Deterministic in-memory projection of `StreamId::Mail` used by `MailBridge`,
/// startup `reconcile`, offline `rebuild`, `CourierHub`, and conformance checks.
#[derive(Clone, Debug, Default)]
pub struct MailState {
    pub messages: BTreeMap<Sha256Hex, CommittedMailEntry>,
    pub by_path: BTreeMap<String, Vec<Sha256Hex>>,
    pub current_by_path: BTreeMap<String, Sha256Hex>,
    pub by_id: BTreeMap<String, Sha256Hex>,
    pub by_send_idem: BTreeMap<IdemKey, Sha256Hex>,
    pub acked: BTreeSet<(SeatName, Sha256Hex)>,
    pub ack_records: BTreeMap<(SeatName, Sha256Hex), CommittedAckRecord>,
    pub acks_by_path: BTreeMap<String, Vec<(SeatName, Sha256Hex)>>,
    pub acks_by_basename: BTreeMap<String, Vec<(SeatName, Sha256Hex)>>,
    pub acked_shas: BTreeSet<Sha256Hex>,
    pub flagged_shas: BTreeSet<Sha256Hex>,
    pub room_post_seqs: BTreeMap<(RoomId, Sha256Hex), Seq>,
    pub failed_room_projections: HashSet<(RoomId, Sha256Hex)>,
    pub seen_wakes: HashSet<WakeId>,
    /// Unfinished pre-dispatch courier claims keyed by `dispatch_id`.
    pub inflight_dispatches: BTreeMap<String, InflightRingDispatch>,
    /// `(seat, sha256)` pairs already rung (`Rung` or `Unknown` both count as rung
    /// per `MailMachines.tla` `NoDoubleRing`).
    pub rung_keys: BTreeSet<(SeatName, Sha256Hex)>,
    /// Unscoped `(seat, sha256) -> expected_epoch` failures recorded while no live route existed.
    pub failed_keys: BTreeMap<(SeatName, Sha256Hex), Option<u64>>,
    /// Incarnation- and epoch-scoped `(seat, incarnation_id, expected_epoch, sha256)` failures
    /// so a refusal or give-up on a dead session never suppresses delivery on a later rebound
    /// session or a reconnected session reusing the same `incarnation_id` under a fresh epoch.
    pub failed_incarnation_keys: BTreeSet<(SeatName, IncarnationId, Option<u64>, Sha256Hex)>,
    /// Durable per-`(seat, sha256)` deferral retry state (`tries`, `last_at`) on live routes.
    pub defer_state: BTreeMap<(SeatName, Sha256Hex), DeferAttemptRecord>,
    /// Durable per-`(seat, sha256)` retry state while waiting for a confirmed live route (`MailHub.Defer`).
    pub no_route_defer_state: BTreeMap<(SeatName, Sha256Hex), DeferAttemptRecord>,
    /// Durable per-`(seat, incarnation_id)` canary retry state (`tries`, `last_at`) for
    /// `Deferred` or `Unknown` canary rings.
    pub canary_defer_state: BTreeMap<(SeatName, IncarnationId), DeferAttemptRecord>,
    /// `(seat, incarnation_id)` pairs whose canary was cleanly delivered (`Rung`).
    pub canary_rung_incarnations: BTreeSet<(SeatName, IncarnationId)>,
    /// Live per-courier delivery counters & degradation state.
    pub courier_stats: BTreeMap<String, CourierCounterState>,
    /// Uncapped map of outstanding `DeliveryFailed` entries awaiting durable follow-up
    /// reconciliation (`PresenceExpire` + `MailSend` + `InboxRaise`).
    pub unreconciled_failures: BTreeMap<Seq, MailDeliveryFailure>,
    /// Recent loud delivery failures (`refused`, `give_up`, `adapter_degraded`) capped for UI display.
    pub delivery_failures: Vec<MailDeliveryFailure>,
}

fn derive_ack_seat(
    env: &Envelope,
    path: &Path,
    explicit_seat: Option<&SeatName>,
) -> Option<SeatName> {
    if let Some(s) = explicit_seat {
        return Some(s.clone());
    }
    if let Some(norm) = normalize_letter_path(&path.to_string_lossy())
        && let Some((first, _)) = norm.canonical.split_once('/')
        && let Some(raw_seat) = first.strip_prefix("to-")
        && let Ok(seat) = SeatName::parse(raw_seat)
    {
        return Some(seat);
    }
    match &env.by {
        Principal::Operator { seat } | Principal::Seat { seat } => Some(seat.clone()),
        _ => None,
    }
}

impl MailState {
    /// Replays all `StreamId::Mail` entries from `journal` into a fresh [`MailState`],
    /// and hydrates `room_post_seqs` from durable `StreamId::Room` posts (`mail:<sha256>`).
    pub fn from_journal(journal: &Journal) -> Result<Self, ApiError> {
        let mut state = Self::default();
        let mut after = Seq::ORIGIN;
        loop {
            let page = journal
                .read(&StreamId::Mail, after, 512)
                .map_err(|e| ApiError::Internal(e.to_string()))?;
            if page.is_empty() {
                break;
            }
            for env in &page {
                after = env.seq;
                state.apply(env);
            }
        }
        state.hydrate_room_posts(journal)?;
        Ok(state)
    }

    pub fn hydrate_room_posts(&mut self, journal: &Journal) -> Result<(), ApiError> {
        let mut referenced_rooms: BTreeSet<RoomId> = BTreeSet::new();
        for e in self.messages.values() {
            if let Some(ref room) = e.message.room {
                referenced_rooms.insert(room.clone());
            }
            for (aud_to, aud_cc) in &e.historical_audiences {
                if let Some(room) = derive_mail_room(
                    &e.message.from,
                    aud_to,
                    aud_cc,
                    e.message.topic.as_deref(),
                    &e.message.subject,
                    &e.message.sha256,
                ) {
                    referenced_rooms.insert(room);
                }
            }
        }
        for room in referenced_rooms {
            let stream = StreamId::Room { room: room.clone() };
            let mut after = Seq::ORIGIN;
            loop {
                let page = journal
                    .read(&stream, after, 512)
                    .map_err(|e| ApiError::Internal(e.to_string()))?;
                if page.is_empty() {
                    break;
                }
                for env in &page {
                    after = env.seq;
                    if let Event::Room(RoomEvent::Posted {
                        idem: Some(idem), ..
                    }) = &env.event
                        && let Some(hex) = idem.as_str().strip_prefix("mail:")
                        && let Ok(sha) = Sha256Hex::parse(hex)
                    {
                        self.room_post_seqs.insert((room.clone(), sha), env.seq);
                    }
                }
            }
        }
        Ok(())
    }

    pub fn apply(&mut self, env: &Envelope) {
        if env.stream != StreamId::Mail {
            return;
        }
        match &env.event {
            Event::Mail(MailEvent::Banked { letter, .. }) => {
                self.seen_wakes.insert(letter.wake_id.clone());
            }
            Event::Mail(MailEvent::Projected { item }) => {
                let path_str = item.reference.path.to_string_lossy();
                if let Ok(seat) = SeatName::parse(&item.to)
                    && let Some((box_name, file_name)) = path_str.rsplit_once('/')
                {
                    self.seen_wakes.insert(crate::wake_id(
                        &seat,
                        box_name,
                        file_name,
                        &item.reference.sha256,
                    ));
                }
            }
            Event::Mail(MailEvent::MessageCommitted {
                message,
                mutated_after_ack,
                prior_ack_sha,
                send_idem,
            }) => {
                let sha = message.sha256.clone();
                if let Some(norm) = normalize_letter_path(&message.path.to_string_lossy()) {
                    let list = self.by_path.entry(norm.canonical.clone()).or_default();
                    if !list.contains(&sha) {
                        list.push(sha.clone());
                    }
                    if !message.path.starts_with("objects") {
                        self.current_by_path.insert(norm.canonical, sha.clone());
                    }
                }
                if !message.id.is_empty() {
                    self.by_id
                        .entry(message.id.clone())
                        .or_insert_with(|| sha.clone());
                }
                if let Some(idem) = send_idem {
                    self.by_send_idem
                        .entry(idem.clone())
                        .or_insert_with(|| sha.clone());
                }
                if *mutated_after_ack {
                    self.flagged_shas.insert(sha.clone());
                }
                let entry = self
                    .messages
                    .entry(sha)
                    .or_insert_with(|| CommittedMailEntry {
                        seq: env.seq,
                        committed_by: env.by.clone(),
                        message: (**message).clone(),
                        mutated_after_ack: *mutated_after_ack,
                        prior_ack_sha: prior_ack_sha.clone(),
                        send_bindings: Vec::new(),
                        historical_audiences: vec![(message.to.clone(), message.cc.clone())],
                    });
                let aud_pair = (message.to.clone(), message.cc.clone());
                if !entry.historical_audiences.contains(&aud_pair) {
                    entry.historical_audiences.push(aud_pair);
                }
                if let Some(idem) = send_idem
                    && !entry.send_bindings.iter().any(|b| &b.idem == idem)
                {
                    entry.send_bindings.push(SendBinding {
                        idem: idem.clone(),
                        by: env.by.clone(),
                        orig_to: message.to.clone(),
                        orig_cc: message.cc.clone(),
                    });
                }
            }
            Event::Mail(MailEvent::RecipientsAdded { sha256, to }) => {
                if let Some(entry) = self.messages.get_mut(sha256) {
                    let mut changed = false;
                    for seat in to {
                        if !entry.message.to.contains(seat) && !entry.message.cc.contains(seat) {
                            entry.message.to.push(seat.clone());
                            changed = true;
                        }
                    }
                    if changed {
                        let aud_pair = (entry.message.to.clone(), entry.message.cc.clone());
                        if !entry.historical_audiences.contains(&aud_pair) {
                            entry.historical_audiences.push(aud_pair);
                        }
                        entry.message.room = derive_mail_room(
                            &entry.message.from,
                            &entry.message.to,
                            &entry.message.cc,
                            entry.message.topic.as_deref(),
                            &entry.message.subject,
                            &entry.message.sha256,
                        );
                    }
                }
            }
            Event::Mail(MailEvent::PathHeadUpdated { path, sha256 }) => {
                if let Some(norm) = normalize_letter_path(&path.to_string_lossy()) {
                    let list = self.by_path.entry(norm.canonical.clone()).or_default();
                    if !list.contains(sha256) {
                        list.push(sha256.clone());
                    }
                    self.current_by_path.insert(norm.canonical, sha256.clone());
                }
            }
            Event::Mail(MailEvent::Acked {
                path,
                sha256,
                seat,
                note,
            }) => {
                if let Some(acker) = derive_ack_seat(env, path, seat.as_ref()) {
                    let key = (acker.clone(), sha256.clone());
                    self.acked.insert(key.clone());
                    self.acked_shas.insert(sha256.clone());
                    self.defer_state.remove(&key);
                    self.no_route_defer_state.remove(&key);
                    self.ack_records
                        .entry(key.clone())
                        .or_insert_with(|| CommittedAckRecord {
                            seq: env.seq,
                            seat: acker.clone(),
                            sha256: sha256.clone(),
                            path: path.clone(),
                            note: note.clone(),
                            at: env.at,
                        });
                    if let Some(norm) = normalize_letter_path(&path.to_string_lossy()) {
                        let by_p = self.acks_by_path.entry(norm.canonical).or_default();
                        if !by_p.contains(&key) {
                            by_p.push(key.clone());
                        }
                        let by_b = self.acks_by_basename.entry(norm.basename).or_default();
                        if !by_b.contains(&key) {
                            by_b.push(key);
                        }
                    }
                }
            }
            Event::Mail(MailEvent::RingDispatched {
                dispatch_id,
                courier,
                seat,
                machine_id,
                incarnation_id,
                expected_epoch,
                sha256s,
                is_canary,
            }) => {
                self.inflight_dispatches.insert(
                    dispatch_id.clone(),
                    InflightRingDispatch {
                        dispatch_id: dispatch_id.clone(),
                        courier: courier.clone(),
                        seat: seat.clone(),
                        machine_id: machine_id.clone(),
                        incarnation_id: incarnation_id.clone(),
                        expected_epoch: *expected_epoch,
                        sha256s: sha256s.clone(),
                        is_canary: *is_canary,
                        at: env.at,
                    },
                );
            }
            Event::Mail(MailEvent::RingAttempted {
                dispatch_id,
                courier,
                seat,
                incarnation_id,
                sha256s,
                kind,
                pre_spawn,
                outcome,
                degraded_threshold,
                ..
            }) => {
                if let Some(did) = dispatch_id {
                    self.inflight_dispatches.remove(did);
                }
                let bump_defer = |map: &mut BTreeMap<(SeatName, Sha256Hex), DeferAttemptRecord>| {
                    for sha in sha256s {
                        let k = (seat.clone(), sha.clone());
                        let prev = map.get(&k).map_or(0, |r| r.tries);
                        map.insert(
                            k,
                            DeferAttemptRecord {
                                tries: prev.saturating_add(1),
                                last_at: env.at,
                            },
                        );
                    }
                };
                match kind {
                    RingKind::Canary => {
                        if let Some(inc) = incarnation_id {
                            let ckey = (seat.clone(), inc.clone());
                            match outcome {
                                CourierOutcome::Rung => {
                                    self.canary_rung_incarnations.insert(ckey.clone());
                                    self.canary_defer_state.remove(&ckey);
                                }
                                CourierOutcome::Refused => {
                                    self.canary_defer_state.remove(&ckey);
                                }
                                CourierOutcome::Deferred | CourierOutcome::Unknown => {
                                    let prev =
                                        self.canary_defer_state.get(&ckey).map_or(0, |r| r.tries);
                                    self.canary_defer_state.insert(
                                        ckey,
                                        DeferAttemptRecord {
                                            tries: prev.saturating_add(1),
                                            last_at: env.at,
                                        },
                                    );
                                }
                            }
                        }
                    }
                    RingKind::NoRoute => {
                        bump_defer(&mut self.no_route_defer_state);
                    }
                    RingKind::Mail => match (outcome, *pre_spawn) {
                        (CourierOutcome::Rung, _) | (CourierOutcome::Unknown, false) => {
                            for sha in sha256s {
                                let k = (seat.clone(), sha.clone());
                                self.rung_keys.insert(k.clone());
                                self.failed_keys.remove(&k);
                                self.defer_state.remove(&k);
                                self.no_route_defer_state.remove(&k);
                            }
                        }
                        // Pre-spawn setup errors never executed the adapter, so letters
                        // retain push eligibility while advancing bounded retry backoff.
                        (CourierOutcome::Deferred, _) | (CourierOutcome::Unknown, true) => {
                            bump_defer(&mut self.defer_state);
                        }
                        (CourierOutcome::Refused, _) => {
                            for sha in sha256s {
                                let k = (seat.clone(), sha.clone());
                                self.defer_state.remove(&k);
                                self.no_route_defer_state.remove(&k);
                            }
                        }
                    },
                }
                if !kind.is_no_route() {
                    let threshold =
                        degraded_threshold.unwrap_or(DEFAULT_COURIER_DEGRADED_THRESHOLD);
                    let stats = self.courier_stats.entry(courier.clone()).or_default();
                    let _ = stats.record_outcome(seat, *outcome, threshold);
                }
            }
            Event::Mail(MailEvent::DeliveryFailed {
                kind,
                courier,
                seat,
                incarnation_id,
                expected_epoch,
                is_canary,
                sha256s,
                sender_seat,
                hub_owner_seat,
                reason,
                detail,
            }) => {
                if matches!(
                    kind,
                    DeliveryFailureKind::Refused | DeliveryFailureKind::GiveUp
                ) {
                    if let Some(inc) = incarnation_id {
                        self.canary_defer_state.remove(&(seat.clone(), inc.clone()));
                        for sha in sha256s {
                            let k = (seat.clone(), sha.clone());
                            self.defer_state.remove(&k);
                            self.no_route_defer_state.remove(&k);
                            self.failed_incarnation_keys.insert((
                                seat.clone(),
                                inc.clone(),
                                *expected_epoch,
                                sha.clone(),
                            ));
                        }
                    } else {
                        for sha in sha256s {
                            let k = (seat.clone(), sha.clone());
                            self.defer_state.remove(&k);
                            self.no_route_defer_state.remove(&k);
                            self.failed_keys.insert(k, *expected_epoch);
                        }
                    }
                }
                if *kind == DeliveryFailureKind::AdapterDegraded {
                    self.courier_stats
                        .entry(courier.clone())
                        .or_default()
                        .mark_adapter_degraded();
                }
                let record = MailDeliveryFailure {
                    seq: env.seq,
                    at: env.at,
                    kind: *kind,
                    courier: courier.clone(),
                    seat: seat.clone(),
                    incarnation_id: incarnation_id.clone(),
                    expected_epoch: *expected_epoch,
                    is_canary: *is_canary,
                    sha256s: sha256s.clone(),
                    sender_seat: sender_seat.clone(),
                    hub_owner_seat: hub_owner_seat.clone(),
                    reason: reason.clone(),
                    detail: detail.clone(),
                };
                self.unreconciled_failures.insert(env.seq, record.clone());
                self.delivery_failures.push(record);
                if self.delivery_failures.len() > MAX_STORED_DELIVERY_FAILURES {
                    let drop_n = self.delivery_failures.len() - MAX_STORED_DELIVERY_FAILURES;
                    self.delivery_failures.drain(0..drop_n);
                }
            }
            Event::Mail(MailEvent::DeliveryFailureReconciled { failure_seq }) => {
                self.unreconciled_failures.remove(failure_seq);
            }
            Event::Mail(MailEvent::BellRang { .. }) => {}
            _ => {}
        }
    }

    /// `MailStore.tla` `IsEdit(m, acked)`: returns `Some(prior_ack_sha)` when
    /// `rel_path` already had an ACKed hash `m0 != candidate_sha` and `candidate_sha`
    /// is not itself already ACKed.
    pub fn is_edit_after_ack(&self, rel_path: &str, candidate_sha: &Sha256Hex) -> Option<String> {
        if self.acked_shas.contains(candidate_sha) {
            return None;
        }
        let norm = normalize_letter_path(rel_path)?;
        if let Some(entries) = self.acks_by_path.get(&norm.canonical) {
            for (_, prior) in entries {
                if prior != candidate_sha {
                    return Some(prior.as_str().to_owned());
                }
            }
        }
        if let Some(entries) = self.acks_by_basename.get(&norm.basename) {
            for (seat, prior) in entries {
                if prior != candidate_sha
                    && let Some(rec) = self.ack_records.get(&(seat.clone(), prior.clone()))
                    && letter_paths_match(&rec.path.to_string_lossy(), &norm.canonical)
                {
                    return Some(prior.as_str().to_owned());
                }
            }
        }
        None
    }

    /// Returns `true` when `sha` has already terminated (`Refused` or `GiveUp`) on
    /// `(incarnation_id, epoch)` (or globally when unscoped), leaving new rebound incarnations
    /// and reconnected epochs of the same `incarnation_id` free to receive unacked mail.
    pub fn is_failed_for_binding(
        &self,
        seat: &SeatName,
        incarnation_id: Option<&IncarnationId>,
        epoch: Option<u64>,
        sha: &Sha256Hex,
    ) -> bool {
        match incarnation_id {
            Some(inc) => {
                self.failed_incarnation_keys.contains(&(
                    seat.clone(),
                    inc.clone(),
                    None,
                    sha.clone(),
                )) || epoch.is_some_and(|ep| {
                    self.failed_incarnation_keys.contains(&(
                        seat.clone(),
                        inc.clone(),
                        Some(ep),
                        sha.clone(),
                    ))
                })
            }
            None => self.failed_keys.contains_key(&(seat.clone(), sha.clone())),
        }
    }

    pub fn is_failed_for_no_route(
        &self,
        seat: &SeatName,
        current_seat_epoch: u64,
        sha: &Sha256Hex,
    ) -> bool {
        self.failed_keys
            .get(&(seat.clone(), sha.clone()))
            .is_some_and(|ep| ep.is_none_or(|failed_ep| current_seat_epoch <= failed_ep))
            || self
                .failed_incarnation_keys
                .iter()
                .any(|(s, _, _, h)| s == seat && h == sha)
    }

    /// Returns `true` when an unfinished pre-dispatch claim currently owns `(seat, sha)`.
    pub fn has_inflight_for(&self, seat: &SeatName, sha: &Sha256Hex) -> bool {
        self.inflight_dispatches
            .values()
            .any(|d| !d.is_canary && &d.seat == seat && d.sha256s.contains(sha))
    }

    /// Returns the set of ringable (`db \ (acked ∪ flagged)`) message hashes for `seat`.
    pub fn ringable_for_seat(&self, seat: &SeatName) -> BTreeSet<Sha256Hex> {
        let mut out = BTreeSet::new();
        for (sha, entry) in &self.messages {
            let is_recipient = entry.message.to.contains(seat) || entry.message.cc.contains(seat);
            let is_self_copy = normalize_seat_token(&entry.message.from) == seat.as_str();
            if !is_recipient
                || is_self_copy
                || entry.mutated_after_ack
                || entry.message.receipt_only
                || self.acked.contains(&(seat.clone(), sha.clone()))
            {
                continue;
            }
            out.insert(sha.clone());
        }
        out
    }

    /// Returns all committed `sha256`s (`db` in `MailStore.tla`).
    pub fn db_set(&self) -> BTreeSet<Sha256Hex> {
        self.messages.keys().cloned().collect()
    }

    fn head_sha_for_canonical_path(&self, canon: &str) -> Option<&Sha256Hex> {
        self.current_by_path
            .get(canon)
            .or_else(|| self.by_path.get(canon).and_then(|shas| shas.last()))
    }

    /// Resolves the current (latest) revision at `path` or by exact `sha256`.
    pub fn lookup_target(
        &self,
        path: Option<&Path>,
        sha256: Option<&Sha256Hex>,
    ) -> Option<&CommittedMailEntry> {
        if let Some(sha) = sha256 {
            return self.messages.get(sha);
        }
        let p = path?;
        let norm = normalize_letter_path(&p.to_string_lossy())?;
        if let Some(head_sha) = self.head_sha_for_canonical_path(&norm.canonical) {
            return self.messages.get(head_sha);
        }
        let mut matched: Vec<&CommittedMailEntry> = Vec::new();
        for (p_key, shas) in &self.by_path {
            if letter_paths_match(p_key, &norm.canonical)
                && let Some(head_sha) = self.current_by_path.get(p_key).or_else(|| shas.last())
                && let Some(e) = self.messages.get(head_sha)
            {
                matched.push(e);
            }
        }
        (matched.len() == 1).then(|| matched[0])
    }

    /// Resolves an ACK target strictly to the exact `sha256` or the current
    /// on-disk revision at `path`, refusing ambiguous bare filenames and
    /// preserving candidate entries so recipient authorization runs FIRST.
    pub fn resolve_ack_target(
        &self,
        path: Option<&Path>,
        sha256: Option<&Sha256Hex>,
    ) -> AckTargetResolution {
        if let Some(sha) = sha256 {
            if let Some(entry) = self.messages.get(sha).cloned() {
                let path_mismatch = path.and_then(|p| {
                    (!letter_paths_match(
                        &entry.message.path.to_string_lossy(),
                        &p.to_string_lossy(),
                    ))
                    .then(|| p.to_path_buf())
                });
                return AckTargetResolution::Found {
                    entry,
                    expected_sha_mismatch: None,
                    path_mismatch,
                };
            }
            if let Some(p) = path {
                return match self.resolve_ack_target(Some(p), None) {
                    AckTargetResolution::Found { entry, .. } => AckTargetResolution::Found {
                        entry,
                        expected_sha_mismatch: Some(sha.clone()),
                        path_mismatch: None,
                    },
                    other => other,
                };
            }
            return AckTargetResolution::NotDissolved;
        }

        let Some(p) = path else {
            return AckTargetResolution::NotDissolved;
        };
        let Some(norm) = normalize_letter_path(&p.to_string_lossy()) else {
            return AckTargetResolution::NotDissolved;
        };
        if let Some(head_sha) = self.head_sha_for_canonical_path(&norm.canonical)
            && let Some(latest) = self.messages.get(head_sha).cloned()
        {
            return AckTargetResolution::Found {
                entry: latest,
                expected_sha_mismatch: None,
                path_mismatch: None,
            };
        }
        let mut candidates = Vec::new();
        for (p_key, shas) in &self.by_path {
            if letter_paths_match(p_key, &norm.canonical)
                && let Some(head_sha) = self.current_by_path.get(p_key).or_else(|| shas.last())
                && let Some(latest) = self.messages.get(head_sha).cloned()
            {
                candidates.push(latest);
            }
        }
        match candidates.len() {
            0 => AckTargetResolution::NotDissolved,
            1 => AckTargetResolution::Found {
                entry: candidates.remove(0),
                expected_sha_mismatch: None,
                path_mismatch: None,
            },
            _ => AckTargetResolution::AmbiguousPath {
                raw_path: p.to_path_buf(),
                candidates,
            },
        }
    }

    /// Builds a `MailSummary` for `entry` from `viewer_seat`'s perspective.
    pub fn summarize_for(
        &self,
        entry: &CommittedMailEntry,
        viewer_seat: Option<&SeatName>,
    ) -> MailSummary {
        let msg = &entry.message;
        let acked = match viewer_seat {
            Some(seat) => self.acked.contains(&(seat.clone(), msg.sha256.clone())),
            None => self.acked_shas.contains(&msg.sha256),
        };
        MailSummary {
            sha256: msg.sha256.clone(),
            sha16: msg.sha256.as_str()[..16].to_owned(),
            id: msg.id.clone(),
            from: msg.from.clone(),
            to: msg.to.clone(),
            cc: msg.cc.clone(),
            subject: msg.subject.clone(),
            path: msg.path.clone(),
            priority: msg.priority,
            topic: msg.topic.clone(),
            in_reply_to: msg.in_reply_to.clone(),
            created_at: msg.created_at,
            acked,
            mutated_after_ack: entry.mutated_after_ack,
            prior_ack_sha: entry.prior_ack_sha.clone(),
            receipt_only: msg.receipt_only,
            room: msg.room.clone(),
            snippet: mail_snippet(&msg.body, 160),
        }
    }

    /// Fast `mail check` projection for `seat`, including sender delivery notices
    /// when any recipient of an unacked letter previously sent by `seat` is
    /// unregistered, dormant, retired, or offline.
    pub fn check_for_seat(
        &self,
        seat: &SeatName,
        include_all: bool,
        limit: Option<u32>,
        presence: &PresenceState,
        now: UnixMs,
    ) -> MailCheckView {
        let cap = limit.unwrap_or(200).clamp(1, 1000) as usize;
        let mut all_for_seat: Vec<&CommittedMailEntry> = self
            .messages
            .values()
            .filter(|e| e.message.to.contains(seat) || e.message.cc.contains(seat))
            .collect();
        all_for_seat
            .sort_by(|a, b| (b.message.created_at, b.seq).cmp(&(a.message.created_at, a.seq)));

        let mut unread_count = 0usize;
        let mut filtered: Vec<MailSummary> = Vec::new();
        for entry in all_for_seat {
            let summary = self.summarize_for(entry, Some(seat));
            let is_self_copy = normalize_seat_token(&entry.message.from) == seat.as_str();
            let is_unread = !is_self_copy
                && !summary.acked
                && !summary.mutated_after_ack
                && !summary.receipt_only;
            if is_unread {
                unread_count += 1;
            }
            if include_all || is_unread {
                filtered.push(summary);
            }
        }
        let total_count = filtered.len();
        let truncated = total_count > cap;
        filtered.truncate(cap);

        let delivery_notices = self.sender_delivery_notices_for(seat, presence, now);

        MailCheckView {
            seat: seat.clone(),
            unread_count,
            total_count,
            truncated,
            messages: filtered,
            delivery_notices,
        }
    }

    /// Computes delivery notices for recipients of unacked letters sent by `sender`
    /// who are unregistered, dormant, retired, or offline in `presence`, plus any
    /// recorded loud courier delivery failures affecting `sender` (as original sender
    /// or as `hub_owner_seat`).
    pub fn sender_delivery_notices_for(
        &self,
        sender: &SeatName,
        presence: &PresenceState,
        now: UnixMs,
    ) -> Vec<MailDeliveryNotice> {
        let mut pending_recipients: BTreeSet<SeatName> = BTreeSet::new();
        for entry in self.messages.values() {
            if entry.mutated_after_ack || entry.message.receipt_only {
                continue;
            }
            if normalize_seat_token(&entry.message.from) != sender.as_str() {
                continue;
            }
            for recip in entry.message.to.iter().chain(entry.message.cc.iter()) {
                if recip == sender {
                    continue;
                }
                if !self
                    .acked
                    .contains(&(recip.clone(), entry.message.sha256.clone()))
                {
                    pending_recipients.insert(recip.clone());
                }
            }
        }
        let mut out = delivery_notices_for_seats(pending_recipients.iter(), presence, now);
        let mut seen_failures = BTreeSet::new();
        for failure in self.delivery_failures.iter().rev() {
            let relevant_as_sender = failure.sender_seat.as_ref() == Some(sender)
                && (failure.sha256s.is_empty()
                    || failure
                        .sha256s
                        .iter()
                        .any(|sha| !self.acked.contains(&(failure.seat.clone(), sha.clone()))));
            let relevant_as_owner = &failure.hub_owner_seat == sender;
            if !relevant_as_sender && !relevant_as_owner {
                continue;
            }
            let status = failure.kind.as_str().to_owned();
            let detail_suffix = failure
                .detail
                .as_deref()
                .filter(|d| !d.trim().is_empty())
                .map(|d| format!(" ({})", d.trim()))
                .unwrap_or_default();
            let notice = if failure.kind == DeliveryFailureKind::UnseatedRecipient {
                format!("letter banked, delivery failed for unseated recipient{detail_suffix}")
            } else {
                format!(
                    "delivery to @{} failed ({} via {}): {}{}",
                    failure.seat, status, failure.courier, failure.reason, detail_suffix
                )
            };
            if seen_failures.insert((failure.seat.clone(), status.clone(), notice.clone())) {
                out.push(MailDeliveryNotice {
                    seat: failure.seat.clone(),
                    status,
                    notice,
                });
            }
        }
        out
    }

    /// Combines discovered `couriers.d/` executable entries with live journal counters.
    pub fn courier_health_list(
        &self,
        discovered: &[(String, bool)],
    ) -> Vec<rex_wave_api::config::CourierHealthStatus> {
        let mut by_name: BTreeMap<String, rex_wave_api::config::CourierHealthStatus> =
            BTreeMap::new();
        for (name, executable) in discovered {
            by_name.insert(
                name.clone(),
                rex_wave_api::config::CourierHealthStatus {
                    name: name.clone(),
                    executable: *executable,
                    rung: 0,
                    unknown: 0,
                    refused: 0,
                    degraded: false,
                },
            );
        }
        for (name, stats) in &self.courier_stats {
            let entry = by_name.entry(name.clone()).or_insert_with(|| {
                rex_wave_api::config::CourierHealthStatus {
                    name: name.clone(),
                    executable: false,
                    rung: 0,
                    unknown: 0,
                    refused: 0,
                    degraded: false,
                }
            });
            entry.rung = stats.rung;
            entry.unknown = stats.unknown;
            entry.refused = stats.refused;
            entry.degraded = stats.degraded;
        }
        by_name.into_values().collect()
    }

    /// Returns the most recent loud delivery failures (newest first), bounded to `limit`.
    pub fn recent_failures(&self, limit: usize) -> Vec<MailDeliveryFailure> {
        self.delivery_failures
            .iter()
            .rev()
            .take(limit)
            .cloned()
            .collect()
    }

    /// Looks up the projected room `Seq` of a parent message referenced by
    /// `in_reply_to` (matching either a full `sha256`, `>= 8`-hex prefix, or `id`)
    /// without allocating intermediate lookup maps.
    pub fn resolve_parent_room_seq(&self, room: &RoomId, in_reply_to: &str) -> Option<Seq> {
        let trimmed = in_reply_to.trim();
        if trimmed.is_empty() {
            return None;
        }
        if let Ok(sha) = Sha256Hex::parse(trimmed.to_ascii_lowercase())
            && let Some(&seq) = self.room_post_seqs.get(&(room.clone(), sha))
        {
            return Some(seq);
        }
        if let Some(sha) = self.by_id.get(trimmed)
            && let Some(&seq) = self.room_post_seqs.get(&(room.clone(), sha.clone()))
        {
            return Some(seq);
        }
        let lower = trimmed.to_ascii_lowercase();
        if lower.len() >= 8 && lower.bytes().all(|b| b.is_ascii_hexdigit()) {
            for ((r, sha), &seq) in &self.room_post_seqs {
                if r == room && sha.as_str().starts_with(&lower) {
                    return Some(seq);
                }
            }
        }
        None
    }
}

/// Shared parent-reference resolver used identically by live [`MailState`] and
/// offline [`project_messages_to_journal_rooms_with_authors`]: resolves exact
/// 64-hex `sha256`, exact message `id`, or `>= 8`-hex `sha256` prefix.
pub fn resolve_parent_seq_in_maps(
    in_reply_to: &str,
    seq_by_sha: &BTreeMap<Sha256Hex, Seq>,
    seq_by_id: &BTreeMap<String, Seq>,
) -> Option<Seq> {
    let trimmed = in_reply_to.trim();
    if let Ok(sha) = Sha256Hex::parse(trimmed.to_ascii_lowercase())
        && let Some(&seq) = seq_by_sha.get(&sha)
    {
        return Some(seq);
    }
    if let Some(&seq) = seq_by_id.get(trimmed) {
        return Some(seq);
    }
    let lower = trimmed.to_ascii_lowercase();
    if lower.len() >= 8 && lower.bytes().all(|b| b.is_ascii_hexdigit()) {
        for (sha, &seq) in seq_by_sha {
            if sha.as_str().starts_with(&lower) {
                return Some(seq);
            }
        }
    }
    None
}

/// Evaluates presence delivery status for a set of recipient seats.
pub fn delivery_notices_for_seats<'a>(
    seats: impl IntoIterator<Item = &'a SeatName>,
    presence: &PresenceState,
    now: UnixMs,
) -> Vec<MailDeliveryNotice> {
    let mut out = Vec::new();
    let mut seen = BTreeSet::new();
    for seat in seats {
        if !seen.insert(seat.clone()) {
            continue;
        }
        if presence.house().is_operator_seat(seat.as_str()) {
            continue;
        }
        let unregistered = presence.seat(seat).is_none() && presence.bindings_for(seat).is_empty();
        match format_delivery_status(presence, seat, now) {
            DeliveryStatus::Live { .. } => {}
            DeliveryStatus::Dormant { notice, .. } => out.push(MailDeliveryNotice {
                seat: seat.clone(),
                status: "dormant".into(),
                notice,
            }),
            DeliveryStatus::Retired { notice, .. } => out.push(MailDeliveryNotice {
                seat: seat.clone(),
                status: "retired".into(),
                notice,
            }),
            DeliveryStatus::Offline { notice, .. } => out.push(MailDeliveryNotice {
                seat: seat.clone(),
                status: if unregistered {
                    "unregistered".into()
                } else {
                    "offline".into()
                },
                notice: if unregistered {
                    format!("recipient @{seat} is unregistered; banked in journal and will deliver on claim/bind")
                } else {
                    notice
                },
            }),
        }
    }
    out
}

pub fn mail_snippet(body: &str, max_chars: usize) -> String {
    let trimmed = body.trim();
    let mut out = String::new();
    let mut count = 0usize;
    let mut prev_ws = false;
    for ch in trimmed.chars() {
        if ch.is_control() || ch.is_whitespace() {
            if !prev_ws && !out.is_empty() {
                out.push(' ');
                count += 1;
                prev_ws = true;
            }
        } else {
            out.push(ch);
            count += 1;
            prev_ws = false;
        }
        if count >= max_chars {
            out.push('…');
            break;
        }
    }
    out
}
