//! Pure BB turn-suppression, failure-ticket, and per-worker tracking state machine.

use crate::mirror::is_bb_thread_id;
use rex_wave_api::wave::{Activity, PendingInteraction, SuppressionKey};
use rex_wave_api::*;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug)]
pub(crate) struct BbFailureTicket {
    pub(crate) id: u64,
    pub(crate) baseline_seq: u64,
    pub(crate) min_match_seq: u64,
    pub(crate) max_first_seq: Option<u64>,
    pub(crate) turns_started_after: usize,
    pub(crate) saved_in_journal: bool,
    pub(crate) saved_outcome_key: Option<SuppressionKey>,
    pub(crate) activity: Option<Activity>,
    pub(crate) host_seq: Option<u64>,
    pub(crate) needs_activity_commit: bool,
}

pub(crate) type PendingFailure = (Activity, Option<u64>, Option<u64>);
pub(crate) type PendingArchiveKey = (WaveSlug, RoleName, u32, BbThreadId);

/// Merges an incoming terminal failure `(act, seq, host_seq)` into `slot`,
/// preserving any existing safety refusal over a generic error while keeping
/// the maximum sequence floor and first available host sequence.
pub(crate) fn merge_pending_failure(
    slot: &mut Option<PendingFailure>,
    act: Activity,
    seq: Option<u64>,
    host_seq: Option<u64>,
) {
    if slot
        .as_ref()
        .is_some_and(|(cur, _, _)| cur.blocks_downgrade_by(&act))
    {
        if let Some((_, prev_seq, prev_hs)) = slot {
            if let Some(s) = seq {
                *prev_seq = Some(prev_seq.map_or(s, |a| a.max(s)));
            }
            if prev_hs.is_none() {
                *prev_hs = host_seq;
            }
        }
        return;
    }
    let merged_seq = match (slot.as_ref().and_then(|(_, s, _)| *s), seq) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (None, b) => b,
        (a, None) => a,
    };
    let merged_hseq = host_seq.or_else(|| slot.as_ref().and_then(|(_, _, hs)| *hs));
    *slot = Some((act, merged_seq, merged_hseq));
}

pub(crate) fn is_bb_idle_boundary_key(key: &SuppressionKey) -> bool {
    matches!(key, SuppressionKey::Host { key } if key.starts_with("fi:"))
}

pub(crate) fn format_bb_ticket_key(
    id: u64,
    baseline_seq: u64,
    min_match_seq: u64,
    max_first_seq: Option<u64>,
) -> SuppressionKey {
    let raw = if let Some(mf) = max_first_seq.filter(|&n| n > 0) {
        format!("ft:{id}:{baseline_seq}:{min_match_seq}:{mf}")
    } else if min_match_seq > 0 {
        format!("ft:{id}:{baseline_seq}:{min_match_seq}")
    } else {
        format!("ft:{id}:{baseline_seq}")
    };
    SuppressionKey::FailureTicket { key: raw }
}

pub(crate) fn parse_bb_ticket_key(key: &SuppressionKey) -> Option<(u64, u64, u64, Option<u64>)> {
    let SuppressionKey::FailureTicket { key } = key else {
        return None;
    };
    let rest = key.strip_prefix("ft:")?;
    let mut parts = rest.split(':');
    let id = parts.next()?.parse::<u64>().ok().filter(|&n| n > 0)?;
    let base_str = parts.next()?;
    let min_match = match parts.next() {
        Some(m) => m.parse::<u64>().ok()?,
        None => 0,
    };
    let max_first = match parts.next() {
        Some(mf) => Some(mf.parse::<u64>().ok().filter(|&n| n > 0)?),
        None => None,
    };
    if parts.next().is_some() {
        return None;
    }
    if base_str == "any" {
        Some((id, 0, min_match, max_first))
    } else {
        let base = base_str.parse::<u64>().ok()?;
        Some((id, base, min_match, max_first))
    }
}

pub(crate) fn parse_bb_ticket_resolved_key(raw: &str) -> Option<(u64, u64)> {
    let rest = raw.strip_prefix("fr:")?;
    let (id_str, seq_str) = rest.split_once(':')?;
    let id = id_str.parse::<u64>().ok().filter(|&n| n > 0)?;
    let seq = seq_str.parse::<u64>().ok()?;
    Some((id, seq))
}

pub(crate) fn format_bb_failure_outcome_key(tag: &str, act: &Activity) -> Option<SuppressionKey> {
    match act {
        Activity::Refused { reason } => {
            let clean: String = reason.chars().take(512).collect();
            Some(SuppressionKey::refused(tag, clean))
        }
        Activity::Errored { error } => {
            let clean: String = error.chars().take(512).collect();
            Some(SuppressionKey::errored(tag, clean))
        }
        _ => None,
    }
}

pub(crate) fn parse_bb_failure_outcome_key(key: &SuppressionKey) -> Option<(&str, Activity)> {
    match key {
        SuppressionKey::Refused { tag, reason } => Some((
            tag.as_str(),
            Activity::Refused {
                reason: reason.clone(),
            },
        )),
        SuppressionKey::Errored { tag, error } => Some((
            tag.as_str(),
            Activity::Errored {
                error: error.clone(),
            },
        )),
        SuppressionKey::FailureTicket { .. } | SuppressionKey::Host { .. } => None,
    }
}

pub(crate) fn format_bb_segment_keys(
    start_seqs: &[u64],
    end_seq: Option<u64>,
    floor_seq: Option<u64>,
    failure: Option<&Activity>,
    consume_turn_started: bool,
) -> Vec<SuppressionKey> {
    let mut keys = Vec::new();
    for &s in start_seqs {
        if s > 0 {
            keys.push(SuppressionKey::host(format!("s{s}")));
        }
    }
    if let Some(e) = end_seq.filter(|&e| e > 0) {
        keys.push(SuppressionKey::host(format!("e{e}")));
    }
    if let Some(f) = floor_seq {
        keys.push(SuppressionKey::host(format!("f{f}")));
    }
    let tag_seq = floor_seq.or(end_seq).unwrap_or(0);
    if consume_turn_started {
        keys.push(SuppressionKey::host(format!("fa:s:{tag_seq}")));
    }
    if let Some(act) = failure
        && let Some(fk) = format_bb_failure_outcome_key(&format!("s{tag_seq}"), act)
    {
        keys.push(fk);
    }
    keys
}

#[derive(Clone, Debug, Default)]
pub(crate) struct HydratedSuppressionData {
    pub(crate) starts: BTreeSet<u64>,
    pub(crate) ends: BTreeSet<u64>,
    pub(crate) anchored_floor: Option<u64>,
    pub(crate) max_mirrored_end: u64,
    pub(crate) max_settled_seq: u64,
    pub(crate) last_activity_host_seq: u64,
    pub(crate) last_idle_host_seq: u64,
    pub(crate) hydrated_activity: Option<Activity>,
    pub(crate) turn_started_since_anchor: bool,
    pub(crate) idle_seen_since_anchor: bool,
    pub(crate) consumed_anchor_seqs: BTreeSet<u64>,
    pub(crate) last_consumed_anchor_seq: u64,
    pub(crate) max_idle_boundary_ticket_id: u64,
    pub(crate) unsaved_failure: Option<PendingFailure>,
    pub(crate) max_ticket_id: u64,
    pub(crate) resolved_ticket_ids: BTreeSet<u64>,
    pub(crate) open_tickets: Vec<BbFailureTicket>,
}

#[derive(Clone, Debug)]
pub(crate) struct FlushedSuppressionState {
    pub(crate) starts: BTreeSet<u64>,
    pub(crate) ends: BTreeSet<u64>,
    pub(crate) unsaved_failure: Option<PendingFailure>,
    pub(crate) anchored_failure_floor: Option<u64>,
    pub(crate) turn_started_since_anchor: bool,
    pub(crate) open_tickets: Vec<BbFailureTicket>,
}

pub(crate) fn merge_ticket_bounds(
    existing_min_match: u64,
    existing_max_first: Option<u64>,
    incoming_min_match: u64,
    incoming_max_first: Option<u64>,
) -> (u64, Option<u64>) {
    let merged_min = existing_min_match.max(incoming_min_match);
    if merged_min > 0 {
        (merged_min, None)
    } else {
        let merged_max_first = match (existing_max_first, incoming_max_first) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        (0, merged_max_first)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct TrackedWorker {
    pub(crate) attempt: u32,
    pub(crate) thread: Option<BbThreadId>,
    pub(crate) pre_spawn_workers: BTreeMap<BbThreadId, Box<TrackedWorker>>,
    pub(crate) foreign_bound: bool,
    pub(crate) retiring_or_terminal: bool,
    pub(crate) live: bool,
    pub(crate) activity: Activity,
    pub(crate) pending_interaction: Option<PendingInteraction>,
    pub(crate) last_seq: Option<u64>,
    pub(crate) feed_seq: Option<u64>,
    pub(crate) pending_mirror_since: Option<u64>,
    pub(crate) mirror_room_watermark: Seq,
    pub(crate) last_mirrored_end_seq: u64,
    pub(crate) last_settled_turn_seq: u64,
    pub(crate) last_mirrored_anchor: Option<String>,
    pub(crate) claimed_direct_posts: BTreeSet<Seq>,
    pub(crate) suppressed_start_seqs: BTreeSet<u64>,
    pub(crate) suppressed_end_seqs: BTreeSet<u64>,
    pub(crate) unsaved_suppressed_starts: BTreeSet<u64>,
    pub(crate) unsaved_suppressed_ends: BTreeSet<u64>,
    pub(crate) unsaved_floor: Option<u64>,
    pub(crate) unsaved_consumed_anchors: BTreeSet<u64>,
    pub(crate) unsaved_idle_anchor: Option<u64>,
    pub(crate) unsaved_idle_ticket_id: Option<u64>,
    pub(crate) unsaved_failure: Option<PendingFailure>,
    pub(crate) last_activity_host_seq: u64,
    pub(crate) last_idle_host_seq: u64,
    pub(crate) anchored_failure_floor: Option<u64>,
    pub(crate) turn_started_since_anchor: bool,
    pub(crate) idle_seen_since_anchor: bool,
    pub(crate) consumed_anchor_seqs: BTreeSet<u64>,
    pub(crate) last_consumed_anchor_seq: u64,
    pub(crate) max_idle_boundary_ticket_id: u64,
    pub(crate) next_ticket_id: u64,
    pub(crate) resolved_ticket_ids: BTreeSet<u64>,
    pub(crate) open_tickets: Vec<BbFailureTicket>,
    pub(crate) hydrated_suppressions: bool,
}

impl TrackedWorker {
    pub(crate) fn new_empty(
        attempt: u32,
        thread: Option<BbThreadId>,
        live: bool,
        activity: Activity,
    ) -> Self {
        let pending_interaction = match &activity {
            Activity::Blocked { interaction } => Some(interaction.clone()),
            _ => None,
        };
        TrackedWorker {
            attempt,
            thread,
            pre_spawn_workers: BTreeMap::new(),
            foreign_bound: false,
            retiring_or_terminal: false,
            live,
            activity,
            pending_interaction,
            last_seq: None,
            feed_seq: None,
            pending_mirror_since: None,
            mirror_room_watermark: Seq::ORIGIN,
            last_mirrored_end_seq: 0,
            last_settled_turn_seq: 0,
            last_mirrored_anchor: None,
            claimed_direct_posts: BTreeSet::new(),
            suppressed_start_seqs: BTreeSet::new(),
            suppressed_end_seqs: BTreeSet::new(),
            unsaved_suppressed_starts: BTreeSet::new(),
            unsaved_suppressed_ends: BTreeSet::new(),
            unsaved_floor: None,
            unsaved_consumed_anchors: BTreeSet::new(),
            unsaved_idle_anchor: None,
            unsaved_idle_ticket_id: None,
            unsaved_failure: None,
            last_activity_host_seq: 0,
            last_idle_host_seq: 0,
            anchored_failure_floor: None,
            turn_started_since_anchor: false,
            idle_seen_since_anchor: false,
            consumed_anchor_seqs: BTreeSet::new(),
            last_consumed_anchor_seq: 0,
            max_idle_boundary_ticket_id: 0,
            next_ticket_id: 1,
            resolved_ticket_ids: BTreeSet::new(),
            open_tickets: Vec::new(),
            hydrated_suppressions: false,
        }
    }

    pub(crate) fn get_for_thread(&self, thread: &BbThreadId) -> Option<&TrackedWorker> {
        if self.foreign_bound {
            return None;
        }
        if let Some(ref cur_th) = self.thread {
            (cur_th == thread).then_some(self)
        } else {
            self.pre_spawn_workers.get(thread).map(Box::as_ref)
        }
    }

    pub(crate) fn mut_for_thread_or_pre_spawn(
        &mut self,
        thread: &BbThreadId,
    ) -> Option<&mut TrackedWorker> {
        if self.foreign_bound {
            return None;
        }
        if self.thread.is_some() {
            if self.thread.as_ref() == Some(thread) {
                Some(self)
            } else {
                None
            }
        } else if is_bb_thread_id(thread) {
            let attempt = self.attempt;
            Some(
                self.pre_spawn_workers
                    .entry(thread.clone())
                    .or_insert_with(|| {
                        Box::new(TrackedWorker::new_empty(
                            attempt,
                            Some(thread.clone()),
                            false,
                            Activity::Working,
                        ))
                    })
                    .as_mut(),
            )
        } else {
            None
        }
    }

    pub(crate) fn promote_or_bind_thread(&mut self, attempt: u32, thread: BbThreadId, live: bool) {
        if self.thread.as_ref() == Some(&thread) {
            self.pre_spawn_workers.clear();
            self.attempt = attempt;
            self.foreign_bound = false;
            self.live = live;
            return;
        }
        if self.thread.is_none()
            && let Some(mut pre) = self.pre_spawn_workers.remove(&thread)
        {
            pre.attempt = attempt;
            pre.thread = Some(thread);
            pre.pre_spawn_workers.clear();
            pre.foreign_bound = false;
            pre.retiring_or_terminal = !live;
            pre.live = live;
            *self = *pre;
            return;
        }
        self.reset_for_new_thread();
        self.attempt = attempt;
        self.thread = Some(thread);
        self.foreign_bound = false;
        self.retiring_or_terminal = !live;
        self.live = live;
    }

    pub(crate) fn reset_for_new_thread(&mut self) {
        self.pre_spawn_workers.clear();
        self.last_seq = None;
        self.feed_seq = None;
        self.pending_mirror_since = None;
        self.mirror_room_watermark = Seq::ORIGIN;
        self.last_mirrored_end_seq = 0;
        self.last_settled_turn_seq = 0;
        self.last_mirrored_anchor = None;
        self.claimed_direct_posts.clear();
        self.suppressed_start_seqs.clear();
        self.suppressed_end_seqs.clear();
        self.unsaved_suppressed_starts.clear();
        self.unsaved_suppressed_ends.clear();
        self.unsaved_floor = None;
        self.unsaved_consumed_anchors.clear();
        self.unsaved_idle_anchor = None;
        self.unsaved_idle_ticket_id = None;
        self.unsaved_failure = None;
        self.last_activity_host_seq = 0;
        self.last_idle_host_seq = 0;
        self.anchored_failure_floor = None;
        self.turn_started_since_anchor = false;
        self.idle_seen_since_anchor = false;
        self.consumed_anchor_seqs.clear();
        self.last_consumed_anchor_seq = 0;
        self.max_idle_boundary_ticket_id = 0;
        self.next_ticket_id = 1;
        self.resolved_ticket_ids.clear();
        self.open_tickets.clear();
        self.hydrated_suppressions = false;
    }

    pub(crate) fn settled_seq_floor(&self) -> Option<u64> {
        let max_settled = [
            self.last_mirrored_end_seq,
            self.last_settled_turn_seq,
            self.anchored_failure_floor.unwrap_or(0),
            self.unsaved_floor.unwrap_or(0),
            self.suppressed_end_seqs.last().copied().unwrap_or(0),
            self.unsaved_suppressed_ends.last().copied().unwrap_or(0),
            self.suppressed_start_seqs.last().copied().unwrap_or(0),
            self.unsaved_suppressed_starts.last().copied().unwrap_or(0),
        ]
        .into_iter()
        .max()
        .unwrap_or(0);
        (max_settled > 0).then_some(max_settled)
    }

    pub(crate) fn fold_suppression_keys_with_seq(
        &mut self,
        keys: &[SuppressionKey],
        host_seq: Option<u64>,
    ) {
        for k in keys {
            self.fold_suppression_key_with_seq(k, host_seq);
        }
    }

    #[cfg(test)]
    pub(crate) fn fold_suppression_key(&mut self, k: &SuppressionKey) {
        self.fold_suppression_key_with_seq(k, None);
    }

    pub(crate) fn fold_suppression_key_with_seq(
        &mut self,
        key: &SuppressionKey,
        host_seq: Option<u64>,
    ) {
        let clean_hseq = host_seq.filter(|&s| s > 0);
        let stale_hseq = clean_hseq
            .is_some_and(|s| s <= self.last_activity_host_seq || s <= self.last_idle_host_seq);
        if let Some((id, base, min_match, max_first)) = parse_bb_ticket_key(key) {
            if id >= self.next_ticket_id {
                self.next_ticket_id = id + 1;
            }
            if !self.resolved_ticket_ids.contains(&id) {
                let boundary_crossed = id <= self.max_idle_boundary_ticket_id;
                if let Some(existing) = self.open_tickets.iter_mut().find(|t| t.id == id) {
                    let prev_shape = (
                        existing.baseline_seq,
                        existing.min_match_seq,
                        existing.max_first_seq,
                    );
                    let merged_base = existing.baseline_seq.max(base);
                    let (merged_min, merged_max_first) = merge_ticket_bounds(
                        existing.min_match_seq,
                        existing.max_first_seq,
                        min_match,
                        max_first,
                    );
                    let merged_shape = (merged_base, merged_min, merged_max_first);
                    let incoming_shape = (base, min_match, max_first);
                    existing.saved_in_journal = (existing.saved_in_journal
                        && prev_shape == merged_shape)
                        || incoming_shape == merged_shape;
                    existing.baseline_seq = merged_base;
                    existing.min_match_seq = merged_min;
                    existing.max_first_seq = merged_max_first;
                    if let Some(hs) = clean_hseq {
                        existing.host_seq = Some(existing.host_seq.map_or(hs, |p| p.max(hs)));
                    }
                    if boundary_crossed {
                        existing.turns_started_after = existing.turns_started_after.max(1);
                    }
                } else {
                    if !boundary_crossed && !stale_hseq {
                        self.turn_started_since_anchor = false;
                        self.idle_seen_since_anchor = false;
                        self.unsaved_idle_anchor = None;
                        self.unsaved_idle_ticket_id = None;
                    }
                    self.open_tickets.push(BbFailureTicket {
                        id,
                        baseline_seq: base,
                        min_match_seq: min_match,
                        max_first_seq: max_first,
                        turns_started_after: usize::from(boundary_crossed),
                        saved_in_journal: true,
                        saved_outcome_key: None,
                        activity: None,
                        host_seq: clean_hseq,
                        needs_activity_commit: false,
                    });
                    self.open_tickets.sort_by_key(|t| t.id);
                }
            }
            return;
        }
        if let Some((tag, act)) = parse_bb_failure_outcome_key(key) {
            if let Some(tid) = tag
                .strip_prefix('t')
                .and_then(|n| n.parse::<u64>().ok())
                .filter(|&n| n > 0)
            {
                if let Some(existing) = self.open_tickets.iter_mut().find(|t| t.id == tid) {
                    let preserve_refusal = existing
                        .activity
                        .as_ref()
                        .is_some_and(|cur| cur.blocks_downgrade_by(&act));
                    if !preserve_refusal {
                        existing.activity = Some(act);
                        existing.saved_outcome_key = Some(key.clone());
                        if let Some(hs) = clean_hseq {
                            existing.host_seq = Some(existing.host_seq.map_or(hs, |p| p.max(hs)));
                        }
                    } else if existing.host_seq.is_none() {
                        existing.host_seq = clean_hseq;
                    }
                    if !stale_hseq {
                        existing.needs_activity_commit = true;
                    }
                }
            } else if !stale_hseq {
                let fseq = tag
                    .strip_prefix('s')
                    .and_then(|n| n.parse::<u64>().ok())
                    .or(self.anchored_failure_floor);
                let preserve_refusal = self
                    .unsaved_failure
                    .as_ref()
                    .is_some_and(|(cur, _, _)| cur.blocks_downgrade_by(&act));
                if !preserve_refusal {
                    let prev_hs = self.unsaved_failure.as_ref().and_then(|(_, _, hs)| *hs);
                    self.unsaved_failure = Some((act, fseq, clean_hseq.or(prev_hs)));
                }
            }
            return;
        }
        let SuppressionKey::Host { key: k } = key else {
            return;
        };
        if let Some((id, res_seq)) = parse_bb_ticket_resolved_key(k) {
            if id >= self.next_ticket_id {
                self.next_ticket_id = id + 1;
            }
            for t in &self.open_tickets {
                if t.id == id
                    && t.needs_activity_commit
                    && let Some(ref act) = t.activity
                {
                    merge_pending_failure(
                        &mut self.unsaved_failure,
                        act.clone(),
                        Some(res_seq),
                        t.host_seq,
                    );
                }
            }
            self.resolved_ticket_ids.insert(id);
            self.open_tickets.retain(|t| t.id != id);
            if self.unsaved_idle_ticket_id == Some(id) && self.open_tickets.is_empty() {
                self.unsaved_idle_ticket_id = None;
            }
            self.anchored_failure_floor = Some(
                self.anchored_failure_floor
                    .map_or(res_seq, |a| a.max(res_seq)),
            );
            for rem in &mut self.open_tickets {
                if rem.id > id {
                    rem.baseline_seq = rem.baseline_seq.max(res_seq);
                }
            }
        } else if let Some(seq) = k.strip_prefix("fa:s:").and_then(|n| n.parse::<u64>().ok()) {
            self.unsaved_consumed_anchors.remove(&seq);
            if self.consumed_anchor_seqs.insert(seq) {
                self.last_consumed_anchor_seq = self.last_consumed_anchor_seq.max(seq);
                self.turn_started_since_anchor = false;
                self.idle_seen_since_anchor = false;
                self.unsaved_idle_anchor = None;
            }
        } else if let Some(tid) = k
            .strip_prefix("fi:t")
            .and_then(|n| n.parse::<u64>().ok())
            .filter(|&n| n > 0)
        {
            self.max_idle_boundary_ticket_id = self.max_idle_boundary_ticket_id.max(tid);
            for u in &mut self.open_tickets {
                if u.id <= tid {
                    u.turns_started_after = u.turns_started_after.max(1);
                }
            }
            if self.unsaved_idle_ticket_id.is_some_and(|u| u <= tid) {
                self.unsaved_idle_ticket_id = None;
            }
        } else if let Some(seq) = k.strip_prefix("fi:").and_then(|n| n.parse::<u64>().ok()) {
            if seq >= self.last_consumed_anchor_seq {
                self.idle_seen_since_anchor = true;
            }
            if self.unsaved_idle_anchor.is_some_and(|u| u <= seq) {
                self.unsaved_idle_anchor = None;
            }
        } else if let Some(f) = k.strip_prefix('f').and_then(|n| n.parse::<u64>().ok()) {
            if self.unsaved_floor.is_some_and(|uf| uf <= f) {
                self.unsaved_floor = None;
            }
            self.anchored_failure_floor = Some(self.anchored_failure_floor.map_or(f, |a| a.max(f)));
        } else if let Some(s) = k
            .strip_prefix('s')
            .and_then(|n| n.parse::<u64>().ok())
            .filter(|&n| n > 0)
        {
            self.unsaved_suppressed_starts.remove(&s);
            self.suppressed_start_seqs.insert(s);
        } else if let Some(e) = k
            .strip_prefix('e')
            .and_then(|n| n.parse::<u64>().ok())
            .filter(|&n| n > 0)
        {
            self.unsaved_suppressed_ends.remove(&e);
            self.suppressed_end_seqs.insert(e);
        }
    }

    pub(crate) fn allocate_or_merge_ticket(
        &mut self,
        bounds: (Option<u64>, u64, Option<u64>),
        activity: Activity,
        host_seq: Option<u64>,
        needs_activity_commit: bool,
    ) -> ((u64, u64, u64, Option<u64>), bool, bool) {
        let (baseline_override, min_match_seq, max_first_seq) = bounds;
        self.turn_started_since_anchor = false;
        self.idle_seen_since_anchor = false;
        self.unsaved_idle_anchor = None;
        self.unsaved_idle_ticket_id = None;
        let computed_base =
            baseline_override.unwrap_or_else(|| self.settled_seq_floor().unwrap_or(0));
        if let Some(last) = self.open_tickets.last_mut()
            && last.turns_started_after == 0
        {
            let prev_shape = (last.min_match_seq, last.max_first_seq);
            last.baseline_seq = last.baseline_seq.max(computed_base);
            let (merged_min, merged_max_first) = merge_ticket_bounds(
                last.min_match_seq,
                last.max_first_seq,
                min_match_seq,
                max_first_seq,
            );
            last.min_match_seq = merged_min;
            last.max_first_seq = merged_max_first;
            let preserve_refusal = last
                .activity
                .as_ref()
                .is_some_and(|cur| cur.blocks_downgrade_by(&activity));
            if !preserve_refusal {
                last.activity = Some(activity);
                if host_seq.is_some() {
                    last.host_seq = host_seq;
                }
            } else if last.host_seq.is_none() {
                last.host_seq = host_seq;
            }
            last.needs_activity_commit |= needs_activity_commit;
            let desired_outcome = last
                .activity
                .as_ref()
                .and_then(|a| format_bb_failure_outcome_key(&format!("t{}", last.id), a));
            let outcome_saved =
                desired_outcome.is_none() || last.saved_outcome_key == desired_outcome;
            let ticket_saved =
                last.saved_in_journal && (last.min_match_seq, last.max_first_seq) == prev_shape;
            if !ticket_saved {
                last.saved_in_journal = false;
            }
            let fallback = self.last_mirrored_end_seq.saturating_add(1);
            self.pending_mirror_since = Some(
                self.pending_mirror_since
                    .map_or(fallback, |prev| prev.min(fallback)),
            );
            return (
                (
                    last.id,
                    last.baseline_seq,
                    last.min_match_seq,
                    last.max_first_seq,
                ),
                ticket_saved,
                outcome_saved,
            );
        }
        let id = self.next_ticket_id;
        self.next_ticket_id = self.next_ticket_id.saturating_add(1);
        self.open_tickets.push(BbFailureTicket {
            id,
            baseline_seq: computed_base,
            min_match_seq,
            max_first_seq,
            turns_started_after: 0,
            saved_in_journal: false,
            saved_outcome_key: None,
            activity: Some(activity),
            host_seq,
            needs_activity_commit,
        });
        let fallback = self.last_mirrored_end_seq.saturating_add(1);
        self.pending_mirror_since = Some(
            self.pending_mirror_since
                .map_or(fallback, |prev| prev.min(fallback)),
        );
        (
            (id, computed_base, min_match_seq, max_first_seq),
            false,
            false,
        )
    }
}
