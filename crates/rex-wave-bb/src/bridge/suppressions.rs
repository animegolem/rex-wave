//! BB durable turn-suppression commit, flush, ticket resolution, and journal hydration.

use super::BbBridge;
use crate::mirror::{extract_bb_turn_segments, is_bb_thread_id, is_segment_already_suppressed};
use crate::owner::{OwnerMsg, PendingUnsavedReply};
use crate::suppression::{
    BbFailureTicket, FlushedSuppressionState, HydratedSuppressionData, PendingFailure,
    TrackedWorker, format_bb_failure_outcome_key, format_bb_segment_keys, format_bb_ticket_key,
    is_bb_idle_boundary_key, merge_pending_failure,
};
use rex_wave_api::room::RoomEvent;
use rex_wave_api::wave::{Activity, Observation, SuppressionKey, WaveEvent};
use rex_wave_api::*;
use std::collections::BTreeSet;
use tokio::sync::oneshot;

impl BbBridge {
    pub(super) async fn commit_bb_suppression_keys(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        keys: Vec<SuppressionKey>,
    ) -> bool {
        self.commit_bb_suppression_keys_with_seq(wave, role, thread, None, keys)
            .await
    }

    pub(super) async fn commit_bb_suppression_keys_with_seq(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        host_seq: Option<u64>,
        keys: Vec<SuppressionKey>,
    ) -> bool {
        if keys.is_empty() {
            return true;
        }
        let mut committed = self
            .try_wave_observe(
                wave.clone(),
                role.clone(),
                Observation::turns_suppressed_with_seq(thread.clone(), host_seq, keys.clone()),
            )
            .await;
        if !committed {
            tokio::task::yield_now().await;
            committed = self
                .try_wave_observe(
                    wave.clone(),
                    role.clone(),
                    Observation::turns_suppressed_with_seq(thread.clone(), host_seq, keys),
                )
                .await;
        }
        committed
    }

    pub(super) async fn record_suppressed_bb_segment(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        bounds: (Vec<u64>, Option<u64>, Option<u64>),
        failure: Option<PendingFailure>,
        consume_turn_started: bool,
    ) -> bool {
        let (start_seqs, end_seq, floor_seq) = bounds;
        let failure_host_seq = failure.as_ref().and_then(|(_, _, hs)| *hs);
        let keys = format_bb_segment_keys(
            &start_seqs,
            end_seq,
            floor_seq,
            failure.as_ref().map(|(a, _, _)| a),
            consume_turn_started,
        );
        if !self
            .commit_bb_suppression_keys_with_seq(wave, role, thread, failure_host_seq, keys)
            .await
        {
            let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                start_seqs,
                end_seq,
                floor_seq,
                failure,
                consume_turn_started,
            });
            return false;
        }
        let _ = self.owner.send(OwnerMsg::SuppressTurn {
            wave: wave.clone(),
            role: role.clone(),
            thread: thread.clone(),
            start_seqs,
            end_seq,
            floor_seq,
            consume_turn_started,
        });
        true
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn commit_bb_failure_ticket(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        bounds: (Option<u64>, u64, Option<u64>),
        activity: Activity,
        host_seq: Option<u64>,
        check_live_before_activity: bool,
    ) {
        let (tx, rx) = oneshot::channel();
        let _ = self.owner.send(OwnerMsg::AllocateOrMergeTicket {
            wave: wave.clone(),
            role: role.clone(),
            thread: thread.clone(),
            bounds,
            activity: activity.clone(),
            host_seq,
            needs_activity_commit: true,
            reply: tx,
        });
        let Ok(((id, base, eff_min_match, eff_max_first), already_saved, outcome_already_saved)) =
            rx.await
        else {
            return;
        };
        let tkey = format_bb_ticket_key(id, base, eff_min_match, eff_max_first);
        let outcome_key = format_bb_failure_outcome_key(&format!("t{id}"), &activity);
        let mut unsaved_keys = Vec::new();
        if !already_saved {
            unsaved_keys.push(tkey);
        }
        if !outcome_already_saved && let Some(ref fk) = outcome_key {
            unsaved_keys.push(fk.clone());
        }
        let mut all_saved = unsaved_keys.is_empty();
        if !all_saved
            && self
                .commit_bb_suppression_keys_with_seq(
                    wave,
                    role,
                    thread,
                    host_seq,
                    unsaved_keys.clone(),
                )
                .await
        {
            all_saved = true;
            let mark_outcomes = outcome_key
                .as_ref()
                .map(|fk| vec![(id, fk.clone())])
                .unwrap_or_default();
            let _ = self.owner.send(OwnerMsg::MarkTicketSaved {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                ids: vec![id],
                outcome_keys: mark_outcomes,
            });
        }
        let can_observe_act =
            !check_live_before_activity || self.is_current_live_thread(wave, role, thread).await;
        if can_observe_act {
            let carry_keys = if all_saved { Vec::new() } else { unsaved_keys };
            let (obs_ok, obs_applied) = self
                .try_wave_observe_detailed(
                    wave.clone(),
                    role.clone(),
                    Observation::activity_with_seq_and_bounds(
                        activity,
                        thread.clone(),
                        host_seq,
                        (base > 0).then_some(base),
                        carry_keys.clone(),
                    ),
                )
                .await;
            if obs_ok && (carry_keys.is_empty() || obs_applied) {
                if !all_saved {
                    let mark_outcomes = outcome_key
                        .into_iter()
                        .map(|fk| (id, fk))
                        .collect::<Vec<_>>();
                    let _ = self.owner.send(OwnerMsg::MarkTicketSaved {
                        wave: wave.clone(),
                        role: role.clone(),
                        thread: thread.clone(),
                        ids: vec![id],
                        outcome_keys: mark_outcomes,
                    });
                }
                let _ = self.owner.send(OwnerMsg::MarkTicketActivityCommitted {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                });
            }
        }
    }

    pub(super) fn build_unsaved_suppression_batch(
        snap: &PendingUnsavedReply,
        extra_key: Option<&str>,
    ) -> (
        Vec<SuppressionKey>,
        Vec<u64>,
        Vec<u64>,
        Option<u64>,
        Vec<u64>,
        Vec<u64>,
        Vec<(u64, SuppressionKey)>,
        Option<(Activity, Option<u64>)>,
    ) {
        let mut batch_keys = Vec::new();
        let mut saved_starts = Vec::new();
        let mut saved_ends = Vec::new();
        let mut saved_floor = None;
        let mut saved_consumed = Vec::new();
        let mut mark_ids = Vec::new();
        let mut mark_outcomes = Vec::new();
        let mut pending_failure_act: Option<(Activity, Option<u64>)> =
            snap.failure.as_ref().map(|(a, _, hs)| (a.clone(), *hs));

        for &s in &snap.starts {
            if s > 0 {
                batch_keys.push(SuppressionKey::host(format!("s{s}")));
                saved_starts.push(s);
            }
        }
        for &e in &snap.ends {
            if e > 0 {
                batch_keys.push(SuppressionKey::host(format!("e{e}")));
                saved_ends.push(e);
            }
        }
        if let Some(f) = snap.floor {
            batch_keys.push(SuppressionKey::host(format!("f{f}")));
            saved_floor = Some(f);
            if let Some((ref act, _, _)) = snap.failure
                && let Some(fk) = format_bb_failure_outcome_key(&format!("s{f}"), act)
            {
                batch_keys.push(fk);
            }
        }
        for &ca in &snap.consumed_anchors {
            batch_keys.push(SuppressionKey::host(format!("fa:s:{ca}")));
            saved_consumed.push(ca);
        }
        let mut max_crossed_unsaved_tid: Option<u64> = None;
        for t in &snap.open_tickets {
            if (t.needs_activity_commit || !t.saved_in_journal)
                && let Some(ref act) = t.activity
            {
                let preserve_refusal = pending_failure_act
                    .as_ref()
                    .is_some_and(|(cur, _)| cur.blocks_downgrade_by(act));
                if !preserve_refusal {
                    let prev_hs = pending_failure_act.as_ref().and_then(|(_, hs)| *hs);
                    pending_failure_act = Some((act.clone(), t.host_seq.or(prev_hs)));
                } else if let Some((_, ref mut hs)) = pending_failure_act
                    && hs.is_none()
                {
                    *hs = t.host_seq;
                }
            }
            if snap.hydrated {
                if !t.saved_in_journal {
                    batch_keys.push(format_bb_ticket_key(
                        t.id,
                        t.baseline_seq,
                        t.min_match_seq,
                        t.max_first_seq,
                    ));
                    mark_ids.push(t.id);
                    if t.turns_started_after > 0 {
                        max_crossed_unsaved_tid =
                            Some(max_crossed_unsaved_tid.map_or(t.id, |prev| prev.max(t.id)));
                    }
                }
                if let Some(ref act) = t.activity
                    && let Some(fk) = format_bb_failure_outcome_key(&format!("t{}", t.id), act)
                    && t.saved_outcome_key.as_ref() != Some(&fk)
                {
                    batch_keys.push(fk.clone());
                    mark_outcomes.push((t.id, fk));
                }
            }
        }
        if snap.hydrated {
            let effective_idle_tid = match (snap.idle_ticket_id, max_crossed_unsaved_tid) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (Some(a), None) => Some(a),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            };
            if let Some(idle_tid) = effective_idle_tid {
                let k = SuppressionKey::host(format!("fi:t{idle_tid}"));
                if !batch_keys.contains(&k) {
                    batch_keys.push(k);
                }
            }
        }
        if let Some(idle_f) = snap.idle_anchor {
            let k = SuppressionKey::host(format!("fi:{idle_f}"));
            if !batch_keys.contains(&k) {
                batch_keys.push(k);
            }
        }
        if let Some(extra) = extra_key
            && (!extra.starts_with("fi:t") || snap.hydrated)
        {
            let k = SuppressionKey::host(extra);
            if !batch_keys.contains(&k) {
                batch_keys.push(k);
            }
        }
        (
            batch_keys,
            saved_starts,
            saved_ends,
            saved_floor,
            saved_consumed,
            mark_ids,
            mark_outcomes,
            pending_failure_act,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn mark_unsaved_batch_committed(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        saved_starts: Vec<u64>,
        saved_ends: Vec<u64>,
        saved_floor: Option<u64>,
        saved_consumed: Vec<u64>,
        mark_ids: Vec<u64>,
        mark_outcomes: Vec<(u64, SuppressionKey)>,
    ) {
        for e in saved_ends {
            let _ = self.owner.send(OwnerMsg::SuppressTurn {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                start_seqs: Vec::new(),
                end_seq: Some(e),
                floor_seq: None,
                consume_turn_started: false,
            });
        }
        if !saved_starts.is_empty() || saved_floor.is_some() {
            let _ = self.owner.send(OwnerMsg::SuppressTurn {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                start_seqs: saved_starts,
                end_seq: None,
                floor_seq: saved_floor,
                consume_turn_started: false,
            });
        }
        for ca in saved_consumed {
            let _ = self.owner.send(OwnerMsg::SuppressTurn {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                start_seqs: Vec::new(),
                end_seq: None,
                floor_seq: Some(ca),
                consume_turn_started: true,
            });
        }
        if !mark_ids.is_empty() || !mark_outcomes.is_empty() {
            let _ = self.owner.send(OwnerMsg::MarkTicketSaved {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                ids: mark_ids,
                outcome_keys: mark_outcomes,
            });
        }
    }

    pub(super) async fn record_post_failure_idle_boundary(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        floor_hint: Option<u64>,
    ) {
        let _ = self
            .ensure_bb_journal_suppressions_hydrated(wave, role, thread)
            .await;
        let (tx, rx) = oneshot::channel();
        let _ = self.owner.send(OwnerMsg::NoteIdleWhileAnchored {
            wave: wave.clone(),
            role: role.clone(),
            thread: thread.clone(),
            floor_seq: floor_hint,
            ticket_id: None,
            saved: false,
            reply: Some(tx),
        });
        let Ok(Some(fi_key)) = rx.await else {
            return;
        };
        if self
            .flush_and_hydrate_bb_suppressions(wave, role, thread)
            .await
            .is_some()
        {
            return;
        }
        let (u_tx, u_rx) = oneshot::channel();
        let _ = self.owner.send(OwnerMsg::PendingUnsavedSuppressions {
            wave: wave.clone(),
            role: role.clone(),
            thread: thread.clone(),
            reply: u_tx,
        });
        let snap = u_rx.await.unwrap_or_default();
        let (
            batch_keys,
            saved_starts,
            saved_ends,
            saved_floor,
            saved_consumed,
            mark_ids,
            mark_outcomes,
            pending_failure_act,
        ) = Self::build_unsaved_suppression_batch(&snap, Some(&fi_key));
        if batch_keys.is_empty() {
            return;
        }
        let batch_failure_host_seq = pending_failure_act.as_ref().and_then(|(_, hs)| *hs);
        let mut fi_saved = self
            .commit_bb_suppression_keys_with_seq(
                wave,
                role,
                thread,
                batch_failure_host_seq,
                batch_keys.clone(),
            )
            .await;
        if !fi_saved && self.is_current_live_thread(wave, role, thread).await {
            let auth_act = self.authoritative_activity(wave, role).await;
            let fallback_act = match (auth_act, pending_failure_act) {
                (Some(act @ Activity::Refused { .. }), pend) => {
                    Some((act, pend.and_then(|(_, hs)| hs)))
                }
                (_, Some((pend, hs))) => Some((pend, hs)),
                (
                    Some(
                        act @ (Activity::Errored { .. }
                        | Activity::Working
                        | Activity::Parked { .. }
                        | Activity::Blocked { .. }),
                    ),
                    None,
                ) => Some((act, None)),
                (Some(Activity::Idle) | None, None) => None,
            };
            if let Some((act, hs)) = fallback_act {
                let (obs_ok, obs_applied) = self
                    .try_wave_observe_detailed(
                        wave.clone(),
                        role.clone(),
                        Observation::activity_with_seq_and_bounds(
                            act,
                            thread.clone(),
                            hs,
                            None,
                            batch_keys,
                        ),
                    )
                    .await;
                fi_saved = obs_ok && obs_applied;
            }
        }
        if fi_saved {
            self.mark_unsaved_batch_committed(
                wave,
                role,
                thread,
                saved_starts,
                saved_ends,
                saved_floor,
                saved_consumed,
                mark_ids,
                mark_outcomes,
            );
            let parsed_tid = fi_key
                .strip_prefix("fi:t")
                .and_then(|n| n.parse::<u64>().ok());
            let parsed_fseq = if parsed_tid.is_none() {
                fi_key
                    .strip_prefix("fi:")
                    .and_then(|n| n.parse::<u64>().ok())
            } else {
                None
            };
            let _ = self.owner.send(OwnerMsg::NoteIdleWhileAnchored {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                floor_seq: parsed_fseq,
                ticket_id: parsed_tid,
                saved: true,
                reply: None,
            });
        }
    }

    pub(crate) async fn flush_and_hydrate_bb_suppressions(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
    ) -> Option<FlushedSuppressionState> {
        let (mut starts, mut ends) = self
            .ensure_bb_journal_suppressions_hydrated(wave, role, thread)
            .await?;
        let (u_tx, u_rx) = oneshot::channel();
        let _ = self.owner.send(OwnerMsg::PendingUnsavedSuppressions {
            wave: wave.clone(),
            role: role.clone(),
            thread: thread.clone(),
            reply: u_tx,
        });
        let PendingUnsavedReply {
            starts: unsaved_starts,
            ends: unsaved_ends,
            floor: unsaved_floor,
            consumed_anchors: unsaved_consumed_anchors,
            idle_anchor: unsaved_idle_anchor,
            idle_ticket_id: unsaved_idle_ticket_id,
            failure: unsaved_failure,
            mut anchored_failure_floor,
            turn_started_since_anchor,
            mut open_tickets,
            hydrated: _,
        } = u_rx.await.ok()?;
        let mut keys = Vec::new();
        for &s in &unsaved_starts {
            if s > 0 && !starts.contains(&s) {
                keys.push(SuppressionKey::host(format!("s{s}")));
            }
        }
        for &e in &unsaved_ends {
            if e > 0 && !ends.contains(&e) {
                keys.push(SuppressionKey::host(format!("e{e}")));
            }
        }
        let mut flush_host_seq: Option<u64> = unsaved_failure.as_ref().and_then(|(_, _, hs)| *hs);
        if let Some(f) = unsaved_floor {
            keys.push(SuppressionKey::host(format!("f{f}")));
            if let Some((ref act, _, _)) = unsaved_failure
                && let Some(fk) = format_bb_failure_outcome_key(&format!("s{f}"), act)
            {
                keys.push(fk);
            }
        }
        for &ca in &unsaved_consumed_anchors {
            keys.push(SuppressionKey::host(format!("fa:s:{ca}")));
        }
        let mut unsaved_ticket_ids = Vec::new();
        let mut unsaved_ticket_outcomes = Vec::new();
        let mut max_crossed_unsaved_tid: Option<u64> = None;
        for t in &open_tickets {
            if flush_host_seq.is_none() && t.host_seq.is_some() {
                flush_host_seq = t.host_seq;
            }
            if !t.saved_in_journal {
                keys.push(format_bb_ticket_key(
                    t.id,
                    t.baseline_seq,
                    t.min_match_seq,
                    t.max_first_seq,
                ));
                unsaved_ticket_ids.push(t.id);
                if t.turns_started_after > 0 {
                    max_crossed_unsaved_tid =
                        Some(max_crossed_unsaved_tid.map_or(t.id, |prev| prev.max(t.id)));
                }
            }
            if let Some(ref act) = t.activity
                && let Some(fk) = format_bb_failure_outcome_key(&format!("t{}", t.id), act)
                && t.saved_outcome_key.as_ref() != Some(&fk)
            {
                keys.push(fk.clone());
                unsaved_ticket_outcomes.push((t.id, fk));
            }
        }
        let effective_idle_tid = match (unsaved_idle_ticket_id, max_crossed_unsaved_tid) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        if let Some(idle_tid) = effective_idle_tid {
            keys.push(SuppressionKey::host(format!("fi:t{idle_tid}")));
        }
        if let Some(idle_f) = unsaved_idle_anchor {
            keys.push(SuppressionKey::host(format!("fi:{idle_f}")));
        }
        if !keys.is_empty() {
            if !self
                .commit_bb_suppression_keys_with_seq(wave, role, thread, flush_host_seq, keys)
                .await
            {
                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                    since_end_seq: None,
                    mark_unknown_dirty: true,
                });
                return None;
            }
            let start_vec: Vec<u64> = unsaved_starts.iter().copied().collect();
            for &s in &start_vec {
                starts.insert(s);
            }
            for &e in &unsaved_ends {
                let _ = self.owner.send(OwnerMsg::SuppressTurn {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                    start_seqs: Vec::new(),
                    end_seq: Some(e),
                    floor_seq: None,
                    consume_turn_started: false,
                });
                ends.insert(e);
            }
            if !start_vec.is_empty() || unsaved_floor.is_some() {
                let _ = self.owner.send(OwnerMsg::SuppressTurn {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                    start_seqs: start_vec,
                    end_seq: None,
                    floor_seq: unsaved_floor,
                    consume_turn_started: false,
                });
            }
            for &ca in &unsaved_consumed_anchors {
                let _ = self.owner.send(OwnerMsg::SuppressTurn {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                    start_seqs: Vec::new(),
                    end_seq: None,
                    floor_seq: Some(ca),
                    consume_turn_started: true,
                });
            }
            if unsaved_idle_anchor.is_some() || unsaved_idle_ticket_id.is_some() {
                let _ = self.owner.send(OwnerMsg::NoteIdleWhileAnchored {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                    floor_seq: unsaved_idle_anchor,
                    ticket_id: unsaved_idle_ticket_id,
                    saved: true,
                    reply: None,
                });
            }
            if let Some(f) = unsaved_floor {
                anchored_failure_floor = Some(anchored_failure_floor.map_or(f, |a| a.max(f)));
            }
            if !unsaved_ticket_ids.is_empty() || !unsaved_ticket_outcomes.is_empty() {
                let _ = self.owner.send(OwnerMsg::MarkTicketSaved {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                    ids: unsaved_ticket_ids.clone(),
                    outcome_keys: unsaved_ticket_outcomes.clone(),
                });
                for t in &mut open_tickets {
                    if unsaved_ticket_ids.contains(&t.id) {
                        t.saved_in_journal = true;
                    }
                    for (oid, ok) in &unsaved_ticket_outcomes {
                        if *oid == t.id {
                            t.saved_outcome_key = Some(ok.clone());
                        }
                    }
                }
            }
        }
        Some(FlushedSuppressionState {
            starts,
            ends,
            unsaved_failure,
            anchored_failure_floor,
            turn_started_since_anchor,
            open_tickets,
        })
    }

    pub(crate) async fn resolve_unanchored_failures_in_rows(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        rows: &[serde_json::Value],
        flushed: &mut FlushedSuppressionState,
    ) -> Option<(Option<Activity>, Option<u64>, bool)> {
        if flushed.open_tickets.is_empty() {
            return Some((None, None, false));
        }
        let segments = extract_bb_turn_segments(rows);
        let total = flushed.open_tickets.len();
        let mut running_base = flushed.anchored_failure_floor;
        let rows_min_seq = rows
            .iter()
            .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
            .min()
            .unwrap_or(u64::MAX);
        let rows_max_seq = rows
            .iter()
            .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
            .max()
            .unwrap_or(0);
        for idx in 0..total {
            let entry = &flushed.open_tickets[idx];
            let effective_base = entry.baseline_seq.max(running_base.unwrap_or(0));
            let matched = segments
                .iter()
                .find(|seg| {
                    seg.first_seq > effective_base
                        && seg.max_seq >= entry.min_match_seq
                        && entry.max_first_seq.is_none_or(|mf| seg.first_seq <= mf)
                        && !is_segment_already_suppressed(seg, &flushed.starts, &flushed.ends)
                })
                .cloned();
            let Some(seg) = matched else {
                if let Some(mf) = entry.max_first_seq
                    && !rows.is_empty()
                    && rows_min_seq <= effective_base.saturating_add(1)
                    && rows_max_seq >= mf
                {
                    let res_keys = vec![
                        SuppressionKey::host(format!("f{mf}")),
                        SuppressionKey::host(format!("fr:{}:{mf}", entry.id)),
                    ];
                    if !self
                        .commit_bb_suppression_keys(wave, role, thread, res_keys)
                        .await
                    {
                        flushed.open_tickets.drain(0..idx);
                        let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                            wave: wave.clone(),
                            role: role.clone(),
                            thread: thread.clone(),
                            since_end_seq: None,
                            mark_unknown_dirty: true,
                        });
                        return None;
                    }
                    let promote = if entry.needs_activity_commit {
                        entry.activity.clone().map(|a| (a, entry.host_seq))
                    } else {
                        None
                    };
                    if let Some((ref act, hseq)) = promote {
                        merge_pending_failure(
                            &mut flushed.unsaved_failure,
                            act.clone(),
                            Some(mf),
                            hseq,
                        );
                    }
                    flushed.anchored_failure_floor =
                        Some(flushed.anchored_failure_floor.map_or(mf, |a| a.max(mf)));
                    running_base = flushed.anchored_failure_floor;
                    let _ = self.owner.send(OwnerMsg::ResolveTicket {
                        wave: wave.clone(),
                        role: role.clone(),
                        thread: thread.clone(),
                        id: entry.id,
                        start_seqs: Vec::new(),
                        end_seq: None,
                        resolved_max_seq: mf,
                        promote_unsaved_activity: promote,
                    });
                    continue;
                }
                let mut pending_act: Option<Activity> = None;
                for rem in &flushed.open_tickets[idx..] {
                    if rem.needs_activity_commit
                        && let Some(ref act) = rem.activity
                    {
                        pending_act = Some(match pending_act {
                            Some(cur) => cur.merge_precedence(act.clone()),
                            None => act.clone(),
                        });
                    }
                }
                flushed.open_tickets.drain(0..idx);
                return Some((
                    pending_act,
                    (effective_base > 0).then_some(effective_base),
                    true,
                ));
            };
            let (seg_starts, seg_end, resolved_seq) = (seg.start_seqs, seg.end_seq, seg.max_seq);
            let mut res_keys = Vec::new();
            for &s in &seg_starts {
                if s > 0 && !flushed.starts.contains(&s) {
                    res_keys.push(SuppressionKey::host(format!("s{s}")));
                }
            }
            if let Some(e) = seg_end.filter(|&e| e > 0 && !flushed.ends.contains(&e)) {
                res_keys.push(SuppressionKey::host(format!("e{e}")));
            }
            res_keys.push(SuppressionKey::host(format!("f{resolved_seq}")));
            res_keys.push(SuppressionKey::host(format!(
                "fr:{}:{resolved_seq}",
                entry.id
            )));
            if !self
                .commit_bb_suppression_keys(wave, role, thread, res_keys)
                .await
            {
                flushed.open_tickets.drain(0..idx);
                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                    since_end_seq: None,
                    mark_unknown_dirty: true,
                });
                return None;
            }
            for &s in &seg_starts {
                if s > 0 {
                    flushed.starts.insert(s);
                }
            }
            if let Some(e) = seg_end.filter(|&e| e > 0) {
                flushed.ends.insert(e);
            }
            let promote = if entry.needs_activity_commit {
                entry.activity.clone().map(|a| (a, entry.host_seq))
            } else {
                None
            };
            if let Some((ref act, hseq)) = promote {
                merge_pending_failure(
                    &mut flushed.unsaved_failure,
                    act.clone(),
                    Some(resolved_seq),
                    hseq,
                );
            }
            flushed.anchored_failure_floor = Some(
                flushed
                    .anchored_failure_floor
                    .map_or(resolved_seq, |a| a.max(resolved_seq)),
            );
            running_base = flushed.anchored_failure_floor;
            let _ = self.owner.send(OwnerMsg::ResolveTicket {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                id: entry.id,
                start_seqs: seg_starts,
                end_seq: seg_end,
                resolved_max_seq: resolved_seq,
                promote_unsaved_activity: promote,
            });
        }
        flushed.open_tickets.clear();
        Some((None, running_base, false))
    }

    pub(crate) async fn ensure_bb_journal_suppressions_hydrated(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
    ) -> Option<(BTreeSet<u64>, BTreeSet<u64>)> {
        let (tx, rx) = oneshot::channel();
        let _ = self.owner.send(OwnerMsg::HydrationStatus {
            wave: wave.clone(),
            role: role.clone(),
            thread: thread.clone(),
            reply: tx,
        });
        if let Ok(Some(cached)) = rx.await {
            return Some(cached);
        }
        let Some(backend) = self.backend.get() else {
            return Some((BTreeSet::new(), BTreeSet::new()));
        };
        let sys = Principal::System {
            part: SystemPart::BbBridge,
        };
        let mut cursor = Seq::ORIGIN;
        let mut wave_project: Option<BbProjectId> = None;
        let mut spawned_thread: Option<BbThreadId> = None;
        let mut saw_target_pre_spawn = false;
        let mut auth_activity = Activity::Working;
        let mut orphan_failures: Vec<(u64, usize, Activity, Option<u64>)> = Vec::new();
        let mut scratch =
            TrackedWorker::new_empty(1, Some(thread.clone()), true, Activity::Working);
        let mut reached_end = false;
        loop {
            let Ok(WireReply::Read(page)) = backend
                .call_as(
                    sys.clone(),
                    rex_wave_api::read::Read::stream(
                        StreamId::Wave { wave: wave.clone() },
                        cursor,
                        Some(500),
                    )
                    .into_wire(),
                )
                .await
            else {
                break;
            };
            let Some(last) = page.entries.last() else {
                reached_end = true;
                break;
            };
            if last.seq <= cursor {
                break;
            }
            cursor = last.seq;
            let count = page.entries.len();
            for env in &page.entries {
                if let Event::Wave(ev) = &env.event {
                    match ev {
                        WaveEvent::Started { spec, .. } => {
                            wave_project = Some(spec.project.clone());
                        }
                        WaveEvent::WorkerRequested { role: r, .. } if r == role => {
                            spawned_thread = None;
                            saw_target_pre_spawn = false;
                            auth_activity = Activity::Working;
                            orphan_failures.clear();
                            scratch.reset_for_new_thread();
                        }
                        WaveEvent::WorkerObserved {
                            role: r,
                            observation: Observation::Spawned { thread: th, .. },
                        } if r == role => {
                            if spawned_thread.as_ref() != Some(th) {
                                let preserve_pre_spawn = spawned_thread.is_none()
                                    && saw_target_pre_spawn
                                    && th == thread
                                    && is_bb_thread_id(th);
                                spawned_thread = Some(th.clone());
                                saw_target_pre_spawn = false;
                                if !preserve_pre_spawn {
                                    auth_activity = Activity::Working;
                                    orphan_failures.clear();
                                    scratch.reset_for_new_thread();
                                } else if !matches!(
                                    auth_activity,
                                    Activity::Refused { .. } | Activity::Errored { .. }
                                ) {
                                    auth_activity = Activity::Working;
                                }
                            }
                        }
                        WaveEvent::WorkerObserved {
                            role: r,
                            observation:
                                Observation::Activity {
                                    activity,
                                    thread: obs_thread,
                                    host_seq,
                                    settled_seq,
                                    suppress_keys,
                                },
                        } if r == role => {
                            if spawned_thread
                                .as_ref()
                                .is_some_and(|prev| !is_bb_thread_id(prev))
                            {
                                continue;
                            }
                            if let Some(th) = obs_thread {
                                if !is_bb_thread_id(th) || spawned_thread.as_ref() != Some(th) {
                                    continue;
                                }
                            } else if spawned_thread.is_none() {
                                continue;
                            }
                            if let Some(hs) = host_seq.filter(|&s| s > 0) {
                                if hs <= scratch.last_activity_host_seq {
                                    continue;
                                }
                                scratch.last_activity_host_seq = hs;
                                if matches!(activity, Activity::Idle) {
                                    scratch.last_idle_host_seq = scratch.last_idle_host_seq.max(hs);
                                }
                            }
                            if let Some(s) = settled_seq.filter(|&s| s > 0) {
                                scratch.last_settled_turn_seq =
                                    scratch.last_settled_turn_seq.max(s);
                            }
                            if !suppress_keys.is_empty() {
                                scratch.fold_suppression_keys_with_seq(suppress_keys, *host_seq);
                                if orphan_failures.last().is_some_and(|o| o.1 == 0) {
                                    orphan_failures.pop();
                                }
                                if suppress_keys.iter().any(is_bb_idle_boundary_key) {
                                    for o in &mut orphan_failures {
                                        o.1 = o.1.max(1);
                                    }
                                }
                            }
                            if matches!(activity, Activity::Idle) {
                                scratch.unsaved_failure = None;
                                scratch.anchored_failure_floor = None;
                                scratch.turn_started_since_anchor = false;
                                scratch.idle_seen_since_anchor = false;
                                orphan_failures.clear();
                            } else if matches!(activity, Activity::Working) {
                                if !matches!(auth_activity, Activity::Working) {
                                    scratch.idle_seen_since_anchor = false;
                                    if scratch.anchored_failure_floor.is_some()
                                        || matches!(
                                            auth_activity,
                                            Activity::Errored { .. } | Activity::Refused { .. }
                                        )
                                    {
                                        scratch.turn_started_since_anchor = true;
                                    }
                                    for u in &mut scratch.open_tickets {
                                        u.turns_started_after =
                                            u.turns_started_after.saturating_add(1);
                                    }
                                    for o in &mut orphan_failures {
                                        o.1 = o.1.saturating_add(1);
                                    }
                                }
                            } else if matches!(
                                activity,
                                Activity::Errored { .. } | Activity::Refused { .. }
                            ) {
                                scratch.unsaved_failure = None;
                                for u in &mut scratch.open_tickets {
                                    if u.activity.as_ref() == Some(activity)
                                        || (matches!(activity, Activity::Refused { .. })
                                            && matches!(u.activity, Some(Activity::Errored { .. })))
                                    {
                                        u.needs_activity_commit = false;
                                    }
                                }
                                if suppress_keys.is_empty() {
                                    let covered_by_open_ticket = scratch
                                        .open_tickets
                                        .last()
                                        .is_some_and(|t| t.turns_started_after == 0);
                                    if !covered_by_open_ticket {
                                        if let Some(last_orph) =
                                            orphan_failures.last_mut().filter(|o| o.1 == 0)
                                        {
                                            let base = scratch.settled_seq_floor().unwrap_or(0);
                                            last_orph.0 = last_orph.0.max(base);
                                            let preserve_refusal =
                                                matches!(last_orph.2, Activity::Refused { .. })
                                                    && matches!(activity, Activity::Errored { .. });
                                            if !preserve_refusal {
                                                last_orph.2 = activity.clone();
                                                if host_seq.is_some() {
                                                    last_orph.3 = *host_seq;
                                                }
                                            }
                                        } else if scratch.anchored_failure_floor.is_none()
                                            || scratch.turn_started_since_anchor
                                            || scratch.idle_seen_since_anchor
                                            || !scratch.open_tickets.is_empty()
                                        {
                                            let base = scratch.settled_seq_floor().unwrap_or(0);
                                            orphan_failures.push((
                                                base,
                                                0,
                                                activity.clone(),
                                                *host_seq,
                                            ));
                                            scratch.turn_started_since_anchor = false;
                                            scratch.idle_seen_since_anchor = false;
                                        }
                                    }
                                }
                            }
                            if !auth_activity.blocks_downgrade_by(activity) {
                                auth_activity = activity.clone();
                            }
                        }
                        WaveEvent::WorkerObserved {
                            role: r,
                            observation:
                                Observation::TurnsSuppressed {
                                    thread: th,
                                    host_seq,
                                    keys: ks,
                                },
                        } if r == role => {
                            if !is_bb_thread_id(th) || th != thread {
                                continue;
                            }
                            if let Some(ref sp) = spawned_thread {
                                if sp != thread {
                                    continue;
                                }
                            } else {
                                saw_target_pre_spawn = true;
                            }
                            let clean_hs = host_seq.filter(|&s| s > 0);
                            let stale_hs = clean_hs.is_some_and(|s| {
                                s <= scratch.last_activity_host_seq
                                    || s <= scratch.last_idle_host_seq
                            });
                            scratch.fold_suppression_keys_with_seq(ks, *host_seq);
                            if !stale_hs && orphan_failures.last().is_some_and(|o| o.1 == 0) {
                                orphan_failures.pop();
                            }
                            if ks.iter().any(is_bb_idle_boundary_key) {
                                for o in &mut orphan_failures {
                                    o.1 = o.1.max(1);
                                }
                            }
                            if !stale_hs
                                && let Some(outcome) =
                                    rex_wave_api::wave::failure_activity_from_suppression_keys(ks)
                            {
                                if let Some(hs) = clean_hs {
                                    scratch.last_activity_host_seq =
                                        scratch.last_activity_host_seq.max(hs);
                                }
                                if !auth_activity.blocks_downgrade_by(&outcome) {
                                    auth_activity = outcome;
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
            if count < 500 {
                reached_end = true;
                break;
            }
        }
        if !reached_end {
            return None;
        }
        let matches_target = match &spawned_thread {
            Some(sp) => sp == thread,
            None => saw_target_pre_spawn,
        };
        let mut hydrated = if matches_target {
            HydratedSuppressionData {
                starts: scratch.suppressed_start_seqs,
                ends: scratch.suppressed_end_seqs,
                anchored_floor: scratch.anchored_failure_floor,
                max_mirrored_end: 0,
                max_settled_seq: scratch.last_settled_turn_seq,
                last_activity_host_seq: scratch.last_activity_host_seq,
                last_idle_host_seq: scratch.last_idle_host_seq,
                hydrated_activity: (scratch.last_activity_host_seq > 0).then_some(auth_activity),
                turn_started_since_anchor: scratch.turn_started_since_anchor,
                idle_seen_since_anchor: scratch.idle_seen_since_anchor,
                consumed_anchor_seqs: scratch.consumed_anchor_seqs,
                last_consumed_anchor_seq: scratch.last_consumed_anchor_seq,
                max_idle_boundary_ticket_id: scratch.max_idle_boundary_ticket_id,
                unsaved_failure: scratch.unsaved_failure,
                max_ticket_id: scratch.next_ticket_id.saturating_sub(1),
                resolved_ticket_ids: scratch.resolved_ticket_ids,
                open_tickets: scratch.open_tickets,
            }
        } else {
            HydratedSuppressionData::default()
        };
        if matches_target && let Some(proj) = wave_project {
            let room = rex_wave_waves::wave_room(wave, &proj);
            let worker_principal = Principal::Worker {
                wave: wave.clone(),
                role: role.clone(),
            };
            let idem_prefix = format!("wave:{wave}:turn:{role}:{thread}:e");
            let mut r_cur = Seq::ORIGIN;
            let mut max_mirrored_end: u64 = 0;
            loop {
                let Ok(WireReply::Read(r_page)) = backend
                    .call_as(
                        sys.clone(),
                        rex_wave_api::read::Read::stream(
                            StreamId::Room { room: room.clone() },
                            r_cur,
                            Some(500),
                        )
                        .into_wire(),
                    )
                    .await
                else {
                    return None;
                };
                let Some(r_last) = r_page.entries.last() else {
                    break;
                };
                if r_last.seq <= r_cur {
                    break;
                }
                r_cur = r_last.seq;
                let r_cnt = r_page.entries.len();
                for env in &r_page.entries {
                    if env.by == worker_principal
                        && let Event::Room(RoomEvent::Posted {
                            idem: Some(idem), ..
                        }) = &env.event
                        && let Some(es) = idem
                            .as_str()
                            .strip_prefix(&idem_prefix)
                            .and_then(|n| n.parse::<u64>().ok())
                            .filter(|&n| n > 0)
                    {
                        max_mirrored_end = max_mirrored_end.max(es);
                    }
                }
                if r_cnt < 500 {
                    break;
                }
            }
            hydrated.max_mirrored_end = max_mirrored_end;
        }
        if matches_target && !orphan_failures.is_empty() {
            for (orph_base, orph_turns_after, orph_act, orph_hseq) in orphan_failures {
                let synth_base = if orph_base > 0 || hydrated.max_settled_seq > 0 {
                    orph_base.max(hydrated.max_mirrored_end)
                } else {
                    [
                        hydrated.max_mirrored_end,
                        hydrated.ends.last().copied().unwrap_or(0),
                        hydrated.starts.last().copied().unwrap_or(0),
                        hydrated.anchored_floor.unwrap_or(0),
                    ]
                    .into_iter()
                    .max()
                    .unwrap_or(0)
                };
                let synth_id = hydrated.max_ticket_id.saturating_add(1);
                hydrated.max_ticket_id = synth_id;
                hydrated.open_tickets.push(BbFailureTicket {
                    id: synth_id,
                    baseline_seq: synth_base,
                    min_match_seq: 0,
                    max_first_seq: None,
                    turns_started_after: orph_turns_after,
                    saved_in_journal: false,
                    saved_outcome_key: None,
                    activity: Some(orph_act),
                    host_seq: orph_hseq.filter(|&s| s > 0),
                    needs_activity_commit: false,
                });
            }
            hydrated.turn_started_since_anchor = false;
        }
        let fallback_pair = (hydrated.starts.clone(), hydrated.ends.clone());
        let (ap_tx, ap_rx) = oneshot::channel();
        let _ = self.owner.send(OwnerMsg::ApplyHydratedSuppressions {
            wave: wave.clone(),
            role: role.clone(),
            thread: thread.clone(),
            hydrated,
            reply: ap_tx,
        });
        Some(ap_rx.await.unwrap_or(fallback_pair))
    }
}
