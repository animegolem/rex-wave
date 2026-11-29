//! BB WebSocket thread signal, terminal failure, and worker tool-call handling.

use super::{BbBridge, BbIdentityResolution, QueuedTerminalSignalGuard, WorkerToolClient};
use crate::mirror::{
    extract_bb_turn_segments, has_unsuppressed_turn_after, inspect_partial_tail_window,
    is_segment_already_suppressed, latest_completed_turn_end_seq, rows_before_terminal_turn,
    strict_rows_before_terminal_turn,
};
use crate::normalize::{
    extract_runtime_meta_from_rows, parse_pending_interaction, refusal_from_latest_turn,
};
use crate::owner::OwnerMsg;
use crate::protocol;
use crate::suppression::format_bb_segment_keys;
use rex_wave_api::wave::{Activity, Observation, SuppressionKey, WaveView, WorkerPhase};
use rex_wave_api::*;
use rex_wave_runtime::BoxFut;
use rex_wave_waves::HostError;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::oneshot;

impl BbBridge {
    pub(super) async fn observe_runtime_meta_if_present(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        attempt: u32,
        actual_model: Option<ModelId>,
        actual_account: Option<String>,
    ) {
        if actual_model.is_none() && actual_account.is_none() {
            return;
        }
        self.call_wave_observe(
            wave.clone(),
            role.clone(),
            Observation::runtime_meta(
                actual_model,
                actual_account,
                Some(thread.clone()),
                Some(attempt),
            ),
        )
        .await;
    }

    pub(crate) fn handle_terminal_failure_signal(
        &self,
        target: (WaveSlug, RoleName, u32, BbThreadId),
        activity: Activity,
        sequence: Option<u64>,
        rows_res: Result<(Vec<serde_json::Value>, bool), HostError>,
        runtime_meta: (Option<ModelId>, Option<String>),
        check_live_before_activity: bool,
    ) -> BoxFut<'_, ()> {
        Box::pin(async move {
            let (wave, role, attempt, thread) = target;
            let (parsed_model, parsed_account) = runtime_meta;
            let (b_tx, b_rx) = oneshot::channel();
            let _ = self.owner.send(OwnerMsg::LookupFailureBaseline {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                reply: b_tx,
            });
            let (
                owner_settled,
                owner_anchored,
                owner_tickets_empty,
                owner_can_merge_ticket,
                owner_turn_started_since_anchor,
            ) = b_rx.await.unwrap_or((None, None, true, false, false));

            if !self
                .try_wave_observe(
                    wave.clone(),
                    role.clone(),
                    Observation::Spawned {
                        attempt,
                        thread: thread.clone(),
                    },
                )
                .await
            {
                let mut fallback_min_match = 0u64;
                let mut fallback_max_first = None;
                if let Ok((ref rows, initial_incomplete)) = rows_res {
                    let settled_num = owner_settled.unwrap_or(0);
                    let (tail_seg, body_max, non_meta_max) = inspect_partial_tail_window(rows);
                    let min_r = rows
                        .iter()
                        .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                        .min()
                        .unwrap_or(0);
                    let max_row_seq = rows
                        .iter()
                        .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                        .max()
                        .unwrap_or(0);
                    if owner_tickets_empty {
                        if let Some(seg) = tail_seg.clone().filter(|s| s.first_seq > settled_num) {
                            let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                                wave,
                                role,
                                thread,
                                start_seqs: seg.start_seqs,
                                end_seq: seg.end_seq,
                                floor_seq: Some(seg.max_seq),
                                failure: Some((activity, Some(seg.max_seq), sequence)),
                                consume_turn_started: true,
                            });
                            return;
                        }
                        if !owner_turn_started_since_anchor
                            && let Some(af) = owner_anchored.filter(|&af| {
                                max_row_seq <= af
                                    || (min_r <= af.saturating_add(1) && non_meta_max <= af)
                            })
                        {
                            let new_floor = af.max(max_row_seq);
                            let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                                wave,
                                role,
                                thread,
                                start_seqs: Vec::new(),
                                end_seq: None,
                                floor_seq: Some(new_floor),
                                failure: Some((activity, Some(new_floor), sequence)),
                                consume_turn_started: false,
                            });
                            return;
                        }
                    }
                    if (owner_tickets_empty || owner_can_merge_ticket)
                        && !owner_turn_started_since_anchor
                        && (initial_incomplete || rows.len() >= 200)
                        && tail_seg.is_none()
                        && body_max.is_none()
                        && max_row_seq > settled_num
                    {
                        fallback_max_first = Some(max_row_seq);
                    }
                    if initial_incomplete || rows.len() >= 200 {
                        fallback_min_match = body_max.filter(|&m| m > settled_num).unwrap_or(0);
                    }
                } else if rows_res.is_err()
                    && !owner_turn_started_since_anchor
                    && owner_tickets_empty
                    && let Some(af) = owner_anchored
                {
                    let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                        wave,
                        role,
                        thread,
                        start_seqs: Vec::new(),
                        end_seq: None,
                        floor_seq: Some(af),
                        failure: Some((activity, Some(af), sequence)),
                        consume_turn_started: false,
                    });
                    return;
                }
                let (tx, rx) = oneshot::channel();
                let _ = self.owner.send(OwnerMsg::AllocateOrMergeTicket {
                    wave,
                    role,
                    thread,
                    bounds: (
                        Some(owner_settled.unwrap_or(0)),
                        fallback_min_match,
                        fallback_max_first,
                    ),
                    activity,
                    host_seq: sequence,
                    needs_activity_commit: true,
                    reply: tx,
                });
                let _ = rx.await;
                return;
            }

            let (row_model, row_account) = rows_res
                .as_ref()
                .ok()
                .map(|(r, _)| extract_runtime_meta_from_rows(r))
                .unwrap_or((None, None));
            self.observe_runtime_meta_if_present(
                &wave,
                &role,
                &thread,
                attempt,
                parsed_model.or(row_model),
                parsed_account.or(row_account),
            )
            .await;

            let Ok((mut rows, initial_incomplete)) = rows_res else {
                let _ = self
                    .ensure_bb_journal_suppressions_hydrated(&wave, &role, &thread)
                    .await;
                let (hb_tx, hb_rx) = oneshot::channel();
                let _ = self.owner.send(OwnerMsg::LookupFailureBaseline {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                    reply: hb_tx,
                });
                let (settled_h, anchored_h, tickets_empty_h, _, started_h) =
                    hb_rx.await.unwrap_or((
                        owner_settled,
                        owner_anchored,
                        owner_tickets_empty,
                        owner_can_merge_ticket,
                        owner_turn_started_since_anchor,
                    ));
                if !started_h
                    && tickets_empty_h
                    && let Some(af) = anchored_h
                {
                    let can_observe_act = !check_live_before_activity
                        || self.is_current_live_thread(&wave, &role, &thread).await;
                    if can_observe_act
                        && !self
                            .try_wave_observe(
                                wave.clone(),
                                role.clone(),
                                Observation::activity_with_seq_and_bounds(
                                    activity.clone(),
                                    thread.clone(),
                                    sequence,
                                    settled_h,
                                    vec![SuppressionKey::host(format!("f{af}"))],
                                ),
                            )
                            .await
                    {
                        let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                            wave,
                            role,
                            thread,
                            start_seqs: Vec::new(),
                            end_seq: None,
                            floor_seq: Some(af),
                            failure: Some((activity, Some(af), sequence)),
                            consume_turn_started: false,
                        });
                    }
                    return;
                }
                self.commit_bb_failure_ticket(
                    &wave,
                    &role,
                    &thread,
                    (settled_h, 0, None),
                    activity,
                    sequence,
                    check_live_before_activity,
                )
                .await;
                return;
            };

            let Some(mut flushed) = self
                .flush_and_hydrate_bb_suppressions(&wave, &role, &thread)
                .await
            else {
                let settled_num = owner_settled.unwrap_or(0);
                let (tail_seg, body_max, non_meta_max) = inspect_partial_tail_window(&rows);
                let min_r = rows
                    .iter()
                    .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                    .min()
                    .unwrap_or(0);
                let max_row_seq = rows
                    .iter()
                    .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                    .max()
                    .unwrap_or(0);
                if owner_tickets_empty
                    && let Some(seg) = tail_seg.clone().filter(|s| s.first_seq > settled_num)
                {
                    let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                        wave: wave.clone(),
                        role: role.clone(),
                        thread: thread.clone(),
                        start_seqs: seg.start_seqs,
                        end_seq: seg.end_seq,
                        floor_seq: Some(seg.max_seq),
                        failure: Some((activity.clone(), Some(seg.max_seq), sequence)),
                        consume_turn_started: true,
                    });
                } else if owner_tickets_empty
                    && !owner_turn_started_since_anchor
                    && let Some(af) = owner_anchored.filter(|&af| {
                        max_row_seq <= af || (min_r <= af.saturating_add(1) && non_meta_max <= af)
                    })
                {
                    let new_floor = af.max(max_row_seq);
                    let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                        wave: wave.clone(),
                        role: role.clone(),
                        thread: thread.clone(),
                        start_seqs: Vec::new(),
                        end_seq: None,
                        floor_seq: Some(new_floor),
                        failure: Some((activity.clone(), Some(new_floor), sequence)),
                        consume_turn_started: false,
                    });
                } else {
                    let fallback_min = if initial_incomplete || rows.len() >= 200 {
                        body_max.filter(|&m| m > settled_num).unwrap_or(0)
                    } else {
                        0
                    };
                    let fallback_max_first = if (owner_tickets_empty || owner_can_merge_ticket)
                        && !owner_turn_started_since_anchor
                        && (initial_incomplete || rows.len() >= 200)
                        && tail_seg.is_none()
                        && body_max.is_none()
                        && max_row_seq > settled_num
                    {
                        Some(max_row_seq)
                    } else {
                        None
                    };
                    let (tx, rx) = oneshot::channel();
                    let _ = self.owner.send(OwnerMsg::AllocateOrMergeTicket {
                        wave: wave.clone(),
                        role: role.clone(),
                        thread: thread.clone(),
                        bounds: (Some(settled_num), fallback_min, fallback_max_first),
                        activity: activity.clone(),
                        host_seq: sequence,
                        needs_activity_commit: true,
                        reply: tx,
                    });
                    let _ = rx.await;
                }
                let can_observe_act = !check_live_before_activity
                    || self.is_current_live_thread(&wave, &role, &thread).await;
                if can_observe_act {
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
                        _,
                    ) = Self::build_unsaved_suppression_batch(&snap, None);
                    let carry = if snap.hydrated {
                        batch_keys
                    } else {
                        Vec::new()
                    };
                    if self
                        .try_wave_observe(
                            wave.clone(),
                            role.clone(),
                            Observation::activity_with_seq_and_bounds(
                                activity,
                                thread.clone(),
                                sequence,
                                (settled_num > 0).then_some(settled_num),
                                carry,
                            ),
                        )
                        .await
                    {
                        if snap.hydrated {
                            self.mark_unsaved_batch_committed(
                                &wave,
                                &role,
                                &thread,
                                saved_starts,
                                saved_ends,
                                saved_floor,
                                saved_consumed,
                                mark_ids,
                                mark_outcomes,
                            );
                        }
                        let _ = self.owner.send(OwnerMsg::MarkTicketActivityCommitted {
                            wave,
                            role,
                            thread,
                        });
                    }
                }
                return;
            };

            let mut new_turn_started_for_this_failure =
                owner_turn_started_since_anchor || flushed.turn_started_since_anchor;

            let min_row_seq = rows
                .iter()
                .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                .min()
                .unwrap_or(0);
            let min_needed = flushed
                .open_tickets
                .iter()
                .map(|t| t.baseline_seq)
                .min()
                .unwrap_or_else(|| owner_settled.unwrap_or(0));
            let last_seg_missing_start = extract_bb_turn_segments(&rows)
                .last()
                .is_some_and(|s| s.start_seqs.is_empty() && min_row_seq > 1);
            let pre_settled_floor = [
                owner_settled.unwrap_or(0),
                flushed.anchored_failure_floor.unwrap_or(0),
                flushed.starts.last().copied().unwrap_or(0),
                flushed.ends.last().copied().unwrap_or(0),
            ]
            .into_iter()
            .max()
            .unwrap_or(0);
            if !rows.is_empty()
                && (initial_incomplete
                    || (!flushed.open_tickets.is_empty()
                        && min_row_seq > min_needed.saturating_add(1))
                    || rows.len() >= 200
                    || last_seg_missing_start)
            {
                let (full_rows, incomplete) = if initial_incomplete {
                    (rows.clone(), true)
                } else {
                    self.fetch_all_thread_rows_through(&thread, &rows, false, true)
                        .await
                };
                if incomplete {
                    let partial_min_seq = full_rows
                        .iter()
                        .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                        .min()
                        .unwrap_or(0);
                    let partial_max_seq = full_rows
                        .iter()
                        .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                        .max()
                        .unwrap_or(0);
                    let (partial_tail_seg, partial_body_max, partial_non_meta_max) =
                        inspect_partial_tail_window(&full_rows);
                    let suppressed_tail = partial_tail_seg
                        .as_ref()
                        .filter(|seg| {
                            is_segment_already_suppressed(seg, &flushed.starts, &flushed.ends)
                        })
                        .cloned();
                    if !new_turn_started_for_this_failure
                        && flushed.open_tickets.is_empty()
                        && (flushed.anchored_failure_floor.is_some_and(|af| {
                            partial_max_seq <= af
                                || (partial_min_seq <= af.saturating_add(1)
                                    && partial_non_meta_max <= af)
                        }) || suppressed_tail.is_some())
                    {
                        let new_floor = flushed
                            .anchored_failure_floor
                            .unwrap_or(0)
                            .max(partial_max_seq);
                        let (sup_starts, sup_end) = match suppressed_tail {
                            Some(seg) => (seg.start_seqs, seg.end_seq),
                            None => (Vec::new(), None),
                        };
                        let dup_keys = format_bb_segment_keys(
                            &sup_starts,
                            sup_end,
                            Some(new_floor),
                            Some(&activity),
                            false,
                        );
                        let saved = self
                            .record_suppressed_bb_segment(
                                &wave,
                                &role,
                                &thread,
                                (sup_starts.clone(), sup_end, Some(new_floor)),
                                Some((activity.clone(), Some(new_floor), sequence)),
                                false,
                            )
                            .await;
                        let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                            wave: wave.clone(),
                            role: role.clone(),
                            thread: thread.clone(),
                            since_end_seq: None,
                            mark_unknown_dirty: true,
                        });
                        let can_observe_act = !check_live_before_activity
                            || self.is_current_live_thread(&wave, &role, &thread).await;
                        if can_observe_act {
                            let carry = if saved { Vec::new() } else { dup_keys };
                            if self
                                .try_wave_observe(
                                    wave.clone(),
                                    role.clone(),
                                    Observation::activity_with_seq_and_bounds(
                                        activity.clone(),
                                        thread.clone(),
                                        sequence,
                                        owner_settled,
                                        carry,
                                    ),
                                )
                                .await
                            {
                                if !saved {
                                    let _ = self.owner.send(OwnerMsg::SuppressTurn {
                                        wave,
                                        role,
                                        thread,
                                        start_seqs: sup_starts,
                                        end_seq: sup_end,
                                        floor_seq: Some(new_floor),
                                        consume_turn_started: false,
                                    });
                                }
                            } else if saved {
                                let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                                    wave,
                                    role,
                                    thread,
                                    start_seqs: Vec::new(),
                                    end_seq: None,
                                    floor_seq: Some(new_floor),
                                    failure: Some((activity, Some(new_floor), sequence)),
                                    consume_turn_started: false,
                                });
                            }
                        }
                        return;
                    }
                    if flushed.open_tickets.is_empty()
                        && let Some(seg) = partial_tail_seg.as_ref().filter(|seg| {
                            seg.first_seq > pre_settled_floor
                                && !is_segment_already_suppressed(
                                    seg,
                                    &flushed.starts,
                                    &flushed.ends,
                                )
                        })
                    {
                        let seg_keys = format_bb_segment_keys(
                            &seg.start_seqs,
                            seg.end_seq,
                            Some(seg.max_seq),
                            Some(&activity),
                            true,
                        );
                        let failure = Some((activity.clone(), Some(seg.max_seq), sequence));
                        let saved = self
                            .record_suppressed_bb_segment(
                                &wave,
                                &role,
                                &thread,
                                (seg.start_seqs.clone(), seg.end_seq, Some(seg.max_seq)),
                                failure.clone(),
                                true,
                            )
                            .await;
                        let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                            wave: wave.clone(),
                            role: role.clone(),
                            thread: thread.clone(),
                            since_end_seq: None,
                            mark_unknown_dirty: true,
                        });
                        let can_observe_act = !check_live_before_activity
                            || self.is_current_live_thread(&wave, &role, &thread).await;
                        if can_observe_act {
                            let carry = if saved { Vec::new() } else { seg_keys };
                            if self
                                .try_wave_observe(
                                    wave.clone(),
                                    role.clone(),
                                    Observation::activity_with_seq_and_bounds(
                                        activity,
                                        thread.clone(),
                                        sequence,
                                        owner_settled,
                                        carry,
                                    ),
                                )
                                .await
                            {
                                if !saved {
                                    let _ = self.owner.send(OwnerMsg::SuppressTurn {
                                        wave,
                                        role,
                                        thread,
                                        start_seqs: seg.start_seqs.clone(),
                                        end_seq: seg.end_seq,
                                        floor_seq: Some(seg.max_seq),
                                        consume_turn_started: true,
                                    });
                                }
                            } else if saved {
                                let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                                    wave,
                                    role,
                                    thread,
                                    start_seqs: Vec::new(),
                                    end_seq: None,
                                    floor_seq: Some(seg.max_seq),
                                    failure,
                                    consume_turn_started: true,
                                });
                            }
                        }
                        return;
                    }
                    let partial_min_match = partial_body_max
                        .filter(|&m| m > pre_settled_floor)
                        .unwrap_or(0);
                    let can_merge_tail_ticket = flushed
                        .open_tickets
                        .last()
                        .is_some_and(|t| t.turns_started_after == 0);
                    let partial_max_first = if !new_turn_started_for_this_failure
                        && (flushed.open_tickets.is_empty() || can_merge_tail_ticket)
                        && partial_body_max.is_none()
                        && partial_max_seq > pre_settled_floor
                    {
                        Some(partial_max_seq)
                    } else {
                        None
                    };
                    self.commit_bb_failure_ticket(
                        &wave,
                        &role,
                        &thread,
                        (
                            Some(pre_settled_floor),
                            partial_min_match,
                            partial_max_first,
                        ),
                        activity,
                        sequence,
                        check_live_before_activity,
                    )
                    .await;
                    return;
                }
                rows = full_rows;
            }

            if !flushed.open_tickets.is_empty() {
                let tail_turns_after = flushed
                    .open_tickets
                    .last()
                    .map_or(0, |t| t.turns_started_after);
                let strict_prior = strict_rows_before_terminal_turn(&rows);
                let Some((_, _, still_open_in_prior)) = self
                    .resolve_unanchored_failures_in_rows(
                        &wave,
                        &role,
                        &thread,
                        &strict_prior,
                        &mut flushed,
                    )
                    .await
                else {
                    self.commit_bb_failure_ticket(
                        &wave,
                        &role,
                        &thread,
                        (None, 0, None),
                        activity,
                        sequence,
                        check_live_before_activity,
                    )
                    .await;
                    return;
                };
                if still_open_in_prior {
                    let Some((_, _, still_open_in_full)) = self
                        .resolve_unanchored_failures_in_rows(
                            &wave,
                            &role,
                            &thread,
                            &rows,
                            &mut flushed,
                        )
                        .await
                    else {
                        self.commit_bb_failure_ticket(
                            &wave,
                            &role,
                            &thread,
                            (None, 0, None),
                            activity,
                            sequence,
                            check_live_before_activity,
                        )
                        .await;
                        return;
                    };
                    if still_open_in_full {
                        self.commit_bb_failure_ticket(
                            &wave,
                            &role,
                            &thread,
                            (None, 0, None),
                            activity,
                            sequence,
                            check_live_before_activity,
                        )
                        .await;
                        return;
                    }
                    if tail_turns_after == 0 {
                        let prior_rows = rows_before_terminal_turn(&rows);
                        let prior_settled =
                            latest_completed_turn_end_seq(&strict_prior).or(owner_settled);
                        let mirrored_ok = self
                            .mirror_outstanding_turns_from_tail(&wave, &role, &thread, &prior_rows)
                            .await;
                        let fseq_now = flushed.anchored_failure_floor.unwrap_or(0);
                        let can_observe_act = !check_live_before_activity
                            || self.is_current_live_thread(&wave, &role, &thread).await;
                        if can_observe_act
                            && !self
                                .try_wave_observe(
                                    wave.clone(),
                                    role.clone(),
                                    Observation::activity_with_seq_and_bounds(
                                        activity.clone(),
                                        thread.clone(),
                                        sequence,
                                        prior_settled,
                                        Vec::new(),
                                    ),
                                )
                                .await
                        {
                            let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                                wave,
                                role,
                                thread,
                                start_seqs: Vec::new(),
                                end_seq: None,
                                floor_seq: Some(fseq_now),
                                failure: Some((activity, Some(fseq_now), sequence)),
                                consume_turn_started: false,
                            });
                        } else if !mirrored_ok {
                            let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                                wave,
                                role,
                                thread,
                                since_end_seq: None,
                                mark_unknown_dirty: true,
                            });
                        }
                        return;
                    }
                    new_turn_started_for_this_failure = true;
                }
            }

            let (b2_tx, b2_rx) = oneshot::channel();
            let _ = self.owner.send(OwnerMsg::LookupFailureBaseline {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                reply: b2_tx,
            });
            let (owner_settled_now, _, _, _, _) =
                b2_rx
                    .await
                    .unwrap_or((owner_settled, None, true, false, false));
            let settled_floor = [
                owner_settled_now.unwrap_or(0),
                flushed.anchored_failure_floor.unwrap_or(0),
                flushed.starts.last().copied().unwrap_or(0),
                flushed.ends.last().copied().unwrap_or(0),
            ]
            .into_iter()
            .max()
            .unwrap_or(0);

            let segments = extract_bb_turn_segments(&rows);
            if let Some(seg) = segments
                .iter()
                .rfind(|seg| {
                    seg.first_seq > settled_floor
                        && !is_segment_already_suppressed(seg, &flushed.starts, &flushed.ends)
                })
                .cloned()
            {
                let strict_prior = strict_rows_before_terminal_turn(&rows);
                let prior_settled =
                    latest_completed_turn_end_seq(&strict_prior).or(owner_settled_now);
                let seg_keys = format_bb_segment_keys(
                    &seg.start_seqs,
                    seg.end_seq,
                    Some(seg.max_seq),
                    Some(&activity),
                    true,
                );
                let failure = Some((activity.clone(), Some(seg.max_seq), sequence));
                if !self
                    .record_suppressed_bb_segment(
                        &wave,
                        &role,
                        &thread,
                        (seg.start_seqs.clone(), seg.end_seq, Some(seg.max_seq)),
                        failure.clone(),
                        true,
                    )
                    .await
                {
                    let can_observe_act = !check_live_before_activity
                        || self.is_current_live_thread(&wave, &role, &thread).await;
                    if can_observe_act
                        && self
                            .try_wave_observe(
                                wave.clone(),
                                role.clone(),
                                Observation::activity_with_seq_and_bounds(
                                    activity,
                                    thread.clone(),
                                    sequence,
                                    prior_settled,
                                    seg_keys,
                                ),
                            )
                            .await
                    {
                        let _ = self.owner.send(OwnerMsg::SuppressTurn {
                            wave,
                            role,
                            thread,
                            start_seqs: seg.start_seqs,
                            end_seq: seg.end_seq,
                            floor_seq: Some(seg.max_seq),
                            consume_turn_started: true,
                        });
                    }
                    return;
                }
                let prior_rows = rows_before_terminal_turn(&rows);
                let mirrored_ok = self
                    .mirror_outstanding_turns_from_tail(&wave, &role, &thread, &prior_rows)
                    .await;
                let can_observe_act = !check_live_before_activity
                    || self.is_current_live_thread(&wave, &role, &thread).await;
                if can_observe_act
                    && !self
                        .try_wave_observe(
                            wave.clone(),
                            role.clone(),
                            Observation::activity_with_seq_and_bounds(
                                activity.clone(),
                                thread.clone(),
                                sequence,
                                prior_settled,
                                Vec::new(),
                            ),
                        )
                        .await
                {
                    let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                        wave,
                        role,
                        thread,
                        start_seqs: Vec::new(),
                        end_seq: None,
                        floor_seq: Some(seg.max_seq),
                        failure,
                        consume_turn_started: true,
                    });
                } else if !mirrored_ok {
                    let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                        wave,
                        role,
                        thread,
                        since_end_seq: None,
                        mark_unknown_dirty: true,
                    });
                }
                return;
            }

            let max_row_seq = rows
                .iter()
                .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                .max()
                .unwrap_or(0);
            let suppressed_last_seg = segments
                .last()
                .filter(|ls| is_segment_already_suppressed(ls, &flushed.starts, &flushed.ends))
                .cloned();
            let is_duplicate_of_anchored_failure = !new_turn_started_for_this_failure
                && (flushed
                    .anchored_failure_floor
                    .is_some_and(|af| max_row_seq <= af)
                    || suppressed_last_seg.is_some());
            if is_duplicate_of_anchored_failure {
                let strict_prior = strict_rows_before_terminal_turn(&rows);
                let prior_settled =
                    latest_completed_turn_end_seq(&strict_prior).or(owner_settled_now);
                let new_floor = flushed.anchored_failure_floor.unwrap_or(0).max(
                    suppressed_last_seg
                        .as_ref()
                        .map_or(max_row_seq, |ls| ls.max_seq),
                );
                if let Some(last_seg) = suppressed_last_seg {
                    let dup_keys = format_bb_segment_keys(
                        &last_seg.start_seqs,
                        last_seg.end_seq,
                        Some(new_floor),
                        Some(&activity),
                        false,
                    );
                    if !self
                        .record_suppressed_bb_segment(
                            &wave,
                            &role,
                            &thread,
                            (
                                last_seg.start_seqs.clone(),
                                last_seg.end_seq,
                                Some(new_floor),
                            ),
                            Some((activity.clone(), Some(new_floor), sequence)),
                            false,
                        )
                        .await
                    {
                        let can_observe_act = !check_live_before_activity
                            || self.is_current_live_thread(&wave, &role, &thread).await;
                        if can_observe_act
                            && self
                                .try_wave_observe(
                                    wave.clone(),
                                    role.clone(),
                                    Observation::activity_with_seq_and_bounds(
                                        activity,
                                        thread.clone(),
                                        sequence,
                                        prior_settled,
                                        dup_keys,
                                    ),
                                )
                                .await
                        {
                            let _ = self.owner.send(OwnerMsg::SuppressTurn {
                                wave,
                                role,
                                thread,
                                start_seqs: last_seg.start_seqs,
                                end_seq: last_seg.end_seq,
                                floor_seq: Some(new_floor),
                                consume_turn_started: false,
                            });
                        }
                        return;
                    }
                }
                let prior_rows = rows_before_terminal_turn(&rows);
                let _ = self
                    .mirror_outstanding_turns_from_tail(&wave, &role, &thread, &prior_rows)
                    .await;
                let can_observe_act = !check_live_before_activity
                    || self.is_current_live_thread(&wave, &role, &thread).await;
                if can_observe_act
                    && !self
                        .try_wave_observe(
                            wave.clone(),
                            role.clone(),
                            Observation::activity_with_seq_and_bounds(
                                activity.clone(),
                                thread.clone(),
                                sequence,
                                prior_settled,
                                Vec::new(),
                            ),
                        )
                        .await
                {
                    let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                        wave,
                        role,
                        thread,
                        start_seqs: Vec::new(),
                        end_seq: None,
                        floor_seq: Some(new_floor),
                        failure: Some((activity, Some(new_floor), sequence)),
                        consume_turn_started: false,
                    });
                }
                return;
            }

            self.commit_bb_failure_ticket(
                &wave,
                &role,
                &thread,
                (Some(settled_floor), 0, None),
                activity,
                sequence,
                check_live_before_activity,
            )
            .await;
        })
    }

    #[cfg(test)]
    pub(crate) async fn on_thread_signal(&self, up: protocol::Up) {
        let guard = self.acquire_terminal_signal_guard(&up);
        self.on_thread_signal_with_guard(up, guard).await;
    }

    pub(super) fn on_thread_signal_with_guard(
        &self,
        up: protocol::Up,
        queued_guard: Option<QueuedTerminalSignalGuard>,
    ) -> BoxFut<'_, ()> {
        Box::pin(async move {
            let _reconcile_guard = self.reconcile_lock.lock().await;
            drop(queued_guard);
            match up {
                protocol::Up::Thread {
                    signal,
                    thread_id,
                    meta,
                    error,
                    stop_reason,
                    model,
                    account,
                    sequence,
                    input_accepted,
                    ..
                } => {
                    let Ok(thread) = BbThreadId::parse(thread_id) else {
                        return;
                    };
                    let (wave, role, attempt, retiring) = match self
                        .resolve_worker_identity_checked(&thread, meta.as_ref())
                        .await
                    {
                        BbIdentityResolution::Resolved(w, r, a, ret) => (w, r, a, ret),
                        BbIdentityResolution::LateSpawnOnRetired(w, r, a) => {
                            if !matches!(signal, protocol::ThreadSignal::Archived)
                                && !self
                                    .try_wave_observe(
                                        w.clone(),
                                        r.clone(),
                                        Observation::Spawned {
                                            attempt: a,
                                            thread: thread.clone(),
                                        },
                                    )
                                    .await
                            {
                                self.enqueue_pending_late_spawn((w, r, a, thread));
                            }
                            return;
                        }
                        BbIdentityResolution::NotWorker => return,
                        BbIdentityResolution::TransientError(maybe_target) => {
                            if let Some((w, r, a)) = maybe_target {
                                if matches!(signal, protocol::ThreadSignal::Archived) {
                                    self.enqueue_pending_archive((w, r, a, thread));
                                } else {
                                    self.enqueue_pending_late_spawn((w, r, a, thread));
                                }
                            }
                            return;
                        }
                    };
                    if retiring {
                        if matches!(signal, protocol::ThreadSignal::Archived) {
                            self.handle_thread_archived(wave, role, thread, attempt)
                                .await;
                        }
                        return;
                    }
                    let parsed_model = model
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .and_then(|m| ModelId::parse(m).ok());
                    let parsed_account = account
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned);
                    match signal {
                        protocol::ThreadSignal::Created => {
                            self.call_wave_observe(
                                wave.clone(),
                                role.clone(),
                                Observation::Spawned {
                                    attempt,
                                    thread: thread.clone(),
                                },
                            )
                            .await;
                            self.observe_runtime_meta_if_present(
                                &wave,
                                &role,
                                &thread,
                                attempt,
                                parsed_model,
                                parsed_account,
                            )
                            .await;
                        }
                        protocol::ThreadSignal::Active => {
                            self.call_wave_observe(
                                wave.clone(),
                                role.clone(),
                                Observation::Spawned {
                                    attempt,
                                    thread: thread.clone(),
                                },
                            )
                            .await;
                            self.observe_runtime_meta_if_present(
                                &wave,
                                &role,
                                &thread,
                                attempt,
                                parsed_model,
                                parsed_account,
                            )
                            .await;
                            let (obs_ok, obs_applied) = self
                                .try_wave_observe_detailed(
                                    wave.clone(),
                                    role.clone(),
                                    Observation::activity_with_seq_and_bounds(
                                        Activity::Working,
                                        thread.clone(),
                                        sequence,
                                        None,
                                        Vec::new(),
                                    ),
                                )
                                .await;
                            if !obs_ok || obs_applied || sequence.is_none() {
                                let _ = self.owner.send(OwnerMsg::NoteTurnStartedAfterFailure {
                                    wave,
                                    role,
                                    thread,
                                });
                            }
                        }
                        protocol::ThreadSignal::Idle => {
                            let direct_refusal = stop_reason
                                .as_deref()
                                .filter(|sr| rex_wave_api::wave::is_refusal_stop_reason(sr))
                                .map(str::to_owned);
                            if direct_refusal.is_none() && self.has_queued_terminal_signal(&thread)
                            {
                                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                                    wave,
                                    role,
                                    thread,
                                    since_end_seq: None,
                                    mark_unknown_dirty: true,
                                });
                                return;
                            }
                            let rows_res =
                                self.fetch_recent_terminal_turn_rows_checked(&thread).await;
                            let row_refusal = if direct_refusal.is_some() {
                                None
                            } else {
                                rows_res
                                    .as_ref()
                                    .ok()
                                    .and_then(|(rows, _)| refusal_from_latest_turn(rows))
                            };
                            if let Some(reason) = direct_refusal.or(row_refusal) {
                                self.handle_terminal_failure_signal(
                                    (wave, role, attempt, thread),
                                    Activity::Refused { reason },
                                    sequence,
                                    rows_res,
                                    (parsed_model, parsed_account),
                                    true,
                                )
                                .await;
                                return;
                            }
                            if self.has_queued_terminal_signal(&thread) {
                                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                                    wave,
                                    role,
                                    thread,
                                    since_end_seq: None,
                                    mark_unknown_dirty: true,
                                });
                                return;
                            }
                            if !self
                                .try_wave_observe(
                                    wave.clone(),
                                    role.clone(),
                                    Observation::Spawned {
                                        attempt,
                                        thread: thread.clone(),
                                    },
                                )
                                .await
                            {
                                self.record_post_failure_idle_boundary(&wave, &role, &thread, None)
                                    .await;
                                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                                    wave,
                                    role,
                                    thread,
                                    since_end_seq: None,
                                    mark_unknown_dirty: true,
                                });
                                return;
                            }
                            let Ok((rows, initial_incomplete)) = rows_res else {
                                self.record_post_failure_idle_boundary(&wave, &role, &thread, None)
                                    .await;
                                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                                    wave,
                                    role,
                                    thread,
                                    since_end_seq: None,
                                    mark_unknown_dirty: true,
                                });
                                return;
                            };
                            let max_row_seq = rows
                                .iter()
                                .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                                .max();
                            if initial_incomplete {
                                self.record_post_failure_idle_boundary(
                                    &wave,
                                    &role,
                                    &thread,
                                    max_row_seq,
                                )
                                .await;
                                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                                    wave,
                                    role,
                                    thread,
                                    since_end_seq: None,
                                    mark_unknown_dirty: true,
                                });
                                return;
                            }
                            let fseq_now = max_row_seq.unwrap_or(0);
                            let (row_model, row_account) = extract_runtime_meta_from_rows(&rows);
                            self.observe_runtime_meta_if_present(
                                &wave,
                                &role,
                                &thread,
                                attempt,
                                parsed_model.or(row_model),
                                parsed_account.or(row_account),
                            )
                            .await;
                            let Some(mut flushed) = self
                                .flush_and_hydrate_bb_suppressions(&wave, &role, &thread)
                                .await
                            else {
                                self.record_post_failure_idle_boundary(
                                    &wave,
                                    &role,
                                    &thread,
                                    max_row_seq,
                                )
                                .await;
                                return;
                            };
                            let mut working_rows = rows;
                            if !flushed.open_tickets.is_empty() {
                                let min_base = flushed
                                    .open_tickets
                                    .iter()
                                    .map(|u| u.baseline_seq)
                                    .min()
                                    .unwrap_or(0);
                                let min_row_seq = working_rows
                                    .iter()
                                    .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                                    .min()
                                    .unwrap_or(0);
                                if min_row_seq > min_base.saturating_add(1) {
                                    let (full_rows, incomplete) = self
                                        .fetch_all_thread_rows_through(
                                            &thread,
                                            &working_rows,
                                            false,
                                            true,
                                        )
                                        .await;
                                    if incomplete {
                                        self.record_post_failure_idle_boundary(
                                            &wave,
                                            &role,
                                            &thread,
                                            max_row_seq,
                                        )
                                        .await;
                                        let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                                            wave,
                                            role,
                                            thread,
                                            since_end_seq: None,
                                            mark_unknown_dirty: true,
                                        });
                                        return;
                                    }
                                    working_rows = full_rows;
                                }
                                let Some((unresolved_act, unresolved_base, has_unresolved)) = self
                                    .resolve_unanchored_failures_in_rows(
                                        &wave,
                                        &role,
                                        &thread,
                                        &working_rows,
                                        &mut flushed,
                                    )
                                    .await
                                else {
                                    self.record_post_failure_idle_boundary(
                                        &wave,
                                        &role,
                                        &thread,
                                        max_row_seq,
                                    )
                                    .await;
                                    return;
                                };
                                if has_unresolved {
                                    if let Some(safe_max) = unresolved_base.filter(|&b| b > 0) {
                                        let safe_rows: Vec<serde_json::Value> = working_rows
                                            .iter()
                                            .filter(|r| {
                                                r.get("seq").and_then(|v| v.as_u64()).unwrap_or(0)
                                                    <= safe_max
                                            })
                                            .cloned()
                                            .collect();
                                        let _ = self
                                            .mirror_outstanding_turns_from_tail(
                                                &wave, &role, &thread, &safe_rows,
                                            )
                                            .await;
                                    }
                                    if let Some(act) = unresolved_act
                                        && self.is_current_live_thread(&wave, &role, &thread).await
                                        && self
                                            .try_wave_observe(
                                                wave.clone(),
                                                role.clone(),
                                                Observation::activity_with_bounds(
                                                    act,
                                                    thread.clone(),
                                                    unresolved_base,
                                                    Vec::new(),
                                                ),
                                            )
                                            .await
                                    {
                                        let _ = self.owner.send(
                                            OwnerMsg::MarkTicketActivityCommitted {
                                                wave: wave.clone(),
                                                role: role.clone(),
                                                thread: thread.clone(),
                                            },
                                        );
                                    }
                                    self.record_post_failure_idle_boundary(
                                        &wave,
                                        &role,
                                        &thread,
                                        unresolved_base,
                                    )
                                    .await;
                                    let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                                        wave,
                                        role,
                                        thread,
                                        since_end_seq: None,
                                        mark_unknown_dirty: true,
                                    });
                                    return;
                                }
                            }
                            let auth_activity = self.authoritative_activity(&wave, &role).await;
                            let auth_terminal_failure = matches!(
                                auth_activity,
                                Some(Activity::Refused { .. } | Activity::Errored { .. })
                            );
                            let has_active_failure = flushed.anchored_failure_floor.is_some()
                                || flushed.unsaved_failure.is_some()
                                || auth_terminal_failure;
                            if has_active_failure {
                                let max_sup_seq = flushed
                                    .starts
                                    .last()
                                    .copied()
                                    .into_iter()
                                    .chain(flushed.ends.last().copied())
                                    .max();
                                let effective_floor = flushed
                                    .anchored_failure_floor
                                    .or_else(|| {
                                        flushed.unsaved_failure.as_ref().and_then(|(_, s, _)| *s)
                                    })
                                    .or(max_sup_seq);
                                let mut recovered = has_unsuppressed_turn_after(
                                    &working_rows,
                                    &flushed.starts,
                                    &flushed.ends,
                                    effective_floor,
                                );
                                let needs_backfill = effective_floor.is_some_and(|fseq| {
                                    working_rows.len() >= 200
                                        || working_rows
                                            .iter()
                                            .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                                            .min()
                                            .is_some_and(|min_s| min_s > fseq)
                                });
                                if needs_backfill && let Some(fseq) = effective_floor {
                                    let (full_rows, incomplete) = self
                                        .fetch_all_thread_rows_through(
                                            &thread,
                                            &working_rows,
                                            false,
                                            true,
                                        )
                                        .await;
                                    if incomplete {
                                        self.record_post_failure_idle_boundary(
                                            &wave,
                                            &role,
                                            &thread,
                                            Some(fseq),
                                        )
                                        .await;
                                        let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                                            wave,
                                            role,
                                            thread,
                                            since_end_seq: None,
                                            mark_unknown_dirty: true,
                                        });
                                        return;
                                    }
                                    working_rows = full_rows;
                                    recovered = has_unsuppressed_turn_after(
                                        &working_rows,
                                        &flushed.starts,
                                        &flushed.ends,
                                        Some(fseq),
                                    );
                                }
                                if !recovered {
                                    let segments = extract_bb_turn_segments(&working_rows);
                                    let tail_ok = if effective_floor.is_none() {
                                        let (sup_starts, sup_end, sup_max) = match segments.last() {
                                            Some(seg) => {
                                                (seg.start_seqs.clone(), seg.end_seq, seg.max_seq)
                                            }
                                            None => (Vec::new(), None, fseq_now),
                                        };
                                        if !self
                                            .record_suppressed_bb_segment(
                                                &wave,
                                                &role,
                                                &thread,
                                                (sup_starts, sup_end, Some(sup_max)),
                                                flushed.unsaved_failure.clone(),
                                                false,
                                            )
                                            .await
                                        {
                                            self.record_post_failure_idle_boundary(
                                                &wave,
                                                &role,
                                                &thread,
                                                Some(sup_max),
                                            )
                                            .await;
                                            return;
                                        }
                                        let prior_rows = rows_before_terminal_turn(&working_rows);
                                        self.mirror_outstanding_turns_from_tail(
                                            &wave,
                                            &role,
                                            &thread,
                                            &prior_rows,
                                        )
                                        .await
                                    } else {
                                        if let Some(last_seg) = segments.last() {
                                            let already_fully_recorded = last_seg
                                                .start_seqs
                                                .iter()
                                                .all(|s| *s == 0 || flushed.starts.contains(s))
                                                && last_seg.end_seq.is_none_or(|e| {
                                                    e == 0 || flushed.ends.contains(&e)
                                                })
                                                && flushed
                                                    .anchored_failure_floor
                                                    .is_some_and(|af| af >= last_seg.max_seq);
                                            if is_segment_already_suppressed(
                                                last_seg,
                                                &flushed.starts,
                                                &flushed.ends,
                                            ) && !already_fully_recorded
                                                && !self
                                                    .record_suppressed_bb_segment(
                                                        &wave,
                                                        &role,
                                                        &thread,
                                                        (
                                                            last_seg.start_seqs.clone(),
                                                            last_seg.end_seq,
                                                            Some(last_seg.max_seq),
                                                        ),
                                                        flushed.unsaved_failure.clone(),
                                                        false,
                                                    )
                                                    .await
                                            {
                                                self.record_post_failure_idle_boundary(
                                                    &wave,
                                                    &role,
                                                    &thread,
                                                    effective_floor,
                                                )
                                                .await;
                                                return;
                                            }
                                        }
                                        self.mirror_outstanding_turns_from_tail(
                                            &wave,
                                            &role,
                                            &thread,
                                            &working_rows,
                                        )
                                        .await
                                    };
                                    let idle_floor = effective_floor.unwrap_or(fseq_now);
                                    if let Some((fail_act, _, fail_hseq)) = flushed.unsaved_failure
                                        && self.is_current_live_thread(&wave, &role, &thread).await
                                        && !self
                                            .try_wave_observe(
                                                wave.clone(),
                                                role.clone(),
                                                Observation::activity_with_seq_and_bounds(
                                                    fail_act.clone(),
                                                    thread.clone(),
                                                    fail_hseq,
                                                    None,
                                                    Vec::new(),
                                                ),
                                            )
                                            .await
                                    {
                                        let _ =
                                            self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                                                wave: wave.clone(),
                                                role: role.clone(),
                                                thread: thread.clone(),
                                                start_seqs: Vec::new(),
                                                end_seq: None,
                                                floor_seq: Some(idle_floor),
                                                failure: Some((
                                                    fail_act,
                                                    Some(idle_floor),
                                                    fail_hseq,
                                                )),
                                                consume_turn_started: false,
                                            });
                                        self.record_post_failure_idle_boundary(
                                            &wave,
                                            &role,
                                            &thread,
                                            Some(idle_floor),
                                        )
                                        .await;
                                        return;
                                    }
                                    if !tail_ok {
                                        let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                                            wave: wave.clone(),
                                            role: role.clone(),
                                            thread: thread.clone(),
                                            since_end_seq: None,
                                            mark_unknown_dirty: true,
                                        });
                                    }
                                    self.record_post_failure_idle_boundary(
                                        &wave,
                                        &role,
                                        &thread,
                                        Some(idle_floor),
                                    )
                                    .await;
                                    return;
                                }
                            }
                            if self.has_queued_terminal_signal(&thread) {
                                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                                    wave,
                                    role,
                                    thread,
                                    since_end_seq: None,
                                    mark_unknown_dirty: true,
                                });
                                return;
                            }
                            if self
                                .mirror_outstanding_turns_from_tail(
                                    &wave,
                                    &role,
                                    &thread,
                                    &working_rows,
                                )
                                .await
                                && !self.has_queued_terminal_signal(&thread)
                                && self.is_current_live_thread(&wave, &role, &thread).await
                            {
                                let settled_seq = latest_completed_turn_end_seq(&working_rows);
                                if self
                                    .try_wave_observe(
                                        wave.clone(),
                                        role.clone(),
                                        Observation::activity_with_seq_and_bounds(
                                            Activity::Idle,
                                            thread.clone(),
                                            sequence,
                                            settled_seq,
                                            Vec::new(),
                                        ),
                                    )
                                    .await
                                {
                                    let _ = self.owner.send(OwnerMsg::ClearUnsavedFailure {
                                        wave,
                                        role,
                                        thread,
                                        settled_seq,
                                    });
                                } else {
                                    let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                                        wave,
                                        role,
                                        thread,
                                        since_end_seq: None,
                                        mark_unknown_dirty: true,
                                    });
                                }
                            }
                        }
                        protocol::ThreadSignal::Failed => {
                            let msg = error.unwrap_or_else(|| "BB thread failed".into());
                            let is_direct_refusal = stop_reason
                                .as_deref()
                                .is_some_and(rex_wave_api::wave::is_refusal_stop_reason)
                                || rex_wave_api::wave::is_refusal_error_text(&msg);
                            let direct_failure_activity = || {
                                if is_direct_refusal {
                                    let reason = match stop_reason.as_deref() {
                                        Some(sr)
                                            if !msg
                                                .to_ascii_lowercase()
                                                .contains(&sr.to_ascii_lowercase()) =>
                                        {
                                            format!("{sr}: {msg}")
                                        }
                                        _ => msg.clone(),
                                    };
                                    Activity::Refused { reason }
                                } else {
                                    Activity::Errored { error: msg.clone() }
                                }
                            };
                            let rows_res =
                                self.fetch_recent_terminal_turn_rows_checked(&thread).await;
                            if input_accepted == Some(false) {
                                let activity = direct_failure_activity();
                                if !self
                                    .try_wave_observe(
                                        wave.clone(),
                                        role.clone(),
                                        Observation::Spawned {
                                            attempt,
                                            thread: thread.clone(),
                                        },
                                    )
                                    .await
                                {
                                    let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                                        wave,
                                        role,
                                        thread,
                                        start_seqs: Vec::new(),
                                        end_seq: None,
                                        floor_seq: None,
                                        failure: Some((activity, None, sequence)),
                                        consume_turn_started: false,
                                    });
                                    return;
                                }
                                let mut settled_seq = None;
                                if let Ok((ref rows, false)) = rows_res {
                                    let (row_model, row_account) =
                                        extract_runtime_meta_from_rows(rows);
                                    self.observe_runtime_meta_if_present(
                                        &wave,
                                        &role,
                                        &thread,
                                        attempt,
                                        parsed_model.or(row_model),
                                        parsed_account.or(row_account),
                                    )
                                    .await;
                                    let _ = self
                                        .mirror_outstanding_turns_from_tail(
                                            &wave, &role, &thread, rows,
                                        )
                                        .await;
                                    settled_seq = latest_completed_turn_end_seq(rows);
                                } else {
                                    self.observe_runtime_meta_if_present(
                                        &wave,
                                        &role,
                                        &thread,
                                        attempt,
                                        parsed_model,
                                        parsed_account,
                                    )
                                    .await;
                                }
                                if !self
                                    .try_wave_observe(
                                        wave.clone(),
                                        role.clone(),
                                        Observation::activity_with_seq_and_bounds(
                                            activity.clone(),
                                            thread.clone(),
                                            sequence,
                                            settled_seq,
                                            Vec::new(),
                                        ),
                                    )
                                    .await
                                {
                                    let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                                        wave,
                                        role,
                                        thread,
                                        start_seqs: Vec::new(),
                                        end_seq: None,
                                        floor_seq: settled_seq,
                                        failure: Some((activity, settled_seq, sequence)),
                                        consume_turn_started: false,
                                    });
                                }
                                return;
                            }
                            let row_refusal = if is_direct_refusal {
                                None
                            } else {
                                rows_res
                                    .as_ref()
                                    .ok()
                                    .and_then(|(rows, _)| refusal_from_latest_turn(rows))
                            };
                            let activity = if let Some(reason) = row_refusal {
                                Activity::Refused { reason }
                            } else {
                                direct_failure_activity()
                            };
                            self.handle_terminal_failure_signal(
                                (wave, role, attempt, thread),
                                activity,
                                sequence,
                                rows_res,
                                (parsed_model, parsed_account),
                                false,
                            )
                            .await;
                        }
                        protocol::ThreadSignal::Archived => {
                            self.handle_thread_archived(wave, role, thread, attempt)
                                .await;
                        }
                    }
                }
                protocol::Up::Interaction {
                    thread_id,
                    meta,
                    interaction,
                    sequence,
                } => {
                    let Ok(thread) = BbThreadId::parse(thread_id) else {
                        return;
                    };
                    let Some(pending) = parse_pending_interaction(&interaction) else {
                        return;
                    };
                    let (wave, role, attempt, retiring) = match self
                        .resolve_worker_identity_checked(&thread, meta.as_ref())
                        .await
                    {
                        BbIdentityResolution::Resolved(w, r, a, ret) => (w, r, a, ret),
                        BbIdentityResolution::LateSpawnOnRetired(w, r, a) => {
                            if !self
                                .try_wave_observe(
                                    w.clone(),
                                    r.clone(),
                                    Observation::Spawned {
                                        attempt: a,
                                        thread: thread.clone(),
                                    },
                                )
                                .await
                            {
                                self.enqueue_pending_late_spawn((w, r, a, thread));
                            }
                            return;
                        }
                        BbIdentityResolution::NotWorker => {
                            return;
                        }
                        BbIdentityResolution::TransientError(maybe_target) => {
                            if let Some((w, r, a)) = maybe_target {
                                self.enqueue_pending_late_spawn((w, r, a, thread));
                            }
                            return;
                        }
                    };
                    if retiring {
                        return;
                    }
                    self.call_wave_observe(
                        wave.clone(),
                        role.clone(),
                        Observation::Spawned {
                            attempt,
                            thread: thread.clone(),
                        },
                    )
                    .await;
                    self.call_wave_observe(
                        wave,
                        role,
                        Observation::activity_with_seq_and_bounds(
                            Activity::Blocked {
                                interaction: pending,
                            },
                            thread,
                            sequence,
                            None,
                            Vec::new(),
                        ),
                    )
                    .await;
                }
                _ => {}
            }
        })
    }

    pub(crate) async fn on_tool_call(
        self: &Arc<Self>,
        call_id: String,
        thread_raw: String,
        meta: Option<protocol::WaveMeta>,
        tool: String,
        args: serde_json::Value,
    ) {
        let send_reply = |ok: bool, text: String| async move {
            let _ = self
                .fire(protocol::Down::ToolResult { call_id, ok, text })
                .await;
        };

        let Ok(thread) = BbThreadId::parse(thread_raw) else {
            send_reply(false, "invalid BB thread id".into()).await;
            return;
        };
        let Some((wave, role, _, _)) = self.resolve_worker_identity(&thread, meta.as_ref()).await
        else {
            send_reply(false, format!("unrecognized wave worker thread {thread}")).await;
            return;
        };
        let Some(backend) = self.backend.get().cloned() else {
            send_reply(false, "rex-wave router unavailable".into()).await;
            return;
        };

        let router_handles_park = backend.handles_worker_wait_parking();
        let aborted_wait = Arc::new(AtomicBool::new(false));
        let worker_client = WorkerToolClient {
            bridge: self.clone(),
            backend,
            me: Principal::Worker {
                wave: wave.clone(),
                role: role.clone(),
            },
            wave: wave.clone(),
            role: role.clone(),
            thread,
            aborted_wait: aborted_wait.clone(),
        };

        if tool == "run_code" {
            let Some(runner) = self.code_runner.as_ref() else {
                send_reply(false, "run_code runner is not configured".into()).await;
                return;
            };
            let res = (runner)(worker_client, args).await;
            let key = (wave, role);
            if !router_handles_park && aborted_wait.load(Ordering::Relaxed) {
                self.restore_fallback_working_if_idle(&key).await;
            }
            match res {
                Ok(text) => send_reply(true, text).await,
                Err(err) => send_reply(false, err).await,
            }
            return;
        }

        let wire_json = serde_json::json!({ "cmd": tool, "args": args });
        let cmd: WireCommand = match serde_json::from_value(wire_json) {
            Ok(c) => c,
            Err(e) => {
                send_reply(false, format!("invalid arguments for {tool}: {e}")).await;
                return;
            }
        };

        match worker_client.call_wire(cmd).await {
            Ok(reply) => {
                let val = serde_json::to_value(&reply).unwrap_or(serde_json::Value::Null);
                let payload = val.get("value").unwrap_or(&val);
                let text = serde_json::to_string(payload).unwrap_or_else(|_| "null".into());
                send_reply(true, text).await;
            }
            Err(err) => {
                send_reply(false, err.to_string()).await;
            }
        }
    }

    pub(super) async fn authoritative_activity(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
    ) -> Option<Activity> {
        let backend = self.backend.get()?;
        let me = Principal::System {
            part: SystemPart::BbBridge,
        };
        let WireReply::WaveView(snap) = backend
            .call_as(me, WireCommand::WaveView(WaveView { wave: wave.clone() }))
            .await
            .ok()?
        else {
            return None;
        };
        snap.workers.into_iter().find_map(|(r, _, phase)| {
            if &r == role
                && let WorkerPhase::Live { activity, .. } = phase
            {
                Some(activity)
            } else {
                None
            }
        })
    }
}
