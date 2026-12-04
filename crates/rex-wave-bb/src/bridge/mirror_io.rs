//! BB `EventsPage` backscanning, room turn mirroring, and live-worker reconciliation.

use super::BbBridge;
use crate::mirror::{
    MAX_TURN_BACKSCAN_PAGES, TurnMirrorCheck, extract_bb_turn_segments,
    has_unsuppressed_turn_after, inspect_latest_completed_turn, is_bb_thread_id,
    is_segment_already_suppressed, latest_completed_turn_end_seq,
    latest_completed_turn_missing_start_boundary, latest_nonfailed_turn_end_seq,
    matches_turn_start_anchor_mirror_idem, mirrorable_turn_completions_in_order,
    rows_before_terminal_turn,
};
use crate::normalize::{
    classify_missing_or_archived_thread, derive_latest_turn_activity,
    extract_runtime_meta_from_rows,
};
use crate::owner::OwnerMsg;
use crate::protocol;
use crate::suppression::{FlushedSuppressionState, PendingArchiveKey};
use rex_wave_api::read::Read;
use rex_wave_api::room::{Body, RoomEnsure, RoomEvent, RoomJoin, RoomOrigin, RoomPost, RoomRef};
use rex_wave_api::wave::{Activity, Observation, WaveView, WorkerPhase};
use rex_wave_api::*;
use rex_wave_waves::HostError;
use std::collections::BTreeSet;
use tokio::sync::oneshot;

struct DescBackscanOutcome {
    rows: Vec<serde_json::Value>,
    max_seq: Option<u64>,
    reached_origin: bool,
    stopped_by_predicate: bool,
    rpc_error: Option<HostError>,
    non_array: bool,
}

impl BbBridge {
    async fn backscan_thread_events_desc<F>(
        &self,
        thread: &BbThreadId,
        mut before_seq: Option<u64>,
        mut should_stop: F,
    ) -> DescBackscanOutcome
    where
        F: FnMut(&[serde_json::Value], Option<u64>) -> bool,
    {
        let mut rows = Vec::new();
        let mut max_seq: Option<u64> = None;
        let mut reached_origin = false;
        let mut stopped_by_predicate = false;
        let mut rpc_error = None;
        let mut non_array = false;
        for page_idx in 0..MAX_TURN_BACKSCAN_PAGES {
            if before_seq.is_some_and(|b| b <= 1) {
                reached_origin = true;
                break;
            }
            match self
                .rpc(protocol::Down::EventsPage {
                    req_id: 0,
                    thread_id: thread.to_string(),
                    after_seq: None,
                    before_seq,
                    limit: 200,
                    order: Some(protocol::EventsOrder::Desc),
                })
                .await
            {
                Ok(rows_val) => {
                    let Some(page) = rows_val.as_array() else {
                        non_array = true;
                        break;
                    };
                    if page.is_empty() {
                        reached_origin = true;
                        break;
                    }
                    let count = page.len();
                    let prev_before = before_seq;
                    for row in page {
                        if let Some(s) = row.get("seq").and_then(|v| v.as_u64()) {
                            max_seq = Some(max_seq.map_or(s, |cur| cur.max(s)));
                            before_seq = Some(before_seq.map_or(s, |cur| cur.min(s)));
                        }
                        rows.push(row.clone());
                    }
                    let hit_origin = count < 200 || before_seq.is_some_and(|b| b <= 1);
                    if should_stop(page, before_seq) {
                        stopped_by_predicate = true;
                        reached_origin = hit_origin;
                        break;
                    }
                    if hit_origin {
                        reached_origin = true;
                        break;
                    }
                    if before_seq == prev_before {
                        break;
                    }
                    if page_idx % 8 == 7 {
                        tokio::task::yield_now().await;
                    }
                }
                Err(err) => {
                    rpc_error = Some(err);
                    break;
                }
            }
        }
        DescBackscanOutcome {
            rows,
            max_seq,
            reached_origin,
            stopped_by_predicate,
            rpc_error,
            non_array,
        }
    }

    pub(super) async fn fetch_recent_thread_rows_checked(
        &self,
        thread: &BbThreadId,
    ) -> Result<Vec<serde_json::Value>, HostError> {
        let rows_val = self
            .rpc(protocol::Down::EventsPage {
                req_id: 0,
                thread_id: thread.to_string(),
                after_seq: None,
                before_seq: None,
                limit: 200,
                order: Some(protocol::EventsOrder::Desc),
            })
            .await?;
        Ok(rows_val.as_array().cloned().unwrap_or_default())
    }

    pub(super) async fn fetch_recent_terminal_turn_rows_checked(
        &self,
        thread: &BbThreadId,
    ) -> Result<(Vec<serde_json::Value>, bool), HostError> {
        let mut combined = self.fetch_recent_thread_rows_checked(thread).await?;
        let has_turn_marker = combined.iter().any(|r| {
            matches!(
                r.get("type").and_then(|v| v.as_str()),
                Some("turn/completed" | "turn/started" | "client/turn/start")
            )
        });
        if combined.len() < 200 || has_turn_marker {
            return Ok((combined, false));
        }
        let Some(before_seq) = combined
            .iter()
            .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
            .min()
        else {
            return Ok((combined, false));
        };
        let outcome = self
            .backscan_thread_events_desc(thread, Some(before_seq), |page, _| {
                page.iter().any(|r| {
                    matches!(
                        r.get("type").and_then(|v| v.as_str()),
                        Some("turn/started" | "client/turn/start")
                    )
                })
            })
            .await;
        combined.extend(outcome.rows);
        let backscan_incomplete = outcome.rpc_error.is_some() || outcome.non_array;
        Ok((combined, backscan_incomplete))
    }

    #[cfg(test)]
    pub(crate) async fn fetch_recent_thread_rows(
        &self,
        thread: &BbThreadId,
    ) -> Vec<serde_json::Value> {
        self.fetch_recent_thread_rows_checked(thread)
            .await
            .unwrap_or_default()
    }

    async fn backfill_latest_turn_rows(
        &self,
        thread: &BbThreadId,
        initial_rows: &[serde_json::Value],
        ever_connected: bool,
    ) -> (Vec<serde_json::Value>, bool) {
        let Some(before_seq) = latest_completed_turn_missing_start_boundary(initial_rows) else {
            return (initial_rows.to_vec(), false);
        };
        let mut combined = initial_rows.to_vec();
        let outcome = self
            .backscan_thread_events_desc(thread, Some(before_seq), |page, _| {
                page.iter().any(|r| {
                    matches!(
                        r.get("type").and_then(|v| v.as_str()),
                        Some("turn/started" | "client/turn/start" | "turn/completed")
                    )
                })
            })
            .await;
        combined.extend(outcome.rows);
        let complete = outcome.reached_origin || outcome.stopped_by_predicate;
        let history_incomplete = ever_connected && !complete;
        (combined, history_incomplete)
    }

    pub(super) async fn fetch_all_thread_rows_through(
        &self,
        thread: &BbThreadId,
        working_rows: &[serde_json::Value],
        already_reached_origin: bool,
        ever_connected: bool,
    ) -> (Vec<serde_json::Value>, bool) {
        if !ever_connected || already_reached_origin {
            return (working_rows.to_vec(), false);
        }
        let Some(before_seq) = working_rows
            .iter()
            .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
            .min()
            .filter(|&s| s > 1)
        else {
            return (working_rows.to_vec(), false);
        };
        let mut combined = working_rows.to_vec();
        let outcome = self
            .backscan_thread_events_desc(thread, Some(before_seq), |_, _| false)
            .await;
        combined.extend(outcome.rows);
        (combined, !outcome.reached_origin)
    }

    pub(super) async fn can_archive_worker_for_thread(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        expected_attempt: u32,
    ) -> Option<bool> {
        if !is_bb_thread_id(thread) {
            return Some(false);
        }
        if let Some(backend) = self.backend.get() {
            let snap = match backend
                .call_as(
                    Principal::System {
                        part: SystemPart::BbBridge,
                    },
                    WaveView { wave: wave.clone() }.into_wire(),
                )
                .await
            {
                Ok(WireReply::WaveView(snap)) => snap,
                Ok(_) | Err(ApiError::NotFound { .. }) => return Some(false),
                Err(_) => return None,
            };
            return Some(snap.workers.iter().any(|(r, spec, phase)| {
                r == role
                    && match phase {
                        WorkerPhase::Live { thread: t, .. }
                        | WorkerPhase::Retiring { thread: t, .. } => t == thread,
                        WorkerPhase::Requested { attempt } => {
                            *attempt == expected_attempt && self.routes_to_bb(&spec.provider)
                        }
                        WorkerPhase::Retired { .. } | WorkerPhase::Failed { .. } => false,
                    }
            }));
        }
        let (tx, rx) = oneshot::channel();
        if self
            .owner
            .send(OwnerMsg::LookupByRole {
                wave: wave.clone(),
                role: role.clone(),
                reply: tx,
            })
            .is_err()
        {
            return Some(false);
        }
        match rx.await {
            Ok(Some(rec)) => Some(
                !rec.foreign_bound
                    && rec.attempt == expected_attempt
                    && rec.thread.as_ref() == Some(thread),
            ),
            _ => Some(false),
        }
    }

    pub(crate) async fn handle_thread_archived(
        &self,
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        attempt: u32,
    ) {
        let key: PendingArchiveKey = (wave.clone(), role.clone(), attempt, thread.clone());
        match self
            .can_archive_worker_for_thread(&wave, &role, &thread, attempt)
            .await
        {
            Some(true) => {
                if self
                    .try_wave_observe(wave, role, Observation::archived_for(thread, Some(attempt)))
                    .await
                {
                    self.pending_archives
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&key);
                } else {
                    self.enqueue_pending_archive(key);
                }
            }
            Some(false) => {
                self.pending_archives
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&key);
            }
            None => {
                self.enqueue_pending_archive(key);
            }
        }
    }

    pub(crate) async fn is_current_live_thread(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
    ) -> bool {
        let (tx, rx) = oneshot::channel();
        if self
            .owner
            .send(OwnerMsg::LookupByRole {
                wave: wave.clone(),
                role: role.clone(),
                reply: tx,
            })
            .is_err()
        {
            return false;
        }
        match rx.await {
            Ok(Some(rec)) => !rec.foreign_bound && rec.live && rec.thread.as_ref() == Some(thread),
            Ok(None) => true,
            Err(_) => false,
        }
    }

    pub(crate) async fn mirror_outstanding_turns_from_tail(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        rows: &[serde_json::Value],
    ) -> bool {
        let Some(FlushedSuppressionState {
            starts: hyd_starts,
            ends: hyd_ends,
            ..
        }) = self
            .flush_and_hydrate_bb_suppressions(wave, role, thread)
            .await
        else {
            let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                since_end_seq: None,
                mark_unknown_dirty: true,
            });
            return false;
        };
        let (cur_tx, cur_rx) = oneshot::channel();
        let _ = self.owner.send(OwnerMsg::WorkerMirrorCursor {
            wave: wave.clone(),
            role: role.clone(),
            thread: thread.clone(),
            reply: cur_tx,
        });
        let (
            _cursor_seq,
            pending_mirror_since,
            last_mirrored_end_seq,
            ever_connected,
            mut suppressed_start_seqs,
            mut suppressed_end_seqs,
        ) = cur_rx
            .await
            .unwrap_or((None, None, 0, false, BTreeSet::new(), BTreeSet::new()));
        suppressed_start_seqs.extend(hyd_starts);
        suppressed_end_seqs.extend(hyd_ends);
        let settled_floor = match (pending_mirror_since, last_mirrored_end_seq) {
            (Some(pend), last_m) if last_m > 0 => last_m.min(pend.saturating_sub(1)),
            (Some(pend), _) => pend.saturating_sub(1),
            (None, last_m) => last_m,
        };
        let floor_opt = (settled_floor > 0).then_some(settled_floor);

        let mut working = rows.to_vec();
        if ever_connected && (floor_opt.is_some() || working.len() >= 200) {
            let init_before = working
                .iter()
                .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                .min();
            if let Some(cur_before) = init_before
                && cur_before > 1
                && (settled_floor == 0 || cur_before > settled_floor.saturating_add(1))
            {
                let outcome = self
                    .backscan_thread_events_desc(thread, Some(cur_before), |_, min_b| {
                        settled_floor > 0
                            && min_b.is_some_and(|b| b <= settled_floor.saturating_add(1))
                    })
                    .await;
                if outcome.rpc_error.is_some() {
                    let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                        wave: wave.clone(),
                        role: role.clone(),
                        thread: thread.clone(),
                        since_end_seq: Some(settled_floor.saturating_add(1)),
                        mark_unknown_dirty: false,
                    });
                    return false;
                }
                working.extend(outcome.rows);
            }
        }

        let completions: Vec<(u64, Option<u64>)> = mirrorable_turn_completions_in_order(
            &working,
            &suppressed_start_seqs,
            &suppressed_end_seqs,
        )
        .into_iter()
        .filter(|&(end_seq, _)| floor_opt.is_none_or(|fl| end_seq > fl))
        .collect();
        if completions.is_empty() {
            let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                since_end_seq: None,
                mark_unknown_dirty: false,
            });
            return true;
        }

        let total = completions.len();
        for (idx, (target_end_seq, next_start_at)) in completions.into_iter().enumerate() {
            let is_last = idx + 1 == total;
            let prefix_rows: Vec<serde_json::Value> = if target_end_seq > 0 {
                working
                    .iter()
                    .filter(|r| {
                        r.get("seq").and_then(|v| v.as_u64()).unwrap_or(0) <= target_end_seq
                    })
                    .cloned()
                    .collect()
            } else {
                working.clone()
            };
            if !self
                .mirror_completed_turn_from_rows_inner(
                    wave,
                    role,
                    thread,
                    &prefix_rows,
                    next_start_at,
                    is_last,
                )
                .await
            {
                return false;
            }
        }
        true
    }

    #[cfg(test)]
    pub(crate) async fn mirror_completed_turn_from_rows(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        rows: &[serde_json::Value],
    ) -> bool {
        self.mirror_completed_turn_from_rows_inner(wave, role, thread, rows, None, true)
            .await
    }

    async fn mirror_completed_turn_from_rows_inner(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        rows: &[serde_json::Value],
        next_turn_start_at: Option<u64>,
        clear_pending_on_settle: bool,
    ) -> bool {
        let _mirror_guard = self.mirror_lock.lock().await;
        let Some(end_seq_hint) = latest_nonfailed_turn_end_seq(rows) else {
            if clear_pending_on_settle {
                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                    since_end_seq: None,
                    mark_unknown_dirty: false,
                });
            }
            return true;
        };
        let allow_watermark_advance = clear_pending_on_settle && next_turn_start_at.is_none();
        let mark_pending = || {
            let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                since_end_seq: Some(end_seq_hint.max(1)),
                mark_unknown_dirty: false,
            });
            false
        };
        let settle_without_post = |seq: Seq,
                                   watermark_floor: Seq,
                                   end_seq: Option<u64>,
                                   anchor: Option<String>,
                                   claimed_seqs: Vec<Seq>| {
            let next_seq = if allow_watermark_advance {
                seq
            } else {
                watermark_floor
            };
            let _ = self.owner.send(OwnerMsg::AdvanceMirrorWatermark {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                seq: next_seq,
                end_seq,
                anchor,
                claimed_seqs,
                clear_pending: clear_pending_on_settle,
            });
            true
        };

        let Some(FlushedSuppressionState {
            starts: suppressed_starts,
            ends: suppressed_ends,
            ..
        }) = self
            .flush_and_hydrate_bb_suppressions(wave, role, thread)
            .await
        else {
            return mark_pending();
        };
        if end_seq_hint > 0
            && !mirrorable_turn_completions_in_order(rows, &suppressed_starts, &suppressed_ends)
                .iter()
                .any(|&(es, _)| es == end_seq_hint)
        {
            return settle_without_post(
                Seq::ORIGIN,
                Seq::ORIGIN,
                Some(end_seq_hint),
                None,
                Vec::new(),
            );
        }

        let Some(backend) = self.backend.get() else {
            return mark_pending();
        };
        let sys = Principal::System {
            part: SystemPart::BbBridge,
        };
        let snap = match backend
            .call_as(sys.clone(), WaveView { wave: wave.clone() }.into_wire())
            .await
        {
            Ok(WireReply::WaveView(snap)) => snap,
            Err(ApiError::NotFound { .. }) => {
                return settle_without_post(Seq::ORIGIN, Seq::ORIGIN, None, None, Vec::new());
            }
            _ => return mark_pending(),
        };
        let room = rex_wave_waves::wave_room(wave, &snap.spec.project);
        let worker_principal = Principal::Worker {
            wave: wave.clone(),
            role: role.clone(),
        };

        let anchor_hint = if end_seq_hint > 0 {
            format!("e{end_seq_hint}")
        } else {
            String::new()
        };
        let (wm_tx, wm_rx) = oneshot::channel();
        let _ = self.owner.send(OwnerMsg::MirrorState {
            wave: wave.clone(),
            role: role.clone(),
            thread: thread.clone(),
            end_seq: end_seq_hint,
            anchor: anchor_hint.clone(),
            reply: wm_tx,
        });
        let (watermark, already_mirrored, ever_connected, claimed_direct_posts) = wm_rx
            .await
            .unwrap_or((Seq::ORIGIN, false, false, BTreeSet::new()));
        if already_mirrored {
            return settle_without_post(
                watermark,
                watermark,
                (end_seq_hint > 0).then_some(end_seq_hint),
                (!anchor_hint.is_empty()).then_some(anchor_hint),
                Vec::new(),
            );
        }

        let (working_rows, history_incomplete) = self
            .backfill_latest_turn_rows(thread, rows, ever_connected)
            .await;
        if history_incomplete {
            return mark_pending();
        }
        let check = inspect_latest_completed_turn(&working_rows);

        let stream = StreamId::Room { room: room.clone() };
        let mut cursor = watermark;
        let mut room_head = watermark;
        let mut safe_watermark = watermark;
        let mut watermark_pinned = !allow_watermark_advance;
        let mut effective_next_start_at = next_turn_start_at;
        let mut checked_live_tail_after_turn = false;
        let completed = match check {
            TurnMirrorCheck::Ignore => {
                return settle_without_post(
                    watermark,
                    watermark,
                    (end_seq_hint > 0).then_some(end_seq_hint),
                    (!anchor_hint.is_empty()).then_some(anchor_hint),
                    Vec::new(),
                );
            }
            TurnMirrorCheck::PostedViaTool {
                turn_start_at,
                turn_end_at,
                turn_end_seq,
            } => {
                let mut tool_reached_end = false;
                let mut tool_claimed = Vec::new();
                loop {
                    let Ok(WireReply::Read(page)) = backend
                        .call_as(
                            sys.clone(),
                            Read::stream(stream.clone(), cursor, Some(500)).into_wire(),
                        )
                        .await
                    else {
                        return mark_pending();
                    };
                    let Some(last) = page.entries.last() else {
                        tool_reached_end = true;
                        break;
                    };
                    if last.seq <= cursor {
                        break;
                    }
                    cursor = last.seq;
                    for env in &page.entries {
                        if env.by == worker_principal
                            && let Event::Room(RoomEvent::Posted { idem, origin, .. }) = &env.event
                        {
                            let is_mirrored_row = *origin
                                == rex_wave_api::room::PostOrigin::MirroredTurn
                                || idem
                                    .as_ref()
                                    .is_some_and(rex_wave_waves::is_legacy_mirror_idem_key);
                            if !is_mirrored_row {
                                if ever_connected
                                    && effective_next_start_at.is_none()
                                    && !checked_live_tail_after_turn
                                    && turn_end_seq > 0
                                    && (turn_start_at == 0 || env.at.0 >= turn_start_at)
                                {
                                    checked_live_tail_after_turn = true;
                                    let Ok(tail_val) = self
                                        .rpc(protocol::Down::EventsPage {
                                            req_id: 0,
                                            thread_id: thread.to_string(),
                                            after_seq: Some(turn_end_seq),
                                            before_seq: None,
                                            limit: 20,
                                            order: None,
                                        })
                                        .await
                                    else {
                                        return mark_pending();
                                    };
                                    if let Some(tail_rows) = tail_val.as_array() {
                                        let next_start = tail_rows
                                            .iter()
                                            .filter(|r| {
                                                r.get("seq").and_then(|v| v.as_u64())
                                                    > Some(turn_end_seq)
                                                    && matches!(
                                                        r.get("type").and_then(|v| v.as_str()),
                                                        Some("turn/started" | "client/turn/start")
                                                    )
                                            })
                                            .filter_map(|r| {
                                                r.get("createdAt").and_then(|v| v.as_u64())
                                            })
                                            .find(|&at| at > 0);
                                        if let Some(ns) = next_start {
                                            watermark_pinned = true;
                                            effective_next_start_at = Some(ns);
                                        }
                                    }
                                }
                                let post_after = (turn_end_at > 0 && env.at.0 > turn_end_at)
                                    || effective_next_start_at.is_some_and(|ns| env.at.0 >= ns);
                                if post_after {
                                    watermark_pinned = true;
                                } else if !claimed_direct_posts.contains(&env.seq)
                                    && (turn_end_at > 0
                                        || effective_next_start_at.is_some()
                                        || tool_claimed.is_empty())
                                {
                                    tool_claimed.push(env.seq);
                                }
                            }
                        }
                        if !watermark_pinned {
                            safe_watermark = env.seq;
                        }
                    }
                    if page.entries.len() < 500 {
                        tool_reached_end = true;
                        break;
                    }
                }
                if !tool_reached_end {
                    return mark_pending();
                }
                return settle_without_post(
                    safe_watermark,
                    watermark,
                    (end_seq_hint > 0).then_some(end_seq_hint),
                    (!anchor_hint.is_empty()).then_some(anchor_hint),
                    tool_claimed,
                );
            }
            TurnMirrorCheck::Unposted(c) => c,
        };

        let Ok(idem_key) = rex_wave_waves::mirror_idem_key(wave, role, thread, &completed.anchor)
        else {
            return settle_without_post(
                watermark,
                watermark,
                (completed.turn_end_seq > 0).then_some(completed.turn_end_seq),
                Some(completed.anchor),
                Vec::new(),
            );
        };
        let trimmed = truncate_with_notice(&completed.text, 64 * 1024);

        let mut already_posted = false;
        let mut reached_end = false;
        let mut claimed_seqs = Vec::new();
        loop {
            let Ok(WireReply::Read(page)) = backend
                .call_as(
                    sys.clone(),
                    Read::stream(stream.clone(), cursor, Some(500)).into_wire(),
                )
                .await
            else {
                return mark_pending();
            };
            let Some(last) = page.entries.last() else {
                reached_end = true;
                break;
            };
            if last.seq <= cursor {
                break;
            }
            cursor = last.seq;
            room_head = last.seq;
            let count = page.entries.len();
            for env in &page.entries {
                if let Event::Room(RoomEvent::Posted { idem, origin, .. }) = &env.event {
                    if idem.as_ref() == Some(&idem_key) {
                        if !watermark_pinned {
                            safe_watermark = env.seq;
                        }
                        already_posted = true;
                        break;
                    }
                    let is_mirrored_row = *origin == rex_wave_api::room::PostOrigin::MirroredTurn
                        || idem
                            .as_ref()
                            .is_some_and(rex_wave_waves::is_legacy_mirror_idem_key);
                    if is_mirrored_row {
                        if env.by == worker_principal
                            && let Some(existing_idem) = idem.as_ref()
                            && matches_turn_start_anchor_mirror_idem(
                                existing_idem,
                                wave,
                                role,
                                thread,
                                &completed,
                            )
                        {
                            if !watermark_pinned {
                                safe_watermark = env.seq;
                            }
                            already_posted = true;
                            break;
                        }
                    } else if env.by == worker_principal
                        && !claimed_direct_posts.contains(&env.seq)
                        && (completed.turn_start_at == 0 || env.at.0 >= completed.turn_start_at)
                    {
                        if ever_connected
                            && effective_next_start_at.is_none()
                            && !checked_live_tail_after_turn
                            && completed.turn_end_seq > 0
                        {
                            checked_live_tail_after_turn = true;
                            let Ok(tail_val) = self
                                .rpc(protocol::Down::EventsPage {
                                    req_id: 0,
                                    thread_id: thread.to_string(),
                                    after_seq: Some(completed.turn_end_seq),
                                    before_seq: None,
                                    limit: 20,
                                    order: None,
                                })
                                .await
                            else {
                                return mark_pending();
                            };
                            if let Some(tail_rows) = tail_val.as_array() {
                                let next_start = tail_rows
                                    .iter()
                                    .filter(|r| {
                                        r.get("seq").and_then(|v| v.as_u64())
                                            > Some(completed.turn_end_seq)
                                            && matches!(
                                                r.get("type").and_then(|v| v.as_str()),
                                                Some("turn/started" | "client/turn/start")
                                            )
                                    })
                                    .filter_map(|r| r.get("createdAt").and_then(|v| v.as_u64()))
                                    .find(|&at| at > 0);
                                if let Some(ns) = next_start {
                                    watermark_pinned = true;
                                    effective_next_start_at = Some(ns);
                                }
                            }
                        }
                        let bounded_window =
                            completed.turn_end_at > 0 || effective_next_start_at.is_some();
                        let post_after_turn = (completed.turn_end_at > 0
                            && env.at.0 > completed.turn_end_at)
                            || effective_next_start_at.is_some_and(|ns| env.at.0 >= ns);
                        if post_after_turn {
                            watermark_pinned = true;
                        } else {
                            if !watermark_pinned {
                                safe_watermark = env.seq;
                            }
                            claimed_seqs.push(env.seq);
                            already_posted = true;
                            if !bounded_window {
                                break;
                            }
                        }
                    }
                }
                if !watermark_pinned {
                    safe_watermark = env.seq;
                }
            }
            if already_posted && !(completed.turn_end_at > 0 || effective_next_start_at.is_some()) {
                break;
            }
            if count < 500 {
                reached_end = true;
                break;
            }
        }

        if !already_posted && !reached_end {
            return mark_pending();
        }

        if already_posted {
            return settle_without_post(
                safe_watermark,
                watermark,
                (completed.turn_end_seq > 0).then_some(completed.turn_end_seq),
                Some(completed.anchor),
                claimed_seqs,
            );
        }

        let Ok(body) = Body::parse(trimmed) else {
            return settle_without_post(
                safe_watermark,
                watermark,
                (completed.turn_end_seq > 0).then_some(completed.turn_end_seq),
                Some(completed.anchor),
                Vec::new(),
            );
        };
        if self.has_queued_terminal_signal(thread) {
            return mark_pending();
        }
        let post_cmd = RoomPost::mirrored_turn(RoomRef::Id { id: room.clone() }, body, idem_key);
        let first_try = backend
            .call_as(worker_principal.clone(), post_cmd.clone().into_wire())
            .await;
        let post_res = match first_try {
            Err(ApiError::Denied { .. }) => {
                let _ = backend
                    .call_as(
                        sys.clone(),
                        RoomEnsure {
                            room: RoomRef::Id { id: room.clone() },
                            topic: None,
                            origin: Some(RoomOrigin::Wave { wave: wave.clone() }),
                        }
                        .into_wire(),
                    )
                    .await;
                let _ = backend
                    .call_as(
                        sys,
                        RoomJoin {
                            room: RoomRef::Id { id: room },
                            member: Some(worker_principal.clone()),
                            handle: Handle::parse(role.as_str()).ok(),
                        }
                        .into_wire(),
                    )
                    .await;
                if self.has_queued_terminal_signal(thread) {
                    return mark_pending();
                }
                backend
                    .call_as(worker_principal, post_cmd.into_wire())
                    .await
            }
            other => other,
        };
        if let Ok(WireReply::RoomPost(posted)) = post_res {
            let posted_head = if !watermark_pinned && posted.seq.0 == room_head.0.saturating_add(1)
            {
                posted.seq
            } else {
                safe_watermark
            };
            return settle_without_post(
                posted_head,
                watermark,
                (completed.turn_end_seq > 0).then_some(completed.turn_end_seq),
                Some(completed.anchor),
                Vec::new(),
            );
        }
        mark_pending()
    }

    pub(crate) async fn reconcile_live_workers(&self) {
        let _reconcile_guard = self.reconcile_lock.lock().await;
        self.drain_pending_archives().await;
        let (tx, rx) = oneshot::channel();
        if self
            .owner
            .send(OwnerMsg::ListLiveWorkers { reply: tx })
            .is_err()
        {
            return;
        }
        let Ok(workers) = rx.await else { return };
        'workers: for (
            wave,
            role,
            attempt,
            thread,
            tracked_activity,
            mut cursor_seq,
            pending_mirror_since,
            last_mirrored_end_seq,
            mut suppressed_start_seqs,
            mut suppressed_end_seqs,
        ) in workers
        {
            if self.has_queued_terminal_signal(&thread) {
                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                    wave,
                    role,
                    thread,
                    since_end_seq: None,
                    mark_unknown_dirty: true,
                });
                continue 'workers;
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
                continue 'workers;
            }
            let Some(mut flushed) = self
                .flush_and_hydrate_bb_suppressions(&wave, &role, &thread)
                .await
            else {
                continue 'workers;
            };
            suppressed_start_seqs.extend(flushed.starts.iter().copied());
            suppressed_end_seqs.extend(flushed.ends.iter().copied());
            flushed.starts = suppressed_start_seqs.clone();
            flushed.ends = suppressed_end_seqs.clone();
            let min_unanchored_base = flushed.open_tickets.iter().map(|u| u.baseline_seq).min();
            let initial_cursor = cursor_seq;
            let had_prev_cursor = initial_cursor.is_some();
            let mut forward_rows: Vec<serde_json::Value> = Vec::new();
            let mut backscan_rows: Vec<serde_json::Value> = Vec::new();
            let mut thread_gone: Option<Observation> = None;
            let mut saw_new_turn_start = false;
            let mut fetch_complete = true;
            if let Some(init_cur) = initial_cursor {
                loop {
                    match self
                        .rpc(protocol::Down::EventsPage {
                            req_id: 0,
                            thread_id: thread.to_string(),
                            after_seq: cursor_seq,
                            before_seq: None,
                            limit: 200,
                            order: None,
                        })
                        .await
                    {
                        Ok(rows_val) => {
                            let Some(rows) = rows_val.as_array() else {
                                break;
                            };
                            if rows.is_empty() {
                                break;
                            }
                            let count = rows.len();
                            let prev = cursor_seq;
                            for row in rows {
                                if let Some(s) = row.get("seq").and_then(|v| v.as_u64()) {
                                    cursor_seq = Some(cursor_seq.map_or(s, |cur| cur.max(s)));
                                }
                                if matches!(
                                    row.get("type").and_then(|v| v.as_str()),
                                    Some("turn/started" | "client/turn/start")
                                ) {
                                    saw_new_turn_start = true;
                                }
                                forward_rows.push(row.clone());
                            }
                            if count < 200 || cursor_seq == prev {
                                break;
                            }
                        }
                        Err(HostError::Rejected(msg)) => {
                            thread_gone = classify_missing_or_archived_thread(&msg);
                            fetch_complete = false;
                            break;
                        }
                        Err(HostError::Unreachable(_)) => {
                            fetch_complete = false;
                            break;
                        }
                    }
                }
                let forward_has_completion = forward_rows
                    .iter()
                    .any(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"));
                let forward_starts_with_turn_started = forward_rows
                    .first()
                    .and_then(|r| r.get("type").and_then(|v| v.as_str()))
                    == Some("turn/started");
                let needs_pending_backscan =
                    pending_mirror_since.is_some_and(|pend| pend <= init_cur);
                let needs_unanchored_backscan =
                    min_unanchored_base.is_some_and(|base| base < init_cur);
                let needs_failure_boundary_backscan = (flushed.anchored_failure_floor.is_some()
                    || !suppressed_start_seqs.is_empty())
                    && !forward_rows.is_empty();
                let needs_turn_start_backscan = forward_has_completion && !saw_new_turn_start;
                if fetch_complete
                    && (needs_pending_backscan
                        || needs_unanchored_backscan
                        || needs_failure_boundary_backscan
                        || forward_starts_with_turn_started
                        || needs_turn_start_backscan)
                {
                    let mut saw_turn_boundary = false;
                    let mut saw_completed_boundary = false;
                    let outcome = self
                        .backscan_thread_events_desc(
                            &thread,
                            Some(init_cur.saturating_add(1)),
                            |rows, min_b| {
                                for row in rows {
                                    let row_ty = row.get("type").and_then(|v| v.as_str());
                                    if row_ty == Some("turn/completed") {
                                        saw_completed_boundary = true;
                                        saw_turn_boundary = true;
                                    } else if matches!(
                                        row_ty,
                                        Some("turn/started" | "client/turn/start")
                                    ) {
                                        saw_turn_boundary = true;
                                    }
                                }
                                let covered_pending = pending_mirror_since
                                    .filter(|&p| p <= init_cur)
                                    .is_none_or(|pend| min_b.is_some_and(|b| b <= pend));
                                let covered_unanchored = min_unanchored_base
                                    .filter(|&b| b < init_cur)
                                    .is_none_or(|base| {
                                        base > 0
                                            && min_b.is_some_and(|b| b <= base.saturating_add(1))
                                    });
                                let covered_failure_boundary = !(needs_failure_boundary_backscan
                                    || forward_starts_with_turn_started)
                                    || saw_completed_boundary;
                                let covered_turn_start =
                                    !needs_turn_start_backscan || saw_turn_boundary;
                                covered_pending
                                    && covered_unanchored
                                    && covered_failure_boundary
                                    && covered_turn_start
                            },
                        )
                        .await;
                    if let Some(mx) = outcome.max_seq {
                        cursor_seq = Some(cursor_seq.map_or(mx, |cur| cur.max(mx)));
                    }
                    backscan_rows = outcome.rows;
                    if let Some(err) = outcome.rpc_error {
                        if let HostError::Rejected(msg) = err {
                            thread_gone = classify_missing_or_archived_thread(&msg);
                        }
                        fetch_complete = false;
                    }
                }
            } else {
                let base_settled = match (pending_mirror_since, last_mirrored_end_seq) {
                    (Some(pend), last_m) if last_m > 0 => last_m.min(pend.saturating_sub(1)),
                    (Some(pend), _) => pend.saturating_sub(1),
                    (None, last_m) => last_m,
                };
                let settled_floor = match min_unanchored_base {
                    Some(ub) => base_settled.min(ub),
                    None => base_settled,
                };
                let mut reached_turn_start = false;
                let outcome = self
                    .backscan_thread_events_desc(&thread, None, |rows, min_b| {
                        if rows.iter().any(|row| {
                            matches!(
                                row.get("type").and_then(|v| v.as_str()),
                                Some("turn/started" | "client/turn/start")
                            )
                        }) {
                            reached_turn_start = true;
                        }
                        settled_floor > 0
                            && reached_turn_start
                            && min_b.is_some_and(|b| b <= settled_floor)
                    })
                    .await;
                if let Some(mx) = outcome.max_seq {
                    cursor_seq = Some(cursor_seq.map_or(mx, |cur| cur.max(mx)));
                }
                forward_rows = outcome.rows;
                if let Some(err) = outcome.rpc_error {
                    if let HostError::Rejected(msg) = err {
                        thread_gone = classify_missing_or_archived_thread(&msg);
                    }
                    fetch_complete = false;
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
                continue 'workers;
            }
            if !self.is_current_live_thread(&wave, &role, &thread).await {
                continue;
            }
            let current_activity = self
                .authoritative_activity(&wave, &role)
                .await
                .unwrap_or(tracked_activity);
            if let Some(obs) = thread_gone {
                let already_terminal_failure = matches!(
                    current_activity,
                    Activity::Errored { .. } | Activity::Refused { .. }
                );
                if matches!(obs, Observation::Archived { .. }) {
                    self.handle_thread_archived(wave, role, thread, attempt)
                        .await;
                } else if !already_terminal_failure {
                    let scoped = match obs {
                        Observation::Activity {
                            activity,
                            host_seq,
                            settled_seq,
                            suppress_keys,
                            ..
                        } => Observation::Activity {
                            activity,
                            thread: Some(thread),
                            host_seq,
                            settled_seq,
                            suppress_keys,
                        },
                        other => other,
                    };
                    self.call_wave_observe(wave, role, scoped).await;
                }
                continue;
            }
            if !fetch_complete {
                continue;
            }
            let mut collected_rows = Vec::with_capacity(backscan_rows.len() + forward_rows.len());
            collected_rows.extend(backscan_rows.iter().cloned());
            collected_rows.extend(forward_rows.iter().cloned());
            let max_collected_seq = collected_rows
                .iter()
                .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                .max()
                .or(cursor_seq);
            let (row_model, row_account) = extract_runtime_meta_from_rows(&collected_rows);
            self.observe_runtime_meta_if_present(
                &wave,
                &role,
                &thread,
                attempt,
                row_model,
                row_account,
            )
            .await;
            let Some((unresolved_act, unresolved_base, has_unresolved)) = self
                .resolve_unanchored_failures_in_rows(
                    &wave,
                    &role,
                    &thread,
                    &collected_rows,
                    &mut flushed,
                )
                .await
            else {
                continue 'workers;
            };
            suppressed_start_seqs = flushed.starts.clone();
            suppressed_end_seqs = flushed.ends.clone();
            if has_unresolved {
                if let Some(safe_max) = unresolved_base.filter(|&b| b > 0) {
                    let safe_rows: Vec<serde_json::Value> = collected_rows
                        .iter()
                        .filter(|r| r.get("seq").and_then(|v| v.as_u64()).unwrap_or(0) <= safe_max)
                        .cloned()
                        .collect();
                    let _ = self
                        .mirror_outstanding_turns_from_tail(&wave, &role, &thread, &safe_rows)
                        .await;
                    let _ = self.owner.send(OwnerMsg::AdvanceSeq {
                        thread: thread.clone(),
                        seq: safe_max,
                    });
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
                    let _ = self.owner.send(OwnerMsg::MarkTicketActivityCommitted {
                        wave: wave.clone(),
                        role: role.clone(),
                        thread: thread.clone(),
                    });
                }
                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                    wave,
                    role,
                    thread,
                    since_end_seq: None,
                    mark_unknown_dirty: true,
                });
                continue 'workers;
            }
            let auth_terminal_failure = matches!(
                current_activity,
                Activity::Refused { .. } | Activity::Errored { .. }
            );
            let (
                active_unsaved_failure,
                suppress_historical_completions,
                anchor_floor_after,
                clear_failure_after,
            ) = match (flushed.anchored_failure_floor, flushed.unsaved_failure) {
                (Some(fseq), unsaved_opt) => {
                    if has_unsuppressed_turn_after(
                        &collected_rows,
                        &suppressed_start_seqs,
                        &suppressed_end_seqs,
                        Some(fseq),
                    ) {
                        (None, false, false, true)
                    } else {
                        (unsaved_opt, true, false, false)
                    }
                }
                (None, Some((act, Some(fseq), hseq))) => {
                    if has_unsuppressed_turn_after(
                        &collected_rows,
                        &suppressed_start_seqs,
                        &suppressed_end_seqs,
                        Some(fseq),
                    ) {
                        (None, false, false, true)
                    } else {
                        (Some((act, Some(fseq), hseq)), true, true, false)
                    }
                }
                (None, Some((act, None, hseq))) => (
                    Some((act, Some(max_collected_seq.unwrap_or(0)), hseq)),
                    true,
                    true,
                    false,
                ),
                (None, None) => {
                    if auth_terminal_failure {
                        let max_sup = suppressed_start_seqs
                            .last()
                            .copied()
                            .into_iter()
                            .chain(suppressed_end_seqs.last().copied())
                            .max();
                        let recovered = match max_sup {
                            Some(fseq) => has_unsuppressed_turn_after(
                                &collected_rows,
                                &suppressed_start_seqs,
                                &suppressed_end_seqs,
                                Some(fseq),
                            ),
                            None => had_prev_cursor && saw_new_turn_start,
                        };
                        (None, !recovered, !recovered, recovered)
                    } else {
                        (None, false, false, false)
                    }
                }
            };
            let mut derived_activity =
                if !had_prev_cursor || !forward_rows.is_empty() || clear_failure_after {
                    derive_latest_turn_activity(&collected_rows)
                } else {
                    None
                };
            if matches!(
                current_activity,
                Activity::Blocked { .. } | Activity::Parked { .. }
            ) && matches!(derived_activity, Some(Activity::Working))
            {
                derived_activity = None;
            }
            let mirror_rows: std::borrow::Cow<'_, [serde_json::Value]> =
                if suppress_historical_completions {
                    let segments = extract_bb_turn_segments(&collected_rows);
                    if let Some(last_seg) = segments.last() {
                        let already_fully_recorded = last_seg
                            .start_seqs
                            .iter()
                            .all(|s| *s == 0 || suppressed_start_seqs.contains(s))
                            && last_seg
                                .end_seq
                                .is_none_or(|e| e == 0 || suppressed_end_seqs.contains(&e))
                            && flushed
                                .anchored_failure_floor
                                .is_some_and(|af| af >= last_seg.max_seq);
                        let needs_upgrade = anchor_floor_after
                            || (matches!(derived_activity, Some(Activity::Idle))
                                && !already_fully_recorded)
                            || (is_segment_already_suppressed(
                                last_seg,
                                &suppressed_start_seqs,
                                &suppressed_end_seqs,
                            ) && !already_fully_recorded);
                        if needs_upgrade {
                            if !self
                                .record_suppressed_bb_segment(
                                    &wave,
                                    &role,
                                    &thread,
                                    (
                                        last_seg.start_seqs.clone(),
                                        last_seg.end_seq,
                                        Some(last_seg.max_seq),
                                    ),
                                    active_unsaved_failure.clone(),
                                    false,
                                )
                                .await
                            {
                                continue 'workers;
                            }
                            for &s in &last_seg.start_seqs {
                                suppressed_start_seqs.insert(s);
                            }
                            if let Some(e) = last_seg.end_seq {
                                suppressed_end_seqs.insert(e);
                            }
                        }
                    } else if anchor_floor_after
                        && !self
                            .record_suppressed_bb_segment(
                                &wave,
                                &role,
                                &thread,
                                (Vec::new(), None, Some(max_collected_seq.unwrap_or(0))),
                                active_unsaved_failure.clone(),
                                false,
                            )
                            .await
                    {
                        continue 'workers;
                    }
                    if matches!(derived_activity, Some(Activity::Idle | Activity::Working)) {
                        derived_activity = None;
                    }
                    std::borrow::Cow::Owned(rows_before_terminal_turn(&collected_rows))
                } else {
                    std::borrow::Cow::Borrowed(&collected_rows)
                };
            let derived_host_seq = active_unsaved_failure.as_ref().and_then(|(_, _, hs)| *hs);
            if let Some((ref fail_act, _, _)) = active_unsaved_failure {
                derived_activity = Some(fail_act.clone());
            }

            let floor = match (pending_mirror_since, initial_cursor, last_mirrored_end_seq) {
                (Some(pend), Some(cur), _) => cur.min(pend.saturating_sub(1)),
                (Some(pend), None, last_m) => {
                    if last_m > 0 {
                        last_m.min(pend.saturating_sub(1))
                    } else {
                        pend.saturating_sub(1)
                    }
                }
                (None, Some(cur), last_m) => {
                    if last_m > 0 {
                        cur.min(last_m)
                    } else {
                        cur
                    }
                }
                (None, None, last_m) => last_m,
            };
            let completions: Vec<(u64, Option<u64>)> = mirrorable_turn_completions_in_order(
                &mirror_rows,
                &suppressed_start_seqs,
                &suppressed_end_seqs,
            )
            .into_iter()
            .filter(|&(end_seq, _)| end_seq > floor)
            .collect();
            let total = completions.len();
            for (idx, (target_end_seq, next_start_at)) in completions.into_iter().enumerate() {
                if self.has_queued_terminal_signal(&thread) {
                    let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                        wave,
                        role,
                        thread,
                        since_end_seq: None,
                        mark_unknown_dirty: true,
                    });
                    continue 'workers;
                }
                let is_last = idx + 1 == total;
                let prefix_rows: Vec<serde_json::Value> = if target_end_seq > 0 {
                    mirror_rows
                        .iter()
                        .filter(|r| {
                            r.get("seq").and_then(|v| v.as_u64()).unwrap_or(0) <= target_end_seq
                        })
                        .cloned()
                        .collect()
                } else {
                    mirror_rows.to_vec()
                };
                if !self
                    .mirror_completed_turn_from_rows_inner(
                        &wave,
                        &role,
                        &thread,
                        &prefix_rows,
                        next_start_at,
                        is_last,
                    )
                    .await
                {
                    continue 'workers;
                }
                if target_end_seq > 0 {
                    let _ = self.owner.send(OwnerMsg::AdvanceSeq {
                        thread: thread.clone(),
                        seq: target_end_seq,
                    });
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
                continue 'workers;
            }
            if total == 0 && pending_mirror_since.is_some() {
                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                    since_end_seq: None,
                    mark_unknown_dirty: false,
                });
            }

            let is_clean_idle = matches!(derived_activity, Some(Activity::Idle));
            let settled_for_obs = if is_clean_idle {
                latest_completed_turn_end_seq(&collected_rows)
            } else {
                None
            };
            if let Some(activity) = derived_activity
                && self.is_current_live_thread(&wave, &role, &thread).await
                && !self
                    .try_wave_observe(
                        wave.clone(),
                        role.clone(),
                        Observation::activity_with_seq_and_bounds(
                            activity.clone(),
                            thread.clone(),
                            derived_host_seq,
                            settled_for_obs,
                            Vec::new(),
                        ),
                    )
                    .await
            {
                if matches!(
                    activity,
                    Activity::Refused { .. } | Activity::Errored { .. }
                ) {
                    let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                        wave: wave.clone(),
                        role: role.clone(),
                        thread: thread.clone(),
                        start_seqs: Vec::new(),
                        end_seq: None,
                        floor_seq: Some(cursor_seq.unwrap_or(0)),
                        failure: Some((activity, Some(cursor_seq.unwrap_or(0)), derived_host_seq)),
                        consume_turn_started: false,
                    });
                } else {
                    let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                        wave: wave.clone(),
                        role: role.clone(),
                        thread: thread.clone(),
                        since_end_seq: None,
                        mark_unknown_dirty: true,
                    });
                }
                continue 'workers;
            }
            if clear_failure_after || is_clean_idle {
                let _ = self.owner.send(OwnerMsg::ClearUnsavedFailure {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                    settled_seq: settled_for_obs,
                });
            }
            if let Some(seq) = cursor_seq {
                let _ = self.owner.send(OwnerMsg::AdvanceSeq {
                    thread: thread.clone(),
                    seq,
                });
            }
        }
    }
}
