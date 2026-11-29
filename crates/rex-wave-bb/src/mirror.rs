//! Pure BB turn-window partitioning, turn-mirror extraction, and local BB project lookup.

use crate::normalize::{extract_refusal_from_row, is_retrying_provider_error};
use rex_wave_api::*;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CompletedTurn {
    pub(crate) anchor: String,
    pub(crate) turn_start_seq: Option<u64>,
    pub(crate) turn_start_seqs: Vec<u64>,
    pub(crate) turn_end_seq: u64,
    pub(crate) turn_start_at: u64,
    pub(crate) turn_end_at: u64,
    pub(crate) text: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum TurnMirrorCheck {
    Ignore,
    PostedViaTool {
        turn_start_at: u64,
        turn_end_at: u64,
        turn_end_seq: u64,
    },
    Unposted(CompletedTurn),
}

pub(crate) const MAX_TURN_BACKSCAN_PAGES: usize = 16_384;

pub(crate) fn sort_and_dedup_thread_rows(rows: &[serde_json::Value]) -> Vec<&serde_json::Value> {
    let mut ordered: Vec<&serde_json::Value> = rows.iter().collect();
    ordered.sort_by_key(|r| r.get("seq").and_then(|v| v.as_u64()).unwrap_or(0));
    ordered.dedup_by(|a, b| {
        let sa = a.get("seq").and_then(|v| v.as_u64());
        let sb = b.get("seq").and_then(|v| v.as_u64());
        sa.is_some() && sa == sb
    });
    ordered
}

pub(crate) fn is_failed_completion_status(status: Option<&str>) -> bool {
    matches!(
        status,
        Some("failed" | "cancelled" | "canceled" | "interrupted" | "aborted")
    )
}

pub(crate) fn is_nonmirrorable_completion_row(row: &serde_json::Value) -> bool {
    let status = row
        .get("data")
        .and_then(|d| d.get("status"))
        .and_then(|v| v.as_str());
    is_failed_completion_status(status) || extract_refusal_from_row(row).is_some()
}

pub(crate) fn is_bb_non_turn_metadata_row(row: &serde_json::Value) -> bool {
    matches!(
        row.get("type").and_then(|v| v.as_str()),
        Some(
            "thread/contextWindowUsage/updated"
                | "model/updated"
                | "account/updated"
                | "rateLimits/updated"
        )
    )
}

pub(crate) fn turn_tail_end_exclusive(ordered: &[&serde_json::Value], end_idx: usize) -> usize {
    ordered[end_idx + 1..]
        .iter()
        .position(|r| {
            matches!(
                r.get("type").and_then(|v| v.as_str()),
                Some("turn/started" | "client/turn/start" | "turn/completed")
            )
        })
        .map_or(ordered.len(), |rel| end_idx + 1 + rel)
}

pub(crate) fn partition_bb_turn_windows(ordered: &[&serde_json::Value]) -> Vec<(usize, usize)> {
    if ordered.is_empty() {
        return Vec::new();
    }
    let mut windows = Vec::new();
    let mut win_start = 0usize;
    let mut saw_client_start = false;
    let mut saw_turn_started = false;
    let mut saw_body = false;

    let mut idx = 0usize;
    while idx < ordered.len() {
        let ty = ordered[idx].get("type").and_then(|v| v.as_str());
        match ty {
            Some("client/turn/start") => {
                if idx > win_start && (saw_body || saw_client_start || saw_turn_started) {
                    windows.push((win_start, idx));
                    win_start = idx;
                    saw_turn_started = false;
                    saw_body = false;
                }
                saw_client_start = true;
                idx += 1;
            }
            Some("turn/started") => {
                if idx > win_start && (saw_body || saw_turn_started) {
                    windows.push((win_start, idx));
                    win_start = idx;
                    saw_client_start = false;
                    saw_body = false;
                }
                saw_turn_started = true;
                idx += 1;
            }
            Some("turn/completed") => {
                let tail_excl = turn_tail_end_exclusive(ordered, idx);
                windows.push((win_start, tail_excl));
                win_start = tail_excl;
                saw_client_start = false;
                saw_turn_started = false;
                saw_body = false;
                idx = tail_excl;
            }
            _ => {
                if !is_bb_non_turn_metadata_row(ordered[idx]) {
                    saw_body = true;
                }
                idx += 1;
            }
        }
    }
    if win_start < ordered.len() {
        windows.push((win_start, ordered.len()));
    }
    windows
}

pub(crate) fn is_nonmirrorable_turn_window(turn_window: &[&serde_json::Value]) -> bool {
    let Some(end_idx) = turn_window
        .iter()
        .rposition(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"))
    else {
        return true;
    };
    if is_nonmirrorable_completion_row(turn_window[end_idx]) {
        return true;
    }
    let start_idx = turn_window[..=end_idx]
        .iter()
        .position(|r| {
            matches!(
                r.get("type").and_then(|v| v.as_str()),
                Some("turn/started" | "client/turn/start")
            )
        })
        .unwrap_or(0);
    turn_window[start_idx..]
        .iter()
        .any(|r| !is_retrying_provider_error(r) && extract_refusal_from_row(r).is_some())
}

pub(crate) fn is_turn_window_suppressed(
    turn_window: &[&serde_json::Value],
    suppressed_starts: &BTreeSet<u64>,
    suppressed_ends: &BTreeSet<u64>,
) -> bool {
    if is_nonmirrorable_turn_window(turn_window) {
        return true;
    }
    let Some(end_idx) = turn_window
        .iter()
        .rposition(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"))
    else {
        return true;
    };
    if let Some(end_seq) = turn_window[end_idx].get("seq").and_then(|v| v.as_u64())
        && suppressed_ends.contains(&end_seq)
    {
        return true;
    }
    if turn_window[..=end_idx].iter().any(|r| {
        matches!(
            r.get("type").and_then(|v| v.as_str()),
            Some("turn/started" | "client/turn/start")
        ) && r
            .get("seq")
            .and_then(|v| v.as_u64())
            .is_some_and(|s| suppressed_starts.contains(&s))
    }) {
        return true;
    }
    false
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BbTurnSegment {
    pub(crate) first_seq: u64,
    pub(crate) start_seqs: Vec<u64>,
    pub(crate) end_seq: Option<u64>,
    pub(crate) max_seq: u64,
}

pub(crate) fn extract_bb_turn_segments(rows: &[serde_json::Value]) -> Vec<BbTurnSegment> {
    let ordered = sort_and_dedup_thread_rows(rows);
    let windows = partition_bb_turn_windows(&ordered);
    let mut out = Vec::new();
    for (ws, we) in windows {
        let slice = &ordered[ws..we];
        let end_idx = slice
            .iter()
            .rposition(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"));
        let end_seq = end_idx
            .and_then(|ei| slice[ei].get("seq").and_then(|v| v.as_u64()))
            .filter(|&s| s > 0);
        let search_slice = match end_idx {
            Some(ei) => &slice[..=ei],
            None => slice,
        };
        let mut start_seqs: Vec<u64> = search_slice
            .iter()
            .filter(|r| {
                matches!(
                    r.get("type").and_then(|v| v.as_str()),
                    Some("turn/started" | "client/turn/start")
                )
            })
            .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()).filter(|&s| s > 0))
            .collect();
        start_seqs.sort_unstable();
        start_seqs.dedup();
        let max_seq = slice
            .iter()
            .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
            .max()
            .unwrap_or(0);
        if let Some(first_seq) = start_seqs.first().copied().or(end_seq)
            && max_seq > 0
        {
            out.push(BbTurnSegment {
                first_seq,
                start_seqs,
                end_seq,
                max_seq,
            });
        }
    }
    out
}

pub(crate) fn inspect_partial_tail_window(
    rows: &[serde_json::Value],
) -> (Option<BbTurnSegment>, Option<u64>, u64) {
    let non_meta_max = rows
        .iter()
        .filter(|r| !is_bb_non_turn_metadata_row(r))
        .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
        .max()
        .unwrap_or(0);
    let ordered = sort_and_dedup_thread_rows(rows);
    let windows = partition_bb_turn_windows(&ordered);
    let Some(&(ws, we)) = windows.last() else {
        return (None, None, non_meta_max);
    };
    let slice = &ordered[ws..we];
    let end_idx = slice
        .iter()
        .rposition(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"));
    let end_seq = end_idx
        .and_then(|ei| slice[ei].get("seq").and_then(|v| v.as_u64()))
        .filter(|&s| s > 0);
    let search_slice = match end_idx {
        Some(ei) => &slice[..=ei],
        None => slice,
    };
    let mut start_seqs: Vec<u64> = search_slice
        .iter()
        .filter(|r| {
            matches!(
                r.get("type").and_then(|v| v.as_str()),
                Some("turn/started" | "client/turn/start")
            )
        })
        .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()).filter(|&s| s > 0))
        .collect();
    start_seqs.sort_unstable();
    start_seqs.dedup();
    let max_seq = slice
        .iter()
        .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
        .max()
        .unwrap_or(0);
    let has_body = slice.iter().any(|r| !is_bb_non_turn_metadata_row(r));
    let body_max = (has_body && max_seq > 0).then_some(max_seq);
    let seg = start_seqs
        .first()
        .copied()
        .or(end_seq)
        .filter(|_| max_seq > 0)
        .map(|first_seq| BbTurnSegment {
            first_seq,
            start_seqs,
            end_seq,
            max_seq,
        });
    (seg, body_max, non_meta_max)
}

pub(crate) fn is_segment_already_suppressed(
    seg: &BbTurnSegment,
    suppressed_starts: &BTreeSet<u64>,
    suppressed_ends: &BTreeSet<u64>,
) -> bool {
    seg.end_seq.is_some_and(|e| suppressed_ends.contains(&e))
        || seg.start_seqs.iter().any(|s| suppressed_starts.contains(s))
}

pub(crate) fn has_unsuppressed_turn_after(
    rows: &[serde_json::Value],
    suppressed_starts: &BTreeSet<u64>,
    suppressed_ends: &BTreeSet<u64>,
    floor: Option<u64>,
) -> bool {
    let Some(fseq) = floor else {
        return false;
    };
    extract_bb_turn_segments(rows).iter().any(|seg| {
        !is_segment_already_suppressed(seg, suppressed_starts, suppressed_ends)
            && seg.first_seq > fseq
    })
}

pub(crate) fn rows_before_terminal_turn(rows: &[serde_json::Value]) -> Vec<serde_json::Value> {
    let ordered = sort_and_dedup_thread_rows(rows);
    let windows = partition_bb_turn_windows(&ordered);
    let Some(&(last_ws, _)) = windows.last() else {
        return Vec::new();
    };
    let end_exclusive = if last_ws < ordered.len()
        && matches!(
            ordered[last_ws].get("type").and_then(|v| v.as_str()),
            Some("turn/started" | "client/turn/start")
        ) {
        last_ws + 1
    } else {
        last_ws
    };
    ordered[..end_exclusive]
        .iter()
        .map(|r| (*r).clone())
        .collect()
}

pub(crate) fn strict_rows_before_terminal_turn(
    rows: &[serde_json::Value],
) -> Vec<serde_json::Value> {
    let ordered = sort_and_dedup_thread_rows(rows);
    let windows = partition_bb_turn_windows(&ordered);
    let Some(&(last_ws, _)) = windows.last() else {
        return Vec::new();
    };
    ordered[..last_ws].iter().map(|r| (*r).clone()).collect()
}

pub(crate) fn latest_completed_turn_end_seq(rows: &[serde_json::Value]) -> Option<u64> {
    let ordered = sort_and_dedup_thread_rows(rows);
    let end_idx = ordered
        .iter()
        .rposition(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"))?;
    ordered[end_idx]
        .get("seq")
        .and_then(|v| v.as_u64())
        .filter(|&s| s > 0)
}

pub(crate) fn latest_nonfailed_turn_end_seq(rows: &[serde_json::Value]) -> Option<u64> {
    if rows.is_empty() {
        return None;
    }
    let ordered = sort_and_dedup_thread_rows(rows);
    let windows = partition_bb_turn_windows(&ordered);
    let &(ws, we) = windows.iter().rev().find(|&&(ws, we)| {
        ordered[ws..we]
            .iter()
            .any(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"))
    })?;
    let slice = &ordered[ws..we];
    if is_nonmirrorable_turn_window(slice) {
        return None;
    }
    let end_rel = slice
        .iter()
        .rposition(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"))?;
    Some(
        slice[end_rel]
            .get("seq")
            .and_then(|v| v.as_u64())
            .unwrap_or(0),
    )
}

pub(crate) fn mirrorable_turn_completions_in_order(
    rows: &[serde_json::Value],
    suppressed_starts: &BTreeSet<u64>,
    suppressed_ends: &BTreeSet<u64>,
) -> Vec<(u64, Option<u64>)> {
    if rows.is_empty() {
        return Vec::new();
    }
    let ordered = sort_and_dedup_thread_rows(rows);
    let windows = partition_bb_turn_windows(&ordered);
    let mut out = Vec::new();
    for (win_idx, &(ws, we)) in windows.iter().enumerate() {
        let slice = &ordered[ws..we];
        let Some(end_rel) = slice
            .iter()
            .rposition(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"))
        else {
            continue;
        };
        if is_turn_window_suppressed(slice, suppressed_starts, suppressed_ends) {
            continue;
        }
        let end_seq = slice[end_rel]
            .get("seq")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let next_start_at = windows[win_idx + 1..].iter().find_map(|&(nws, nwe)| {
            let nslice = &ordered[nws..nwe];
            let from = nslice
                .iter()
                .position(|r| {
                    matches!(
                        r.get("type").and_then(|v| v.as_str()),
                        Some("turn/started" | "client/turn/start")
                    )
                })
                .unwrap_or(0);
            nslice[from..]
                .iter()
                .filter_map(|r| r.get("createdAt").and_then(|v| v.as_u64()))
                .find(|&at| at > 0)
        });
        out.push((end_seq, next_start_at));
    }
    out
}

pub(crate) fn latest_completed_turn_missing_start_boundary(
    rows: &[serde_json::Value],
) -> Option<u64> {
    if rows.is_empty() {
        return None;
    }
    let ordered = sort_and_dedup_thread_rows(rows);
    let windows = partition_bb_turn_windows(&ordered);
    let &(ws, we) = windows.iter().rev().find(|&&(ws, we)| {
        ordered[ws..we]
            .iter()
            .any(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"))
    })?;
    if ws > 0 {
        return None;
    }
    let slice = &ordered[ws..we];
    if is_nonmirrorable_turn_window(slice) {
        return None;
    }
    let end_rel = slice
        .iter()
        .rposition(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"))?;
    let has_start = slice[..=end_rel].iter().any(|r| {
        matches!(
            r.get("type").and_then(|v| v.as_str()),
            Some("turn/started" | "client/turn/start")
        )
    });
    if has_start {
        return None;
    }
    ordered
        .first()
        .and_then(|r| r.get("seq").and_then(|v| v.as_u64()))
        .filter(|&s| s > 1)
}

pub(crate) fn inspect_turn_window(turn_window: &[&serde_json::Value]) -> TurnMirrorCheck {
    let Some(end_idx) = turn_window
        .iter()
        .rposition(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"))
    else {
        return TurnMirrorCheck::Ignore;
    };
    if is_nonmirrorable_turn_window(turn_window) {
        return TurnMirrorCheck::Ignore;
    }
    let end_row = turn_window[end_idx];
    let body_window = &turn_window[..=end_idx];
    let turn_end_seq = end_row.get("seq").and_then(|v| v.as_u64()).unwrap_or(0);

    let mut turn_start_seqs = Vec::new();
    for r in body_window {
        if matches!(
            r.get("type").and_then(|v| v.as_str()),
            Some("turn/started" | "client/turn/start")
        ) && let Some(s) = r.get("seq").and_then(|v| v.as_u64()).filter(|&s| s > 0)
            && !turn_start_seqs.contains(&s)
        {
            turn_start_seqs.push(s);
        }
    }
    let start_idx = body_window.iter().position(|r| {
        matches!(
            r.get("type").and_then(|v| v.as_str()),
            Some("turn/started" | "client/turn/start")
        )
    });
    let (first_start_seq, turn_start_at, slice) = match start_idx {
        Some(idx) => {
            let seq = body_window[idx]
                .get("seq")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let at = body_window[idx]
                .get("createdAt")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            (Some(seq), at, &body_window[idx..])
        }
        None => (None, 0, body_window),
    };
    let turn_start_seq = turn_start_seqs.last().copied().or(first_start_seq);

    let turn_end_at = end_row
        .get("createdAt")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);

    for row in slice {
        if row.get("type").and_then(|v| v.as_str()) != Some("item/completed") {
            continue;
        }
        let item = row.get("data").and_then(|d| d.get("item"));
        let Some(item) = item else { continue };
        if item.get("type").and_then(|v| v.as_str()) != Some("toolCall") {
            continue;
        }
        let status = item
            .get("status")
            .and_then(|v| v.as_str())
            .unwrap_or("completed");
        if matches!(status, "failed" | "error" | "cancelled" | "canceled") {
            continue;
        }
        let tool = item
            .get("tool")
            .or_else(|| item.get("name"))
            .and_then(|v| v.as_str())
            .unwrap_or("");
        if matches!(tool, "rex_room_post" | "room_post") {
            let is_dm = item
                .get("arguments")
                .and_then(|a| a.get("room"))
                .and_then(|rm| rm.get("ref"))
                .and_then(|v| v.as_str())
                == Some("dm");
            if !is_dm {
                return TurnMirrorCheck::PostedViaTool {
                    turn_start_at,
                    turn_end_at,
                    turn_end_seq,
                };
            }
        }
    }

    let mut last_completed: Option<(u64, String)> = None;
    let mut trailing_deltas = String::new();
    let mut last_delta_seq = 0u64;
    for row in slice {
        let seq = row.get("seq").and_then(|v| v.as_u64()).unwrap_or(0);
        let ty = row.get("type").and_then(|v| v.as_str()).unwrap_or("");
        let data = row.get("data").unwrap_or(&serde_json::Value::Null);
        match ty {
            "item/agentMessage/delta" => {
                if let Some(d) = data.get("delta").and_then(|v| v.as_str())
                    && !d.is_empty()
                {
                    trailing_deltas.push_str(d);
                    last_delta_seq = seq;
                }
            }
            "item/completed" => {
                let item = data.get("item").unwrap_or(&serde_json::Value::Null);
                if item.get("type").and_then(|v| v.as_str()) == Some("agentMessage") {
                    trailing_deltas.clear();
                    if let Some(t) = item.get("text").and_then(|v| v.as_str())
                        && !t.trim().is_empty()
                    {
                        last_completed = Some((seq, t.to_owned()));
                    }
                }
            }
            _ => {}
        }
    }

    let text = if !trailing_deltas.trim().is_empty() {
        let _ = last_delta_seq;
        trailing_deltas
    } else if let Some((_, t)) = last_completed {
        t
    } else {
        return TurnMirrorCheck::Ignore;
    };

    let anchor = if turn_end_seq > 0 {
        format!("e{turn_end_seq}")
    } else if let Some(s) = turn_start_seq {
        format!("s{s}")
    } else {
        "e0".to_owned()
    };

    TurnMirrorCheck::Unposted(CompletedTurn {
        anchor,
        turn_start_seq,
        turn_start_seqs,
        turn_end_seq,
        turn_start_at,
        turn_end_at,
        text,
    })
}

pub(crate) fn matches_turn_start_anchor_mirror_idem(
    existing_idem: &IdemKey,
    wave: &WaveSlug,
    role: &RoleName,
    thread: &BbThreadId,
    turn: &CompletedTurn,
) -> bool {
    turn.turn_start_seqs
        .iter()
        .copied()
        .chain(turn.turn_start_seq)
        .any(|s| {
            rex_wave_waves::matches_bb_start_anchor_mirror_idem(
                existing_idem,
                wave,
                role,
                thread,
                s,
            )
        })
}

pub(crate) fn inspect_latest_completed_turn(rows: &[serde_json::Value]) -> TurnMirrorCheck {
    if rows.is_empty() {
        return TurnMirrorCheck::Ignore;
    }
    let ordered = sort_and_dedup_thread_rows(rows);
    let windows = partition_bb_turn_windows(&ordered);
    let Some(&(ws, we)) = windows.iter().rev().find(|&&(ws, we)| {
        ordered[ws..we]
            .iter()
            .any(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"))
    }) else {
        return TurnMirrorCheck::Ignore;
    };
    inspect_turn_window(&ordered[ws..we])
}

#[cfg(test)]
pub(crate) fn extract_unposted_final_turn(rows: &[serde_json::Value]) -> Option<CompletedTurn> {
    match inspect_latest_completed_turn(rows) {
        TurnMirrorCheck::Unposted(turn) => Some(turn),
        TurnMirrorCheck::Ignore | TurnMirrorCheck::PostedViaTool { .. } => None,
    }
}

pub(crate) fn is_bb_thread_id(thread: &BbThreadId) -> bool {
    thread.runner_kind() == RunnerKind::Bb
}

pub(crate) fn parse_project_rows(val: &serde_json::Value, out: &mut BTreeMap<BbProjectId, String>) {
    let arr = val
        .as_array()
        .or_else(|| val.get("projects").and_then(|v| v.as_array()));
    let Some(rows) = arr else { return };
    for row in rows {
        if let (Some(id_raw), Some(name_raw)) = (
            row.get("id").and_then(|v| v.as_str()),
            row.get("name").and_then(|v| v.as_str()),
        ) {
            let name = name_raw.trim();
            if !name.is_empty()
                && let Ok(id) = BbProjectId::parse(id_raw)
            {
                out.insert(id, name.to_owned());
            }
        }
    }
}

/// The largest BB `projects.json` cache read.
pub(crate) const MAX_PROJECT_CACHE_BYTES: u64 = 16 * 1024 * 1024;

pub fn load_bb_projects_from_dir(dir: &Path) -> BTreeMap<BbProjectId, String> {
    let mut map = BTreeMap::new();
    let json_cache = dir.join("projects.json");
    if let Ok(raw) = rex_wave_fs::read_regular_bounded(&json_cache, MAX_PROJECT_CACHE_BYTES)
        && let Ok(val) = serde_json::from_slice::<serde_json::Value>(&raw)
    {
        parse_project_rows(&val, &mut map);
    }

    let db_path = dir.join("bb.db");
    if db_path.is_file()
        && let Ok(conn) = rusqlite::Connection::open_with_flags(
            &db_path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        && let Ok(mut stmt) = conn.prepare("SELECT id, name FROM projects")
        && let Ok(rows) = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
    {
        for row in rows.flatten() {
            let (id_str, name_raw) = row;
            let name = name_raw.trim();
            if !name.is_empty()
                && let Ok(id) = BbProjectId::parse(id_str)
            {
                map.insert(id, name.to_owned());
            }
        }
    }
    map
}
