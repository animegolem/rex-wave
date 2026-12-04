//! Single-threaded `BridgeOwner` actor managing BB worker state, WS RPC table, and live feed leases.

use crate::mirror::is_bb_thread_id;
use crate::protocol;
use crate::suppression::{
    BbFailureTicket, HydratedSuppressionData, PendingFailure, TrackedWorker, merge_pending_failure,
    merge_ticket_bounds,
};
use rex_wave_api::wave::{Activity, Observation, SuppressionKey, WaveEvent};
use rex_wave_api::*;
use rex_wave_waves::HostError;
use std::collections::{BTreeSet, HashMap};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

pub(crate) const RPC_TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) type MirrorStateReply = (Seq, bool, bool, BTreeSet<Seq>);
pub(crate) type FailureBaselineReply = (Option<u64>, Option<u64>, bool, bool, bool);

#[derive(Clone, Debug, Default)]
pub(crate) struct PendingUnsavedReply {
    pub(crate) starts: BTreeSet<u64>,
    pub(crate) ends: BTreeSet<u64>,
    pub(crate) floor: Option<u64>,
    pub(crate) consumed_anchors: BTreeSet<u64>,
    pub(crate) idle_anchor: Option<u64>,
    pub(crate) idle_ticket_id: Option<u64>,
    pub(crate) failure: Option<PendingFailure>,
    pub(crate) anchored_failure_floor: Option<u64>,
    pub(crate) turn_started_since_anchor: bool,
    pub(crate) open_tickets: Vec<BbFailureTicket>,
    pub(crate) hydrated: bool,
}

pub(crate) type LiveWorkerSnapshot = (
    WaveSlug,
    RoleName,
    u32,
    BbThreadId,
    Activity,
    Option<u64>,
    Option<u64>,
    u64,
    BTreeSet<u64>,
    BTreeSet<u64>,
);

pub(crate) type MirrorCursorSnapshot = (
    Option<u64>,
    Option<u64>,
    u64,
    bool,
    BTreeSet<u64>,
    BTreeSet<u64>,
);

pub(crate) type TicketShape = (u64, u64, u64, Option<u64>);

pub(crate) enum OwnerMsg {
    Connected {
        tx: mpsc::UnboundedSender<protocol::Down>,
        reply: oneshot::Sender<u64>,
    },
    Disconnected {
        conn_id: u64,
    },
    WaitConnected {
        reply: oneshot::Sender<()>,
    },
    Rpc {
        down: protocol::Down,
        started: oneshot::Sender<
            Result<(u64, oneshot::Receiver<Result<serde_json::Value, HostError>>), HostError>,
        >,
    },
    CancelRpc {
        req_id: u64,
    },
    Fire {
        down: protocol::Down,
        reply: oneshot::Sender<Result<(), HostError>>,
    },
    Result {
        req_id: u64,
        ok: bool,
        value: serde_json::Value,
    },
    BindThread {
        wave: WaveSlug,
        role: RoleName,
        attempt: u32,
        thread: BbThreadId,
    },
    FoldWave {
        wave: WaveSlug,
        event: WaveEvent,
    },
    LookupByThread {
        thread: BbThreadId,
        reply: oneshot::Sender<Option<(WaveSlug, RoleName, u32)>>,
    },
    LookupByRole {
        wave: WaveSlug,
        role: RoleName,
        reply: oneshot::Sender<Option<TrackedWorker>>,
    },
    ListLiveWorkers {
        reply: oneshot::Sender<Vec<LiveWorkerSnapshot>>,
    },
    WorkerMirrorCursor {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        reply: oneshot::Sender<MirrorCursorSnapshot>,
    },
    SuppressTurn {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        start_seqs: Vec<u64>,
        end_seq: Option<u64>,
        floor_seq: Option<u64>,
        consume_turn_started: bool,
    },
    QueueUnsavedSuppressions {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        start_seqs: Vec<u64>,
        end_seq: Option<u64>,
        floor_seq: Option<u64>,
        failure: Option<PendingFailure>,
        consume_turn_started: bool,
    },
    PendingUnsavedSuppressions {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        reply: oneshot::Sender<PendingUnsavedReply>,
    },
    AllocateOrMergeTicket {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        bounds: (Option<u64>, u64, Option<u64>),
        activity: Activity,
        host_seq: Option<u64>,
        needs_activity_commit: bool,
        reply: oneshot::Sender<(TicketShape, bool, bool)>,
    },
    MarkTicketSaved {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        ids: Vec<u64>,
        outcome_keys: Vec<(u64, SuppressionKey)>,
    },
    ResolveTicket {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        id: u64,
        start_seqs: Vec<u64>,
        end_seq: Option<u64>,
        resolved_max_seq: u64,
        promote_unsaved_activity: Option<(Activity, Option<u64>)>,
    },
    MarkTicketActivityCommitted {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
    },
    NoteTurnStartedAfterFailure {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
    },
    NoteIdleWhileAnchored {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        floor_seq: Option<u64>,
        ticket_id: Option<u64>,
        saved: bool,
        reply: Option<oneshot::Sender<Option<String>>>,
    },
    LookupFailureBaseline {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        reply: oneshot::Sender<FailureBaselineReply>,
    },
    ClearUnsavedFailure {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        settled_seq: Option<u64>,
    },
    HydrationStatus {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        reply: oneshot::Sender<Option<(BTreeSet<u64>, BTreeSet<u64>)>>,
    },
    ApplyHydratedSuppressions {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        hydrated: HydratedSuppressionData,
        reply: oneshot::Sender<(BTreeSet<u64>, BTreeSet<u64>)>,
    },
    AdvanceSeq {
        thread: BbThreadId,
        seq: u64,
    },
    AdvanceFeedSeq {
        thread: BbThreadId,
        seq: u64,
    },
    SetPendingMirror {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        since_end_seq: Option<u64>,
        mark_unknown_dirty: bool,
    },
    ThreadEvents {
        thread: BbThreadId,
        sequence: u64,
    },
    WatchOpen {
        thread: BbThreadId,
        after_seq: Option<u64>,
        reply: oneshot::Sender<(u64, mpsc::UnboundedReceiver<u64>)>,
    },
    WatchClose {
        thread: BbThreadId,
        lease_id: u64,
    },
    MirrorState {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        end_seq: u64,
        anchor: String,
        reply: oneshot::Sender<MirrorStateReply>,
    },
    AdvanceMirrorWatermark {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        seq: Seq,
        end_seq: Option<u64>,
        anchor: Option<String>,
        claimed_seqs: Vec<Seq>,
        clear_pending: bool,
    },
}

pub(crate) struct BridgeOwner {
    conn_id: u64,
    tx_down: Option<mpsc::UnboundedSender<protocol::Down>>,
    conn_waiters: Vec<oneshot::Sender<()>>,
    next_req_id: u64,
    next_lease_id: u64,
    pending: HashMap<u64, oneshot::Sender<Result<serde_json::Value, HostError>>>,
    workers_by_role: HashMap<(WaveSlug, RoleName), TrackedWorker>,
    role_by_thread: HashMap<BbThreadId, (WaveSlug, RoleName)>,
    watchers: HashMap<BbThreadId, Vec<(u64, mpsc::UnboundedSender<u64>)>>,
}

impl BridgeOwner {
    pub(crate) fn spawn() -> mpsc::UnboundedSender<OwnerMsg> {
        let (tx, rx) = mpsc::unbounded_channel();
        let owner = BridgeOwner {
            conn_id: 0,
            tx_down: None,
            conn_waiters: Vec::new(),
            next_req_id: 0,
            next_lease_id: 0,
            pending: HashMap::new(),
            workers_by_role: HashMap::new(),
            role_by_thread: HashMap::new(),
            watchers: HashMap::new(),
        };
        tokio::spawn(owner.run(rx));
        tx
    }

    async fn run(mut self, mut rx: mpsc::UnboundedReceiver<OwnerMsg>) {
        while let Some(msg) = rx.recv().await {
            match msg {
                OwnerMsg::Connected { tx, reply } => {
                    self.conn_id += 1;
                    let id = self.conn_id;
                    for (thread, subs) in &mut self.watchers {
                        subs.retain(|(_, s)| !s.is_closed());
                        if !subs.is_empty() {
                            let after_seq = self
                                .role_by_thread
                                .get(thread)
                                .and_then(|k| self.workers_by_role.get(k))
                                .and_then(|w| w.feed_seq.or(w.last_seq));
                            let _ = tx.send(protocol::Down::WatchThread {
                                thread_id: thread.to_string(),
                                after_seq,
                            });
                        }
                    }
                    self.watchers.retain(|_, subs| !subs.is_empty());
                    self.tx_down = Some(tx);
                    let _ = reply.send(id);
                    for w in self.conn_waiters.drain(..) {
                        let _ = w.send(());
                    }
                }
                OwnerMsg::Disconnected { conn_id } => {
                    if self.conn_id == conn_id {
                        self.tx_down = None;
                        for (_, waiter) in self.pending.drain() {
                            let _ = waiter
                                .send(Err(HostError::Unreachable("BB bridge disconnected".into())));
                        }
                    }
                }
                OwnerMsg::WaitConnected { reply } => {
                    if self.tx_down.is_some() {
                        let _ = reply.send(());
                    } else {
                        self.conn_waiters.push(reply);
                    }
                }
                OwnerMsg::Rpc { down, started } => {
                    let Some(tx) = &self.tx_down else {
                        let _ = started.send(Err(HostError::Unreachable(
                            "BB bridge is not connected".into(),
                        )));
                        continue;
                    };
                    self.next_req_id += 1;
                    let id = self.next_req_id;
                    let tagged = down.with_req_id(id);
                    if tx.send(tagged).is_err() {
                        self.tx_down = None;
                        let _ = started.send(Err(HostError::Unreachable(
                            "BB bridge write channel closed".into(),
                        )));
                    } else {
                        let (res_tx, res_rx) = oneshot::channel();
                        self.pending.insert(id, res_tx);
                        let _ = started.send(Ok((id, res_rx)));
                    }
                }
                OwnerMsg::CancelRpc { req_id } => {
                    self.pending.remove(&req_id);
                }
                OwnerMsg::Fire { down, reply } => {
                    let res = match &self.tx_down {
                        Some(tx) => tx.send(down).map_err(|_| {
                            HostError::Unreachable("BB bridge write channel closed".into())
                        }),
                        None => Err(HostError::Unreachable("BB bridge is not connected".into())),
                    };
                    let _ = reply.send(res);
                }
                OwnerMsg::Result { req_id, ok, value } => {
                    if let Some(waiter) = self.pending.remove(&req_id) {
                        if ok {
                            let _ = waiter.send(Ok(value));
                        } else {
                            let msg = value
                                .as_str()
                                .map(str::to_owned)
                                .unwrap_or_else(|| value.to_string());
                            let _ = waiter.send(Err(HostError::Rejected(msg)));
                        }
                    }
                }
                OwnerMsg::BindThread {
                    wave,
                    role,
                    attempt,
                    thread,
                } => {
                    if !is_bb_thread_id(&thread) {
                        continue;
                    }
                    if let Some(prev) = self.workers_by_role.get(&(wave.clone(), role.clone())) {
                        if attempt < prev.attempt {
                            continue;
                        }
                        if attempt == prev.attempt && (prev.foreign_bound || prev.thread.is_some())
                        {
                            continue;
                        }
                        if let Some(ref prev_th) = prev.thread
                            && prev_th != &thread
                        {
                            self.role_by_thread.remove(prev_th);
                        }
                    }
                    self.role_by_thread
                        .insert(thread.clone(), (wave.clone(), role.clone()));
                    let entry = self.workers_by_role.entry((wave, role)).or_insert_with(|| {
                        TrackedWorker::new_empty(
                            attempt,
                            Some(thread.clone()),
                            true,
                            Activity::Working,
                        )
                    });
                    let was_retiring = entry.retiring_or_terminal && entry.attempt == attempt;
                    entry.promote_or_bind_thread(attempt, thread, !was_retiring);
                }
                OwnerMsg::FoldWave { wave, event } => {
                    self.fold_wave(wave, event);
                }
                OwnerMsg::LookupByThread { thread, reply } => {
                    let out = self.role_by_thread.get(&thread).and_then(|(w, r)| {
                        let rec = self.workers_by_role.get(&(w.clone(), r.clone()))?;
                        (rec.live && !rec.foreign_bound && rec.thread.as_ref() == Some(&thread))
                            .then(|| (w.clone(), r.clone(), rec.attempt))
                    });
                    let _ = reply.send(out);
                }
                OwnerMsg::LookupByRole { wave, role, reply } => {
                    let _ = reply.send(self.workers_by_role.get(&(wave, role)).cloned());
                }
                OwnerMsg::ListLiveWorkers { reply } => {
                    let mut list = Vec::new();
                    for ((w, r), rec) in &self.workers_by_role {
                        if rec.live
                            && let Some(th) = &rec.thread
                            && is_bb_thread_id(th)
                        {
                            list.push((
                                w.clone(),
                                r.clone(),
                                rec.attempt,
                                th.clone(),
                                rec.activity.clone(),
                                rec.last_seq,
                                rec.pending_mirror_since,
                                rec.last_mirrored_end_seq,
                                rec.suppressed_start_seqs.clone(),
                                rec.suppressed_end_seqs.clone(),
                            ));
                        }
                    }
                    let _ = reply.send(list);
                }
                OwnerMsg::WorkerMirrorCursor {
                    wave,
                    role,
                    thread,
                    reply,
                } => {
                    let ever_connected = self.conn_id > 0;
                    let cur = match self
                        .workers_by_role
                        .get(&(wave, role))
                        .and_then(|r| r.get_for_thread(&thread))
                    {
                        Some(rec) => (
                            rec.last_seq,
                            rec.pending_mirror_since,
                            rec.last_mirrored_end_seq,
                            ever_connected,
                            rec.suppressed_start_seqs.clone(),
                            rec.suppressed_end_seqs.clone(),
                        ),
                        None => (
                            None,
                            None,
                            0,
                            ever_connected,
                            BTreeSet::new(),
                            BTreeSet::new(),
                        ),
                    };
                    let _ = reply.send(cur);
                }
                OwnerMsg::SuppressTurn {
                    wave,
                    role,
                    thread,
                    start_seqs,
                    end_seq,
                    floor_seq,
                    consume_turn_started,
                } => {
                    if let Some(root) = self.workers_by_role.get_mut(&(wave, role))
                        && let Some(rec) = root.mut_for_thread_or_pre_spawn(&thread)
                    {
                        for s in start_seqs {
                            if s > 0 {
                                rec.unsaved_suppressed_starts.remove(&s);
                                rec.suppressed_start_seqs.insert(s);
                            }
                        }
                        if let Some(e) = end_seq.filter(|&e| e > 0) {
                            rec.unsaved_suppressed_ends.remove(&e);
                            rec.suppressed_end_seqs.insert(e);
                        }
                        if let Some(f) = floor_seq {
                            if rec.unsaved_floor.is_some_and(|uf| uf <= f) {
                                rec.unsaved_floor = None;
                            }
                            rec.anchored_failure_floor =
                                Some(rec.anchored_failure_floor.map_or(f, |a| a.max(f)));
                        }
                        if consume_turn_started {
                            let tag_seq = floor_seq.or(end_seq).unwrap_or(0);
                            rec.unsaved_consumed_anchors.remove(&tag_seq);
                            rec.consumed_anchor_seqs.insert(tag_seq);
                            rec.last_consumed_anchor_seq =
                                rec.last_consumed_anchor_seq.max(tag_seq);
                            rec.turn_started_since_anchor = false;
                            rec.idle_seen_since_anchor = false;
                            rec.unsaved_idle_anchor = None;
                        }
                    }
                }
                OwnerMsg::QueueUnsavedSuppressions {
                    wave,
                    role,
                    thread,
                    start_seqs,
                    end_seq,
                    floor_seq,
                    failure,
                    consume_turn_started,
                } => {
                    if is_bb_thread_id(&thread)
                        && !self
                            .workers_by_role
                            .contains_key(&(wave.clone(), role.clone()))
                    {
                        let empty = TrackedWorker::new_empty(1, None, false, Activity::Working);
                        self.workers_by_role
                            .insert((wave.clone(), role.clone()), empty);
                    }
                    if let Some(root) = self.workers_by_role.get_mut(&(wave, role))
                        && let Some(rec) = root.mut_for_thread_or_pre_spawn(&thread)
                    {
                        for s in start_seqs {
                            if s > 0 && !rec.suppressed_start_seqs.contains(&s) {
                                rec.unsaved_suppressed_starts.insert(s);
                            }
                        }
                        if let Some(e) = end_seq.filter(|&e| e > 0)
                            && !rec.suppressed_end_seqs.contains(&e)
                        {
                            rec.unsaved_suppressed_ends.insert(e);
                        }
                        if let Some(f) = floor_seq {
                            rec.unsaved_floor =
                                Some(rec.unsaved_floor.map_or(f, |prev| prev.max(f)));
                            rec.anchored_failure_floor =
                                Some(rec.anchored_failure_floor.map_or(f, |a| a.max(f)));
                        }
                        if let Some((act, fseq, hseq)) = failure {
                            if let Some(b) = fseq {
                                rec.anchored_failure_floor =
                                    Some(rec.anchored_failure_floor.map_or(b, |a| a.max(b)));
                            }
                            merge_pending_failure(&mut rec.unsaved_failure, act, fseq, hseq);
                        }
                        if consume_turn_started {
                            let tag_seq = floor_seq.or(end_seq).unwrap_or(0);
                            if !rec.consumed_anchor_seqs.contains(&tag_seq) {
                                rec.unsaved_consumed_anchors.insert(tag_seq);
                            }
                            rec.consumed_anchor_seqs.insert(tag_seq);
                            rec.last_consumed_anchor_seq =
                                rec.last_consumed_anchor_seq.max(tag_seq);
                            rec.turn_started_since_anchor = false;
                            rec.idle_seen_since_anchor = false;
                            rec.unsaved_idle_anchor = None;
                        }
                        let fallback = rec.last_mirrored_end_seq.saturating_add(1);
                        rec.pending_mirror_since = Some(
                            rec.pending_mirror_since
                                .map_or(fallback, |prev| prev.min(fallback)),
                        );
                    }
                }
                OwnerMsg::PendingUnsavedSuppressions {
                    wave,
                    role,
                    thread,
                    reply,
                } => {
                    let out = match self
                        .workers_by_role
                        .get(&(wave, role))
                        .and_then(|r| r.get_for_thread(&thread))
                    {
                        Some(rec) => PendingUnsavedReply {
                            starts: rec.unsaved_suppressed_starts.clone(),
                            ends: rec.unsaved_suppressed_ends.clone(),
                            floor: rec.unsaved_floor,
                            consumed_anchors: rec.unsaved_consumed_anchors.clone(),
                            idle_anchor: rec.unsaved_idle_anchor,
                            idle_ticket_id: rec.unsaved_idle_ticket_id,
                            failure: rec.unsaved_failure.clone(),
                            anchored_failure_floor: rec.anchored_failure_floor,
                            turn_started_since_anchor: rec.turn_started_since_anchor
                                || rec.idle_seen_since_anchor,
                            open_tickets: rec.open_tickets.clone(),
                            hydrated: rec.hydrated_suppressions,
                        },
                        None => PendingUnsavedReply::default(),
                    };
                    let _ = reply.send(out);
                }
                OwnerMsg::AllocateOrMergeTicket {
                    wave,
                    role,
                    thread,
                    bounds,
                    activity,
                    host_seq,
                    needs_activity_commit,
                    reply,
                } => {
                    if is_bb_thread_id(&thread)
                        && !self
                            .workers_by_role
                            .contains_key(&(wave.clone(), role.clone()))
                    {
                        let empty = TrackedWorker::new_empty(1, None, false, Activity::Working);
                        self.workers_by_role
                            .insert((wave.clone(), role.clone()), empty);
                    }
                    let out = if let Some(root) = self.workers_by_role.get_mut(&(wave, role))
                        && let Some(rec) = root.mut_for_thread_or_pre_spawn(&thread)
                    {
                        rec.allocate_or_merge_ticket(
                            bounds,
                            activity,
                            host_seq,
                            needs_activity_commit,
                        )
                    } else {
                        ((1, bounds.0.unwrap_or(0), bounds.1, bounds.2), false, false)
                    };
                    let _ = reply.send(out);
                }
                OwnerMsg::MarkTicketSaved {
                    wave,
                    role,
                    thread,
                    ids,
                    outcome_keys,
                } => {
                    if let Some(root) = self.workers_by_role.get_mut(&(wave, role))
                        && let Some(rec) = root.mut_for_thread_or_pre_spawn(&thread)
                    {
                        for t in &mut rec.open_tickets {
                            if ids.contains(&t.id) {
                                t.saved_in_journal = true;
                            }
                            for (oid, ok) in &outcome_keys {
                                if *oid == t.id {
                                    t.saved_outcome_key = Some(ok.clone());
                                }
                            }
                        }
                    }
                }
                OwnerMsg::ResolveTicket {
                    wave,
                    role,
                    thread,
                    id,
                    start_seqs,
                    end_seq,
                    resolved_max_seq,
                    promote_unsaved_activity,
                } => {
                    if let Some(root) = self.workers_by_role.get_mut(&(wave, role))
                        && let Some(rec) = root.mut_for_thread_or_pre_spawn(&thread)
                    {
                        for s in start_seqs {
                            if s > 0 {
                                rec.unsaved_suppressed_starts.remove(&s);
                                rec.suppressed_start_seqs.insert(s);
                            }
                        }
                        if let Some(e) = end_seq.filter(|&e| e > 0) {
                            rec.unsaved_suppressed_ends.remove(&e);
                            rec.suppressed_end_seqs.insert(e);
                        }
                        rec.resolved_ticket_ids.insert(id);
                        rec.open_tickets.retain(|t| t.id != id);
                        rec.anchored_failure_floor = Some(
                            rec.anchored_failure_floor
                                .map_or(resolved_max_seq, |a| a.max(resolved_max_seq)),
                        );
                        for rem in &mut rec.open_tickets {
                            if rem.id > id {
                                rem.baseline_seq = rem.baseline_seq.max(resolved_max_seq);
                            }
                        }
                        if let Some((act, hseq)) = promote_unsaved_activity {
                            merge_pending_failure(
                                &mut rec.unsaved_failure,
                                act,
                                Some(resolved_max_seq),
                                hseq,
                            );
                        }
                    }
                }
                OwnerMsg::MarkTicketActivityCommitted { wave, role, thread } => {
                    if let Some(root) = self.workers_by_role.get_mut(&(wave, role))
                        && let Some(rec) = root.mut_for_thread_or_pre_spawn(&thread)
                    {
                        for u in &mut rec.open_tickets {
                            u.needs_activity_commit = false;
                        }
                    }
                }
                OwnerMsg::NoteTurnStartedAfterFailure { wave, role, thread } => {
                    if let Some(root) = self.workers_by_role.get_mut(&(wave, role))
                        && let Some(rec) = root.mut_for_thread_or_pre_spawn(&thread)
                    {
                        rec.turn_started_since_anchor = true;
                        rec.idle_seen_since_anchor = false;
                        rec.unsaved_idle_anchor = None;
                        rec.unsaved_idle_ticket_id = None;
                        for u in &mut rec.open_tickets {
                            u.turns_started_after = u.turns_started_after.saturating_add(1);
                        }
                    }
                }
                OwnerMsg::NoteIdleWhileAnchored {
                    wave,
                    role,
                    thread,
                    floor_seq,
                    ticket_id,
                    saved,
                    reply,
                } => {
                    let mut persist_key: Option<String> = None;
                    if let Some(root) = self.workers_by_role.get_mut(&(wave, role))
                        && let Some(rec) = root.mut_for_thread_or_pre_spawn(&thread)
                    {
                        let target_tid =
                            ticket_id.or_else(|| rec.open_tickets.last().map(|t| t.id));
                        if let Some(tid) = target_tid {
                            rec.max_idle_boundary_ticket_id =
                                rec.max_idle_boundary_ticket_id.max(tid);
                            for u in &mut rec.open_tickets {
                                if u.id <= tid {
                                    u.turns_started_after = u.turns_started_after.max(1);
                                }
                            }
                            if saved {
                                if rec.unsaved_idle_ticket_id.is_some_and(|u| u <= tid) {
                                    rec.unsaved_idle_ticket_id = None;
                                }
                            } else {
                                rec.unsaved_idle_ticket_id =
                                    Some(rec.unsaved_idle_ticket_id.map_or(tid, |u| u.max(tid)));
                                persist_key = Some(format!("fi:t{tid}"));
                            }
                        } else if floor_seq.is_some()
                            || rec.anchored_failure_floor.is_some()
                            || rec.unsaved_failure.is_some()
                            || matches!(
                                rec.activity,
                                Activity::Refused { .. } | Activity::Errored { .. }
                            )
                        {
                            let fseq = floor_seq
                                .or(rec.anchored_failure_floor)
                                .or_else(|| rec.settled_seq_floor())
                                .unwrap_or(0);
                            rec.idle_seen_since_anchor = true;
                            if saved {
                                if rec.unsaved_idle_anchor.is_some_and(|u| u <= fseq) {
                                    rec.unsaved_idle_anchor = None;
                                }
                            } else {
                                rec.unsaved_idle_anchor =
                                    Some(rec.unsaved_idle_anchor.map_or(fseq, |u| u.max(fseq)));
                                persist_key = Some(format!("fi:{fseq}"));
                            }
                        }
                    }
                    if let Some(tx) = reply {
                        let _ = tx.send(persist_key);
                    }
                }
                OwnerMsg::LookupFailureBaseline {
                    wave,
                    role,
                    thread,
                    reply,
                } => {
                    let out = match self
                        .workers_by_role
                        .get(&(wave, role))
                        .and_then(|r| r.get_for_thread(&thread))
                    {
                        Some(rec) => {
                            let effective_anchored = rec
                                .anchored_failure_floor
                                .into_iter()
                                .chain(rec.unsaved_floor)
                                .max();
                            let can_merge = rec
                                .open_tickets
                                .last()
                                .is_some_and(|t| t.turns_started_after == 0);
                            (
                                rec.settled_seq_floor(),
                                effective_anchored,
                                rec.open_tickets.is_empty(),
                                can_merge,
                                rec.turn_started_since_anchor || rec.idle_seen_since_anchor,
                            )
                        }
                        None => (None, None, true, false, false),
                    };
                    let _ = reply.send(out);
                }
                OwnerMsg::ClearUnsavedFailure {
                    wave,
                    role,
                    thread,
                    settled_seq,
                } => {
                    if let Some(root) = self.workers_by_role.get_mut(&(wave, role))
                        && let Some(rec) = root.mut_for_thread_or_pre_spawn(&thread)
                    {
                        rec.unsaved_failure = None;
                        rec.unsaved_floor = None;
                        rec.anchored_failure_floor = None;
                        rec.turn_started_since_anchor = false;
                        rec.idle_seen_since_anchor = false;
                        if let Some(seq) = settled_seq {
                            rec.last_settled_turn_seq = rec.last_settled_turn_seq.max(seq);
                        }
                    }
                }
                OwnerMsg::HydrationStatus {
                    wave,
                    role,
                    thread,
                    reply,
                } => {
                    let hydrated = self
                        .workers_by_role
                        .get(&(wave, role))
                        .and_then(|r| r.get_for_thread(&thread))
                        .and_then(|rec| {
                            rec.hydrated_suppressions.then(|| {
                                (
                                    rec.suppressed_start_seqs.clone(),
                                    rec.suppressed_end_seqs.clone(),
                                )
                            })
                        });
                    let _ = reply.send(hydrated);
                }
                OwnerMsg::ApplyHydratedSuppressions {
                    wave,
                    role,
                    thread,
                    hydrated,
                    reply,
                } => {
                    if is_bb_thread_id(&thread)
                        && !self
                            .workers_by_role
                            .contains_key(&(wave.clone(), role.clone()))
                    {
                        let empty = TrackedWorker::new_empty(1, None, false, Activity::Working);
                        self.workers_by_role
                            .insert((wave.clone(), role.clone()), empty);
                    }
                    let out = if let Some(root) = self.workers_by_role.get_mut(&(wave, role))
                        && let Some(rec) = root.mut_for_thread_or_pre_spawn(&thread)
                    {
                        for s in &hydrated.starts {
                            rec.unsaved_suppressed_starts.remove(s);
                        }
                        for e in &hydrated.ends {
                            rec.unsaved_suppressed_ends.remove(e);
                        }
                        for ca in &hydrated.consumed_anchor_seqs {
                            rec.unsaved_consumed_anchors.remove(ca);
                        }
                        rec.suppressed_start_seqs.extend(hydrated.starts);
                        rec.suppressed_end_seqs.extend(hydrated.ends);
                        if hydrated.max_mirrored_end > 0 {
                            rec.last_mirrored_end_seq =
                                rec.last_mirrored_end_seq.max(hydrated.max_mirrored_end);
                            rec.last_settled_turn_seq =
                                rec.last_settled_turn_seq.max(hydrated.max_mirrored_end);
                        }
                        if hydrated.max_settled_seq > 0 {
                            rec.last_settled_turn_seq =
                                rec.last_settled_turn_seq.max(hydrated.max_settled_seq);
                        }
                        if let Some(f) = hydrated.anchored_floor {
                            if rec.unsaved_floor.is_some_and(|uf| uf <= f) {
                                rec.unsaved_floor = None;
                            }
                            rec.anchored_failure_floor =
                                Some(rec.anchored_failure_floor.map_or(f, |a| a.max(f)));
                        }
                        rec.consumed_anchor_seqs
                            .extend(hydrated.consumed_anchor_seqs);
                        rec.last_consumed_anchor_seq = rec
                            .last_consumed_anchor_seq
                            .max(hydrated.last_consumed_anchor_seq);
                        rec.max_idle_boundary_ticket_id = rec
                            .max_idle_boundary_ticket_id
                            .max(hydrated.max_idle_boundary_ticket_id);
                        rec.turn_started_since_anchor |= hydrated.turn_started_since_anchor;
                        rec.idle_seen_since_anchor |= hydrated.idle_seen_since_anchor;
                        if hydrated.last_activity_host_seq > rec.last_activity_host_seq {
                            rec.last_activity_host_seq = hydrated.last_activity_host_seq;
                            if let Some(h_act) = hydrated.hydrated_activity {
                                let next_act = rec.activity.merge_precedence(h_act);
                                rec.pending_interaction = match &next_act {
                                    Activity::Blocked { interaction } => Some(interaction.clone()),
                                    _ => None,
                                };
                                rec.activity = next_act;
                            }
                        }
                        rec.last_idle_host_seq =
                            rec.last_idle_host_seq.max(hydrated.last_idle_host_seq);
                        if let Some((h_act, h_seq, h_hseq)) = hydrated.unsaved_failure
                            && rec.unsaved_failure.is_none()
                            && !h_hseq.filter(|&s| s > 0).is_some_and(|s| {
                                s <= rec.last_activity_host_seq || s <= rec.last_idle_host_seq
                            })
                        {
                            rec.unsaved_failure = Some((h_act, h_seq, h_hseq));
                        }
                        if hydrated.max_ticket_id >= rec.next_ticket_id {
                            rec.next_ticket_id = hydrated.max_ticket_id + 1;
                        }
                        for rid in hydrated.resolved_ticket_ids {
                            rec.resolved_ticket_ids.insert(rid);
                            rec.open_tickets.retain(|t| t.id != rid);
                        }
                        for ht in hydrated.open_tickets {
                            if rec.resolved_ticket_ids.contains(&ht.id) {
                                continue;
                            }
                            if let Some(existing) =
                                rec.open_tickets.iter_mut().find(|t| t.id == ht.id)
                            {
                                let prev_shape = (
                                    existing.baseline_seq,
                                    existing.min_match_seq,
                                    existing.max_first_seq,
                                );
                                let merged_base = existing.baseline_seq.max(ht.baseline_seq);
                                let (merged_min, merged_max_first) = merge_ticket_bounds(
                                    existing.min_match_seq,
                                    existing.max_first_seq,
                                    ht.min_match_seq,
                                    ht.max_first_seq,
                                );
                                let merged_shape = (merged_base, merged_min, merged_max_first);
                                let ht_shape =
                                    (ht.baseline_seq, ht.min_match_seq, ht.max_first_seq);
                                existing.saved_in_journal = (existing.saved_in_journal
                                    && prev_shape == merged_shape)
                                    || (ht.saved_in_journal && ht_shape == merged_shape);
                                existing.baseline_seq = merged_base;
                                existing.min_match_seq = merged_min;
                                existing.max_first_seq = merged_max_first;
                                existing.turns_started_after =
                                    existing.turns_started_after.max(ht.turns_started_after);
                                if existing.saved_outcome_key.is_none() {
                                    existing.saved_outcome_key = ht.saved_outcome_key;
                                }
                                if let Some(h_act) = ht.activity {
                                    let preserve_refusal = existing
                                        .activity
                                        .as_ref()
                                        .is_some_and(|cur| cur.blocks_downgrade_by(&h_act));
                                    if !preserve_refusal {
                                        existing.activity = Some(h_act);
                                        if ht.host_seq.is_some() {
                                            existing.host_seq = ht.host_seq;
                                        }
                                    } else if existing.host_seq.is_none() {
                                        existing.host_seq = ht.host_seq;
                                    }
                                    existing.needs_activity_commit |= ht.needs_activity_commit;
                                }
                            } else {
                                if ht.id >= rec.next_ticket_id {
                                    rec.next_ticket_id = ht.id + 1;
                                }
                                rec.open_tickets.push(ht);
                                rec.open_tickets.sort_by_key(|t| t.id);
                            }
                        }
                        for u in &mut rec.open_tickets {
                            if u.id <= rec.max_idle_boundary_ticket_id {
                                u.turns_started_after = u.turns_started_after.max(1);
                            }
                        }
                        rec.hydrated_suppressions = true;
                        (
                            rec.suppressed_start_seqs.clone(),
                            rec.suppressed_end_seqs.clone(),
                        )
                    } else {
                        (hydrated.starts, hydrated.ends)
                    };
                    let _ = reply.send(out);
                }
                OwnerMsg::AdvanceSeq { thread, seq } => {
                    if let Some(key) = self.role_by_thread.get(&thread)
                        && let Some(rec) = self.workers_by_role.get_mut(key)
                        && rec.thread.as_ref() == Some(&thread)
                    {
                        rec.last_seq = Some(rec.last_seq.map_or(seq, |prev| prev.max(seq)));
                    }
                }
                OwnerMsg::AdvanceFeedSeq { thread, seq } => {
                    if let Some(key) = self.role_by_thread.get(&thread)
                        && let Some(rec) = self.workers_by_role.get_mut(key)
                        && rec.thread.as_ref() == Some(&thread)
                    {
                        rec.feed_seq = Some(rec.feed_seq.map_or(seq, |prev| prev.max(seq)));
                    }
                }
                OwnerMsg::SetPendingMirror {
                    wave,
                    role,
                    thread,
                    since_end_seq,
                    mark_unknown_dirty,
                } => {
                    if let Some(rec) = self.workers_by_role.get_mut(&(wave, role))
                        && rec.thread.as_ref() == Some(&thread)
                    {
                        if mark_unknown_dirty {
                            let fallback = rec.last_mirrored_end_seq.saturating_add(1);
                            rec.pending_mirror_since = Some(
                                rec.pending_mirror_since
                                    .map_or(fallback, |prev| prev.min(fallback)),
                            );
                        } else if let Some(new_s) = since_end_seq {
                            rec.pending_mirror_since = Some(
                                rec.pending_mirror_since
                                    .map_or(new_s, |prev| prev.min(new_s)),
                            );
                        } else {
                            rec.pending_mirror_since = None;
                        }
                    }
                }
                OwnerMsg::ThreadEvents { thread, sequence } => {
                    if let Some(subs) = self.watchers.get_mut(&thread) {
                        subs.retain(|(_, tx)| tx.send(sequence).is_ok());
                        if subs.is_empty() {
                            self.watchers.remove(&thread);
                            if let Some(tx) = &self.tx_down {
                                let _ = tx.send(protocol::Down::UnwatchThread {
                                    thread_id: thread.to_string(),
                                });
                            }
                        }
                    }
                }
                OwnerMsg::WatchOpen {
                    thread,
                    after_seq,
                    reply,
                } => {
                    self.next_lease_id += 1;
                    let lease_id = self.next_lease_id;
                    let (seq_tx, seq_rx) = mpsc::unbounded_channel();
                    let entry = self.watchers.entry(thread.clone()).or_default();
                    let was_empty = entry.is_empty();
                    entry.push((lease_id, seq_tx));
                    if was_empty && let Some(tx) = &self.tx_down {
                        let _ = tx.send(protocol::Down::WatchThread {
                            thread_id: thread.to_string(),
                            after_seq,
                        });
                    }
                    let _ = reply.send((lease_id, seq_rx));
                }
                OwnerMsg::WatchClose { thread, lease_id } => {
                    if let Some(entry) = self.watchers.get_mut(&thread) {
                        entry.retain(|(id, _)| *id != lease_id);
                        if entry.is_empty() {
                            self.watchers.remove(&thread);
                            if let Some(tx) = &self.tx_down {
                                let _ = tx.send(protocol::Down::UnwatchThread {
                                    thread_id: thread.to_string(),
                                });
                            }
                        }
                    }
                }
                OwnerMsg::MirrorState {
                    wave,
                    role,
                    thread,
                    end_seq,
                    anchor,
                    reply,
                } => {
                    let ever_connected = self.conn_id > 0;
                    let state = match self.workers_by_role.get(&(wave, role)) {
                        Some(w) if w.thread.as_ref() == Some(&thread) => {
                            let matched = (end_seq > 0 && w.last_mirrored_end_seq >= end_seq)
                                || (!anchor.is_empty()
                                    && w.last_mirrored_anchor.as_deref() == Some(anchor.as_str()));
                            (
                                w.mirror_room_watermark,
                                matched,
                                ever_connected,
                                w.claimed_direct_posts.clone(),
                            )
                        }
                        _ => (Seq::ORIGIN, false, ever_connected, BTreeSet::new()),
                    };
                    let _ = reply.send(state);
                }
                OwnerMsg::AdvanceMirrorWatermark {
                    wave,
                    role,
                    thread,
                    seq,
                    end_seq,
                    anchor,
                    claimed_seqs,
                    clear_pending,
                } => {
                    if let Some(rec) = self.workers_by_role.get_mut(&(wave, role))
                        && rec.thread.as_ref() == Some(&thread)
                    {
                        if rec.mirror_room_watermark < seq {
                            rec.mirror_room_watermark = seq;
                        }
                        for s in claimed_seqs {
                            rec.claimed_direct_posts.insert(s);
                        }
                        if let Some(es) = end_seq {
                            if es > rec.last_mirrored_end_seq {
                                rec.last_mirrored_end_seq = es;
                            }
                            if es > rec.last_settled_turn_seq {
                                rec.last_settled_turn_seq = es;
                            }
                            if let Some(pend) = rec.pending_mirror_since
                                && pend <= es
                            {
                                rec.pending_mirror_since = if clear_pending {
                                    None
                                } else {
                                    Some(es.saturating_add(1))
                                };
                            }
                        }
                        if let Some(a) = anchor {
                            rec.last_mirrored_anchor = Some(a);
                        }
                        if clear_pending {
                            rec.pending_mirror_since = None;
                        }
                    }
                }
            }
        }
    }

    fn fold_wave(&mut self, wave: WaveSlug, event: WaveEvent) {
        match event {
            WaveEvent::Started { .. } => {}
            WaveEvent::WorkerRequested { role, attempt, .. } => {
                if let Some(prev) = self.workers_by_role.get(&(wave.clone(), role.clone())) {
                    if prev.attempt == attempt && (prev.thread.is_some() || prev.foreign_bound) {
                        return;
                    }
                    if let Some(ref prev_th) = prev.thread {
                        self.role_by_thread.remove(prev_th);
                    }
                }
                self.workers_by_role.insert(
                    (wave, role),
                    TrackedWorker::new_empty(attempt, None, false, Activity::Working),
                );
            }
            WaveEvent::WorkerObserved { role, observation } => match observation {
                Observation::Spawned { attempt, thread } => {
                    if !is_bb_thread_id(&thread) {
                        if let Some(prev) = self.workers_by_role.get(&(wave.clone(), role.clone()))
                        {
                            if attempt < prev.attempt {
                                return;
                            }
                            if attempt == prev.attempt
                                && (prev.foreign_bound || prev.thread.is_some())
                            {
                                return;
                            }
                        }
                        let rec = self.workers_by_role.entry((wave, role)).or_insert_with(|| {
                            TrackedWorker::new_empty(attempt, None, false, Activity::Working)
                        });
                        if let Some(ref prev_th) = rec.thread {
                            self.role_by_thread.remove(prev_th);
                        }
                        rec.attempt = attempt;
                        rec.thread = None;
                        rec.foreign_bound = true;
                        rec.retiring_or_terminal = false;
                        rec.live = false;
                        rec.pending_interaction = None;
                        rec.reset_for_new_thread();
                        return;
                    }
                    if let Some(prev) = self.workers_by_role.get(&(wave.clone(), role.clone())) {
                        if attempt < prev.attempt {
                            return;
                        }
                        if attempt == prev.attempt && (prev.foreign_bound || prev.thread.is_some())
                        {
                            return;
                        }
                        if let Some(ref prev_th) = prev.thread
                            && prev_th != &thread
                        {
                            self.role_by_thread.remove(prev_th);
                        }
                    }
                    self.role_by_thread
                        .insert(thread.clone(), (wave.clone(), role.clone()));
                    let rec = self.workers_by_role.entry((wave, role)).or_insert_with(|| {
                        TrackedWorker::new_empty(
                            attempt,
                            Some(thread.clone()),
                            true,
                            Activity::Working,
                        )
                    });
                    let was_retiring = rec.retiring_or_terminal && rec.attempt == attempt;
                    rec.promote_or_bind_thread(attempt, thread, !was_retiring);
                    if !matches!(
                        rec.activity,
                        Activity::Refused { .. } | Activity::Errored { .. }
                    ) {
                        rec.activity = Activity::Working;
                    }
                    rec.pending_interaction = None;
                }
                Observation::Activity {
                    activity,
                    thread,
                    host_seq,
                    settled_seq,
                    suppress_keys,
                } => {
                    if let Some(ref th) = thread
                        && !is_bb_thread_id(th)
                    {
                        return;
                    }
                    if let Some(rec) = self.workers_by_role.get_mut(&(wave, role)) {
                        if rec.foreign_bound {
                            return;
                        }
                        if let Some(ref th) = thread {
                            if rec.thread.as_ref() != Some(th) {
                                return;
                            }
                        } else if rec.thread.is_none() {
                            return;
                        }
                        if let Some(hseq) = host_seq.filter(|&s| s > 0) {
                            if hseq <= rec.last_activity_host_seq {
                                return;
                            }
                            rec.last_activity_host_seq = hseq;
                            if matches!(activity, Activity::Idle) {
                                rec.last_idle_host_seq = rec.last_idle_host_seq.max(hseq);
                            }
                        }
                        if let Some(s) = settled_seq.filter(|&s| s > 0) {
                            rec.last_settled_turn_seq = rec.last_settled_turn_seq.max(s);
                        }
                        if !suppress_keys.is_empty() {
                            rec.fold_suppression_keys_with_seq(&suppress_keys, host_seq);
                        }
                        if matches!(
                            activity,
                            Activity::Refused { .. } | Activity::Errored { .. }
                        ) {
                            rec.unsaved_failure = None;
                            for u in &mut rec.open_tickets {
                                if u.activity.as_ref() == Some(&activity)
                                    || (matches!(activity, Activity::Refused { .. })
                                        && matches!(u.activity, Some(Activity::Errored { .. })))
                                {
                                    u.needs_activity_commit = false;
                                }
                            }
                        } else if matches!(activity, Activity::Idle) {
                            rec.unsaved_failure = None;
                            rec.unsaved_floor = None;
                            rec.anchored_failure_floor = None;
                            rec.turn_started_since_anchor = false;
                            rec.idle_seen_since_anchor = false;
                        } else if matches!(activity, Activity::Working)
                            && !matches!(rec.activity, Activity::Working)
                        {
                            rec.idle_seen_since_anchor = false;
                            if rec.anchored_failure_floor.is_some()
                                || matches!(
                                    rec.activity,
                                    Activity::Refused { .. } | Activity::Errored { .. }
                                )
                            {
                                rec.turn_started_since_anchor = true;
                            }
                            if self.conn_id == 0 {
                                for u in &mut rec.open_tickets {
                                    u.turns_started_after = u.turns_started_after.saturating_add(1);
                                }
                            }
                        }
                        if rec.activity.blocks_downgrade_by(&activity) {
                            return;
                        }
                        rec.pending_interaction = match &activity {
                            Activity::Blocked { interaction } => Some(interaction.clone()),
                            _ => None,
                        };
                        rec.activity = activity;
                    }
                }
                Observation::Archived {
                    thread: obs_thread,
                    attempt: obs_attempt,
                } => {
                    if let Some(rec) = self.workers_by_role.get_mut(&(wave, role)) {
                        if let Some(ref cur_th) = rec.thread {
                            if obs_thread.as_ref().is_some_and(|t| t != cur_th) {
                                return;
                            }
                        } else if rec.foreign_bound {
                            if obs_thread.as_ref().is_some_and(is_bb_thread_id)
                                || obs_attempt.is_some_and(|a| a != rec.attempt)
                            {
                                return;
                            }
                        } else if obs_attempt.is_some_and(|a| a != rec.attempt)
                            || obs_thread.as_ref().is_some_and(|t| !is_bb_thread_id(t))
                        {
                            return;
                        }
                        rec.live = false;
                        rec.foreign_bound = true;
                        rec.retiring_or_terminal = true;
                        rec.pending_mirror_since = None;
                        rec.pending_interaction = None;
                        rec.unsaved_failure = None;
                        rec.unsaved_floor = None;
                        rec.anchored_failure_floor = None;
                        rec.turn_started_since_anchor = false;
                        rec.open_tickets.clear();
                        if let Some(th) = rec.thread.take() {
                            self.role_by_thread.remove(&th);
                        }
                    }
                }
                Observation::SpawnFailed { .. } => {
                    if let Some(rec) = self.workers_by_role.get_mut(&(wave, role)) {
                        rec.live = false;
                        rec.foreign_bound = true;
                        rec.retiring_or_terminal = true;
                        rec.pending_mirror_since = None;
                        rec.unsaved_failure = None;
                        rec.unsaved_floor = None;
                        rec.anchored_failure_floor = None;
                        rec.turn_started_since_anchor = false;
                        rec.open_tickets.clear();
                    }
                }
                Observation::RuntimeMeta { .. } => {}
                Observation::TurnsSuppressed {
                    thread,
                    host_seq,
                    keys,
                } => {
                    if !is_bb_thread_id(&thread) {
                        return;
                    }
                    if let Some(root) = self.workers_by_role.get_mut(&(wave, role))
                        && let Some(rec) = root.mut_for_thread_or_pre_spawn(&thread)
                    {
                        rec.fold_suppression_keys_with_seq(&keys, host_seq);
                        let clean_hseq = host_seq.filter(|&s| s > 0);
                        let stale_seq = clean_hseq.is_some_and(|s| {
                            s <= rec.last_activity_host_seq || s <= rec.last_idle_host_seq
                        });
                        if !stale_seq
                            && let Some(outcome) =
                                rex_wave_api::wave::failure_activity_from_suppression_keys(&keys)
                        {
                            if let Some(s) = clean_hseq {
                                rec.last_activity_host_seq = rec.last_activity_host_seq.max(s);
                            }
                            if !rec.activity.blocks_downgrade_by(&outcome) {
                                rec.pending_interaction = None;
                                rec.activity = outcome;
                            }
                        }
                    }
                }
            },
            WaveEvent::WorkerRetiring { role, .. } => {
                if let Some(rec) = self.workers_by_role.get_mut(&(wave, role)) {
                    rec.live = false;
                    rec.retiring_or_terminal = true;
                    rec.pending_mirror_since = None;
                }
            }
            WaveEvent::Finished { .. } => {
                for ((w, _), rec) in &mut self.workers_by_role {
                    if w == &wave {
                        rec.live = false;
                        rec.foreign_bound = true;
                        rec.retiring_or_terminal = true;
                        rec.pending_mirror_since = None;
                    }
                }
            }
            WaveEvent::Told { .. } | WaveEvent::InteractionResolved { .. } => {}
        }
    }
}
