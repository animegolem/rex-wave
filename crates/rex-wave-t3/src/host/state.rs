//! Single-writer state actor, tracked worker state, wave-index reactor, and
//! pinned model persistence for [`T3Bridge`].

use super::*;

pub(super) fn t3_to_suppression_key(raw: String) -> SuppressionKey {
    if raw.starts_with(FAILURE_TICKET_PREFIX) {
        SuppressionKey::FailureTicket { key: raw }
    } else {
        SuppressionKey::Host { key: raw }
    }
}

pub(super) fn suppression_key_to_t3(key: &SuppressionKey) -> Option<&str> {
    match key {
        SuppressionKey::FailureTicket { key } | SuppressionKey::Host { key } if !key.is_empty() => {
            Some(key.as_str())
        }
        _ => None,
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct PreSpawnT3Suppressions {
    settled_turn_keys: BTreeSet<String>,
    suppressed_turn_keys: BTreeSet<String>,
    unsaved_suppressed_keys: BTreeSet<String>,
    hydrated_suppressions: bool,
}

#[derive(Clone, Debug)]
pub(super) struct TrackedWorker {
    pub(super) attempt: u32,
    pub(super) thread: Option<BbThreadId>,
    pre_spawn_by_thread: BTreeMap<BbThreadId, PreSpawnT3Suppressions>,
    pub(super) foreign_bound: bool,
    retiring_or_terminal: bool,
    pub(super) live: bool,
    pub(super) activity: Activity,
    pub(super) pending_interaction: Option<PendingInteraction>,
    pub(super) shell_epoch: u64,
    mirror_room_watermark: Seq,
    settled_turn_keys: BTreeSet<String>,
    suppressed_turn_keys: BTreeSet<String>,
    unsaved_suppressed_keys: BTreeSet<String>,
    claimed_direct_posts: BTreeSet<Seq>,
    hydrated_suppressions: bool,
}

impl TrackedWorker {
    pub(super) fn new_empty(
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
            pre_spawn_by_thread: BTreeMap::new(),
            foreign_bound: false,
            retiring_or_terminal: false,
            live,
            activity,
            pending_interaction,
            shell_epoch: 0,
            mirror_room_watermark: Seq::ORIGIN,
            settled_turn_keys: BTreeSet::new(),
            suppressed_turn_keys: BTreeSet::new(),
            unsaved_suppressed_keys: BTreeSet::new(),
            claimed_direct_posts: BTreeSet::new(),
            hydrated_suppressions: false,
        }
    }

    fn reset_for_new_thread(&mut self) {
        self.shell_epoch = self.shell_epoch.wrapping_add(1);
        self.mirror_room_watermark = Seq::ORIGIN;
        self.pre_spawn_by_thread.clear();
        self.settled_turn_keys.clear();
        self.suppressed_turn_keys.clear();
        self.unsaved_suppressed_keys.clear();
        self.claimed_direct_posts.clear();
        self.hydrated_suppressions = false;
    }

    fn promote_or_bind_thread(&mut self, thread: &BbThreadId) {
        if self.thread.as_ref() == Some(thread) {
            self.pre_spawn_by_thread.clear();
            return;
        }
        if self.thread.is_none()
            && let Some(pre) = self.pre_spawn_by_thread.remove(thread)
        {
            self.shell_epoch = self.shell_epoch.wrapping_add(1);
            self.mirror_room_watermark = Seq::ORIGIN;
            self.settled_turn_keys = pre.settled_turn_keys;
            self.suppressed_turn_keys = pre.suppressed_turn_keys;
            self.unsaved_suppressed_keys = pre.unsaved_suppressed_keys;
            self.claimed_direct_posts.clear();
            self.hydrated_suppressions = pre.hydrated_suppressions;
            self.pre_spawn_by_thread.clear();
            return;
        }
        self.reset_for_new_thread();
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub(super) struct ShellActionAttemptState {
    pub(super) allocated_ticket_key: Option<String>,
    pub(super) failure_projection_settled: bool,
}

pub(super) fn reusable_attempt_ticket(
    prev: Option<&str>,
    settled_keys: &BTreeSet<String>,
    explicit_run_id: Option<&str>,
) -> Option<String> {
    if let Some(erid) = explicit_run_id
        && next_failure_ticket_key(settled_keys, Some(erid)).is_none()
    {
        return None;
    }
    let prev = prev?;
    let rest = prev.strip_prefix(FAILURE_TICKET_PREFIX)?;
    let (id_str, _) = rest.split_once(':')?;
    let id_prefix = format!("{FAILURE_TICKET_PREFIX}{id_str}:");
    if settled_keys.iter().any(|k| k.starts_with(&id_prefix)) {
        return None;
    }
    Some(prev.to_owned())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ShellUpdateDisposition {
    Processed,
    TerminalArchived,
    RetryNeeded,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum T3IdentityResolution {
    Resolved(WaveSlug, RoleName, u32, bool),
    LateSpawnOnRetired(WaveSlug, RoleName, u32),
    NotWorker,
    TransientError,
}

pub(super) type LiveWorkerRow = (WaveSlug, RoleName, BbThreadId, Activity, u64);
pub(super) type MirrorStateSnapshot = (Seq, bool, bool, BTreeSet<Seq>);

pub(super) enum StateMsg {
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
        reply: oneshot::Sender<Vec<LiveWorkerRow>>,
    },
    BumpShellEpoch {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
    },
    MirrorState {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        turn_keys: Vec<String>,
        reply: oneshot::Sender<MirrorStateSnapshot>,
    },
    AdvanceMirrorWatermark {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        seq: Seq,
        turn_keys: Vec<String>,
        mark_suppressed: bool,
        claimed_seqs: Vec<Seq>,
    },
    HydrationStatus {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        reply: oneshot::Sender<bool>,
    },
    SettledTurnKeys {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        reply: oneshot::Sender<BTreeSet<String>>,
    },
    QueueUnsavedSuppressions {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        turn_keys: Vec<String>,
    },
    PendingUnsavedSuppressions {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        reply: oneshot::Sender<Vec<String>>,
    },
    ApplyHydratedSuppressions {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        turn_keys: Vec<String>,
    },
}

pub(super) struct StateOwner {
    workers_by_role: HashMap<(WaveSlug, RoleName), TrackedWorker>,
    role_by_thread: HashMap<BbThreadId, (WaveSlug, RoleName)>,
}

impl StateOwner {
    pub(super) fn spawn() -> mpsc::UnboundedSender<StateMsg> {
        let (tx, rx) = mpsc::unbounded_channel();
        let owner = StateOwner {
            workers_by_role: HashMap::new(),
            role_by_thread: HashMap::new(),
        };
        tokio::spawn(owner.run(rx));
        tx
    }

    async fn run(mut self, mut rx: mpsc::UnboundedReceiver<StateMsg>) {
        while let Some(msg) = rx.recv().await {
            match msg {
                StateMsg::BindThread {
                    wave,
                    role,
                    attempt,
                    thread,
                } => {
                    if !is_t3_thread_id(&thread) {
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
                    let rec = self.workers_by_role.entry((wave, role)).or_insert_with(|| {
                        TrackedWorker::new_empty(
                            attempt,
                            Some(thread.clone()),
                            true,
                            Activity::Working,
                        )
                    });
                    let was_retiring = rec.retiring_or_terminal && rec.attempt == attempt;
                    rec.promote_or_bind_thread(&thread);
                    rec.attempt = attempt;
                    rec.thread = Some(thread);
                    rec.foreign_bound = false;
                    rec.retiring_or_terminal = was_retiring;
                    rec.live = !was_retiring;
                }
                StateMsg::FoldWave { wave, event } => {
                    self.fold_wave(wave, event);
                }
                StateMsg::LookupByThread { thread, reply } => {
                    let found = self.role_by_thread.get(&thread).and_then(|(w, r)| {
                        let rec = self.workers_by_role.get(&(w.clone(), r.clone()))?;
                        (rec.live && !rec.foreign_bound && rec.thread.as_ref() == Some(&thread))
                            .then(|| (w.clone(), r.clone(), rec.attempt))
                    });
                    let _ = reply.send(found);
                }
                StateMsg::LookupByRole { wave, role, reply } => {
                    let _ = reply.send(self.workers_by_role.get(&(wave, role)).cloned());
                }
                StateMsg::ListLiveWorkers { reply } => {
                    let mut out = Vec::new();
                    for ((w, r), rec) in &self.workers_by_role {
                        if rec.live
                            && let Some(th) = &rec.thread
                            && is_t3_thread_id(th)
                        {
                            out.push((
                                w.clone(),
                                r.clone(),
                                th.clone(),
                                rec.activity.clone(),
                                rec.shell_epoch,
                            ));
                        }
                    }
                    let _ = reply.send(out);
                }
                StateMsg::BumpShellEpoch { wave, role, thread } => {
                    if let Some(rec) = self.workers_by_role.get_mut(&(wave, role))
                        && rec.thread.as_ref() == Some(&thread)
                    {
                        rec.shell_epoch = rec.shell_epoch.wrapping_add(1);
                    }
                }
                StateMsg::MirrorState {
                    wave,
                    role,
                    thread,
                    turn_keys,
                    reply,
                } => {
                    let st = match self.workers_by_role.get(&(wave, role)) {
                        Some(r) if r.thread.as_ref() == Some(&thread) => {
                            let suppressed = turn_keys
                                .iter()
                                .any(|k| !k.is_empty() && r.suppressed_turn_keys.contains(k));
                            let settled = suppressed
                                || turn_keys
                                    .iter()
                                    .any(|k| !k.is_empty() && r.settled_turn_keys.contains(k));
                            (
                                r.mirror_room_watermark,
                                settled,
                                suppressed,
                                r.claimed_direct_posts.clone(),
                            )
                        }
                        _ => (Seq::ORIGIN, false, false, BTreeSet::new()),
                    };
                    let _ = reply.send(st);
                }
                StateMsg::AdvanceMirrorWatermark {
                    wave,
                    role,
                    thread,
                    seq,
                    turn_keys,
                    mark_suppressed,
                    claimed_seqs,
                } => {
                    if let Some(rec) = self.workers_by_role.get_mut(&(wave, role))
                        && rec.thread.as_ref() == Some(&thread)
                    {
                        if rec.mirror_room_watermark < seq {
                            rec.mirror_room_watermark = seq;
                        }
                        for k in turn_keys {
                            if !k.is_empty() {
                                if mark_suppressed {
                                    rec.unsaved_suppressed_keys.remove(&k);
                                    rec.suppressed_turn_keys.insert(k.clone());
                                }
                                rec.settled_turn_keys.insert(k);
                            }
                        }
                        for s in claimed_seqs {
                            rec.claimed_direct_posts.insert(s);
                        }
                    }
                }
                StateMsg::HydrationStatus {
                    wave,
                    role,
                    thread,
                    reply,
                } => {
                    let status = match self.workers_by_role.get(&(wave, role)) {
                        Some(rec) if !rec.foreign_bound => {
                            if rec.thread.as_ref() == Some(&thread) {
                                rec.hydrated_suppressions
                            } else if rec.thread.is_none() {
                                rec.pre_spawn_by_thread
                                    .get(&thread)
                                    .is_some_and(|pre| pre.hydrated_suppressions)
                            } else {
                                false
                            }
                        }
                        _ => false,
                    };
                    let _ = reply.send(status);
                }
                StateMsg::SettledTurnKeys {
                    wave,
                    role,
                    thread,
                    reply,
                } => {
                    let keys = match self.workers_by_role.get(&(wave, role)) {
                        Some(rec) if !rec.foreign_bound => {
                            if rec.thread.as_ref() == Some(&thread) {
                                rec.suppressed_turn_keys.clone()
                            } else if rec.thread.is_none() {
                                rec.pre_spawn_by_thread
                                    .get(&thread)
                                    .map(|pre| pre.suppressed_turn_keys.clone())
                                    .unwrap_or_default()
                            } else {
                                BTreeSet::new()
                            }
                        }
                        _ => BTreeSet::new(),
                    };
                    let _ = reply.send(keys);
                }
                StateMsg::QueueUnsavedSuppressions {
                    wave,
                    role,
                    thread,
                    turn_keys,
                } => {
                    if is_t3_thread_id(&thread)
                        && !self
                            .workers_by_role
                            .contains_key(&(wave.clone(), role.clone()))
                    {
                        let attempt = parse_t3_thread_id(&thread).map_or(1, |(_, _, a)| a);
                        let empty =
                            TrackedWorker::new_empty(attempt, None, false, Activity::Working);
                        self.workers_by_role
                            .insert((wave.clone(), role.clone()), empty);
                    }
                    if let Some(rec) = self.workers_by_role.get_mut(&(wave, role))
                        && !rec.foreign_bound
                    {
                        if rec.thread.as_ref() == Some(&thread) {
                            for k in turn_keys {
                                if !k.is_empty() && !rec.suppressed_turn_keys.contains(&k) {
                                    rec.unsaved_suppressed_keys.insert(k);
                                }
                            }
                        } else if rec.thread.is_none() && is_t3_thread_id(&thread) {
                            let pre = rec.pre_spawn_by_thread.entry(thread).or_default();
                            for k in turn_keys {
                                if !k.is_empty() && !pre.suppressed_turn_keys.contains(&k) {
                                    pre.unsaved_suppressed_keys.insert(k);
                                }
                            }
                        }
                    }
                }
                StateMsg::PendingUnsavedSuppressions {
                    wave,
                    role,
                    thread,
                    reply,
                } => {
                    let pending = match self.workers_by_role.get(&(wave, role)) {
                        Some(rec) if !rec.foreign_bound => {
                            if rec.thread.as_ref() == Some(&thread) {
                                rec.unsaved_suppressed_keys.iter().cloned().collect()
                            } else if rec.thread.is_none() {
                                rec.pre_spawn_by_thread
                                    .get(&thread)
                                    .map(|pre| {
                                        pre.unsaved_suppressed_keys.iter().cloned().collect()
                                    })
                                    .unwrap_or_default()
                            } else {
                                Vec::new()
                            }
                        }
                        _ => Vec::new(),
                    };
                    let _ = reply.send(pending);
                }
                StateMsg::ApplyHydratedSuppressions {
                    wave,
                    role,
                    thread,
                    turn_keys,
                } => {
                    if is_t3_thread_id(&thread)
                        && !self
                            .workers_by_role
                            .contains_key(&(wave.clone(), role.clone()))
                    {
                        let attempt = parse_t3_thread_id(&thread).map_or(1, |(_, _, a)| a);
                        let empty =
                            TrackedWorker::new_empty(attempt, None, false, Activity::Working);
                        self.workers_by_role
                            .insert((wave.clone(), role.clone()), empty);
                    }
                    if let Some(rec) = self.workers_by_role.get_mut(&(wave, role))
                        && !rec.foreign_bound
                    {
                        if rec.thread.as_ref() == Some(&thread) {
                            for k in turn_keys {
                                if !k.is_empty() {
                                    rec.unsaved_suppressed_keys.remove(&k);
                                    rec.suppressed_turn_keys.insert(k.clone());
                                    rec.settled_turn_keys.insert(k);
                                }
                            }
                            rec.hydrated_suppressions = true;
                        } else if rec.thread.is_none() && is_t3_thread_id(&thread) {
                            let pre = rec.pre_spawn_by_thread.entry(thread).or_default();
                            for k in turn_keys {
                                if !k.is_empty() {
                                    pre.unsaved_suppressed_keys.remove(&k);
                                    pre.suppressed_turn_keys.insert(k.clone());
                                    pre.settled_turn_keys.insert(k);
                                }
                            }
                            pre.hydrated_suppressions = true;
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
                    if let Some(ref th) = prev.thread {
                        self.role_by_thread.remove(th);
                    }
                }
                self.workers_by_role.insert(
                    (wave, role),
                    TrackedWorker::new_empty(attempt, None, false, Activity::Working),
                );
            }
            WaveEvent::WorkerObserved { role, observation } => match observation {
                Observation::Spawned { attempt, thread } => {
                    if !is_t3_thread_id(&thread) {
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
                    rec.promote_or_bind_thread(&thread);
                    rec.attempt = attempt;
                    rec.thread = Some(thread);
                    rec.foreign_bound = false;
                    rec.retiring_or_terminal = was_retiring;
                    rec.live = !was_retiring;
                    rec.activity = Activity::Working;
                    rec.pending_interaction = None;
                }
                Observation::Activity {
                    activity, thread, ..
                } => {
                    if let Some(ref th) = thread
                        && !is_t3_thread_id(th)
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
                            if obs_thread.as_ref().is_some_and(is_t3_thread_id)
                                || obs_attempt.is_some_and(|a| a != rec.attempt)
                            {
                                return;
                            }
                        } else if obs_attempt.is_some_and(|a| a != rec.attempt)
                            || obs_thread.as_ref().is_some_and(|t| !is_t3_thread_id(t))
                        {
                            return;
                        }
                        rec.live = false;
                        rec.foreign_bound = true;
                        rec.retiring_or_terminal = true;
                        rec.pending_interaction = None;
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
                    }
                }
                Observation::RuntimeMeta { .. } => {}
                Observation::TurnsSuppressed { thread, keys, .. } => {
                    if !is_t3_thread_id(&thread) {
                        return;
                    }
                    if let Some(rec) = self.workers_by_role.get_mut(&(wave, role))
                        && !rec.foreign_bound
                    {
                        if rec.thread.as_ref() == Some(&thread) {
                            for k in keys {
                                if let Some(raw) = suppression_key_to_t3(&k) {
                                    rec.unsaved_suppressed_keys.remove(raw);
                                    rec.suppressed_turn_keys.insert(raw.to_owned());
                                    rec.settled_turn_keys.insert(raw.to_owned());
                                }
                            }
                        } else if rec.thread.is_none() {
                            let pre = rec.pre_spawn_by_thread.entry(thread).or_default();
                            for k in keys {
                                if let Some(raw) = suppression_key_to_t3(&k) {
                                    pre.unsaved_suppressed_keys.remove(raw);
                                    pre.suppressed_turn_keys.insert(raw.to_owned());
                                    pre.settled_turn_keys.insert(raw.to_owned());
                                }
                            }
                        }
                    }
                }
            },
            WaveEvent::WorkerRetiring { role, .. } => {
                if let Some(rec) = self.workers_by_role.get_mut(&(wave, role)) {
                    rec.live = false;
                    rec.retiring_or_terminal = true;
                }
            }
            WaveEvent::Finished { .. } => {
                for ((w, _), rec) in &mut self.workers_by_role {
                    if w == &wave {
                        rec.live = false;
                        rec.foreign_bound = true;
                        rec.retiring_or_terminal = true;
                    }
                }
            }
            WaveEvent::Told { .. } | WaveEvent::InteractionResolved { .. } => {}
        }
    }
}

pub(super) struct BridgeWaveWatcher {
    pub(super) bridge: Arc<T3Bridge>,
}

impl Reactor for BridgeWaveWatcher {
    const NAME: &'static str = "t3-bridge-wave-index";

    fn interest(&self) -> Interest {
        Interest::Everything
    }

    async fn react(&mut self, frame: Frame, _client: &LocalClient) -> Result<(), ApiError> {
        match frame {
            Frame::Committed(Envelope {
                stream: StreamId::Wave { wave },
                event: Event::Wave(ev),
                ..
            }) => {
                let _ = self
                    .bridge
                    .state
                    .send(StateMsg::FoldWave { wave, event: ev });
            }
            Frame::CaughtUp { .. } => {
                let bridge = self.bridge.clone();
                tokio::spawn(async move {
                    bridge.reconcile_live_workers().await;
                });
            }
            _ => {}
        }
        Ok(())
    }
}

pub(super) type PinnedModelStore = BoundedPinStore<(WaveSlug, RoleName, u32), String>;

pub(super) fn load_t3_model_pins(state_dir: &std::path::Path) -> PinnedModelStore {
    let path = state_dir.join("t3-model-pins.json");
    BoundedPinStore::load_rows::<(WaveSlug, RoleName, u32, String), _>(&path, |(w, r, a, m)| {
        ((w, r, a), m)
    })
}

pub(super) fn encode_t3_model_pins(store: &PinnedModelStore) -> std::io::Result<Vec<u8>> {
    store.encode_rows(|k, m| (k.0.clone(), k.1.clone(), k.2, m.clone()))
}
