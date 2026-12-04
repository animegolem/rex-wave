//! BB WebSocket bridge runtime (`BbBridge`, `BbHost`, `AgentFeed`, and `WorkerToolClient`).

mod mirror_io;
mod signals;
mod suppressions;

use crate::mirror::{is_bb_thread_id, load_bb_projects_from_dir};
use crate::normalize::{
    classify_missing_or_archived_thread, derive_latest_turn_activity, normalize_agent_event,
    parse_context_usage, resolution_json, send_mode, spawn_args,
};
use crate::owner::{BridgeOwner, OwnerMsg, RPC_TIMEOUT};
use crate::protocol;
use crate::suppression::{PendingArchiveKey, TrackedWorker};
use crate::ws;
use rex_wave_api::read::ThreadPageView;
use rex_wave_api::room::Body;
use rex_wave_api::wave::{
    Activity, InteractionResolution, Observation, SteerDeliveryMode, WaveEvent, WaveObserve,
    WaveView, WorkerPhase,
};
use rex_wave_api::*;
use rex_wave_host_common::ErasedBackend;
use rex_wave_runtime::{
    AgentFeed, BoxFut, BridgeBackend, LocalClient, Reactor, Router, frame_channel, spawn_reactor,
};
use rex_wave_waves::{AgentHost, HostError, SpawnRequest, default_bb_data_dir};
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};

const CONNECT_WAIT_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Clone, Debug)]
pub struct BridgeConfig {
    pub url: String,
    pub token: String,
}

struct WatchLeaseGuard {
    pub(crate) owner: mpsc::UnboundedSender<OwnerMsg>,
    thread: BbThreadId,
    lease_id: u64,
}

impl Drop for WatchLeaseGuard {
    fn drop(&mut self) {
        let _ = self.owner.send(OwnerMsg::WatchClose {
            thread: self.thread.clone(),
            lease_id: self.lease_id,
        });
    }
}

struct BridgeWaveWatcher {
    bridge: Arc<BbBridge>,
}

impl Reactor for BridgeWaveWatcher {
    const NAME: &'static str = "bb-bridge-wave-index";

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
                    .owner
                    .send(OwnerMsg::FoldWave { wave, event: ev });
            }
            Frame::CaughtUp { .. } => {
                let _ = self.bridge.signal_tx.send(InboundSignal::Reconcile);
            }
            _ => {}
        }
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct FallbackWaitTable {
    next_epoch: u64,
    pub(crate) entries: HashMap<(WaveSlug, RoleName), FallbackWaitEntry>,
}

pub(crate) struct FallbackWaitEntry {
    active: usize,
    epoch: u64,
    last_thread: Option<BbThreadId>,
    gate: Arc<tokio::sync::Mutex<()>>,
}

struct WaitFlightGuard {
    bridge: Arc<BbBridge>,
    key: (WaveSlug, RoleName),
    aborted: Arc<AtomicBool>,
    decremented: bool,
    spawned_restore: bool,
    completed: bool,
}

impl WaitFlightGuard {
    fn enter(
        bridge: Arc<BbBridge>,
        key: (WaveSlug, RoleName),
        thread: Option<BbThreadId>,
        aborted: Arc<AtomicBool>,
    ) -> (Self, u64, Arc<tokio::sync::Mutex<()>>) {
        let (epoch, gate) = bridge.increment_fallback_wait_for_thread(&key, thread);
        (
            WaitFlightGuard {
                bridge,
                key,
                aborted,
                decremented: false,
                spawned_restore: false,
                completed: false,
            },
            epoch,
            gate,
        )
    }

    async fn finish(mut self) {
        self.decremented = true;
        if self.bridge.decrement_fallback_wait(&self.key) == 0 {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                self.spawned_restore = true;
                let b = self.bridge.clone();
                let key = self.key.clone();
                let _ = handle
                    .spawn(async move {
                        b.restore_fallback_working_if_idle(&key).await;
                    })
                    .await;
            } else {
                self.bridge
                    .restore_fallback_working_if_idle(&self.key)
                    .await;
            }
        }
        self.completed = true;
    }
}

impl Drop for WaitFlightGuard {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        self.aborted.store(true, Ordering::Relaxed);
        let should_restore = if !self.decremented {
            self.decremented = true;
            self.bridge.decrement_fallback_wait(&self.key) == 0
        } else {
            !self.spawned_restore
        };
        if should_restore && let Ok(handle) = tokio::runtime::Handle::try_current() {
            self.spawned_restore = true;
            let b = self.bridge.clone();
            let key = self.key.clone();
            handle.spawn(async move {
                b.restore_fallback_working_if_idle(&key).await;
            });
        }
    }
}

#[derive(Clone)]
pub struct WorkerToolClient {
    pub(crate) bridge: Arc<BbBridge>,
    pub(crate) backend: Arc<dyn ErasedBackend>,
    pub(crate) me: Principal,
    pub(crate) wave: WaveSlug,
    pub(crate) role: RoleName,
    pub(crate) thread: BbThreadId,
    pub(crate) aborted_wait: Arc<AtomicBool>,
}

impl Client for WorkerToolClient {
    fn me(&self) -> &Principal {
        &self.me
    }

    fn call_wire(
        &self,
        cmd: WireCommand,
    ) -> impl Future<Output = Result<WireReply, ApiError>> + Send {
        let bridge = self.bridge.clone();
        let backend = self.backend.clone();
        let me = self.me.clone();
        let wave = self.wave.clone();
        let role = self.role.clone();
        let thread = self.thread.clone();
        let aborted_wait = self.aborted_wait.clone();
        async move {
            let is_blocking_wait = matches!(&cmd, WireCommand::Wait(w) if w.timeout_ms != Some(0));
            let router_handles_park = backend.handles_worker_wait_parking();
            let manual_parked_scope = match &cmd {
                WireCommand::Wait(w) if is_blocking_wait && !router_handles_park => {
                    backend.parked_scope(&me, w)
                }
                _ => None,
            };
            let mut wait_guard = None;
            if let Some((room, since)) = manual_parked_scope {
                let key = (wave.clone(), role.clone());
                let (guard, epoch, gate) = WaitFlightGuard::enter(
                    bridge.clone(),
                    key.clone(),
                    Some(thread.clone()),
                    aborted_wait,
                );
                wait_guard = Some(guard);
                let _guard_lock = gate.lock().await;
                if bridge.fallback_wait_is_live(&key, epoch, &gate) {
                    bridge
                        .call_wave_observe(
                            wave.clone(),
                            role.clone(),
                            Observation::activity_with_bounds(
                                Activity::Parked { room, since },
                                thread.clone(),
                                None,
                                Vec::new(),
                            ),
                        )
                        .await;
                }
            }

            let outcome = backend.call_worker(me, Some(thread), cmd).await;

            if let Some(guard) = wait_guard {
                guard.finish().await;
            }
            outcome
        }
    }

    async fn watch(&self, _interest: Interest, _from: Cursor) -> Result<FrameStream, ApiError> {
        Err(ApiError::Unavailable {
            family: Family::Read,
        })
    }
}

pub type CodeRunner = Arc<
    dyn Fn(WorkerToolClient, serde_json::Value) -> BoxFut<'static, Result<String, String>>
        + Send
        + Sync,
>;

struct QueuedTerminalSignalGuard {
    table: Arc<std::sync::Mutex<HashMap<BbThreadId, usize>>>,
    thread: BbThreadId,
}

impl Drop for QueuedTerminalSignalGuard {
    fn drop(&mut self) {
        let mut map = self.table.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(cnt) = map.get_mut(&self.thread) {
            *cnt = cnt.saturating_sub(1);
            if *cnt == 0 {
                map.remove(&self.thread);
            }
        }
    }
}

enum InboundSignal {
    Reconcile,
    DrainPendingArchives,
    Up(protocol::Up, Option<QueuedTerminalSignalGuard>),
    #[cfg(test)]
    Flush(oneshot::Sender<()>),
}

enum BbIdentityResolution {
    Resolved(WaveSlug, RoleName, u32, bool),
    LateSpawnOnRetired(WaveSlug, RoleName, u32),
    NotWorker,
    TransientError(Option<(WaveSlug, RoleName, u32)>),
}

pub struct BbBridge {
    cfg: BridgeConfig,
    default_runner: std::sync::Mutex<RunnerKind>,
    config_rx: std::sync::Mutex<Option<watch::Receiver<rex_wave_api::config::RexConfig>>>,
    pin_store: std::sync::Mutex<Option<PathBuf>>,
    data_dir: Option<PathBuf>,
    pub(crate) owner: mpsc::UnboundedSender<OwnerMsg>,
    signal_tx: mpsc::UnboundedSender<InboundSignal>,
    queued_terminal_signals: Arc<std::sync::Mutex<HashMap<BbThreadId, usize>>>,
    pub(crate) pending_archives: std::sync::Mutex<HashMap<PendingArchiveKey, u32>>,
    pub(crate) pending_late_spawns: std::sync::Mutex<HashMap<PendingArchiveKey, u32>>,
    archive_retry_armed: Arc<std::sync::atomic::AtomicBool>,
    pub(crate) backend: OnceLock<Arc<dyn ErasedBackend>>,
    code_runner: Option<CodeRunner>,
    pub(crate) fallback_active_waits: std::sync::Mutex<FallbackWaitTable>,
    reconcile_lock: tokio::sync::Mutex<()>,
    mirror_lock: tokio::sync::Mutex<()>,
    connected: std::sync::atomic::AtomicBool,
    pub(crate) connect_wait_timeout_ms: std::sync::atomic::AtomicU64,
    connected_tx: watch::Sender<bool>,
    connected_rx: watch::Receiver<bool>,
    project_names_tx: watch::Sender<Arc<BTreeMap<BbProjectId, String>>>,
    project_names_rx: watch::Receiver<Arc<BTreeMap<BbProjectId, String>>>,
}

impl BbBridge {
    pub fn new(cfg: BridgeConfig) -> Arc<Self> {
        Self::with_options(cfg, default_bb_data_dir(), None)
    }

    #[cfg(test)]
    pub(crate) fn with_data_dir(cfg: BridgeConfig, data_dir: Option<PathBuf>) -> Arc<Self> {
        let offline_stub = cfg.url.ends_with("/disabled") || cfg.url.ends_with("/unused");
        let bridge = Self::with_options(cfg, data_dir, None);
        if offline_stub {
            bridge
                .connect_wait_timeout_ms
                .store(5, std::sync::atomic::Ordering::Relaxed);
        }
        bridge
    }

    pub fn with_code_runner(cfg: BridgeConfig, code_runner: CodeRunner) -> Arc<Self> {
        Self::with_options(cfg, default_bb_data_dir(), Some(code_runner))
    }

    pub fn with_default_runner(self: Arc<Self>, runner: RunnerKind) -> Arc<Self> {
        *self
            .default_runner
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = runner;
        self
    }

    pub fn with_config_watch(
        self: Arc<Self>,
        rx: watch::Receiver<rex_wave_api::config::RexConfig>,
    ) -> Arc<Self> {
        *self.config_rx.lock().unwrap_or_else(|e| e.into_inner()) = Some(rx);
        self
    }

    pub fn with_pin_store(self: Arc<Self>, path: PathBuf) -> Arc<Self> {
        *self.pin_store.lock().unwrap_or_else(|e| e.into_inner()) = Some(path);
        self
    }

    pub fn connected(&self) -> bool {
        self.connected.load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn watch_connected(&self) -> watch::Receiver<bool> {
        self.connected_rx.clone()
    }

    fn default_runner(&self) -> RunnerKind {
        *self
            .default_runner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    fn routes_to_bb(&self, provider: &ProviderId) -> bool {
        let default_runner = self.default_runner();
        let cfg = self
            .config_rx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|rx| rx.borrow().clone());
        rex_wave_waves::route_provider_with_config(provider, default_runner, cfg.as_ref())
            .is_ok_and(|routed| routed.target == RunnerKind::Bb)
    }

    fn routes_to_bb_for_attempt(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        attempt: u32,
        provider: &ProviderId,
    ) -> bool {
        if RunnerKind::strip_provider_prefix(provider.as_str()).is_none()
            && let Some(ref path) = *self.pin_store.lock().unwrap_or_else(|e| e.into_inner())
            && let Some(pinned) = rex_wave_waves::lookup_pinned_runner(path, wave, role, attempt)
        {
            return pinned == RunnerKind::Bb;
        }
        self.routes_to_bb(provider)
    }

    fn acquire_terminal_signal_guard(
        &self,
        up: &protocol::Up,
    ) -> Option<QueuedTerminalSignalGuard> {
        let protocol::Up::Thread {
            signal,
            thread_id,
            error,
            stop_reason,
            ..
        } = up
        else {
            return None;
        };
        let is_terminal_failure = matches!(signal, protocol::ThreadSignal::Failed)
            || (matches!(signal, protocol::ThreadSignal::Idle)
                && (stop_reason
                    .as_deref()
                    .is_some_and(rex_wave_api::wave::is_refusal_stop_reason)
                    || error
                        .as_deref()
                        .is_some_and(rex_wave_api::wave::is_refusal_error_text)));
        if !is_terminal_failure {
            return None;
        }
        let thread = BbThreadId::parse(thread_id.clone()).ok()?;
        let mut map = self
            .queued_terminal_signals
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *map.entry(thread.clone()).or_insert(0) += 1;
        Some(QueuedTerminalSignalGuard {
            table: self.queued_terminal_signals.clone(),
            thread,
        })
    }

    fn has_queued_terminal_signal(&self, thread: &BbThreadId) -> bool {
        self.queued_terminal_signals
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(thread)
            .copied()
            .unwrap_or(0)
            > 0
    }

    pub(crate) fn with_options(
        cfg: BridgeConfig,
        data_dir: Option<PathBuf>,
        code_runner: Option<CodeRunner>,
    ) -> Arc<Self> {
        let (project_names_tx, project_names_rx) = watch::channel(Arc::new(BTreeMap::new()));
        let (connected_tx, connected_rx) = watch::channel(false);
        let (signal_tx, mut signal_rx) = mpsc::unbounded_channel::<InboundSignal>();
        let bridge = Arc::new(BbBridge {
            cfg,
            default_runner: std::sync::Mutex::new(RunnerKind::Bb),
            config_rx: std::sync::Mutex::new(None),
            pin_store: std::sync::Mutex::new(None),
            data_dir,
            owner: BridgeOwner::spawn(),
            signal_tx,
            queued_terminal_signals: Arc::new(std::sync::Mutex::new(HashMap::new())),
            pending_archives: std::sync::Mutex::new(HashMap::new()),
            pending_late_spawns: std::sync::Mutex::new(HashMap::new()),
            archive_retry_armed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            backend: OnceLock::new(),
            code_runner,
            fallback_active_waits: std::sync::Mutex::new(FallbackWaitTable::default()),
            reconcile_lock: tokio::sync::Mutex::new(()),
            mirror_lock: tokio::sync::Mutex::new(()),
            connected: std::sync::atomic::AtomicBool::new(false),
            connect_wait_timeout_ms: std::sync::atomic::AtomicU64::new(
                CONNECT_WAIT_TIMEOUT.as_millis() as u64,
            ),
            connected_tx,
            connected_rx,
            project_names_tx,
            project_names_rx,
        });
        bridge.refresh_local_project_names();
        let weak_bridge = Arc::downgrade(&bridge);
        tokio::spawn(async move {
            while let Some(sig) = signal_rx.recv().await {
                let Some(b) = weak_bridge.upgrade() else {
                    break;
                };
                match sig {
                    InboundSignal::Reconcile => {
                        #[cfg(test)]
                        let mut deferred_flushes: Vec<oneshot::Sender<()>> = Vec::new();
                        loop {
                            let mut drained_ups = Vec::new();
                            while let Ok(next) = signal_rx.try_recv() {
                                match next {
                                    InboundSignal::Reconcile
                                    | InboundSignal::DrainPendingArchives => {}
                                    InboundSignal::Up(up, guard) => {
                                        drained_ups.push((up, guard));
                                    }
                                    #[cfg(test)]
                                    InboundSignal::Flush(done) => {
                                        deferred_flushes.push(done);
                                    }
                                }
                            }
                            if drained_ups.is_empty() {
                                break;
                            }
                            for (up, guard) in drained_ups {
                                b.on_thread_signal_with_guard(up, guard).await;
                            }
                        }
                        b.reconcile_live_workers().await;
                        #[cfg(test)]
                        for done in deferred_flushes {
                            let _ = done.send(());
                        }
                    }
                    InboundSignal::DrainPendingArchives => {
                        let _reconcile_guard = b.reconcile_lock.lock().await;
                        b.drain_pending_archives().await;
                    }
                    InboundSignal::Up(up, guard) => {
                        b.on_thread_signal_with_guard(up, guard).await;
                    }
                    #[cfg(test)]
                    InboundSignal::Flush(done) => {
                        let _ = done.send(());
                    }
                }
            }
        });
        bridge
    }

    #[cfg(test)]
    pub(crate) async fn flush_signal_queue(&self) {
        let (tx, rx) = oneshot::channel();
        if self.signal_tx.send(InboundSignal::Flush(tx)).is_ok() {
            let _ = rx.await;
        }
    }

    #[cfg(test)]
    pub(crate) fn increment_fallback_wait(
        &self,
        key: &(WaveSlug, RoleName),
    ) -> (u64, Arc<tokio::sync::Mutex<()>>) {
        self.increment_fallback_wait_for_thread(key, None)
    }

    fn increment_fallback_wait_for_thread(
        &self,
        key: &(WaveSlug, RoleName),
        thread: Option<BbThreadId>,
    ) -> (u64, Arc<tokio::sync::Mutex<()>>) {
        let mut table = self
            .fallback_active_waits
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        table.next_epoch = table.next_epoch.wrapping_add(1);
        let assigned_epoch = table.next_epoch;
        let entry = table
            .entries
            .entry(key.clone())
            .or_insert_with(|| FallbackWaitEntry {
                active: 0,
                epoch: 0,
                last_thread: None,
                gate: Arc::new(tokio::sync::Mutex::new(())),
            });
        entry.active += 1;
        entry.epoch = assigned_epoch;
        if thread.is_some() {
            entry.last_thread = thread;
        }
        (entry.epoch, entry.gate.clone())
    }

    pub(crate) fn decrement_fallback_wait(&self, key: &(WaveSlug, RoleName)) -> usize {
        let mut table = self
            .fallback_active_waits
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let Some(entry) = table.entries.get_mut(key) else {
            return 0;
        };
        entry.active = entry.active.saturating_sub(1);
        entry.active
    }

    pub(crate) fn fallback_wait_is_live(
        &self,
        key: &(WaveSlug, RoleName),
        expected_epoch: u64,
        gate: &Arc<tokio::sync::Mutex<()>>,
    ) -> bool {
        let table = self
            .fallback_active_waits
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        table.entries.get(key).is_some_and(|e| {
            e.active > 0 && e.epoch >= expected_epoch && Arc::ptr_eq(&e.gate, gate)
        })
    }

    fn snapshot_idle_fallback_wait(
        &self,
        key: &(WaveSlug, RoleName),
    ) -> Option<(u64, Option<BbThreadId>, Arc<tokio::sync::Mutex<()>>)> {
        let table = self
            .fallback_active_waits
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let entry = table.entries.get(key)?;
        if entry.active > 0 {
            return None;
        }
        Some((entry.epoch, entry.last_thread.clone(), entry.gate.clone()))
    }

    fn fallback_idle_matches(
        &self,
        key: &(WaveSlug, RoleName),
        idle_epoch: u64,
        gate: &Arc<tokio::sync::Mutex<()>>,
    ) -> bool {
        let table = self
            .fallback_active_waits
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        table
            .entries
            .get(key)
            .is_some_and(|e| e.active == 0 && e.epoch == idle_epoch && Arc::ptr_eq(&e.gate, gate))
    }

    pub(crate) fn reclaim_idle_fallback_wait(
        &self,
        key: &(WaveSlug, RoleName),
        idle_epoch: u64,
        gate: &Arc<tokio::sync::Mutex<()>>,
    ) {
        let mut table = self
            .fallback_active_waits
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if table
            .entries
            .get(key)
            .is_some_and(|e| e.active == 0 && e.epoch == idle_epoch && Arc::ptr_eq(&e.gate, gate))
        {
            table.entries.remove(key);
        }
    }

    pub(crate) async fn restore_fallback_working_if_idle(&self, key: &(WaveSlug, RoleName)) {
        let Some((epoch, expected_thread, gate)) = self.snapshot_idle_fallback_wait(key) else {
            return;
        };
        let _guard = gate.lock().await;
        if !self.fallback_idle_matches(key, epoch, &gate) {
            return;
        }
        if let Ok(rec) = self.lookup_worker(&key.0, &key.1).await
            && matches!(rec.activity, Activity::Parked { .. })
            && let Some(thread) = rec.thread
            && expected_thread.as_ref().is_none_or(|wt| wt == &thread)
            && self.fallback_idle_matches(key, epoch, &gate)
        {
            self.call_wave_observe(
                key.0.clone(),
                key.1.clone(),
                Observation::activity_with_bounds(Activity::Working, thread, None, Vec::new()),
            )
            .await;
        }
        self.reclaim_idle_fallback_wait(key, epoch, &gate);
    }

    fn refresh_local_project_names(&self) {
        let Some(dir) = self.data_dir.clone() else {
            return;
        };
        let tx = self.project_names_tx.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn_blocking(move || {
                let fresh = load_bb_projects_from_dir(&dir);
                if fresh.is_empty() {
                    return;
                }
                tx.send_if_modified(|cur| {
                    let changed = fresh.iter().any(|(k, v)| cur.get(k) != Some(v));
                    if changed {
                        let mut next = (**cur).clone();
                        next.extend(fresh);
                        *cur = Arc::new(next);
                    }
                    changed
                });
            });
        }
    }

    pub fn observe_wave_event(&self, wave: WaveSlug, event: WaveEvent) {
        let _ = self.owner.send(OwnerMsg::FoldWave { wave, event });
    }

    pub async fn run(self: Arc<Self>, router: Arc<Router>) {
        let sys = LocalClient::new(
            router.clone(),
            Principal::System {
                part: SystemPart::BbBridge,
            },
        );
        let _watcher = spawn_reactor(
            BridgeWaveWatcher {
                bridge: self.clone(),
            },
            sys,
        );
        let (_tx, rx) = watch::channel(false);
        self.run_until(router, rx).await;
    }

    pub async fn run_until<B: BridgeBackend>(
        self: Arc<Self>,
        backend: B,
        mut shutdown: watch::Receiver<bool>,
    ) {
        let _ = self.backend.set(Arc::new(backend));
        let mut backoff = Duration::from_millis(25);
        loop {
            if *shutdown.borrow() {
                break;
            }
            let conn = tokio::select! {
                biased;
                _ = shutdown.changed() => {
                    if *shutdown.borrow() { break; }
                    continue;
                }
                res = ws::WsConn::connect(&self.cfg.url, &self.cfg.token) => res,
            };
            match conn {
                Ok(ws_conn) => {
                    backoff = Duration::from_millis(25);
                    self.serve_connection(ws_conn, &mut shutdown).await;
                }
                Err(_) => {
                    tokio::select! {
                        _ = shutdown.changed() => {
                            if *shutdown.borrow() { break; }
                        }
                        () = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(2));
                }
            }
        }
    }

    async fn serve_connection(
        self: &Arc<Self>,
        ws_conn: ws::WsConn<tokio::net::TcpStream>,
        shutdown: &mut watch::Receiver<bool>,
    ) {
        let (mut ws_reader, mut ws_writer) = ws_conn.into_split();
        let (down_tx, mut down_rx) = mpsc::unbounded_channel::<protocol::Down>();
        let (conn_tx, conn_rx) = oneshot::channel();
        if self
            .owner
            .send(OwnerMsg::Connected {
                tx: down_tx,
                reply: conn_tx,
            })
            .is_err()
        {
            return;
        }
        let Ok(conn_id) = conn_rx.await else { return };
        self.connected
            .store(true, std::sync::atomic::Ordering::Release);
        let _ = self.connected_tx.send(true);

        // Dedicated reader task keeps frame parsing out of `select!` so partial frames are never dropped.
        let (in_tx, mut in_rx) = mpsc::channel::<ws::WsInbound>(64);
        let reader_task = tokio::spawn(async move {
            while let Ok(Some(item)) = ws_reader.recv().await {
                if in_tx.send(item).await.is_err() {
                    break;
                }
            }
        });

        loop {
            tokio::select! {
                biased;
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
                Some(down) = down_rx.recv() => {
                    let Ok(payload) = serde_json::to_string(&down) else { continue };
                    if ws_writer.send_text(&payload).await.is_err() {
                        break;
                    }
                }
                inbound = in_rx.recv() => match inbound {
                    Some(ws::WsInbound::Text(raw)) => {
                        if let Ok(up) = serde_json::from_str::<protocol::Up>(&raw) {
                            self.handle_up(up);
                        }
                    }
                    Some(ws::WsInbound::Ping(payload)) => {
                        if ws_writer.send_pong(&payload).await.is_err() {
                            break;
                        }
                    }
                    Some(ws::WsInbound::Close(reply)) => {
                        let _ = ws_writer.send_close_reply(&reply).await;
                        break;
                    }
                    None => break,
                }
            }
        }

        reader_task.abort();
        self.connected
            .store(false, std::sync::atomic::Ordering::Release);
        let _ = self.connected_tx.send(false);
        let _ = self.owner.send(OwnerMsg::Disconnected { conn_id });
    }

    pub(crate) fn handle_up(self: &Arc<Self>, up: protocol::Up) {
        match up {
            protocol::Up::Hello { .. } => {
                self.refresh_local_project_names();
                let _ = self.signal_tx.send(InboundSignal::Reconcile);
            }
            protocol::Up::Result { req_id, ok, value } => {
                let _ = self.owner.send(OwnerMsg::Result { req_id, ok, value });
            }
            protocol::Up::ThreadEvents {
                thread_id,
                sequence,
            } => {
                if let Ok(thread) = BbThreadId::parse(thread_id) {
                    let _ = self.owner.send(OwnerMsg::ThreadEvents { thread, sequence });
                }
            }
            protocol::Up::ToolCall {
                call_id,
                thread_id,
                meta,
                tool,
                args,
                ..
            } => {
                let bridge = self.clone();
                tokio::spawn(async move {
                    bridge
                        .on_tool_call(call_id, thread_id, meta, tool, args)
                        .await;
                });
            }
            signal @ (protocol::Up::Thread { .. } | protocol::Up::Interaction { .. }) => {
                let guard = self.acquire_terminal_signal_guard(&signal);
                let _ = self.signal_tx.send(InboundSignal::Up(signal, guard));
            }
        }
    }

    async fn ensure_connected(&self) -> Result<(), HostError> {
        let (tx, rx) = oneshot::channel();
        self.owner
            .send(OwnerMsg::WaitConnected { reply: tx })
            .map_err(|_| HostError::Unreachable("bridge stopped".into()))?;
        let wait = Duration::from_millis(
            self.connect_wait_timeout_ms
                .load(std::sync::atomic::Ordering::Relaxed),
        );
        tokio::time::timeout(wait, rx)
            .await
            .map_err(|_| {
                HostError::Unreachable("timed out waiting for BB bridge connection".into())
            })?
            .map_err(|_| HostError::Unreachable("bridge stopped".into()))
    }

    async fn rpc(&self, down: protocol::Down) -> Result<serde_json::Value, HostError> {
        self.ensure_connected().await?;
        self.rpc_if_connected(down).await
    }

    /// Sends an RPC only if the bridge socket is already connected (0ms fail-fast otherwise).
    async fn rpc_if_connected(&self, down: protocol::Down) -> Result<serde_json::Value, HostError> {
        let (tx, rx) = oneshot::channel();
        self.owner
            .send(OwnerMsg::Rpc { down, started: tx })
            .map_err(|_| HostError::Unreachable("bridge stopped".into()))?;
        let (req_id, res_rx) = rx
            .await
            .map_err(|_| HostError::Unreachable("bridge dropped RPC".into()))??;
        match tokio::time::timeout(RPC_TIMEOUT, res_rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(HostError::Unreachable("bridge dropped RPC response".into())),
            Err(_) => {
                let _ = self.owner.send(OwnerMsg::CancelRpc { req_id });
                Err(HostError::Unreachable("BB bridge RPC timed out".into()))
            }
        }
    }

    async fn fire(&self, down: protocol::Down) -> Result<(), HostError> {
        self.ensure_connected().await?;
        let (tx, rx) = oneshot::channel();
        self.owner
            .send(OwnerMsg::Fire { down, reply: tx })
            .map_err(|_| HostError::Unreachable("bridge stopped".into()))?;
        rx.await
            .map_err(|_| HostError::Unreachable("bridge dropped message".into()))?
    }

    fn schedule_pending_archive_retry(&self, retry_attempt: u32) {
        if self
            .archive_retry_armed
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            return;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let tx = self.signal_tx.clone();
            let armed = self.archive_retry_armed.clone();
            let backoff_ms = (20u64.saturating_mul(1u64 << retry_attempt.min(6))).min(1_000);
            handle.spawn(async move {
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                armed.store(false, std::sync::atomic::Ordering::Release);
                let _ = tx.send(InboundSignal::DrainPendingArchives);
            });
        } else {
            self.archive_retry_armed
                .store(false, std::sync::atomic::Ordering::Release);
        }
    }

    fn enqueue_pending_archive(&self, key: PendingArchiveKey) {
        let next_retry = {
            let mut map = self
                .pending_archives
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let cnt = map.entry(key).or_insert(0);
            let cur = *cnt;
            *cnt = cur.saturating_add(1);
            cur
        };
        self.schedule_pending_archive_retry(next_retry);
    }

    fn enqueue_pending_late_spawn(&self, key: PendingArchiveKey) {
        let next_retry = {
            let mut map = self
                .pending_late_spawns
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let cnt = map.entry(key).or_insert(0);
            let cur = *cnt;
            *cnt = cur.saturating_add(1);
            cur
        };
        self.schedule_pending_archive_retry(next_retry);
    }

    pub(crate) async fn drain_pending_archives(&self) {
        let pending_late: Vec<PendingArchiveKey> = self
            .pending_late_spawns
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .cloned()
            .collect();
        for key in pending_late {
            let (wave, role, attempt, thread) = &key;
            let attempt = *attempt;
            let observe_mode = match self.backend.get() {
                None => Some((false, false)),
                Some(backend) => match backend
                    .call_as(
                        Principal::System {
                            part: SystemPart::BbBridge,
                        },
                        rex_wave_api::wave::WaveView { wave: wave.clone() }.into_wire(),
                    )
                    .await
                {
                    Ok(WireReply::WaveView(snap)) => {
                        let stamp_tag = format!(":attempt-{attempt}:");
                        let stamp_matches = snap
                            .worker_meta
                            .get(role)
                            .and_then(|m| m.run_stamp.as_deref())
                            .is_some_and(|s| s.contains(&stamp_tag));
                        let mut bind_live = false;
                        let mut valid = false;
                        if is_bb_thread_id(thread)
                            && let Some((_, spec, phase)) =
                                snap.workers.iter().find(|(r, _, _)| r == role)
                            && self.routes_to_bb(&spec.provider)
                        {
                            match phase {
                                WorkerPhase::Requested { attempt: cur_a } if *cur_a == attempt => {
                                    valid = true;
                                    bind_live = true;
                                }
                                WorkerPhase::Retired { thread: None, .. } if stamp_matches => {
                                    valid = true;
                                }
                                _ => {}
                            }
                        }
                        Some((valid, bind_live))
                    }
                    Ok(_) | Err(ApiError::NotFound { .. }) => Some((false, false)),
                    Err(_) => None,
                },
            };
            match observe_mode {
                Some((true, bind_live)) => {
                    if self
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
                        if bind_live {
                            let _ = self.owner.send(OwnerMsg::BindThread {
                                wave: wave.clone(),
                                role: role.clone(),
                                attempt,
                                thread: thread.clone(),
                            });
                        }
                        self.pending_late_spawns
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .remove(&key);
                    } else {
                        self.enqueue_pending_late_spawn(key);
                    }
                }
                Some((false, _)) => {
                    self.pending_late_spawns
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&key);
                }
                None => {
                    self.enqueue_pending_late_spawn(key);
                }
            }
        }
        let pending_arch: Vec<PendingArchiveKey> = self
            .pending_archives
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .cloned()
            .collect();
        for (wave, role, attempt, thread) in pending_arch {
            self.handle_thread_archived(wave, role, thread, attempt)
                .await;
        }
    }

    pub(crate) async fn resolve_worker_identity(
        &self,
        thread: &BbThreadId,
        meta: Option<&protocol::WaveMeta>,
    ) -> Option<(WaveSlug, RoleName, u32, bool)> {
        match self.resolve_worker_identity_checked(thread, meta).await {
            BbIdentityResolution::Resolved(wave, role, attempt, retiring) => {
                Some((wave, role, attempt, retiring))
            }
            BbIdentityResolution::LateSpawnOnRetired(..)
            | BbIdentityResolution::NotWorker
            | BbIdentityResolution::TransientError(_) => None,
        }
    }

    async fn resolve_worker_identity_checked(
        &self,
        thread: &BbThreadId,
        meta: Option<&protocol::WaveMeta>,
    ) -> BbIdentityResolution {
        if !is_bb_thread_id(thread) {
            return BbIdentityResolution::NotWorker;
        }
        let (tx, rx) = oneshot::channel();
        let _ = self.owner.send(OwnerMsg::LookupByThread {
            thread: thread.clone(),
            reply: tx,
        });
        if let Ok(Some((wave, role, attempt))) = rx.await {
            return BbIdentityResolution::Resolved(wave, role, attempt, false);
        }

        let Some(m) = meta else {
            return BbIdentityResolution::NotWorker;
        };
        let (Ok(wave), Ok(role)) = (WaveSlug::parse(&m.wave_id), RoleName::parse(&m.role)) else {
            return BbIdentityResolution::NotWorker;
        };

        // Cross-check against authoritative WaveView so untrusted metadata cannot spoof a worker.
        let Some(backend) = self.backend.get() else {
            return BbIdentityResolution::NotWorker;
        };
        match backend
            .call_as(
                Principal::System {
                    part: SystemPart::BbBridge,
                },
                WaveView { wave: wave.clone() }.into_wire(),
            )
            .await
        {
            Ok(WireReply::WaveView(snap)) => {
                let stamp_tag = format!(":attempt-{}:", m.attempt);
                let stamp_matches = snap
                    .worker_meta
                    .get(&role)
                    .and_then(|meta| meta.run_stamp.as_deref())
                    .is_some_and(|s| s.contains(&stamp_tag));
                let mut matched_live = false;
                let mut matched_retiring = false;
                let mut matched_late_retired = false;
                for (r, spec, phase) in &snap.workers {
                    if r != &role {
                        continue;
                    }
                    let routes_to_bb =
                        self.routes_to_bb_for_attempt(&wave, &role, m.attempt, &spec.provider);
                    match phase {
                        WorkerPhase::Live { thread: t, .. } if t == thread => {
                            matched_live = true;
                        }
                        WorkerPhase::Requested { attempt }
                            if *attempt == m.attempt && routes_to_bb =>
                        {
                            matched_live = true;
                        }
                        WorkerPhase::Retiring { thread: t, .. } if t == thread => {
                            matched_retiring = true;
                        }
                        WorkerPhase::Retired { thread: None, .. }
                            if routes_to_bb && stamp_matches =>
                        {
                            matched_late_retired = true;
                        }
                        _ => {}
                    }
                }
                if matched_late_retired && !matched_live && !matched_retiring {
                    return BbIdentityResolution::LateSpawnOnRetired(wave, role, m.attempt);
                }
                if !matched_live && !matched_retiring {
                    return BbIdentityResolution::NotWorker;
                }
                if matched_live {
                    let _ = self.owner.send(OwnerMsg::BindThread {
                        wave: wave.clone(),
                        role: role.clone(),
                        attempt: m.attempt,
                        thread: thread.clone(),
                    });
                }
                BbIdentityResolution::Resolved(wave, role, m.attempt, !matched_live)
            }
            Ok(_) | Err(ApiError::NotFound { .. }) => BbIdentityResolution::NotWorker,
            Err(_) => BbIdentityResolution::TransientError(Some((wave, role, m.attempt))),
        }
    }

    async fn try_wave_observe_detailed(
        &self,
        wave: WaveSlug,
        role: RoleName,
        observation: Observation,
    ) -> (bool, bool) {
        if let Some(backend) = self.backend.get() {
            let res = backend
                .call_as(
                    Principal::System {
                        part: SystemPart::BbBridge,
                    },
                    WaveObserve {
                        wave: wave.clone(),
                        role: role.clone(),
                        observation: observation.clone(),
                    }
                    .into_wire(),
                )
                .await;
            let Ok(WireReply::WaveObserve(ack)) = res else {
                return (false, false);
            };
            if ack.applied {
                let folded = ack.committed.unwrap_or(observation);
                self.observe_wave_event(
                    wave,
                    WaveEvent::WorkerObserved {
                        role,
                        observation: folded,
                    },
                );
            }
            return (true, ack.applied);
        }
        self.observe_wave_event(wave, WaveEvent::WorkerObserved { role, observation });
        (true, true)
    }

    pub(crate) async fn try_wave_observe(
        &self,
        wave: WaveSlug,
        role: RoleName,
        observation: Observation,
    ) -> bool {
        self.try_wave_observe_detailed(wave, role, observation)
            .await
            .0
    }

    async fn call_wave_observe(&self, wave: WaveSlug, role: RoleName, observation: Observation) {
        let _ = self.try_wave_observe(wave, role, observation).await;
    }

    async fn seed_tail_seq(&self, thread: &BbThreadId) -> Option<u64> {
        let rows_val = self
            .rpc(protocol::Down::EventsPage {
                req_id: 0,
                thread_id: thread.to_string(),
                after_seq: None,
                before_seq: None,
                limit: 1,
                order: Some(protocol::EventsOrder::Desc),
            })
            .await
            .ok()?;
        let seq = rows_val
            .as_array()?
            .first()
            .and_then(|r| r.get("seq"))
            .and_then(|v| v.as_u64());
        if let Some(seq) = seq {
            let _ = self.owner.send(OwnerMsg::AdvanceFeedSeq {
                thread: thread.clone(),
                seq,
            });
        }
        seq
    }

    pub(crate) async fn lookup_worker(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
    ) -> Result<TrackedWorker, ApiError> {
        let (tx, rx) = oneshot::channel();
        let _ = self.owner.send(OwnerMsg::LookupByRole {
            wave: wave.clone(),
            role: role.clone(),
            reply: tx,
        });
        if let Ok(Some(rec)) = rx.await
            && let Some(ref th) = rec.thread
            && is_bb_thread_id(th)
        {
            return Ok(rec);
        }

        if let Some(backend) = self.backend.get()
            && let WireReply::WaveView(snap) = backend
                .call_as(
                    Principal::System {
                        part: SystemPart::BbBridge,
                    },
                    WaveView { wave: wave.clone() }.into_wire(),
                )
                .await?
        {
            for (r, _, phase) in snap.workers {
                if &r == role {
                    return match phase {
                        WorkerPhase::Live { thread, activity } if is_bb_thread_id(&thread) => {
                            let _ = self.owner.send(OwnerMsg::BindThread {
                                wave: wave.clone(),
                                role: role.clone(),
                                attempt: 1,
                                thread: thread.clone(),
                            });
                            Ok(TrackedWorker::new_empty(1, Some(thread), true, activity))
                        }
                        WorkerPhase::Retiring { thread, .. }
                        | WorkerPhase::Retired {
                            thread: Some(thread),
                            ..
                        } if is_bb_thread_id(&thread) => Ok(TrackedWorker::new_empty(
                            1,
                            Some(thread),
                            false,
                            Activity::Idle,
                        )),
                        _ => Err(ApiError::NotFound {
                            what: format!("live BB thread for @{wave}/{role}"),
                        }),
                    };
                }
            }
        }

        Err(ApiError::NotFound {
            what: format!("worker @{wave}/{role}"),
        })
    }

    pub(crate) async fn open_live_channel(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
    ) -> Result<mpsc::Receiver<Result<Frame, ApiError>>, ApiError> {
        let rec = self.lookup_worker(wave, role).await?;
        let thread = rec.thread.ok_or_else(|| ApiError::NotFound {
            what: format!("thread for @{wave}/{role}"),
        })?;
        let initial_seq = match rec.feed_seq.or(rec.last_seq) {
            Some(seq) => Some(seq),
            None => self.seed_tail_seq(&thread).await,
        };

        let (tx_open, rx_open) = oneshot::channel();
        self.owner
            .send(OwnerMsg::WatchOpen {
                thread: thread.clone(),
                after_seq: initial_seq,
                reply: tx_open,
            })
            .map_err(|_| ApiError::Internal("BB bridge stopped".into()))?;
        let (lease_id, mut seq_rx) = rx_open
            .await
            .map_err(|_| ApiError::Internal("BB bridge dropped watch".into()))?;
        let lease = WatchLeaseGuard {
            owner: self.owner.clone(),
            thread: thread.clone(),
            lease_id,
        };

        let (frame_tx, frame_rx) = mpsc::channel(128);
        let owner = self.owner.clone();
        let wave = wave.clone();
        let role = role.clone();

        tokio::spawn(async move {
            let _lease = lease;
            let mut cursor_seq = initial_seq;
            loop {
                tokio::select! {
                    biased;
                    () = frame_tx.closed() => break,
                    maybe_seq = seq_rx.recv() => {
                        let Some(target_seq) = maybe_seq else { break };
                        while cursor_seq.is_none_or(|c| c < target_seq) {
                            let (rpc_tx, rpc_rx) = oneshot::channel();
                            if owner.send(OwnerMsg::Rpc {
                                down: protocol::Down::EventsPage {
                                    req_id: 0,
                                    thread_id: thread.to_string(),
                                    after_seq: cursor_seq,
                                    before_seq: None,
                                    limit: 200,
                                    order: None,
                                },
                                started: rpc_tx,
                            }).is_err() {
                                return;
                            }
                            let Ok(Ok((req_id, res_rx))) = rpc_rx.await else { break };
                            let rows_val = match tokio::time::timeout(RPC_TIMEOUT, res_rx).await {
                                Ok(Ok(Ok(v))) => v,
                                Ok(_) => break,
                                Err(_) => {
                                    let _ = owner.send(OwnerMsg::CancelRpc { req_id });
                                    break;
                                }
                            };
                            let Some(rows) = rows_val.as_array() else { break };
                            if rows.is_empty() {
                                cursor_seq = Some(target_seq);
                                break;
                            }
                            for row in rows {
                                if let Some(ev) = normalize_agent_event(row) {
                                    cursor_seq = Some(cursor_seq.map_or(ev.seq.0, |prev| prev.max(ev.seq.0)));
                                    let _ = owner.send(OwnerMsg::AdvanceFeedSeq { thread: thread.clone(), seq: ev.seq.0 });
                                    if frame_tx.send(Ok(Frame::Agent {
                                        wave: wave.clone(),
                                        role: role.clone(),
                                        event: ev,
                                    })).await.is_err() {
                                        return;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        });

        Ok(frame_rx)
    }

    async fn spawn_worker_thread(&self, req: SpawnRequest) -> Result<BbThreadId, HostError> {
        let meta = protocol::WaveMeta {
            wave_id: req.wave.to_string(),
            role: req.role.to_string(),
            attempt: req.attempt,
            room_id: serde_json::to_string(&req.room).unwrap_or_default(),
            run_stamp: (!req.run_stamp.is_empty()).then(|| req.run_stamp.clone()),
            output_dir: req.output_dir.as_ref().map(|p| p.display().to_string()),
            writes: req.writes.iter().map(|p| p.display().to_string()).collect(),
            account: req.agent.account.clone(),
        };

        let existing = self
            .rpc(protocol::Down::FindByMeta { req_id: 0, meta })
            .await?;
        if let Some(id_str) = existing.get("thread_id").and_then(|v| v.as_str()) {
            let thread =
                BbThreadId::parse(id_str).map_err(|e| HostError::Rejected(e.to_string()))?;
            let _ = self.owner.send(OwnerMsg::BindThread {
                wave: req.wave,
                role: req.role,
                attempt: req.attempt,
                thread: thread.clone(),
            });
            return Ok(thread);
        }

        let created = self
            .rpc(protocol::Down::Spawn {
                req_id: 0,
                args: spawn_args(&req),
            })
            .await?;
        let id_str = created
            .get("thread_id")
            .or_else(|| created.get("id"))
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                HostError::Rejected(format!("missing thread_id in spawn reply: {created}"))
            })?;
        let thread = BbThreadId::parse(id_str).map_err(|e| HostError::Rejected(e.to_string()))?;
        let actual_model = created
            .get("model")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(|m| ModelId::parse(m).ok());
        let actual_account = created
            .get("account")
            .or_else(|| created.get("accountEmail"))
            .or_else(|| created.get("profile"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let _ = self.owner.send(OwnerMsg::BindThread {
            wave: req.wave.clone(),
            role: req.role.clone(),
            attempt: req.attempt,
            thread: thread.clone(),
        });
        self.observe_runtime_meta_if_present(
            &req.wave,
            &req.role,
            &thread,
            req.attempt,
            actual_model,
            actual_account,
        )
        .await;
        Ok(thread)
    }

    async fn check_thread_live(
        &self,
        thread: &BbThreadId,
    ) -> Result<Option<Observation>, HostError> {
        match self
            .rpc_if_connected(protocol::Down::EventsPage {
                req_id: 0,
                thread_id: thread.to_string(),
                after_seq: None,
                before_seq: None,
                limit: 20,
                order: Some(protocol::EventsOrder::Desc),
            })
            .await
        {
            Ok(rows_val) => {
                if let Some(rows) = rows_val.as_array()
                    && let Some(act @ Activity::Refused { .. }) = derive_latest_turn_activity(rows)
                {
                    return Ok(Some(Observation::activity_with_bounds(
                        act,
                        thread.clone(),
                        None,
                        Vec::new(),
                    )));
                }
                Ok(None)
            }
            Err(HostError::Rejected(msg)) => Ok(classify_missing_or_archived_thread(&msg).map(
                |obs| match obs {
                    Observation::Activity {
                        activity,
                        host_seq,
                        settled_seq,
                        suppress_keys,
                        ..
                    } => Observation::Activity {
                        activity,
                        thread: Some(thread.clone()),
                        host_seq,
                        settled_seq,
                        suppress_keys,
                    },
                    Observation::Archived { .. } => Observation::archived_for(thread.clone(), None),
                    other => other,
                },
            )),
            Err(HostError::Unreachable(msg)) => Err(HostError::Unreachable(msg)),
        }
    }
}

#[derive(Clone)]
pub struct BbHost(pub Arc<BbBridge>);

impl AgentHost for BbHost {
    fn spawn(&self, req: SpawnRequest) -> BoxFut<'_, Result<BbThreadId, HostError>> {
        let bridge = self.0.clone();
        Box::pin(async move { bridge.spawn_worker_thread(req).await })
    }

    fn tell(
        &self,
        thread: &BbThreadId,
        body: &Body,
        mode: SteerDeliveryMode,
    ) -> BoxFut<'_, Result<(), HostError>> {
        let bridge = self.0.clone();
        let down = protocol::Down::Send {
            req_id: 0,
            thread_id: thread.to_string(),
            mode: send_mode(mode).into(),
            text: body.as_str().into(),
        };
        Box::pin(async move { bridge.rpc(down).await.map(|_| ()) })
    }

    fn resolve(
        &self,
        thread: &BbThreadId,
        interaction: &BbInteractionId,
        resolution: &InteractionResolution,
    ) -> BoxFut<'_, Result<(), HostError>> {
        let bridge = self.0.clone();
        let down = protocol::Down::Resolve {
            req_id: 0,
            thread_id: thread.to_string(),
            interaction_id: interaction.to_string(),
            resolution: resolution_json(resolution),
        };
        Box::pin(async move { bridge.rpc(down).await.map(|_| ()) })
    }

    fn retire(&self, thread: &BbThreadId) -> BoxFut<'_, Result<(), HostError>> {
        let bridge = self.0.clone();
        let down = protocol::Down::Retire {
            req_id: 0,
            thread_id: thread.to_string(),
        };
        Box::pin(async move { bridge.rpc(down).await.map(|_| ()) })
    }

    fn check_live(
        &self,
        thread: &BbThreadId,
    ) -> BoxFut<'_, Result<Option<Observation>, HostError>> {
        let bridge = self.0.clone();
        let thread = thread.clone();
        Box::pin(async move { bridge.check_thread_live(&thread).await })
    }
}

impl AgentFeed for BbBridge {
    fn page(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        after: Option<BbSeq>,
        limit: u32,
    ) -> BoxFut<'_, Result<ThreadPageView, ApiError>> {
        let wave = wave.clone();
        let role = role.clone();
        Box::pin(async move {
            let rec = self.lookup_worker(&wave, &role).await?;
            let thread = rec.thread.ok_or_else(|| ApiError::NotFound {
                what: format!("thread for @{wave}/{role}"),
            })?;

            let rows_val = self
                .rpc(protocol::Down::EventsPage {
                    req_id: 0,
                    thread_id: thread.to_string(),
                    after_seq: after.map(|s| s.0),
                    before_seq: None,
                    limit,
                    order: None,
                })
                .await
                .map_err(|e| ApiError::Transport(e.to_string()))?;

            let ctx_val = self
                .rpc(protocol::Down::ThreadContext {
                    req_id: 0,
                    thread_id: thread.to_string(),
                })
                .await
                .map_err(|e| ApiError::Transport(e.to_string()))?;

            let mut events = Vec::new();
            if let Some(arr) = rows_val.as_array() {
                for row in arr {
                    if let Some(ev) = normalize_agent_event(row) {
                        events.push(ev);
                    }
                }
            }
            if let Some(last) = events.last() {
                let _ = self.owner.send(OwnerMsg::AdvanceFeedSeq {
                    thread: thread.clone(),
                    seq: last.seq.0,
                });
            }
            let next = events.last().map(|e| e.seq);
            let usage = parse_context_usage(&ctx_val);

            Ok(ThreadPageView {
                thread,
                activity: rec.activity,
                events,
                usage,
                pending: rec.pending_interaction,
                next,
            })
        })
    }

    fn live(&self, wave: &WaveSlug, role: &RoleName) -> BoxFut<'_, Result<FrameStream, ApiError>> {
        let wave = wave.clone();
        let role = role.clone();
        Box::pin(async move {
            let mut rx = self.open_live_channel(&wave, &role).await?;
            let (tx, stream) = frame_channel(128);
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        () = tx.closed() => break,
                        item = rx.recv() => match item {
                            Some(frame) => {
                                if tx.send(frame).await.is_err() {
                                    break;
                                }
                            }
                            None => break,
                        }
                    }
                }
            });
            Ok(stream)
        })
    }

    fn project_names(&self) -> Option<watch::Receiver<Arc<BTreeMap<BbProjectId, String>>>> {
        Some(self.project_names_rx.clone())
    }
}
