//! `T3Bridge`, `T3Host` (`AgentHost`), `T3Feed` (`AgentFeed`), and live T3 shell reactor.

mod lifecycle;
mod mirror;
mod projection;
mod shell;
mod state;
#[cfg(test)]
mod tests;

use crate::discovery::{T3Config, percent_encode_query, state_db_path};
use crate::projects::{
    T3ProjectInfo, load_t3_project_names_from_sqlite, parse_t3_projects_snapshot,
    project_names_map, resolve_or_ensure_t3_project,
};
use crate::protocol::{
    ExplicitFailurePlan, FAILURE_TICKET_PREFIX, InspectedTurn, LiveSeqTracker, PendingTicket,
    ShellObservation, TerminalTurnState, TurnMirrorCheck, active_pending_interaction,
    active_unmatched_tickets, all_matching_run_ticket_ids, any_turn_inherently_suppressed,
    bind_ticket_anchor_keys, closed_turn_count_before_ahead_failure,
    collect_turn_candidates_in_range, default_model_from_server_config, derive_shell_observation,
    deterministic_thread_id, explicit_shell_suppression_keys, extract_explicit_stop_refusal,
    extract_refusal_reason, extract_runtime_meta_from_value, force_stop_thread_payload,
    inspect_closed_turns_before_ahead_failure, inspect_turns_in_order, is_t3_thread_id,
    launch_thread_payload, matching_run_ticket_ids_for_target, message_dispatch_payload,
    mirror_idem_key, next_failure_ticket_key, normalize_turn_item,
    parse_pending_interaction_from_projection, parse_provider_turns_usage, parse_t3_thread_id,
    plan_explicit_failure_turns, projection_has_ahead_suppression, projection_run_ticket_anchors,
    projection_slot_eligible_tickets, projection_slots_have_eligible_ticket,
    projection_turn_slot_count, resolve_ticket_ids, runtime_request_respond_payload,
    shell_explicit_turn_target, strip_t3_provider_prefix, terminal_suppressed_lookup_keys,
    thread_archive_payload, thread_stop_payload, ticket_causally_eligible_at_pos,
    unwrap_projection,
};
use crate::rpc::{StreamEvent, T3RpcClient};
use crate::worker_tokens::{WorkerTokenMinter, provision_worker_token, remove_worker_token_file};
use rex_wave_api::read::{Read, ThreadPageView};
use rex_wave_api::room::{Body, RoomEnsure, RoomEvent, RoomJoin, RoomOrigin, RoomPost, RoomRef};
use rex_wave_api::wave::{
    Activity, InteractionResolution, Observation, PendingInteraction, SteerDeliveryMode,
    SuppressionKey, WaveEvent, WaveObserve, WaveView, WorkerPhase,
};
use rex_wave_api::*;
use rex_wave_host_common::{BoundedPinStore, ErasedBackend};
pub use rex_wave_runtime::BridgeBackend;
use rex_wave_runtime::{AgentFeed, BoxFut, EntryMeta, LocalClient, Reactor, Router, spawn_reactor};
use rex_wave_waves::{AgentHost, HostError, SpawnRequest, WaveState};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use tokio::sync::{mpsc, oneshot, watch};

use projection::*;
use state::*;

const MAX_SHELL_ACTION_RETRIES: u32 = 30;

/// Core bridge to a T3 Code 0.1.11 server. Exposes [`T3Host`] (`AgentHost`) and
/// [`T3Feed`] (`AgentFeed`), plus implements `AgentFeed` directly.
pub struct T3Bridge {
    cfg: T3Config,
    rpc: T3RpcClient,
    state: mpsc::UnboundedSender<StateMsg>,
    backend: OnceLock<Arc<dyn ErasedBackend>>,
    token_minter: Option<WorkerTokenMinter>,
    mirror_lock: tokio::sync::Mutex<()>,
    cmd_nonce: AtomicU64,
    pinned_models: std::sync::Mutex<PinnedModelStore>,
    pin_io_lock: tokio::sync::Mutex<()>,
    project_names_tx: watch::Sender<Arc<BTreeMap<BbProjectId, String>>>,
    project_names_rx: watch::Receiver<Arc<BTreeMap<BbProjectId, String>>>,
}

impl T3Bridge {
    pub fn new(cfg: T3Config) -> Arc<Self> {
        Self::with_token_minter(cfg, None)
    }

    pub fn with_token_minter(cfg: T3Config, token_minter: Option<WorkerTokenMinter>) -> Arc<Self> {
        let rpc = T3RpcClient::new(cfg.clone());
        let loaded_pins = cfg
            .state_dir
            .as_deref()
            .map(load_t3_model_pins)
            .unwrap_or_default();
        let (project_names_tx, project_names_rx) = watch::channel(Arc::new(BTreeMap::new()));
        let bridge = Arc::new(T3Bridge {
            cfg,
            rpc,
            state: StateOwner::spawn(),
            backend: OnceLock::new(),
            token_minter,
            mirror_lock: tokio::sync::Mutex::new(()),
            cmd_nonce: AtomicU64::new(1),
            pinned_models: std::sync::Mutex::new(loaded_pins),
            pin_io_lock: tokio::sync::Mutex::new(()),
            project_names_tx,
            project_names_rx,
        });
        bridge.seed_local_project_names();
        bridge
    }

    pub fn config(&self) -> &T3Config {
        &self.cfg
    }

    fn routes_to_t3(&self, provider: &ProviderId) -> bool {
        let cfg = self.cfg.config_rx.as_ref().map(|rx| rx.borrow().clone());
        rex_wave_waves::route_provider_with_config(provider, self.cfg.default_runner, cfg.as_ref())
            .is_ok_and(|routed| routed.target == rex_wave_api::RunnerKind::T3)
    }

    fn routes_to_t3_for_attempt(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        attempt: u32,
        provider: &ProviderId,
    ) -> bool {
        if rex_wave_api::RunnerKind::strip_provider_prefix(provider.as_str()).is_none()
            && let Some(ref dir) = self.cfg.state_dir
            && let Some(pinned) = rex_wave_waves::lookup_pinned_runner(
                &dir.join("router-pins.json"),
                wave,
                role,
                attempt,
            )
        {
            return pinned == rex_wave_api::RunnerKind::T3;
        }
        self.routes_to_t3(provider)
    }

    pub fn rpc(&self) -> &T3RpcClient {
        &self.rpc
    }

    pub fn connected(&self) -> bool {
        self.rpc.connected()
    }

    pub fn watch_connected(&self) -> watch::Receiver<bool> {
        self.rpc.watch_connected()
    }

    pub fn observe_wave_event(&self, wave: WaveSlug, event: WaveEvent) {
        let _ = self.state.send(StateMsg::FoldWave { wave, event });
    }

    fn next_nonce(&self) -> u64 {
        self.cmd_nonce.fetch_add(1, Ordering::Relaxed)
    }

    fn seed_local_project_names(&self) {
        let Some(t3_home) = self.cfg.t3_home.clone() else {
            return;
        };
        let db_path = state_db_path(&t3_home);
        let tx = self.project_names_tx.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn_blocking(move || {
                let loaded = load_t3_project_names_from_sqlite(&db_path);
                if loaded.is_empty() {
                    return;
                }
                tx.send_if_modified(|cur| {
                    let changed = loaded.iter().any(|(k, v)| cur.get(k) != Some(v));
                    if changed {
                        let mut next = (**cur).clone();
                        next.extend(loaded);
                        *cur = Arc::new(next);
                    }
                    changed
                });
            });
        }
    }

    fn replace_or_merge_project_names(&self, projects: &[T3ProjectInfo], replace: bool) {
        let fresh = project_names_map(projects);
        self.project_names_tx.send_if_modified(|cur| {
            let next = if replace {
                fresh
            } else {
                let mut merged = (**cur).clone();
                merged.extend(fresh);
                merged
            };
            if **cur != next {
                *cur = Arc::new(next);
                true
            } else {
                false
            }
        });
    }

    fn upsert_project_name(&self, project_id: &str, title: &str) {
        let title = title.trim();
        if title.is_empty() {
            return;
        }
        let Ok(pid) = BbProjectId::parse(project_id) else {
            return;
        };
        self.project_names_tx.send_if_modified(|cur| {
            if cur.get(&pid).map(String::as_str) == Some(title) {
                return false;
            }
            let mut next = (**cur).clone();
            next.insert(pid, title.to_owned());
            *cur = Arc::new(next);
            true
        });
    }

    fn remove_project_name(&self, project_id: &str) {
        let Ok(pid) = BbProjectId::parse(project_id) else {
            return;
        };
        self.project_names_tx.send_if_modified(|cur| {
            if !cur.contains_key(&pid) {
                return false;
            }
            let mut next = (**cur).clone();
            next.remove(&pid);
            *cur = Arc::new(next);
            true
        });
    }

    async fn refresh_http_projects(&self) {
        if let Ok(snap) = self.rpc.http_get_json("/api/projects").await {
            let projects = parse_t3_projects_snapshot(&snap);
            if !projects.is_empty() {
                self.replace_or_merge_project_names(&projects, false);
            }
        }
    }

    pub async fn run(self: Arc<Self>, router: Arc<Router>) {
        let sys = LocalClient::new(router.clone(), self.cfg.system_principal.clone());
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
        shutdown: watch::Receiver<bool>,
    ) {
        let _ = self.backend.set(Arc::new(backend));
        let shell_bridge = self.clone();
        let shell_shutdown = shutdown.clone();
        let shell_task = tokio::spawn(async move {
            shell_bridge.run_shell_subscription(shell_shutdown).await;
        });

        self.rpc.run_until(shutdown).await;
        shell_task.abort();
    }
}

/// `rex_wave_waves::AgentHost` adapter backed by [`T3Bridge`].
#[derive(Clone)]
pub struct T3Host(pub Arc<T3Bridge>);

impl AgentHost for T3Host {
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
        let thread = thread.clone();
        let body = body.clone();
        Box::pin(async move { bridge.tell_worker_thread(&thread, &body, mode).await })
    }

    fn resolve(
        &self,
        thread: &BbThreadId,
        interaction: &BbInteractionId,
        resolution: &InteractionResolution,
    ) -> BoxFut<'_, Result<(), HostError>> {
        let bridge = self.0.clone();
        let thread = thread.clone();
        let interaction = interaction.clone();
        let resolution = resolution.clone();
        Box::pin(async move {
            bridge
                .resolve_worker_interaction(&thread, &interaction, &resolution)
                .await
        })
    }

    fn retire(&self, thread: &BbThreadId) -> BoxFut<'_, Result<(), HostError>> {
        let bridge = self.0.clone();
        let thread = thread.clone();
        Box::pin(async move { bridge.retire_worker_thread(&thread).await })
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

/// `rex_wave_runtime::AgentFeed` adapter backed by [`T3Bridge`].
#[derive(Clone)]
pub struct T3Feed(pub Arc<T3Bridge>);

impl AgentFeed for T3Bridge {
    fn page(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        after: Option<BbSeq>,
        limit: u32,
    ) -> BoxFut<'_, Result<ThreadPageView, ApiError>> {
        let wave = wave.clone();
        let role = role.clone();
        Box::pin(async move { self.fetch_thread_page(&wave, &role, after, limit).await })
    }

    fn live(&self, wave: &WaveSlug, role: &RoleName) -> BoxFut<'_, Result<FrameStream, ApiError>> {
        let wave = wave.clone();
        let role = role.clone();
        Box::pin(async move { self.open_live_stream(&wave, &role).await })
    }

    fn project_names(&self) -> Option<watch::Receiver<Arc<BTreeMap<BbProjectId, String>>>> {
        Some(self.project_names_rx.clone())
    }
}

impl AgentFeed for T3Feed {
    fn page(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        after: Option<BbSeq>,
        limit: u32,
    ) -> BoxFut<'_, Result<ThreadPageView, ApiError>> {
        self.0.page(wave, role, after, limit)
    }

    fn live(&self, wave: &WaveSlug, role: &RoleName) -> BoxFut<'_, Result<FrameStream, ApiError>> {
        self.0.live(wave, role)
    }

    fn project_names(&self) -> Option<watch::Receiver<Arc<BTreeMap<BbProjectId, String>>>> {
        self.0.project_names()
    }
}
