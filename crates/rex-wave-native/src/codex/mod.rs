//! Native Codex `app-server` stdio JSON-RPC 2.0 runner (`CodexBridge`, `CodexHost`, `CodexFeed`).

mod actor;
mod protocol;
mod reader;
#[cfg(test)]
mod tests;

pub use protocol::{
    build_codex_args, classify_codex_turn, codex_approval_and_sandbox, codex_thread_id,
    encode_codex_approval_result, encode_codex_approval_result_with_request,
    extract_codex_account_identity, parse_codex_approval_request, parse_codex_thread_id,
    parse_codex_token_usage,
};

use crate::common::{
    BoundedLine, ErasedBackend, MAX_STDOUT_LINE_BYTES, NativeLifecycle, ObserverItem,
    SpawnRollbackGuard, StdinLine, ThreadEventLog, WorkerRegistry, emit_post_resolve_activity,
    emit_worker_activity, flush_observer, format_thread_id, lookup_worker_log,
    parse_prefixed_thread_id, provision_native_worker_token, push_cancelled_prompts,
    read_bounded_line, reject_non_empty_granted_permissions, revoke_native_worker_token,
    scrub_daemon_env, spawn_stdin_writer, spawn_worker_observer, thread_spawn_lock,
    truncate_summary, write_stdin_line,
};
use crate::process::{
    DEFAULT_RETIRE_GRACE, LiveChild, PgidSlot, claim_and_kill_pgid, new_pgid_slot,
    spawn_in_process_group, spawn_stderr_drainer, terminate_process_group,
};
use crate::workspace::resolve_worker_workspace;
use futures_util::future::join_all;
use rex_wave_api::config::RexConfig;
use rex_wave_api::read::{
    AgentEventKind, ContextCategory, ContextCategoryKind, ThreadContextUsage, ThreadPageView,
};
use rex_wave_api::room::Body;
use rex_wave_api::wave::{
    Activity, GrantedPermissions, InteractionKind, InteractionResolution, Observation,
    PendingInteraction, PermissionMode, Question, SteerDeliveryMode, is_refusal_error_text,
    is_refusal_stop_reason,
};
use rex_wave_api::{
    ApiError, CODEX_THREAD_PREFIX, FrameStream, HostInteractionId, HostSeq, HostThreadId, ModelId,
    Principal, RoleName, SystemPart, WaveSlug,
};
use rex_wave_runtime::{AgentFeed, BoxFut, BridgeBackend, Router};
use rex_wave_transport::WORKER_THREAD_ENV;
use rex_wave_waves::{AgentHost, HostError, SpawnRequest, expand_tilde};
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};
use std::time::Duration;
use tokio::io::BufReader;
use tokio::process::Command;
use tokio::sync::{mpsc, oneshot, watch};

use actor::{CodexWorkerState, PendingCodexApproval};
use protocol::*;
use reader::run_codex_stdout_reader;

pub const CODEX_BIN_ENV: &str = "REX_WAVE_CODEX_BIN";
const DEFAULT_RPC_TIMEOUT: Duration = Duration::from_secs(30);
const INTERRUPT_TIMEOUT: Duration = Duration::from_millis(500);
const MAX_STDERR_BYTES: usize = 8192;

#[derive(Clone, Debug)]
pub struct CodexRunnerConfig {
    pub bin: PathBuf,
    pub state_dir: Option<PathBuf>,
    pub socket_path: Option<PathBuf>,
    pub rex_wave_bin: Option<PathBuf>,
    pub bb_data_dir: Option<PathBuf>,
    pub retire_grace: Duration,
    pub rpc_timeout: Duration,
    pub system_principal: Principal,
    pub extra_args: Vec<String>,
    pub config_rx: Option<watch::Receiver<RexConfig>>,
}

impl Default for CodexRunnerConfig {
    fn default() -> Self {
        Self::from_env()
    }
}

impl CodexRunnerConfig {
    pub fn from_env() -> Self {
        let bin = std::env::var_os(CODEX_BIN_ENV)
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("codex"));
        Self {
            bin,
            state_dir: None,
            socket_path: None,
            rex_wave_bin: None,
            bb_data_dir: rex_wave_waves::default_bb_data_dir(),
            retire_grace: DEFAULT_RETIRE_GRACE,
            rpc_timeout: DEFAULT_RPC_TIMEOUT,
            system_principal: Principal::System {
                part: SystemPart::WaveConductor,
            },
            extra_args: Vec::new(),
            config_rx: None,
        }
    }

    pub fn with_bin(mut self, bin: impl Into<PathBuf>) -> Self {
        self.bin = bin.into();
        self
    }

    pub fn with_state_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.state_dir = Some(dir.into());
        self
    }

    pub fn with_socket_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.socket_path = Some(path.into());
        self
    }

    pub fn with_rex_wave_bin(mut self, bin: impl Into<PathBuf>) -> Self {
        self.rex_wave_bin = Some(bin.into());
        self
    }

    pub fn with_bb_data_dir(mut self, dir: Option<PathBuf>) -> Self {
        self.bb_data_dir = dir;
        self
    }

    pub fn with_retire_grace(mut self, grace: Duration) -> Self {
        self.retire_grace = grace;
        self
    }

    pub fn with_rpc_timeout(mut self, timeout: Duration) -> Self {
        self.rpc_timeout = timeout;
        self
    }

    pub fn with_system_principal(mut self, principal: Principal) -> Self {
        self.system_principal = principal;
        self
    }

    pub fn with_extra_args(mut self, args: Vec<String>) -> Self {
        self.extra_args = args;
        self
    }

    pub fn with_config_watch(mut self, rx: watch::Receiver<RexConfig>) -> Self {
        self.config_rx = Some(rx);
        self
    }

    pub fn effective_bin(&self) -> PathBuf {
        if let Some(ref rx) = self.config_rx
            && let Some(raw) = rx
                .borrow()
                .harnesses
                .codex
                .binary
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        {
            return expand_tilde(raw);
        }
        self.bin.clone()
    }
}

/// Core bridge managing native Codex `app-server` worker child processes.
pub struct CodexBridge {
    cfg: CodexRunnerConfig,
    self_weak: Weak<Self>,
    backend: OnceLock<Arc<dyn ErasedBackend>>,
    registry: Mutex<WorkerRegistry<CodexWorkerState>>,
    spawn_locks: Mutex<HashMap<HostThreadId, Arc<tokio::sync::Mutex<()>>>>,
}

impl CodexBridge {
    pub fn new(cfg: CodexRunnerConfig) -> Arc<Self> {
        Arc::new_cyclic(|weak| Self {
            cfg,
            self_weak: weak.clone(),
            backend: OnceLock::new(),
            registry: Mutex::new(WorkerRegistry::default()),
            spawn_locks: Mutex::new(HashMap::new()),
        })
    }

    pub fn config(&self) -> &CodexRunnerConfig {
        &self.cfg
    }

    pub fn attach_backend<B: BridgeBackend>(&self, backend: B) {
        let _ = self.backend.set(Arc::new(backend));
    }

    pub fn attach_router(&self, router: Arc<Router>) {
        self.attach_backend(router);
    }

    fn thread_spawn_lock(&self, thread: &HostThreadId) -> Arc<tokio::sync::Mutex<()>> {
        thread_spawn_lock(&self.spawn_locks, thread)
    }

    /// Gracefully terminates all live Codex worker process groups concurrently and revokes their tokens.
    pub async fn shutdown(&self) {
        let threads = self
            .registry
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .all_threads();
        join_all(threads.iter().map(|tid| self.retire_worker(tid))).await;
    }

    fn lookup_log(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
    ) -> Result<Arc<Mutex<ThreadEventLog>>, ApiError> {
        lookup_worker_log(&self.registry, wave, role, "Codex", |w| w.log.clone())
    }
}

/// `rex_wave_waves::AgentHost` adapter backed by [`CodexBridge`].
#[derive(Clone)]
pub struct CodexHost(pub Arc<CodexBridge>);

impl AgentHost for CodexHost {
    fn spawn(&self, req: SpawnRequest) -> BoxFut<'_, Result<HostThreadId, HostError>> {
        let bridge = self.0.clone();
        Box::pin(async move { bridge.spawn_worker(req).await })
    }

    fn tell(
        &self,
        thread: &HostThreadId,
        body: &Body,
        mode: SteerDeliveryMode,
    ) -> BoxFut<'_, Result<(), HostError>> {
        let bridge = self.0.clone();
        let thread = thread.clone();
        let body = body.clone();
        Box::pin(async move { bridge.tell_worker(&thread, &body, mode).await })
    }

    fn validate_resolve(
        &self,
        thread: &HostThreadId,
        interaction: &HostInteractionId,
        resolution: &InteractionResolution,
    ) -> BoxFut<'_, Result<(), HostError>> {
        let res = self
            .0
            .validate_resolve_worker(thread, interaction, resolution)
            .map(|_| ());
        Box::pin(async move { res })
    }

    fn resolve(
        &self,
        thread: &HostThreadId,
        interaction: &HostInteractionId,
        resolution: &InteractionResolution,
    ) -> BoxFut<'_, Result<(), HostError>> {
        let bridge = self.0.clone();
        let thread = thread.clone();
        let interaction = interaction.clone();
        let resolution = resolution.clone();
        Box::pin(async move {
            bridge
                .resolve_worker(&thread, &interaction, &resolution)
                .await
        })
    }

    fn retire(&self, thread: &HostThreadId) -> BoxFut<'_, Result<(), HostError>> {
        let bridge = self.0.clone();
        let thread = thread.clone();
        Box::pin(async move { bridge.retire_worker(&thread).await })
    }

    fn check_live(
        &self,
        thread: &HostThreadId,
    ) -> BoxFut<'_, Result<Option<Observation>, HostError>> {
        let bridge = self.0.clone();
        let thread = thread.clone();
        Box::pin(async move { bridge.check_worker_live(&thread).await })
    }
}

/// `rex_wave_runtime::AgentFeed` adapter backed by [`CodexBridge`].
#[derive(Clone)]
pub struct CodexFeed(pub Arc<CodexBridge>);

impl AgentFeed for CodexBridge {
    fn page(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        after: Option<HostSeq>,
        limit: u32,
    ) -> BoxFut<'_, Result<ThreadPageView, ApiError>> {
        let res = self.lookup_log(wave, role).map(|log| {
            let guard = log.lock().unwrap_or_else(|e| e.into_inner());
            guard.page(after, limit)
        });
        Box::pin(async move { res })
    }

    fn live(&self, wave: &WaveSlug, role: &RoleName) -> BoxFut<'_, Result<FrameStream, ApiError>> {
        let res = self
            .lookup_log(wave, role)
            .map(ThreadEventLog::subscribe_live);
        Box::pin(async move { res })
    }
}

impl AgentFeed for CodexFeed {
    fn page(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        after: Option<HostSeq>,
        limit: u32,
    ) -> BoxFut<'_, Result<ThreadPageView, ApiError>> {
        self.0.page(wave, role, after, limit)
    }

    fn live(&self, wave: &WaveSlug, role: &RoleName) -> BoxFut<'_, Result<FrameStream, ApiError>> {
        self.0.live(wave, role)
    }
}
