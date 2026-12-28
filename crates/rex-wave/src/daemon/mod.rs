//! Daemon composition root wiring `Journal`, `Hub`, `SidebarProjection`,
//! subsystem `Registry`s (`Rooms`, `Waves`, `Board`, `Inbox`, `Presence`),
//! `MailBridge`, reactors (`WaveConductor`, `Herald` with reactor-driven
//! reconnect-grace timers, `BellCourier`, `CourierHub`), `HostRouter` /
//! `FeedRouter` (`BbBridge`, `T3Bridge`, `AcpBridge`, `ClaudeBridge`,
//! `CodexBridge`), the loopback `/sink` listener for `wake-bell`, optional
//! loopback `--http` HTTP/1.1 + SSE server, and UDS `serve_listener_with_hooks`
//! (`StateDirAuthenticator` + RAII `PresenceUnbind`) under a structured
//! `JoinSet` supervisor with bounded graceful shutdown.

mod args;
mod state_dir;
mod workers;

pub use args::{
    DEFAULT_BB_URL, DEFAULT_WAKE_BELL_ADDR, DaemonArgs, RunnerMode, build_t3_config,
    default_t3_home, resolve_runner_mode,
};
pub use state_dir::{
    PersistedDaemonProfile, absolutize_non_empty_path, daemon_profile_path, load_daemon_profile,
    mint_principal_token, mint_seat_token, mint_worker_token, resolve_effective_operator,
    resolve_or_persist_machine_id, resolve_socket_path, sanitize_persisted_url, state_dir_for,
    tokens_path_for,
};

/// Dedicated exit code (`EX_TEMPFAIL`) returned by `rex-wave daemon --detached`
/// when another daemon already holds the socket startup lock or is listening,
/// allowing concurrent `rex-wave tui` auto-starts to wait on the winner cleanly.
pub const EXIT_DAEMON_LOCK_CONTENDED: u8 = 75;

#[derive(Debug, Clone)]
pub enum DaemonRunError {
    LockContended(String),
    Other(String),
}

impl std::fmt::Display for DaemonRunError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::LockContended(msg) | Self::Other(msg) => f.write_str(msg),
        }
    }
}

impl From<String> for DaemonRunError {
    fn from(msg: String) -> Self {
        Self::Other(msg)
    }
}

use crate::config::{
    TomlConfigHook, daemon_config_file_path, default_config_file_path, reconcile_startup_config,
};
use crate::http::{HttpConfig, bind_http, serve_http_listener_with_shutdown};
use rex_wave_acp::{AcpBridge, AcpConfig, AcpFeed, AcpHost};
use rex_wave_api::config::RunnerRoute;
use rex_wave_api::presence::TransportKind;
use rex_wave_api::*;
use rex_wave_bb::{BbBridge, BbHost, BridgeConfig};
use rex_wave_board::Board;
use rex_wave_mailbridge::{
    BellCourier, CourierHub, CourierHubConfig, MailBridge, Presence, SandboxRoot,
    bind_wake_bell_sink, serve_wake_bell_sink_listener,
};
use rex_wave_native::{
    ClaudeBridge, ClaudeFeed, ClaudeHost, ClaudeRunnerConfig, CodexBridge, CodexFeed, CodexHost,
    CodexRunnerConfig,
};
use rex_wave_notify::{Herald, Inbox};
use rex_wave_rooms::Rooms;
use rex_wave_runtime::{
    AgentFeed, ConfigService, FeedRouter, Hub, LocalClient, ReadSide, Registry, Router,
    SidebarProjection, spawn_reactor,
};
use rex_wave_store::Journal;
use rex_wave_t3::{T3Bridge, T3Feed, T3Host};
use rex_wave_transport::{
    Authenticator, ConnectionHooks, PeerUidPolicy, StateDirAuthenticator, bind_unix_prepared,
    serve_listener_with_hooks,
};
use rex_wave_waves::{HostRouter, WaveConductor, Waves};
use state_dir::{DaemonRuntimeFilesGuard, persist_daemon_profile, persist_operator_seat};
use std::collections::HashSet;
use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};
use workers::{
    PresenceDisconnectHooks, UdsUnbindScope, journal_thread_resolver, run_bridge_health_reporter,
    run_courier_hub_sweeper, run_mail_reconcile_poller, run_presence_disconnect_worker,
    unbind_uds_sessions,
};

struct DaemonSignalListeners {
    #[cfg(unix)]
    sigterm: tokio::signal::unix::Signal,
    #[cfg(unix)]
    sighup: Option<tokio::signal::unix::Signal>,
}

struct NativeBridges {
    acp: Arc<AcpBridge>,
    claude: Arc<ClaudeBridge>,
    codex: Arc<CodexBridge>,
}

impl DaemonSignalListeners {
    fn bind(detached: bool) -> Result<Self, String> {
        #[cfg(unix)]
        {
            let sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .map_err(|e| format!("sigterm listener: {e}"))?;
            let sighup = if detached {
                Some(
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
                        .map_err(|e| format!("sighup listener: {e}"))?,
                )
            } else {
                None
            };
            Ok(Self { sigterm, sighup })
        }
        #[cfg(not(unix))]
        {
            let _ = detached;
            Ok(Self {})
        }
    }
}

const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(1);

struct DaemonSupervisor {
    shutdown_tx: watch::Sender<bool>,
    critical: JoinSet<(&'static str, Result<(), String>)>,
    cooperative: JoinSet<&'static str>,
    managed: Vec<(&'static str, JoinHandle<()>)>,
}

impl DaemonSupervisor {
    fn new() -> Self {
        let (shutdown_tx, _) = watch::channel(false);
        Self {
            shutdown_tx,
            critical: JoinSet::new(),
            cooperative: JoinSet::new(),
            managed: Vec::new(),
        }
    }

    fn shutdown_rx(&self) -> watch::Receiver<bool> {
        self.shutdown_tx.subscribe()
    }

    fn spawn_critical<F>(&mut self, name: &'static str, fut: F)
    where
        F: Future<Output = Result<(), String>> + Send + 'static,
    {
        self.critical.spawn(async move { (name, fut.await) });
    }

    fn spawn_cooperative<F>(&mut self, name: &'static str, fut: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.cooperative.spawn(async move {
            fut.await;
            name
        });
    }

    fn track_managed(&mut self, name: &'static str, handle: JoinHandle<()>) {
        self.managed.push((name, handle));
    }

    async fn run_until_shutdown(
        mut self,
        mut signals: DaemonSignalListeners,
    ) -> Result<(), String> {
        let result = loop {
            #[cfg(unix)]
            let outcome = tokio::select! {
                biased;
                sig = tokio::signal::ctrl_c() => {
                    break sig.map_err(|e| format!("ctrl_c listener: {e}"));
                }
                _ = signals.sigterm.recv() => {
                    break Ok(());
                }
                _ = async {
                    match signals.sighup.as_mut() {
                        Some(h) => h.recv().await,
                        None => std::future::pending().await,
                    }
                } => {
                    continue;
                }
                Some(joined) = self.critical.join_next() => joined,
                Some(bg) = self.cooperative.join_next() => {
                    if let Err(err) = bg {
                        eprintln!("rex-wave daemon: background task panicked: {err}");
                    }
                    continue;
                }
            };

            #[cfg(not(unix))]
            let outcome = tokio::select! {
                biased;
                sig = tokio::signal::ctrl_c() => {
                    break sig.map_err(|e| format!("ctrl_c listener: {e}"));
                }
                Some(joined) = self.critical.join_next() => joined,
                Some(bg) = self.cooperative.join_next() => {
                    if let Err(err) = bg {
                        eprintln!("rex-wave daemon: background task panicked: {err}");
                    }
                    continue;
                }
            };

            match outcome {
                Ok((name, Ok(()))) => {
                    break Err(format!("critical task '{name}' exited unexpectedly"));
                }
                Ok((name, Err(err))) => {
                    break Err(format!("{name}: {err}"));
                }
                Err(err) => {
                    break Err(format!("critical task join error: {err}"));
                }
            }
        };

        let _ = self.shutdown_tx.send(true);

        // Drain cooperative workers cleanly within a bounded budget, then abort
        // any remaining listeners/reactors and await all handles so nothing leaks.
        let _ = tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, async {
            while self.cooperative.join_next().await.is_some() {}
        })
        .await;
        self.cooperative.abort_all();
        while self.cooperative.join_next().await.is_some() {}

        self.critical.abort_all();
        while self.critical.join_next().await.is_some() {}

        for (_name, handle) in &self.managed {
            handle.abort();
        }
        for (_name, handle) in self.managed {
            let _ = handle.await;
        }

        result
    }
}

pub async fn run(args: DaemonArgs, socket_override: Option<PathBuf>) -> Result<(), String> {
    run_classified(args, socket_override)
        .await
        .map_err(|e| e.to_string())
}

pub async fn run_classified(
    args: DaemonArgs,
    socket_override: Option<PathBuf>,
) -> Result<(), DaemonRunError> {
    let operator = SeatName::parse(&args.operator).map_err(|e| e.to_string())?;
    if args.herald_grace_ms == Some(0) {
        return Err(DaemonRunError::Other(
            "--herald-grace-ms must be positive".into(),
        ));
    }
    let house =
        rex_wave_mailbridge::load_house_profile().map_err(|e| format!("house profile: {e}"))?;
    let peer_uid_policy = args.peer_uid_policy.unwrap_or(if house.peer_uid_tui_only {
        PeerUidPolicy::TuiOnly
    } else {
        PeerUidPolicy::All
    });
    let sock_path = resolve_socket_path(socket_override.as_deref());
    let state_dir = state_dir_for(&sock_path);
    let journal_path = args
        .journal
        .clone()
        .unwrap_or_else(|| sock_path.with_file_name("journal.sqlite3"));
    let prepared_sock = rex_wave_fs::validate_unix_socket_target(&sock_path).map_err(|e| {
        let msg = format!("bind {}: {e}", sock_path.display());
        if e.kind() == std::io::ErrorKind::AddrInUse {
            DaemonRunError::LockContended(msg)
        } else {
            DaemonRunError::Other(msg)
        }
    })?;
    let sandbox = match args.mail_sandbox.as_ref() {
        Some(explicit_sb) => {
            SandboxRoot::verify(explicit_sb).map_err(|e| format!("mail sandbox: {e}"))?
        }
        None => {
            let protection = rex_wave_mailbridge::load_protected_roots()
                .map_err(|e| format!("mail sandbox: {e}"))?;
            let guard = rex_wave_fs::ProtectedRootsGuard::resolve(&protection)
                .map_err(|e| format!("mail sandbox: {e}"))?;
            let default_sb = state_dir.join("mail-sandbox");
            guard
                .verify_target_path(&state_dir)
                .map_err(|e| format!("mail sandbox: {e}"))?;
            guard
                .verify_target_path(&default_sb)
                .map_err(|e| format!("mail sandbox: {e}"))?;
            rex_wave_fs::create_missing_private_dir(&state_dir)
                .map_err(|e| format!("create socket dir {}: {e}", state_dir.display()))?;
            let sb_was_missing = rex_wave_fs::entry_kind(&default_sb)
                .map_err(|e| format!("stat {}: {e}", default_sb.display()))?
                == rex_wave_fs::EntryKind::Missing;
            if sb_was_missing {
                rex_wave_fs::ensure_private_dir(&default_sb)
                    .map_err(|e| format!("create mail sandbox {}: {e}", default_sb.display()))?;
                let marker = default_sb.join(".rex-wave-sandbox");
                let _ = rex_wave_fs::write_atomic_if_absent_path(
                    &marker,
                    b"auto-initialized by rex-wave\n",
                    0o600,
                    false,
                )
                .map_err(|e| format!("initialize {}: {e}", marker.display()))?;
            }
            SandboxRoot::verify_with(&default_sb, &protection)
                .map_err(|e| format!("mail sandbox: {e}"))?
        }
    };
    rex_wave_fs::create_missing_private_dir(&state_dir)
        .map_err(|e| format!("create socket dir {}: {e}", state_dir.display()))?;
    let local_machine_id = resolve_or_persist_machine_id(&state_dir, args.machine_id.as_deref());
    let presence = Presence::with_house_profile(house).with_machine_id(local_machine_id.clone());
    if let Some(parent) = journal_path.parent()
        && parent != state_dir.as_path()
    {
        rex_wave_fs::create_missing_private_dir(parent)
            .map_err(|e| format!("create state dir {}: {e}", parent.display()))?;
    }

    let runner_mode = resolve_runner_mode(&args);
    let default_target = match runner_mode {
        RunnerMode::T3 => RunnerKind::T3,
        RunnerMode::Acp => RunnerKind::Acp,
        RunnerMode::Claude | RunnerMode::Native => RunnerKind::Claude,
        RunnerMode::Codex => RunnerKind::Codex,
        // The router needs a default kind even when it has no registered hosts.
        RunnerMode::Bb | RunnerMode::Both | RunnerMode::None => RunnerKind::Bb,
    };
    let t3_cfg = match runner_mode {
        RunnerMode::T3 | RunnerMode::Both => {
            Some(build_t3_config(&args, &state_dir)?.with_default_runner(default_target))
        }
        RunnerMode::Bb
        | RunnerMode::Acp
        | RunnerMode::Claude
        | RunnerMode::Codex
        | RunnerMode::Native
        | RunnerMode::None => None,
    };

    let http_listener = match args.http {
        Some(addr) => {
            let listener = bind_http(addr)
                .await
                .map_err(|e| format!("bind http {addr}: {e}"))?;
            if let Ok(local) = listener.local_addr() {
                eprintln!("rex-wave daemon: http listening on {local}");
            }
            Some(listener)
        }
        None => None,
    };
    let wake_bell_listener = match args.wake_bell {
        Some(addr) => bind_wake_bell_sink(addr)
            .await
            .map_err(|e| format!("bind wake-bell {addr}: {e}"))?,
        None => {
            let default_addr: std::net::SocketAddr = DEFAULT_WAKE_BELL_ADDR
                .parse()
                .expect("valid wake-bell addr");
            match bind_wake_bell_sink(default_addr).await {
                Ok(listener) => listener,
                Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => {
                    let ephemeral: std::net::SocketAddr =
                        "127.0.0.1:0".parse().expect("valid ephemeral addr");
                    bind_wake_bell_sink(ephemeral)
                        .await
                        .map_err(|e2| format!("bind wake-bell fallback {ephemeral}: {e2}"))?
                }
                Err(e) => return Err(format!("bind wake-bell {default_addr}: {e}").into()),
            }
        }
    };
    let bound_wake_bell_addr = wake_bell_listener.local_addr().ok();

    let journal = Journal::open(&journal_path).map_err(|e| format!("open journal: {e}"))?;
    let hub = Hub::new(4096);
    let config_path = daemon_config_file_path(
        args.config.as_deref(),
        socket_override.is_some(),
        &state_dir,
    );
    let config_hook = TomlConfigHook::new(
        config_path.clone(),
        state_dir.clone(),
        RunnerRoute::from_runner_kind(default_target),
        matches!(runner_mode, RunnerMode::Bb | RunnerMode::Both),
        matches!(runner_mode, RunnerMode::T3 | RunnerMode::Both),
    );
    let config_svc =
        ConfigService::with_hook(journal.clone(), hub.clone(), Some(config_hook.clone()))
            .map_err(|e| format!("init config service: {e}"))?;
    let reconciled_cfg =
        reconcile_startup_config(&journal, &config_svc, config_path.as_deref(), &state_dir).await?;
    config_hook.seed_from_sync_marker();

    let sidebar = SidebarProjection::spawn(journal.clone(), hub.clone());
    let mail_writer = journal
        .claim(StreamId::Mail)
        .map_err(|e| format!("claim mail stream: {e}"))?;
    let signals = DaemonSignalListeners::bind(args.detached)?;
    persist_operator_seat(&state_dir, &operator)
        .map_err(|e| format!("persist operator seat: {e}"))?;
    if !args.detached {
        let profile = PersistedDaemonProfile::from_daemon_args(&args, &operator);
        persist_daemon_profile(&state_dir, &profile)
            .map_err(|e| format!("persist daemon profile: {e}"))?;
    }
    let mut _bound_sock_holder = None;
    let runtime_files = DaemonRuntimeFilesGuard::publish(&state_dir, bound_wake_bell_addr)
        .map_err(|e| format!("publish daemon runtime files: {e}"))?;
    let (listener, daemon_uid, bound_sock) = bind_unix_prepared(&sock_path, prepared_sock)
        .map_err(|e| {
            let msg = format!("bind {}: {e}", sock_path.display());
            if e.kind() == std::io::ErrorKind::AddrInUse {
                DaemonRunError::LockContended(msg)
            } else {
                DaemonRunError::Other(msg)
            }
        })?;
    _bound_sock_holder = Some(bound_sock);
    if let Some(wb_addr) = bound_wake_bell_addr {
        eprintln!("rex-wave daemon: wake-bell listening on {wb_addr}");
    }

    let bb_bridge = match runner_mode {
        RunnerMode::Bb | RunnerMode::Both => Some(
            BbBridge::with_code_runner(
                BridgeConfig {
                    url: args.bb_url.clone(),
                    token: args.bb_token.clone(),
                },
                Arc::new(|client, args| {
                    Box::pin(async move {
                        let res = rex_wave_mcp::McpServer::new(client)
                            .call_tool(rex_wave_mcp::RUN_CODE_TOOL, args)
                            .await;
                        let text = res
                            .content
                            .into_iter()
                            .find_map(|c| c.get("text").and_then(|t| t.as_str()).map(str::to_owned))
                            .unwrap_or_else(|| "null".into());
                        if res.is_error { Err(text) } else { Ok(text) }
                    })
                }),
            )
            .with_default_runner(default_target)
            .with_config_watch(config_svc.subscribe())
            .with_pin_store(state_dir.join("router-pins.json")),
        ),
        RunnerMode::T3
        | RunnerMode::Acp
        | RunnerMode::Claude
        | RunnerMode::Codex
        | RunnerMode::Native
        | RunnerMode::None => None,
    };

    let t3_bridge = t3_cfg.map(|cfg| T3Bridge::new(cfg.with_config_watch(config_svc.subscribe())));
    let native = (runner_mode != RunnerMode::None).then(|| {
        let acp = AcpBridge::new(
            AcpConfig::from_env()
                .with_state_dir(state_dir.clone())
                .with_socket_path(sock_path.clone())
                .with_default_runner(default_target)
                .with_config_watch(config_svc.subscribe()),
        );
        let mut claude_cfg = ClaudeRunnerConfig::from_env()
            .with_state_dir(state_dir.clone())
            .with_socket_path(sock_path.clone())
            .with_config_watch(config_svc.subscribe());
        let mut codex_cfg = CodexRunnerConfig::from_env()
            .with_state_dir(state_dir.clone())
            .with_socket_path(sock_path.clone())
            .with_config_watch(config_svc.subscribe());
        if let Ok(exe) = std::env::current_exe() {
            claude_cfg = claude_cfg.with_rex_wave_bin(exe.clone());
            codex_cfg = codex_cfg.with_rex_wave_bin(exe);
        }
        NativeBridges {
            acp,
            claude: ClaudeBridge::new(claude_cfg),
            codex: CodexBridge::new(codex_cfg),
        }
    });
    config_hook.bind_runner_liveness(
        bb_bridge.as_ref().map(|b| {
            let b = b.clone();
            Arc::new(move || b.connected()) as _
        }),
        t3_bridge.as_ref().map(|t| {
            let t = t.clone();
            Arc::new(move || t.connected()) as _
        }),
    );
    let bb_conn_rx = bb_bridge.as_ref().map(|b| b.watch_connected());
    let t3_conn_rx = t3_bridge.as_ref().map(|t| t.watch_connected());

    let mut feed_entries: Vec<(RunnerKind, Arc<dyn AgentFeed>)> = Vec::new();
    if let Some(native) = &native {
        feed_entries.push((RunnerKind::Acp, Arc::new(AcpFeed(native.acp.clone()))));
    }
    if let Some(ref t) = t3_bridge {
        feed_entries.push((RunnerKind::T3, Arc::new(T3Feed(t.clone()))));
    }
    if let Some(ref b) = bb_bridge {
        feed_entries.push((RunnerKind::Bb, b.clone()));
    }
    if let Some(native) = &native {
        feed_entries.push((
            RunnerKind::Claude,
            Arc::new(ClaudeFeed(native.claude.clone())),
        ));
        feed_entries.push((RunnerKind::Codex, Arc::new(CodexFeed(native.codex.clone()))));
    }
    let composite_feed: Arc<dyn AgentFeed> = Arc::new(
        FeedRouter::new(feed_entries)
            .with_thread_resolver(journal_thread_resolver(journal.clone())),
    );

    let mut supervisor = DaemonSupervisor::new();
    supervisor.track_managed(
        "presence-config-sync",
        presence.spawn_config_sync(config_svc.subscribe()),
    );
    let presence_svc = presence.registry(journal.clone(), hub.clone());
    config_hook.bind_presence(presence_svc.clone());

    let wave_svc = rex_wave_waves::WaveService::new(
        Registry::<Waves>::new(journal.clone(), hub.clone()),
        default_target,
        Some(config_svc.subscribe()),
    );

    let room_svc = Registry::<Rooms>::new(journal.clone(), hub.clone());
    let mail_bridge = Arc::new(
        MailBridge::open_with_hub(sandbox.clone(), journal.clone(), mail_writer, hub.clone())
            .map_err(|e| format!("init mail bridge: {e}"))?
            .with_room_service(room_svc.clone())
            .with_config_watch(config_svc.subscribe())
            .with_house_profile(presence.house().clone())
            .with_drop_quiet_ms(2_000),
    );
    config_hook.bind_mail_bridge(mail_bridge.clone());
    match mail_bridge.reconcile().await {
        Ok(report) => {
            if report.files_ingested > 0
                || report.acks_ingested > 0
                || report.blobs_exported > 0
                || report.working_tree_exported > 0
                || report.acks_exported > 0
            {
                eprintln!(
                    "rex-wave daemon: startup mail reconcile (ingested={} acks_in={} blobs_out={} letters_out={} acks_out={} drop_consumed={} flagged={})",
                    report.files_ingested,
                    report.acks_ingested,
                    report.blobs_exported,
                    report.working_tree_exported,
                    report.acks_exported,
                    report.drop_files_consumed,
                    report.mutated_after_ack_flagged,
                );
            }
        }
        Err(ApiError::Denied { action, .. }) => {
            return Err(format!("startup mail reconcile refused: {action}").into());
        }
        Err(err) => {
            eprintln!("rex-wave daemon: startup mail reconcile warning (will retry): {err}");
        }
    }

    let router = Arc::new(Router {
        room: room_svc,
        wave: wave_svc.clone(),
        board: Registry::<Board>::new(journal.clone(), hub.clone()),
        inbox: Registry::<Inbox>::new(journal.clone(), hub.clone()),
        mail: mail_bridge.clone(),
        presence: presence_svc,
        config: config_svc.clone(),
        read: Arc::new(ReadSide {
            journal,
            hub,
            sidebar,
            agents: composite_feed,
        }),
    });

    let mut hosts = HostRouter::new(default_target);
    if let Some(native) = &native {
        native.acp.attach_backend(router.clone());
        native.claude.attach_router(router.clone());
        native.codex.attach_router(router.clone());
        hosts = hosts
            .with_config_watch(config_svc.subscribe())
            .with_pin_store(state_dir.join("router-pins.json"))
            .with_host(RunnerKind::Acp, AcpHost(native.acp.clone()))
            .with_host(RunnerKind::Claude, ClaudeHost(native.claude.clone()))
            .with_host(RunnerKind::Codex, CodexHost(native.codex.clone()));
    }
    let host_router = Arc::new(
        hosts
            .with_optional_host(RunnerKind::Bb, bb_bridge.clone().map(BbHost))
            .with_optional_host(RunnerKind::T3, t3_bridge.clone().map(T3Host)),
    );
    wave_svc.bind_host(host_router.clone());

    let system = |part| LocalClient::new(router.clone(), Principal::System { part });
    supervisor.track_managed(
        "wave-conductor",
        spawn_reactor(
            WaveConductor::new(host_router),
            system(SystemPart::WaveConductor),
        ),
    );
    let effective_herald_grace_ms = args
        .herald_grace_ms
        .unwrap_or(reconciled_cfg.mail.reconnect_grace_ms);
    let herald = Herald::with_grace(Duration::from_millis(effective_herald_grace_ms))
        .with_operator_surface_seat(presence.house().operator_seat.clone());
    supervisor.track_managed("herald", spawn_reactor(herald, system(SystemPart::Herald)));
    supervisor.track_managed(
        "bell-courier",
        spawn_reactor(BellCourier::new(sandbox), system(SystemPart::WakeBell)),
    );
    let default_couriers_dir =
        default_config_file_path(None).and_then(|p| p.parent().map(|dir| dir.join("couriers.d")));
    let courier_cfg =
        CourierHubConfig::new(local_machine_id, presence.house().clone(), operator.clone())
            .with_config_path(config_path)
            .with_default_couriers_dir(default_couriers_dir);
    let courier_hub = CourierHub::new(courier_cfg, config_svc.subscribe());
    let courier_hub_handle = courier_hub.handle();
    let courier_client = system(SystemPart::CourierHub);
    supervisor.track_managed(
        "courier-hub",
        spawn_reactor(courier_hub, courier_client.clone()),
    );
    supervisor.spawn_cooperative(
        "courier-sweeper",
        run_courier_hub_sweeper(courier_hub_handle, courier_client, supervisor.shutdown_rx()),
    );
    supervisor.spawn_cooperative(
        "mail-reconcile",
        run_mail_reconcile_poller(mail_bridge, supervisor.shutdown_rx()),
    );
    if let Some(b) = bb_bridge {
        supervisor.track_managed("bb-bridge", tokio::spawn(b.run(router.clone())));
    }
    if let Some(t) = t3_bridge {
        supervisor.track_managed("t3-bridge", tokio::spawn(t.run(router.clone())));
    }
    if let Some(native) = &native {
        supervisor.track_managed(
            "acp-bridge",
            tokio::spawn(native.acp.clone().run(router.clone())),
        );
    }
    for (transport, label, rx_opt) in [
        (TransportKind::BbThread, "BB", bb_conn_rx),
        (TransportKind::T3Thread, "T3 Code", t3_conn_rx),
    ] {
        if let Some(rx) = rx_opt {
            supervisor.spawn_cooperative(
                "bridge-health",
                run_bridge_health_reporter(
                    system(SystemPart::PresenceMonitor),
                    transport,
                    label,
                    rx,
                    supervisor.shutdown_rx(),
                ),
            );
        }
    }

    let presence_monitor = system(SystemPart::PresenceMonitor);
    unbind_uds_sessions(&presence_monitor, UdsUnbindScope::AllOrphanedOnStart).await;
    let tracked_uds_conns = Arc::new(Mutex::new(HashSet::new()));
    let overflow_sweep = Arc::new(AtomicBool::new(false));
    let (disconnect_tx, disconnect_rx) = tokio::sync::mpsc::channel(256);
    supervisor.spawn_cooperative(
        "presence-disconnect",
        run_presence_disconnect_worker(
            presence_monitor,
            disconnect_rx,
            tracked_uds_conns.clone(),
            overflow_sweep.clone(),
            supervisor.shutdown_rx(),
        ),
    );
    let hooks: Arc<dyn ConnectionHooks> = Arc::new(PresenceDisconnectHooks {
        tracked: tracked_uds_conns,
        overflow_sweep,
        disconnect_tx,
    });

    let auth: Arc<dyn Authenticator> = Arc::new(
        StateDirAuthenticator::from_state_dir(operator.clone(), Some(daemon_uid), &state_dir)
            .with_peer_uid_policy(peer_uid_policy),
    );

    let sink_client = system(SystemPart::WakeBell);
    let sink_shutdown = supervisor.shutdown_rx();
    supervisor.spawn_critical("wake-bell", async move {
        serve_wake_bell_sink_listener(wake_bell_listener, sink_client, sink_shutdown)
            .await
            .map_err(|e| e.to_string())
    });

    if let Some(hl) = http_listener {
        let http_router = router.clone();
        let http_auth = auth.clone();
        let http_op = operator.clone();
        let http_shutdown = supervisor.shutdown_rx();
        supervisor.spawn_critical("http", async move {
            serve_http_listener_with_shutdown(
                hl,
                http_router,
                http_auth,
                http_op,
                HttpConfig::default(),
                http_shutdown,
            )
            .await
            .map_err(|e| e.to_string())
        });
    }

    supervisor.spawn_critical("uds", async move {
        serve_listener_with_hooks(listener, router, auth, hooks)
            .await
            .map_err(|e| e.to_string())
    });

    let serve_result = supervisor.run_until_shutdown(signals).await;

    if let Some(native) = native {
        tokio::join!(
            native.acp.shutdown_all(),
            native.claude.shutdown(),
            native.codex.shutdown(),
        );
    }
    // Remove daemon.pid and wake-bell.addr BEFORE releasing bound_sock's exclusive
    // startup lock so a successor daemon's runtime files can never be deleted.
    drop(runtime_files);
    if let Some(bound_sock) = _bound_sock_holder.take() {
        let _ = bound_sock.cleanup_bound();
        drop(bound_sock);
    }

    serve_result.map_err(DaemonRunError::Other)
}

#[cfg(test)]
mod tests {
    use super::*;
    use state_dir::{operator_seat_path, resolve_effective_operator_with_env};
    use std::os::unix::fs::PermissionsExt as _;

    #[tokio::test]
    async fn daemon_rejects_invalid_sandbox_and_live_socket_without_clobbering_state() {
        let dir = tempfile::tempdir().unwrap();
        let state_dir = dir.path().join("state");
        std::fs::create_dir(&state_dir).unwrap();
        std::fs::set_permissions(&state_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        let unmarked_sb = dir.path().join("unmarked");
        std::fs::create_dir(&unmarked_sb).unwrap();

        let sock = state_dir.join("daemon.sock");
        let journal = state_dir.join("journal.sqlite3");
        let bad_args = DaemonArgs {
            journal: Some(journal.clone()),
            config: None,
            mail_sandbox: Some(unmarked_sb),
            bb_url: "ws://127.0.0.1:1/disabled".into(),
            bb_token: String::new(),
            runner: Some(RunnerMode::Bb),
            t3_home: None,
            t3_url: None,
            t3_token: None,
            operator: "ops".into(),
            peer_uid_policy: None,
            machine_id: None,
            wake_bell: Some("127.0.0.1:0".parse().unwrap()),
            http: None,
            herald_grace_ms: Some(100),
            detached: false,
        };
        assert!(run(bad_args, Some(sock.clone())).await.is_err());
        assert!(!sock.exists(), "failed start must not leave socket file");
        assert!(
            !operator_seat_path(&state_dir).exists(),
            "failed start must not publish operator-seat"
        );
        assert!(!journal.exists());

        let (live_listener, _) = rex_wave_transport::bind_unix(&sock).unwrap();
        persist_operator_seat(&state_dir, &SeatName::parse("owner").unwrap()).unwrap();
        let valid_sb = dir.path().join("sb");
        std::fs::create_dir(&valid_sb).unwrap();
        std::fs::write(valid_sb.join(".rex-wave-sandbox"), b"ok\n").unwrap();
        let second_args = DaemonArgs {
            journal: Some(journal),
            config: None,
            mail_sandbox: Some(valid_sb),
            bb_url: "ws://127.0.0.1:1/disabled".into(),
            bb_token: String::new(),
            runner: Some(RunnerMode::Bb),
            t3_home: None,
            t3_url: None,
            t3_token: None,
            operator: "intruder".into(),
            peer_uid_policy: None,
            machine_id: None,
            wake_bell: Some("127.0.0.1:0".parse().unwrap()),
            http: None,
            herald_grace_ms: Some(100),
            detached: false,
        };
        let second_err = run(second_args, Some(sock.clone())).await.unwrap_err();
        assert!(
            second_err.contains("already listening"),
            "unexpected error: {second_err}"
        );
        assert!(
            std::os::unix::net::UnixStream::connect(&sock).is_ok(),
            "healthy listener must remain reachable after failed second start"
        );
        assert_eq!(
            resolve_effective_operator_with_env(&sock, None).as_str(),
            "owner"
        );
        drop(live_listener);

        let held_prepare = rex_wave_fs::validate_unix_socket_target(&sock).unwrap();
        let concurrent_err = rex_wave_fs::validate_unix_socket_target(&sock)
            .err()
            .expect("concurrent startup lock must reject second caller");
        assert_eq!(concurrent_err.kind(), std::io::ErrorKind::AddrInUse);
        drop(held_prepare);
    }

    #[tokio::test]
    async fn daemon_rejects_insecure_preexisting_socket_dir_before_opening_journal() {
        let dir = tempfile::tempdir().unwrap();
        let state_dir = dir.path().join("insecure-state");
        std::fs::create_dir(&state_dir).unwrap();
        std::fs::set_permissions(&state_dir, std::fs::Permissions::from_mode(0o775)).unwrap();
        let sandbox_dir = dir.path().join("sb");
        std::fs::create_dir(&sandbox_dir).unwrap();
        std::fs::write(sandbox_dir.join(".rex-wave-sandbox"), b"ok\n").unwrap();

        let sock = state_dir.join("daemon.sock");
        let journal = state_dir.join("journal.sqlite3");
        let args = DaemonArgs {
            journal: Some(journal.clone()),
            config: None,
            mail_sandbox: Some(sandbox_dir),
            bb_url: "ws://127.0.0.1:1/disabled".into(),
            bb_token: String::new(),
            runner: Some(RunnerMode::Bb),
            t3_home: None,
            t3_url: None,
            t3_token: None,
            operator: "owner".into(),
            peer_uid_policy: None,
            machine_id: None,
            wake_bell: Some("127.0.0.1:0".parse().unwrap()),
            http: None,
            herald_grace_ms: Some(100),
            detached: false,
        };
        let err = run(args, Some(sock)).await.unwrap_err();
        assert!(
            err.contains("group- or world-writable"),
            "unexpected error: {err}"
        );
        assert!(
            !journal.exists(),
            "daemon must validate socket directory before opening journal"
        );
    }
}
