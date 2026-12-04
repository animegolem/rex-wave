use super::probes::{native_acp_runner_health, scan_couriers_dir};
use super::toml_codec::{
    load_config_toml, parse_config_toml, render_config_toml_preserving_comments,
    validate_config_protected_roots, write_config_toml_atomic, write_rendered_config_toml_atomic,
};
use super::{CONFIG_FILE_MAX_BYTES, effective_couriers_dir, sha256_hex};
use rex_wave_api::config::{
    ConfigSnapshot, ConfigSyncFile, RexConfig, RunnerHealthStatus, RunnerRoute,
};
use rex_wave_api::presence::{PresenceList, TransportKind};
use rex_wave_api::*;
use rex_wave_fs::load_protected_roots;
use rex_wave_runtime::{
    BoxFut, ConfigExportPlan, ConfigHook, ConfigService, DecideCtx, LocalClient, Service,
};
use rex_wave_store::Journal;
use serde::{Deserialize, Serialize};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

const CONFIG_SYNC_STATE_FILE: &str = "config-sync.json";

#[derive(Clone, Debug, Serialize, Deserialize)]
struct SyncMarker {
    seq: u64,
    #[serde(default)]
    sha256: Option<String>,
}

fn load_sync_marker(state_dir: &Path) -> Option<SyncMarker> {
    let path = state_dir.join(CONFIG_SYNC_STATE_FILE);
    let bytes = rex_wave_fs::read_regular_bounded(&path, 4096).ok()?;
    serde_json::from_slice(&bytes).ok()
}

fn save_sync_marker_opt(state_dir: &Path, seq: Seq, sha256: Option<&str>) -> Result<(), String> {
    let path = state_dir.join(CONFIG_SYNC_STATE_FILE);
    let marker = SyncMarker {
        seq: seq.0,
        sha256: sha256.map(str::to_owned),
    };
    let bytes = serde_json::to_vec(&marker).map_err(|e| e.to_string())?;
    rex_wave_fs::write_atomic_path(&path, &bytes, 0o600, true)
        .map_err(|e| format!("write {}: {e}", path.display()))
}

fn save_sync_marker(state_dir: &Path, seq: Seq, sha256: &str) -> Result<(), String> {
    save_sync_marker_opt(state_dir, seq, Some(sha256))
}

pub type LivenessProbe = Arc<dyn Fn() -> bool + Send + Sync>;

pub struct TomlConfigHook {
    config_path: Option<PathBuf>,
    state_dir: PathBuf,
    daemon_default_runner: RunnerRoute,
    bb_configured: bool,
    t3_configured: bool,
    last_exported_sha: Arc<std::sync::Mutex<Option<Option<String>>>>,
    bb_live: OnceLock<LivenessProbe>,
    t3_live: OnceLock<LivenessProbe>,
    presence_svc: OnceLock<Arc<dyn Service<PresenceCommand>>>,
    mail_bridge: OnceLock<Arc<rex_wave_mailbridge::MailBridge>>,
}

impl TomlConfigHook {
    pub fn new(
        config_path: Option<PathBuf>,
        state_dir: PathBuf,
        daemon_default_runner: RunnerRoute,
        bb_configured: bool,
        t3_configured: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            config_path,
            state_dir,
            daemon_default_runner,
            bb_configured,
            t3_configured,
            last_exported_sha: Arc::new(std::sync::Mutex::new(None)),
            bb_live: OnceLock::new(),
            t3_live: OnceLock::new(),
            presence_svc: OnceLock::new(),
            mail_bridge: OnceLock::new(),
        })
    }

    pub fn bind_presence(&self, svc: Arc<dyn Service<PresenceCommand>>) {
        let _ = self.presence_svc.set(svc);
    }

    pub fn bind_runner_liveness(
        &self,
        bb_live: Option<LivenessProbe>,
        t3_live: Option<LivenessProbe>,
    ) {
        if let Some(p) = bb_live {
            let _ = self.bb_live.set(p);
        }
        if let Some(p) = t3_live {
            let _ = self.t3_live.set(p);
        }
    }

    pub fn bind_mail_bridge(&self, mail: Arc<rex_wave_mailbridge::MailBridge>) {
        let _ = self.mail_bridge.set(mail);
    }

    /// Initializes the in-memory `last_exported_sha` cache from `config-sync.json`
    /// right after startup reconciliation so the first runtime edit never has to
    /// re-read the marker file from disk.
    pub fn seed_from_sync_marker(&self) {
        if let Some(marker) = load_sync_marker(&self.state_dir) {
            *self
                .last_exported_sha
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = Some(marker.sha256);
        }
    }

    pub fn config_path(&self) -> Option<&Path> {
        self.config_path.as_deref()
    }
}

impl ConfigHook for TomlConfigHook {
    fn validate_candidate<'a>(
        &'a self,
        current: &'a RexConfig,
        next: &'a RexConfig,
        will_export: bool,
    ) -> BoxFut<'a, Result<Option<ConfigExportPlan>, ApiError>> {
        let cur = current.clone();
        let nxt = next.clone();
        let path_opt = self.config_path.clone();
        let state_dir = self.state_dir.clone();
        let last_exported_sha = self.last_exported_sha.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let protection = load_protected_roots().map_err(|e| ApiError::Denied {
                    principal: "config".into(),
                    action: format!("load protected-roots: {e}"),
                })?;
                validate_config_protected_roots(&nxt, &protection)?;

                if will_export && let Some(ref path) = path_opt {
                    let expected_opt = last_exported_sha
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .clone()
                        .or_else(|| load_sync_marker(&state_dir).map(|m| m.sha256));

                    let (existing, observed_disk_sha) = match rex_wave_fs::read_regular_bounded(
                        path,
                        CONFIG_FILE_MAX_BYTES,
                    ) {
                        Ok(b) => {
                            let disk_sha = sha256_hex(&b);
                            if let Some(ref exp) = expected_opt
                                && exp.as_deref() != Some(disk_sha.as_str())
                            {
                                let disk_matches_known = std::str::from_utf8(&b)
                                    .ok()
                                    .and_then(|s| parse_config_toml(s).ok())
                                    .is_some_and(|d| d == cur || d == nxt);
                                if !disk_matches_known {
                                    return Err(ApiError::conflict(format!(
                                        "{} was modified externally while daemon is running; restart daemon to import external edits",
                                        path.display()
                                    )));
                                }
                            }
                            (std::str::from_utf8(&b).ok().map(str::to_owned), Some(disk_sha))
                        }
                        Err(e) if e.kind() == io::ErrorKind::NotFound => (None, None),
                        Err(e) => {
                            return Err(ApiError::Invalid(InvalidId {
                                what: "config.toml".into(),
                                reason: format!("read existing {}: {e}", path.display()),
                            }));
                        }
                    };
                    let rendered =
                        render_config_toml_preserving_comments(existing.as_deref(), &nxt);
                    if rendered.len() as u64 > CONFIG_FILE_MAX_BYTES {
                        return Err(ApiError::Invalid(InvalidId {
                            what: "config.toml".into(),
                            reason: format!(
                                "rendered config.toml ({} bytes) exceeds {} byte limit",
                                rendered.len(),
                                CONFIG_FILE_MAX_BYTES
                            ),
                        }));
                    }
                    let round_tripped = parse_config_toml(&rendered).map_err(|reason| {
                        ApiError::Invalid(InvalidId {
                            what: "config.toml".into(),
                            reason: format!("rendered TOML failed strict parse: {reason}"),
                        })
                    })?;
                    if round_tripped != nxt {
                        return Err(ApiError::Internal(
                            "rendered config.toml round-trip mismatch".into(),
                        ));
                    }
                    return Ok(Some(ConfigExportPlan {
                        base_sha: observed_disk_sha,
                        rendered_toml: rendered,
                    }));
                }
                Ok::<Option<ConfigExportPlan>, ApiError>(None)
            })
            .await
            .map_err(|e| ApiError::Internal(format!("config validate task join: {e}")))?
        })
    }

    fn on_committed<'a>(
        &'a self,
        head: Seq,
        config: &'a RexConfig,
        plan: Option<ConfigExportPlan>,
    ) -> BoxFut<'a, Result<(), ApiError>> {
        let cfg = config.clone();
        let path_opt = self.config_path.clone();
        let state_dir = self.state_dir.clone();
        let last_exported_sha = self.last_exported_sha.clone();
        Box::pin(async move {
            if let Some(path) = path_opt {
                tokio::task::spawn_blocking(move || {
                    let sha = if let Some(export_plan) = plan {
                        let cur_disk =
                            match rex_wave_fs::read_regular_bounded(&path, CONFIG_FILE_MAX_BYTES) {
                                Ok(b) => Some(b),
                                Err(e) if e.kind() == io::ErrorKind::NotFound => None,
                                Err(e) => {
                                    return Err(ApiError::Internal(format!(
                                        "stat existing {} before export: {e}",
                                        path.display()
                                    )));
                                }
                            };
                        let cur_sha = cur_disk.as_deref().map(sha256_hex);
                        if cur_sha != export_plan.base_sha {
                            let matches_target = cur_disk
                                .as_deref()
                                .and_then(|b| std::str::from_utf8(b).ok())
                                .and_then(|s| parse_config_toml(s).ok())
                                .is_some_and(|d| d == cfg);
                            if !matches_target {
                                return Err(ApiError::conflict(format!(
                                    "{} was modified externally during commit; preserved external file",
                                    path.display()
                                )));
                            }
                        }
                        write_rendered_config_toml_atomic(&path, &export_plan.rendered_toml)
                            .map_err(ApiError::Internal)?
                    } else {
                        write_config_toml_atomic(&path, &cfg).map_err(ApiError::Internal)?
                    };
                    *last_exported_sha.lock().unwrap_or_else(|e| e.into_inner()) =
                        Some(Some(sha.clone()));
                    save_sync_marker(&state_dir, head, &sha).map_err(ApiError::Internal)?;
                    Ok::<(), ApiError>(())
                })
                .await
                .map_err(|e| ApiError::Internal(format!("config sync task join: {e}")))??;
            }
            Ok(())
        })
    }

    fn augment_snapshot<'a>(&'a self, snap: &'a mut ConfigSnapshot) -> BoxFut<'a, ()> {
        Box::pin(async move {
            snap.config_path = self.config_path.clone();
            snap.effective_default_runner = Some(
                snap.config
                    .runners
                    .default_runner
                    .unwrap_or(self.daemon_default_runner),
            );

            let mut down_bb: Option<String> = None;
            let mut down_t3: Option<String> = None;
            if let Some(probe) = self.bb_live.get()
                && !probe()
            {
                down_bb = Some("disconnected".into());
            }
            if let Some(probe) = self.t3_live.get()
                && !probe()
            {
                down_t3 = Some("disconnected".into());
            }
            if let Some(presence) = self.presence_svc.get()
                && let Ok(WireReply::PresenceList(psnap)) = presence
                    .dispatch(
                        PresenceCommand::PresenceList(PresenceList {
                            project: None,
                            live_only: false,
                            include_retired: false,
                        }),
                        DecideCtx::for_system_part(SystemPart::ConfigSync),
                    )
                    .await
            {
                for kind in psnap.down_transports {
                    match kind {
                        TransportKind::BbThread if down_bb.is_none() => {
                            down_bb = Some("bridge offline".into());
                        }
                        TransportKind::T3Thread if down_t3.is_none() => {
                            down_t3 = Some("bridge offline".into());
                        }
                        _ => {}
                    }
                }
            }

            // Run synchronous `$PATH` binary stat probing and `couriers.d/`
            // directory scanning off the Tokio async worker pool.
            let probe_cfg = snap.config.clone();
            let couriers_dir = effective_couriers_dir(&snap.config, self.config_path.as_deref());
            let (native_health, discovered_health) = tokio::task::spawn_blocking(move || {
                let native = native_acp_runner_health(&probe_cfg);
                let couriers = couriers_dir
                    .as_deref()
                    .map(scan_couriers_dir)
                    .unwrap_or_default();
                (native, couriers)
            })
            .await
            .unwrap_or_else(|_| {
                (
                    RunnerHealthStatus {
                        runner: RunnerRoute::Native,
                        configured: false,
                        healthy: false,
                        detail: Some("native runner probe failed".into()),
                    },
                    Vec::new(),
                )
            });

            snap.runners_health = vec![
                RunnerHealthStatus {
                    runner: RunnerRoute::Bb,
                    configured: self.bb_configured,
                    healthy: self.bb_configured && down_bb.is_none(),
                    detail: if !self.bb_configured {
                        Some("disabled".into())
                    } else {
                        down_bb
                    },
                },
                RunnerHealthStatus {
                    runner: RunnerRoute::T3,
                    configured: self.t3_configured,
                    healthy: self.t3_configured && down_t3.is_none(),
                    detail: if !self.t3_configured {
                        Some("disabled".into())
                    } else {
                        down_t3
                    },
                },
                native_health,
            ];

            if let Some(mail) = self.mail_bridge.get() {
                let discovered_pairs: Vec<(String, bool)> = discovered_health
                    .iter()
                    .map(|c| (c.name.clone(), c.executable))
                    .collect();
                let (merged_health, failures) = mail
                    .courier_health_and_failures(&discovered_pairs, 50)
                    .await;
                snap.couriers_health = merged_health;
                snap.mail_failures = failures;
            } else {
                snap.couriers_health = discovered_health;
            }
        })
    }
}

/// Reconciles `StreamId::Config` in `journal` with `config_path` at daemon startup:
/// - Selects the active startup candidate first (importing an offline-edited `config.toml`
///   even if `protected-roots` was tightened since the previous run, so offline file repairs work!).
/// - Validates the chosen candidate against `protected-roots` on EVERY return path (including
///   `--config ""` when file sync is disabled).
/// - Note: deleting `config.toml` while `StreamId::Config` has committed entries re-exports
///   the journaled configuration back to `config.toml` (use `config unset` or edit keys to clear).
pub async fn reconcile_startup_config(
    journal: &Journal,
    svc: &ConfigService,
    config_path: Option<&Path>,
    state_dir: &Path,
) -> Result<RexConfig, String> {
    let protection = load_protected_roots().map_err(|e| format!("load protected-roots: {e}"))?;
    let (journal_head, journal_cfg) = rex_wave_runtime::replay_config_from_journal(journal)
        .map_err(|e| format!("replay config stream: {e}"))?;

    let Some(path) = config_path else {
        validate_config_protected_roots(&journal_cfg, &protection).map_err(|e| e.to_string())?;
        return Ok(journal_cfg);
    };

    let marker = load_sync_marker(state_dir);
    let disk = load_config_toml(path)?;

    match (journal_head, disk, marker) {
        (Seq(0), None, _) => {
            validate_config_protected_roots(&journal_cfg, &protection)
                .map_err(|e| e.to_string())?;
            save_sync_marker_opt(state_dir, Seq(0), None)?;
            Ok(journal_cfg)
        }
        (Seq(0), Some((disk_cfg, disk_sha, _)), _) => {
            validate_config_protected_roots(&disk_cfg, &protection).map_err(|e| e.to_string())?;
            let reply = svc
                .dispatch(
                    ConfigCommand::ConfigSyncFile(ConfigSyncFile {
                        config: disk_cfg.clone(),
                    }),
                    DecideCtx::for_system_part(SystemPart::ConfigSync),
                )
                .await
                .map_err(|e| format!("sync initial config.toml: {e}"))?;
            if let WireReply::ConfigSyncFile(snap) = reply {
                save_sync_marker(state_dir, snap.head, &disk_sha)?;
            }
            Ok(svc.current())
        }
        (jhead, None, _) => {
            validate_config_protected_roots(&journal_cfg, &protection)
                .map_err(|e| e.to_string())?;
            let sha = write_config_toml_atomic(path, &journal_cfg)?;
            save_sync_marker(state_dir, jhead, &sha)?;
            Ok(journal_cfg)
        }
        (jhead, Some((disk_cfg, disk_sha, _)), maybe_marker) => {
            if disk_cfg == journal_cfg {
                validate_config_protected_roots(&journal_cfg, &protection)
                    .map_err(|e| e.to_string())?;
                save_sync_marker(state_dir, jhead, &disk_sha)?;
                return Ok(journal_cfg);
            }
            let file_was_unedited = maybe_marker
                .as_ref()
                .is_some_and(|m| m.sha256.as_deref() == Some(disk_sha.as_str()) && jhead.0 > m.seq);
            if file_was_unedited {
                // Crashed after SQLite commit and before config.toml export: finish the export.
                validate_config_protected_roots(&journal_cfg, &protection)
                    .map_err(|e| e.to_string())?;
                let sha = write_config_toml_atomic(path, &journal_cfg)?;
                save_sync_marker(state_dir, jhead, &sha)?;
                Ok(journal_cfg)
            } else {
                // Operator modified config.toml externally while stopped: validate and import disk_cfg.
                validate_config_protected_roots(&disk_cfg, &protection)
                    .map_err(|e| e.to_string())?;
                let reply = svc
                    .dispatch(
                        ConfigCommand::ConfigSyncFile(ConfigSyncFile { config: disk_cfg }),
                        DecideCtx::for_system_part(SystemPart::ConfigSync),
                    )
                    .await
                    .map_err(|e| format!("import modified config.toml: {e}"))?;
                if let WireReply::ConfigSyncFile(snap) = reply {
                    save_sync_marker(state_dir, snap.head, &disk_sha)?;
                }
                Ok(svc.current())
            }
        }
    }
}

/// Helper used by tests or LocalClient callers to query `ConfigShow` cleanly.
#[allow(dead_code)]
pub async fn fetch_config_snapshot(client: &LocalClient) -> Result<ConfigSnapshot, ApiError> {
    client.call(rex_wave_api::config::ConfigShow {}).await
}
