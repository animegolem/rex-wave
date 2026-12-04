use rex_wave_api::config::{CourierHealthStatus, RexConfig, RunnerHealthStatus, RunnerRoute};
use rex_wave_fs::{ProtectedRootsGuard, load_protected_roots};
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;

fn is_executable_file_path(path: &Path) -> bool {
    std::fs::metadata(path)
        .map(|m| m.is_file() && (m.permissions().mode() & 0o111) != 0)
        .unwrap_or(false)
}

fn is_program_resolvable(raw: &str) -> bool {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return false;
    }
    let expanded = rex_wave_waves::expand_tilde(trimmed);
    if trimmed.contains('/') || expanded.is_absolute() {
        return is_executable_file_path(&expanded);
    }
    let Some(path_os) = std::env::var_os("PATH") else {
        return false;
    };
    std::env::split_paths(&path_os).any(|dir| is_executable_file_path(&dir.join(trimmed)))
}

fn resolve_harness_bin(
    explicit_cfg: Option<&str>,
    env_key: &str,
    default_name: &str,
) -> (String, bool) {
    if let Some(cfg_bin) = explicit_cfg.map(str::trim).filter(|s| !s.is_empty()) {
        return (cfg_bin.to_owned(), true);
    }
    if let Ok(env_bin) = std::env::var(env_key) {
        let trimmed = env_bin.trim();
        if !trimmed.is_empty() {
            return (trimmed.to_owned(), true);
        }
    }
    (default_name.to_owned(), false)
}

/// Probes native/ACP runner binaries on `$PATH` (blocking filesystem I/O; call
/// via `spawn_blocking` from async contexts).
pub fn native_acp_runner_health(cfg: &RexConfig) -> RunnerHealthStatus {
    let probes = [
        (
            "claude",
            resolve_harness_bin(
                cfg.harnesses.claude.binary.as_deref(),
                rex_wave_native::CLAUDE_BIN_ENV,
                "claude",
            ),
        ),
        (
            "codex",
            resolve_harness_bin(
                cfg.harnesses.codex.binary.as_deref(),
                rex_wave_native::CODEX_BIN_ENV,
                "codex",
            ),
        ),
        (
            "agy",
            resolve_harness_bin(
                cfg.harnesses.agy.binary.as_deref(),
                rex_wave_acp::ENV_ACP_AGY_BIN,
                "agy",
            ),
        ),
        (
            "opencode",
            resolve_harness_bin(
                cfg.harnesses.opencode.binary.as_deref(),
                rex_wave_acp::ENV_ACP_OPENCODE_BIN,
                "opencode",
            ),
        ),
    ];

    let mut ready = Vec::new();
    let mut has_explicit = false;
    let mut bad_explicit = Vec::new();
    for (label, (bin, explicit)) in &probes {
        has_explicit |= *explicit;
        if is_program_resolvable(bin) {
            ready.push(*label);
        } else if *explicit {
            bad_explicit.push(*label);
        }
    }

    let healthy = !ready.is_empty();
    let configured = has_explicit || healthy;
    let detail = if healthy && bad_explicit.is_empty() {
        Some(format!("native ready ({})", ready.join(", ")))
    } else if healthy {
        Some(format!(
            "native ready ({}); missing configured: {}",
            ready.join(", "),
            bad_explicit.join(", ")
        ))
    } else if has_explicit {
        Some(format!(
            "configured native binary is not executable ({})",
            bad_explicit.join(", ")
        ))
    } else {
        Some("no claude, codex, agy, or opencode executable found".into())
    };
    RunnerHealthStatus {
        runner: RunnerRoute::Native,
        configured,
        healthy,
        detail,
    }
}

/// Scans `couriers.d/` without following symlinks (enforcing `protected-roots`
/// via [`rex_wave_mailbridge::discover_couriers_dir`]) to report discovered
/// courier adapters. Blocking filesystem I/O; call via `spawn_blocking` from
/// async contexts.
pub fn scan_couriers_dir(dir: &Path) -> Vec<CourierHealthStatus> {
    let guard = load_protected_roots()
        .ok()
        .and_then(|p| ProtectedRootsGuard::resolve(&p).ok());
    rex_wave_mailbridge::discover_couriers_dir(dir, guard.as_ref())
        .into_iter()
        .map(|entry| CourierHealthStatus {
            name: entry.name,
            executable: entry.executable,
            rung: 0,
            unknown: 0,
            refused: 0,
            degraded: false,
        })
        .collect()
}
