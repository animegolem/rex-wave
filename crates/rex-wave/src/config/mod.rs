//! `~/.config/rex-wave/config.toml` comment-preserving `toml_edit` persistence,
//! `protected-roots` validation, startup crash/hand-edit reconciliation, and
//! live runner + `couriers.d/` health reporting.

mod hook;
mod probes;
mod toml_codec;

pub use hook::{LivenessProbe, TomlConfigHook, fetch_config_snapshot, reconcile_startup_config};
pub use probes::{native_acp_runner_health, scan_couriers_dir};
pub use toml_codec::{
    load_config_toml, parse_config_toml, render_config_toml_preserving_comments,
    validate_config_protected_roots, write_config_toml_atomic, write_rendered_config_toml_atomic,
};

use rex_wave_api::config::RexConfig;
use sha2::{Digest, Sha256};
use std::ffi::OsStr;
use std::path::{Path, PathBuf};

pub const CONFIG_FILE_MAX_BYTES: u64 = 256 * 1024;

fn resolve_config_path(
    explicit: Option<&Path>,
    socket_override_state_dir: Option<&Path>,
    xdg: Option<&OsStr>,
    home: Option<&OsStr>,
) -> Option<PathBuf> {
    if let Some(p) = explicit {
        return (!p.as_os_str().is_empty()).then(|| p.to_path_buf());
    }
    if let Some(state_dir) = socket_override_state_dir {
        return Some(state_dir.join("config.toml"));
    }
    if let Some(x) = xdg.filter(|v| !v.is_empty()) {
        let p = Path::new(x);
        if p.is_absolute() {
            return Some(p.join("rex-wave/config.toml"));
        }
    }
    if let Some(h) = home.filter(|v| !v.is_empty()) {
        let p = Path::new(h);
        if p.is_absolute() {
            return Some(p.join(".config/rex-wave/config.toml"));
        }
    }
    None
}

/// Resolves the operator `config.toml` path:
/// 1. explicit `--config <path>` when provided,
/// 2. `$XDG_CONFIG_HOME/rex-wave/config.toml` when absolute and non-empty,
/// 3. `$HOME/.config/rex-wave/config.toml` when absolute and non-empty.
pub fn config_file_path_from(
    explicit: Option<&Path>,
    xdg: Option<&OsStr>,
    home: Option<&OsStr>,
) -> Option<PathBuf> {
    resolve_config_path(explicit, None, xdg, home)
}

pub fn daemon_config_file_path_from(
    explicit: Option<&Path>,
    has_socket_override: bool,
    state_dir: &Path,
    xdg: Option<&OsStr>,
    home: Option<&OsStr>,
) -> Option<PathBuf> {
    resolve_config_path(
        explicit,
        has_socket_override.then_some(state_dir),
        xdg,
        home,
    )
}

pub fn daemon_config_file_path(
    explicit: Option<&Path>,
    has_socket_override: bool,
    state_dir: &Path,
) -> Option<PathBuf> {
    let xdg = std::env::var_os("XDG_CONFIG_HOME");
    let home = std::env::var_os("HOME");
    daemon_config_file_path_from(
        explicit,
        has_socket_override,
        state_dir,
        xdg.as_deref(),
        home.as_deref(),
    )
}

pub fn default_config_file_path(explicit: Option<&Path>) -> Option<PathBuf> {
    let xdg = std::env::var_os("XDG_CONFIG_HOME");
    let home = std::env::var_os("HOME");
    config_file_path_from(explicit, xdg.as_deref(), home.as_deref())
}

pub fn effective_couriers_dir(cfg: &RexConfig, config_path: Option<&Path>) -> Option<PathBuf> {
    rex_wave_mailbridge::effective_couriers_dir_for(cfg, config_path, None)
}

pub(super) fn sha256_hex(bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(bytes);
    let digest = h.finalize();
    let mut out = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}
