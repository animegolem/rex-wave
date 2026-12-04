use super::{CONFIG_FILE_MAX_BYTES, sha256_hex};
use rex_wave_api::ApiError;
use rex_wave_api::config::{HarnessProvider, RexConfig, RunnerRoute};
use rex_wave_fs::{ProtectedRootsGuard, Protection};
use std::io;
use std::path::{Path, PathBuf};
use toml_edit::{DocumentMut, Item, Table, Value};

const TOP_LEVEL_KEYS: &[&str] = &["runners", "harnesses", "mail"];
const RUNNER_KEYS: &[&str] = &["default_runner", "claude", "codex", "agy", "opencode"];
const HARNESS_KEYS: &[&str] = &["claude", "codex", "agy", "opencode"];
const HARNESS_PROFILE_KEYS: &[&str] = &[
    "binary",
    "model",
    "reasoning",
    "account",
    "permission",
    "workspace",
];
const MAIL_KEYS: &[&str] = &[
    "mirror_dir",
    "drop_dir",
    "export_enabled",
    "require_canary",
    "couriers_dir",
    "hub_owner_seat",
    "reconnect_grace_ms",
    "defer_backoff_ms",
    "max_defer_tries",
    "toast_cmd",
];

const RUNNER_ALIASES: &[(&str, &[&str])] = &[
    ("default_runner", &["default"]),
    ("claude", &["claude-code", "claudeAgent"]),
    ("agy", &["antigravity"]),
    ("opencode", &["open-code"]),
];

const HARNESS_ALIASES: &[(&str, &[&str])] = &[
    ("claude", &["claude-code", "claudeAgent"]),
    ("agy", &["antigravity"]),
    ("opencode", &["open-code"]),
];

fn validate_allowed_keys(table: &Table, section: &str, allowed: &[&str]) -> Result<(), String> {
    for (k, _) in table.iter() {
        if !allowed.contains(&k) {
            return Err(format!("unknown field `{k}` in {section}"));
        }
    }
    Ok(())
}

/// Validates and rewrites accepted legacy aliases to canonical keys, rejecting
/// duplicate keys when both an alias and its canonical key (or two aliases) appear.
fn normalize_aliases_strict(
    table: &mut Table,
    section: &str,
    aliases: &[(&str, &[&str])],
    tables_only: bool,
) -> Result<(), String> {
    for (canon, alt_keys) in aliases {
        let mut found: Option<(&str, Item)> = None;
        let has_canon = table.contains_key(canon);
        for alias in *alt_keys {
            if let Some(item) = table.remove(alias) {
                if has_canon || found.is_some() {
                    return Err(format!(
                        "duplicate field `{canon}` (via `{alias}`) in {section}"
                    ));
                }
                if tables_only && !item.is_table() {
                    return Err(format!("expected table for `{alias}` in {section}"));
                }
                found = Some((*alias, item));
            }
        }
        if let Some((_, item)) = found {
            table.insert(canon, item);
        }
    }
    Ok(())
}

pub fn parse_config_toml(raw: &str) -> Result<RexConfig, String> {
    let mut doc: DocumentMut = raw.parse().map_err(|e| format!("invalid TOML: {e}"))?;
    validate_allowed_keys(doc.as_table(), "root", TOP_LEVEL_KEYS)?;

    if let Some(item) = doc.get_mut("runners") {
        let runners = item
            .as_table_mut()
            .ok_or_else(|| "invalid TOML: `runners` must be a table".to_owned())?;
        normalize_aliases_strict(runners, "[runners]", RUNNER_ALIASES, false)?;
        validate_allowed_keys(runners, "[runners]", RUNNER_KEYS)?;
    }

    if let Some(item) = doc.get_mut("harnesses") {
        let harnesses = item
            .as_table_mut()
            .ok_or_else(|| "invalid TOML: `harnesses` must be a table".to_owned())?;
        normalize_aliases_strict(harnesses, "[harnesses]", HARNESS_ALIASES, true)?;
        validate_allowed_keys(harnesses, "[harnesses]", HARNESS_KEYS)?;
        for slot in HARNESS_KEYS {
            if let Some(sub_item) = harnesses.get(slot) {
                let sub = sub_item
                    .as_table()
                    .ok_or_else(|| format!("invalid TOML: `harnesses.{slot}` must be a table"))?;
                validate_allowed_keys(sub, &format!("[harnesses.{slot}]"), HARNESS_PROFILE_KEYS)?;
            }
        }
    }

    if let Some(item) = doc.get("mail") {
        let mail = item
            .as_table()
            .ok_or_else(|| "invalid TOML: `mail` must be a table".to_owned())?;
        validate_allowed_keys(mail, "[mail]", MAIL_KEYS)?;
    }

    let cfg: RexConfig =
        toml_edit::de::from_document(doc).map_err(|e| format!("invalid TOML: {e}"))?;
    cfg.validate().map_err(|e| e.to_string())?;
    Ok(cfg)
}

/// Reads `config.toml` safely (`O_NOFOLLOW`, bounded to 256 KiB), returning `Ok(None)` when absent.
pub fn load_config_toml(path: &Path) -> Result<Option<(RexConfig, String, String)>, String> {
    let bytes = match rex_wave_fs::read_regular_bounded(path, CONFIG_FILE_MAX_BYTES) {
        Ok(b) => b,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("read {}: {e}", path.display())),
    };
    let raw = std::str::from_utf8(&bytes)
        .map_err(|_| format!("{} is not valid UTF-8", path.display()))?
        .to_owned();
    let sha = sha256_hex(&bytes);
    let cfg = parse_config_toml(&raw).map_err(|e| format!("{}: {e}", path.display()))?;
    Ok(Some((cfg, sha, raw)))
}

fn set_value_preserving_decor(table: &mut Table, key: &str, mut next_val: Value) {
    if let Some(existing_val) = table.get(key).and_then(Item::as_value) {
        *next_val.decor_mut() = existing_val.decor().clone();
    }
    table[key] = Item::Value(next_val);
}

fn set_or_remove_str(table: &mut Table, key: &str, val: Option<&str>) {
    match val {
        Some(v) => {
            if table.get(key).and_then(Item::as_str) != Some(v) {
                set_value_preserving_decor(table, key, Value::from(v));
            }
        }
        None => {
            table.remove(key);
        }
    }
}

fn set_bool_preserving_decor(table: &mut Table, key: &str, val: bool) {
    if table.get(key).and_then(Item::as_bool) != Some(val) {
        set_value_preserving_decor(table, key, Value::from(val));
    }
}

fn set_u64_preserving_decor(table: &mut Table, key: &str, val: u64) {
    let clamped = i64::try_from(val).unwrap_or(i64::MAX);
    if table.get(key).and_then(Item::as_integer) != Some(clamped) {
        set_value_preserving_decor(table, key, Value::from(clamped));
    }
}

fn ensure_subtable<'a>(parent: &'a mut Table, key: &str) -> &'a mut Table {
    if !parent.contains_key(key) || !parent[key].is_table() {
        let mut t = Table::new();
        t.set_implicit(true);
        parent.insert(key, Item::Table(t));
    }
    parent[key].as_table_mut().expect("table just inserted")
}

fn migrate_aliases(table: &mut Table, aliases: &[(&str, &[&str])], tables_only: bool) {
    for (canon, alt_keys) in aliases {
        let mut migrated: Option<Item> = None;
        for alias in *alt_keys {
            if let Some(item) = table.remove(alias)
                && (!tables_only || item.is_table())
                && migrated.is_none()
            {
                migrated = Some(item);
            }
        }
        if !table.contains_key(canon)
            && let Some(item) = migrated
        {
            table.insert(canon, item);
        }
    }
}

/// Updates `existing_toml` in place via `toml_edit::DocumentMut` so operator comments,
/// inline value decorations, and unrelated formatting survive programmatic updates.
pub fn render_config_toml_preserving_comments(
    existing_toml: Option<&str>,
    cfg: &RexConfig,
) -> String {
    let mut doc: DocumentMut = existing_toml
        .and_then(|s| s.parse::<DocumentMut>().ok())
        .unwrap_or_else(|| {
            "# rex-wave operator configuration\n"
                .parse::<DocumentMut>()
                .expect("valid header")
        });

    {
        let runners = ensure_subtable(doc.as_table_mut(), "runners");
        runners.set_implicit(false);
        migrate_aliases(runners, RUNNER_ALIASES, false);
        set_or_remove_str(
            runners,
            "default_runner",
            cfg.runners.default_runner.map(RunnerRoute::as_str),
        );
        for slot in HarnessProvider::ALL {
            set_or_remove_str(
                runners,
                slot.slug(),
                cfg.runners.override_for(slot).map(RunnerRoute::as_str),
            );
        }
    }

    {
        let harnesses = ensure_subtable(doc.as_table_mut(), "harnesses");
        migrate_aliases(harnesses, HARNESS_ALIASES, true);
        for slot in HarnessProvider::ALL {
            let prof = cfg.harnesses.profile(slot);
            if prof.is_empty() {
                harnesses.remove(slot.slug());
                continue;
            }
            let sub = ensure_subtable(harnesses, slot.slug());
            sub.set_implicit(false);
            set_or_remove_str(sub, "binary", prof.binary.as_deref());
            set_or_remove_str(sub, "model", prof.model.as_ref().map(|m| m.as_str()));
            set_or_remove_str(sub, "reasoning", prof.reasoning.as_deref());
            set_or_remove_str(sub, "account", prof.account.as_deref());
            let perm_str = prof.permission.map(|p| match p {
                rex_wave_api::wave::PermissionMode::AcceptEdits => "accept-edits",
                rex_wave_api::wave::PermissionMode::Auto => "auto",
                rex_wave_api::wave::PermissionMode::Full => "full",
            });
            set_or_remove_str(sub, "permission", perm_str);
            set_or_remove_str(sub, "workspace", prof.workspace.map(|w| w.as_str()));
        }
    }

    {
        let mail = ensure_subtable(doc.as_table_mut(), "mail");
        mail.set_implicit(false);
        set_bool_preserving_decor(mail, "export_enabled", cfg.mail.export_enabled);
        if cfg.mail.require_canary || mail.contains_key("require_canary") {
            set_bool_preserving_decor(mail, "require_canary", cfg.mail.require_canary);
        }
        set_or_remove_str(
            mail,
            "mirror_dir",
            cfg.mail.mirror_dir.as_deref().and_then(Path::to_str),
        );
        set_or_remove_str(
            mail,
            "drop_dir",
            cfg.mail.drop_dir.as_deref().and_then(Path::to_str),
        );
        set_or_remove_str(
            mail,
            "couriers_dir",
            cfg.mail.couriers_dir.as_deref().and_then(Path::to_str),
        );
        set_or_remove_str(
            mail,
            "hub_owner_seat",
            Some(cfg.mail.hub_owner_seat.as_str()),
        );
        set_u64_preserving_decor(mail, "reconnect_grace_ms", cfg.mail.reconnect_grace_ms);
        if cfg.mail.defer_backoff_ms != rex_wave_api::config::DEFAULT_MAIL_DEFER_BACKOFF_MS
            || mail.contains_key("defer_backoff_ms")
        {
            set_u64_preserving_decor(mail, "defer_backoff_ms", cfg.mail.defer_backoff_ms);
        }
        if cfg.mail.max_defer_tries != rex_wave_api::config::DEFAULT_MAIL_MAX_DEFER_TRIES
            || mail.contains_key("max_defer_tries")
        {
            set_u64_preserving_decor(mail, "max_defer_tries", u64::from(cfg.mail.max_defer_tries));
        }
        set_or_remove_str(mail, "toast_cmd", cfg.mail.toast_cmd.as_deref());
    }

    let mut out = doc.to_string();
    if !out.ends_with('\n') {
        out.push('\n');
    }
    out
}

/// Validates `mail.mirror_dir` and `mail.drop_dir` against `protected-roots` so Gate 4
/// directories (such as live `interchange/`) can never be configured as write/mirror targets.
/// Allows not-yet-created directories outside protected roots while rejecting symlinks,
/// existing regular files, and any lexical or symlinked descendant of a protected root.
pub fn validate_config_protected_roots(
    cfg: &RexConfig,
    protection: &Protection,
) -> Result<(), ApiError> {
    let guard = ProtectedRootsGuard::resolve(protection).map_err(|e| ApiError::Denied {
        principal: "config".into(),
        action: format!("resolve protected-roots: {e}"),
    })?;
    for (field, maybe_path) in [
        ("mail.mirror_dir", cfg.mail.mirror_dir.as_deref()),
        ("mail.drop_dir", cfg.mail.drop_dir.as_deref()),
    ] {
        if let Some(path) = maybe_path {
            let expanded = rex_wave_waves::expand_tilde(&path.to_string_lossy());
            let abs = if expanded.is_absolute() {
                expanded
            } else {
                std::env::current_dir()
                    .unwrap_or_else(|_| PathBuf::from("/"))
                    .join(expanded)
            };
            let reject = |err: rex_wave_fs::SandboxError| ApiError::Denied {
                principal: "config".into(),
                action: format!("{field} rejected by protected-roots: {err}"),
            };
            if rex_wave_fs::entry_exists(&abs) {
                guard.verify_dir(&abs).map_err(reject)?;
            } else {
                let lex = rex_wave_fs::lexical_normalize(&abs).map_err(reject)?;
                guard.check(&lex, path).map_err(reject)?;
                let canon_prefix =
                    rex_wave_fs::canonicalize_existing_prefix(&abs).map_err(reject)?;
                guard.check(&canon_prefix, path).map_err(reject)?;
            }
        }
    }
    Ok(())
}

/// Writes already-rendered `config.toml` content atomically (`0600`, `O_NOFOLLOW`,
/// `sync_parent = true`), creating missing parent config directories with mode `0700`.
pub fn write_rendered_config_toml_atomic(path: &Path, rendered: &str) -> Result<String, String> {
    if rendered.len() as u64 > CONFIG_FILE_MAX_BYTES {
        return Err(format!(
            "rendered {} ({} bytes) exceeds {} byte limit",
            path.display(),
            rendered.len(),
            CONFIG_FILE_MAX_BYTES
        ));
    }
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
        && !parent.exists()
    {
        rex_wave_fs::create_missing_private_dir(parent)
            .map_err(|e| format!("create config dir {}: {e}", parent.display()))?;
    }
    rex_wave_fs::write_atomic_path(path, rendered.as_bytes(), 0o600, true)
        .map_err(|e| format!("write {}: {e}", path.display()))?;
    Ok(sha256_hex(rendered.as_bytes()))
}

/// Reads any existing `config.toml`, renders `cfg` preserving comments, and writes it
/// atomically (`0600`, `O_NOFOLLOW`, `sync_parent = true`).
pub fn write_config_toml_atomic(path: &Path, cfg: &RexConfig) -> Result<String, String> {
    let existing = match rex_wave_fs::read_regular_bounded(path, CONFIG_FILE_MAX_BYTES) {
        Ok(b) => std::str::from_utf8(&b).ok().map(str::to_owned),
        Err(e) if e.kind() == io::ErrorKind::NotFound => None,
        Err(e) => return Err(format!("read existing {}: {e}", path.display())),
    };
    let rendered = render_config_toml_preserving_comments(existing.as_deref(), cfg);
    write_rendered_config_toml_atomic(path, &rendered)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strict_toml_rejects_unknown_and_duplicate_alias_keys() {
        assert!(parse_config_toml("[unknown]\nfoo = 1\n").is_err());
        assert!(parse_config_toml("[runners]\nunknown = \"t3\"\n").is_err());
        assert!(
            parse_config_toml("[runners]\ndefault = \"t3\"\ndefault_runner = \"bb\"\n").is_err()
        );
        assert!(
            parse_config_toml(
                "[harnesses.agy]\nmodel = \"m1\"\n[harnesses.antigravity]\nmodel = \"m2\"\n"
            )
            .is_err()
        );
        let parsed = parse_config_toml(
            "[runners]\ndefault = \"t3\"\n[harnesses.antigravity]\nmodel = \"m1\"\n",
        )
        .expect("valid aliases");
        assert_eq!(parsed.runners.default_runner, Some(RunnerRoute::T3));
        assert_eq!(
            parsed.harnesses.agy.model.as_ref().map(|m| m.as_str()),
            Some("m1")
        );
    }

    #[test]
    fn render_clamps_huge_u64_instead_of_wrapping_negative() {
        let mut cfg = RexConfig::default();
        cfg.mail.reconnect_grace_ms = u64::MAX;
        let rendered = render_config_toml_preserving_comments(None, &cfg);
        assert!(
            !rendered.contains("reconnect_grace_ms = -"),
            "must never write negative integer: {rendered}"
        );
        assert!(rendered.contains(&format!("reconnect_grace_ms = {}", i64::MAX)));
    }
}
