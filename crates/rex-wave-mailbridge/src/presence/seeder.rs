//! House profile loader (`house.json`) and read-only interchange presence seeder.

use super::{invalid, read_text_nofollow};
use rex_wave_api::presence::{
    HouseProfile, PresenceClaim, SeatStatus, VerificationKind, is_non_seat_target,
};
use rex_wave_api::{ApiError, SeatName};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

/// Largest `house.json` the loader accepts. A house profile is a handful of
/// names; anything bigger is a mistake, not a configuration.
pub const HOUSE_PROFILE_MAX_BYTES: u64 = 64 * 1024;

/// The largest interchange seed file read.
const MAX_SEED_FILE_BYTES: u64 = 16 * 1024 * 1024;

/// Resolves the optional house profile path:
/// `$XDG_CONFIG_HOME/rex-wave/house.json` when `XDG_CONFIG_HOME` is absolute,
/// otherwise `$HOME/.config/rex-wave/house.json`. Relative `XDG_CONFIG_HOME`
/// values are ignored per the XDG base directory spec.
pub fn house_profile_path_from(
    xdg_config_home: Option<&std::ffi::OsStr>,
    home: Option<&std::ffi::OsStr>,
) -> Option<PathBuf> {
    let base = xdg_config_home
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .or_else(|| {
            home.filter(|v| !v.is_empty())
                .map(|h| PathBuf::from(h).join(".config"))
        })?;
    Some(base.join("rex-wave").join("house.json"))
}

/// Reads one house profile file. `NotFound` yields [`HouseProfile::default`];
/// a symlink, non-regular file, oversized file, malformed JSON, unknown field,
/// invalid seat name, or out-of-bounds list fails closed.
pub fn load_house_profile_from(path: &Path) -> Result<HouseProfile, ApiError> {
    let Some(raw) = read_text_nofollow(
        path,
        HOUSE_PROFILE_MAX_BYTES,
        "house_profile",
        "house profile",
    )?
    else {
        return Ok(HouseProfile::default());
    };
    let house: HouseProfile = serde_json::from_str(&raw)
        .map_err(|e| invalid("house_profile", format!("{}: {e}", path.display())))?;
    house
        .validate()
        .map_err(|e| invalid("house_profile", format!("{}: {e}", path.display())))?;
    Ok(house)
}

/// Loads the optional house profile from the environment-resolved path (see
/// [`house_profile_path_from`]). With no resolvable path or no file, returns
/// [`HouseProfile::default`].
pub fn load_house_profile() -> Result<HouseProfile, ApiError> {
    let xdg = std::env::var_os("XDG_CONFIG_HOME");
    let home = std::env::var_os("HOME");
    match house_profile_path_from(xdg.as_deref(), home.as_deref()) {
        Some(path) => load_house_profile_from(&path),
        None => Ok(HouseProfile::default()),
    }
}

/// Output of [`seed_records_from_interchange_with_profile`]: durable
/// [`PresenceClaim`]s ready to apply (or preview under `--dry-run`) before
/// seats run live `presence bind`.
#[derive(Clone, Debug)]
pub struct SeedInterchangePlan {
    pub claims: Vec<PresenceClaim>,
    pub sources_read: Vec<PathBuf>,
    pub skipped_targets: Vec<String>,
}

impl SeedInterchangePlan {
    pub fn to_json_value(&self) -> serde_json::Value {
        serde_json::json!({
            "sources_read": self
                .sources_read
                .iter()
                .map(|p| p.to_string_lossy().into_owned())
                .collect::<Vec<_>>(),
            "skipped_targets": self.skipped_targets,
            "seat_count": self.claims.len(),
            "claims": self.claims,
        })
    }
}

fn read_regular_text_if_present(path: &Path) -> Result<Option<String>, ApiError> {
    read_text_nofollow(path, MAX_SEED_FILE_BYTES, "seed_file", "seed file")
}

fn read_regular_json_if_present(path: &Path) -> Result<Option<serde_json::Value>, ApiError> {
    let Some(raw) = read_regular_text_if_present(path)? else {
        return Ok(None);
    };
    let val = serde_json::from_str(&raw).map_err(|e| {
        invalid(
            "seed_json",
            format!("{}: invalid JSON: {e}", path.display()),
        )
    })?;
    Ok(Some(val))
}

fn resolve_local_or_parent(canon_dir: &Path, rel: &str) -> Option<PathBuf> {
    let local = canon_dir.join(rel);
    if rex_wave_fs::entry_exists(&local) {
        Some(local)
    } else {
        canon_dir
            .parent()
            .map(|p| p.join(rel))
            .filter(|p| rex_wave_fs::entry_exists(p))
    }
}

fn parse_seat_slug(raw: &str) -> Option<SeatName> {
    let norm = raw.trim().trim_start_matches('@').to_ascii_lowercase();
    if norm.is_empty() {
        return None;
    }
    SeatName::parse(norm).ok()
}

struct SeedAccumulator<'a> {
    house: &'a HouseProfile,
    canonical_fold: BTreeMap<String, SeatName>,
    sources_read: Vec<PathBuf>,
    skipped_targets: BTreeSet<String>,
    machine_checked_seats: BTreeSet<SeatName>,
    seat_aliases: BTreeMap<SeatName, BTreeSet<SeatName>>,
}

impl<'a> SeedAccumulator<'a> {
    fn new(house: &'a HouseProfile) -> Self {
        // Reverse lookup for canonical pairs so roster/route entries under an alias
        // name fold into their canonical seat (e.g., `alice_old` -> `alice`).
        let mut canonical_fold = BTreeMap::new();
        for (canon_seat, alias_list) in &house.aliases {
            canonical_fold.insert(canon_seat.as_str().to_owned(), canon_seat.clone());
            for alias_seat in alias_list {
                canonical_fold.insert(alias_seat.as_str().to_owned(), canon_seat.clone());
            }
        }
        Self {
            house,
            canonical_fold,
            sources_read: Vec::new(),
            skipped_targets: BTreeSet::new(),
            machine_checked_seats: BTreeSet::new(),
            seat_aliases: BTreeMap::new(),
        }
    }

    fn register(
        &mut self,
        raw_name: &str,
        machine_checked: bool,
    ) -> Option<(SeatName, &mut BTreeSet<SeatName>)> {
        if self.house.is_operator_seat(raw_name) || is_non_seat_target(raw_name) {
            self.skipped_targets
                .insert(raw_name.trim().to_ascii_lowercase());
            return None;
        }
        let raw_slug = parse_seat_slug(raw_name)?;
        let canon = self
            .canonical_fold
            .get(raw_slug.as_str())
            .cloned()
            .unwrap_or_else(|| raw_slug.clone());
        if machine_checked {
            self.machine_checked_seats.insert(canon.clone());
        }
        let set = self.seat_aliases.entry(canon.clone()).or_default();
        if raw_slug != canon {
            set.insert(raw_slug);
        }
        Some((canon, set))
    }

    fn insert_alias_if_valid(&mut self, canon: &SeatName, raw_alias: &str) {
        if let Some(alias_slug) = parse_seat_slug(raw_alias)
            && &alias_slug != canon
            && !self.house.is_operator_seat(alias_slug.as_str())
            && !is_non_seat_target(alias_slug.as_str())
        {
            self.seat_aliases
                .entry(canon.clone())
                .or_default()
                .insert(alias_slug);
        }
    }

    /// Parses one two-column TSV file where column 0 is `seat`, skipping blank,
    /// `#` comment, header (`seat\t<header_col1>`), and optional excluded rows.
    fn ingest_seat_route_tsv(
        &mut self,
        path: PathBuf,
        header_col1_names: &[&str],
        skip_excluded_herdr: bool,
    ) -> Result<(), ApiError> {
        let Some(raw) = read_regular_text_if_present(&path)? else {
            return Ok(());
        };
        self.sources_read.push(path);
        for line in raw.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            let mut cols = line.split('\t');
            let Some(raw_seat) = cols.next().map(str::trim).filter(|s| !s.is_empty()) else {
                continue;
            };
            let col1 = cols.next().map(str::trim).unwrap_or("");
            if raw_seat.eq_ignore_ascii_case("seat")
                && header_col1_names
                    .iter()
                    .any(|h| col1.eq_ignore_ascii_case(h))
            {
                continue;
            }
            if skip_excluded_herdr && self.house.is_excluded_herdr_target(col1) {
                continue;
            }
            let _ = self.register(raw_seat, true);
        }
        Ok(())
    }
}

/// Pure read-only helper that derives durable [`PresenceClaim`]s with aliases
/// and provenance from an interchange directory's `postmaster/state/roster.json`,
/// `.watchers/mailwatch-routes.json`, `tooling/t3-doorbell/targets.json`,
/// `state/bb-knock-routes.tsv`, `state/codex-knock-routes.tsv`,
/// `herdr-registry.tsv` (in `<dir>` or its parent house root),
/// `state/ledger.md`, and `house`'s canonical alias folds.
///
/// Never writes to disk and never emits `Active` claims for the house's
/// operator surface seat or non-seat pseudo-targets (`cc`, `desk`, etc.).
pub fn seed_records_from_interchange_with_profile(
    interchange_dir: &Path,
    house: &HouseProfile,
) -> Result<SeedInterchangePlan, ApiError> {
    seed_records_from_interchange_with_options(interchange_dir, None, house)
}

/// Extended variant of [`seed_records_from_interchange_with_profile`] that
/// also ingests an optional external `seats.tsv`
/// (`session_name\tseat\troom_path`) file when supplied.
pub fn seed_records_from_interchange_with_options(
    interchange_dir: &Path,
    seats_tsv: Option<&Path>,
    house: &HouseProfile,
) -> Result<SeedInterchangePlan, ApiError> {
    let interchange = rex_wave_fs::ConfinedDir::open(interchange_dir)
        .map_err(|e| invalid("interchange", format!("{}: {e}", interchange_dir.display())))?;
    let canon_dir = interchange.path().to_path_buf();
    let mut acc = SeedAccumulator::new(house);

    let roster_path = canon_dir.join("postmaster/state/roster.json");
    if let Some(roster_val) = read_regular_json_if_present(&roster_path)? {
        acc.sources_read.push(roster_path);
        if let Some(seats_obj) = roster_val.get("seats").and_then(|v| v.as_object()) {
            for entry in seats_obj.values() {
                let Some(raw_name) = entry.get("name").and_then(|v| v.as_str()) else {
                    continue;
                };
                let Some((canon, _)) = acc.register(raw_name, true) else {
                    continue;
                };
                // If `box` points to `.../interchange/to-<alias>`, register `<alias>` as an alias
                // when distinct from the canonical seat (e.g. `alice` -> `to-alice-desk`).
                if let Some(box_str) = entry.get("box").and_then(|v| v.as_str())
                    && let Some(last_seg) = box_str.trim_end_matches('/').rsplit('/').next()
                    && let Some(box_alias) = last_seg.strip_prefix("to-")
                {
                    acc.insert_alias_if_valid(&canon, box_alias);
                }
            }
        }
    }

    // `.watchers/mailwatch-routes.json` and the T3 doorbell's
    // `tooling/t3-doorbell/targets.json` both map `<seat>` -> `{.., "aliases": [..]}`.
    for rel in [
        ".watchers/mailwatch-routes.json",
        "tooling/t3-doorbell/targets.json",
    ] {
        let Some(routes_path) = resolve_local_or_parent(&canon_dir, rel) else {
            continue;
        };
        let Some(routes_val) = read_regular_json_if_present(&routes_path)? else {
            continue;
        };
        acc.sources_read.push(routes_path);
        let Some(map) = routes_val.as_object() else {
            continue;
        };
        for (raw_key, entry) in map {
            // `_comment`, `_meta`, ... are annotations, never seats.
            if raw_key.starts_with('_') || !entry.is_object() {
                continue;
            }
            let Some((canon, _)) = acc.register(raw_key, true) else {
                continue;
            };
            let Some(arr) = entry.get("aliases").and_then(|v| v.as_array()) else {
                continue;
            };
            for raw_alias in arr.iter().filter_map(|v| v.as_str()) {
                let cleaned = raw_alias
                    .trim()
                    .strip_prefix("to-")
                    .unwrap_or(raw_alias.trim());
                acc.insert_alias_if_valid(&canon, cleaned);
            }
        }
    }

    acc.ingest_seat_route_tsv(
        canon_dir.join("state/bb-knock-routes.tsv"),
        &["bb_thread_id", "thread_id", "thread"],
        false,
    )?;
    acc.ingest_seat_route_tsv(
        canon_dir.join("state/codex-knock-routes.tsv"),
        &["hostid", "host_id", "threadid", "thread_id"],
        false,
    )?;
    if let Some(herdr_path) = resolve_local_or_parent(&canon_dir, "herdr-registry.tsv") {
        acc.ingest_seat_route_tsv(herdr_path, &["target", "pane", "pane_id"], true)?;
    }

    let ledger_path = canon_dir.join("state/ledger.md");
    if let Some(raw) = read_regular_text_if_present(&ledger_path)? {
        acc.sources_read.push(ledger_path);
        for line in raw.lines() {
            let parts: Vec<&str> = line.split('|').map(str::trim).collect();
            if parts.len() < 3 || parts[1] != "CLAIM" {
                continue;
            }
            let raw_name = parts[2];
            if raw_name.is_empty() || raw_name.contains('/') {
                continue;
            }
            let _ = acc.register(raw_name, false);
        }
    }

    // An explicitly supplied `seats.tsv` surfaces `NotFound` rather than
    // silently dropping a mistyped `--seats-tsv` flag.
    if let Some(seats_path) = seats_tsv {
        let Some(raw) = read_regular_text_if_present(seats_path)? else {
            return Err(ApiError::NotFound {
                what: format!("seats tsv {}", seats_path.display()),
            });
        };
        acc.sources_read.push(seats_path.to_path_buf());
        for line in raw.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            let mut cols = line.split('\t');
            let Some(raw_session) = cols.next().map(str::trim) else {
                continue;
            };
            let Some(raw_seat) = cols.next().map(str::trim).filter(|s| !s.is_empty()) else {
                continue;
            };
            if raw_session.eq_ignore_ascii_case("session_name")
                || raw_seat.eq_ignore_ascii_case("seat")
            {
                continue;
            }
            let Some((canon, _)) = acc.register(raw_seat, true) else {
                continue;
            };
            let session_lower = raw_session.to_ascii_lowercase();
            let has_noise = session_lower.contains("fork")
                || session_lower.contains("attachment")
                || raw_session.contains('⑂');
            if !has_noise {
                acc.insert_alias_if_valid(&canon, raw_session);
            }
        }
    }

    for (canon, alias_list) in &house.aliases {
        let set = acc.seat_aliases.entry(canon.clone()).or_default();
        for alias_slug in alias_list {
            if alias_slug != canon {
                set.insert(alias_slug.clone());
            }
        }
    }

    // An alias that collides with a canonical seat or an earlier seat's alias is dropped.
    let canonical_seats: BTreeSet<SeatName> = acc.seat_aliases.keys().cloned().collect();
    let mut claimed_aliases: BTreeSet<SeatName> = BTreeSet::new();
    let witness = &house.witness_seat;
    let mut claims = Vec::with_capacity(acc.seat_aliases.len());

    for (seat, raw_aliases) in acc.seat_aliases {
        if house.is_operator_seat(seat.as_str()) || is_non_seat_target(seat.as_str()) {
            acc.skipped_targets.insert(seat.as_str().to_owned());
            continue;
        }
        let mut final_aliases = Vec::new();
        for alias in raw_aliases {
            if alias == seat
                || canonical_seats.contains(&alias)
                || house.is_operator_seat(alias.as_str())
                || is_non_seat_target(alias.as_str())
            {
                continue;
            }
            if claimed_aliases.insert(alias.clone()) {
                final_aliases.push(alias);
            }
        }
        let verified_how = if acc.machine_checked_seats.contains(&seat) {
            Some(VerificationKind::MachineChecked)
        } else {
            Some(VerificationKind::WitnessedBy {
                seat: witness.clone(),
            })
        };
        claims.push(PresenceClaim {
            seat,
            status: Some(SeatStatus::Active),
            role: None,
            projects: Vec::new(),
            aliases: final_aliases,
            home_room: None,
            mail_horizon_at: None,
            work_class: None,
            avatar: None,
            home_dir: None,
            start_cmd: None,
            resume_cmd: None,
            rex_target: None,
            verified_how,
            replace: None,
            idem: None,
        });
    }

    Ok(SeedInterchangePlan {
        claims,
        sources_read: acc.sources_read,
        skipped_targets: acc.skipped_targets.into_iter().collect(),
    })
}
