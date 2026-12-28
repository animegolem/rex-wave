//! Tolerant `acks.jsonl` parser, seat-alias normalizer, path normalizer, and
//! `(canonical_seat, sha256)` receipt index covering historical house schemas.

use crate::presence::PresenceState;
use rex_wave_api::presence::is_default_operator_surface_seat;
use rex_wave_api::{SeatName, Sha256Hex};
use std::collections::{BTreeMap, BTreeSet};

/// Normalizes a raw seat string (`@Alice-Desk`, `bob (review)`, `Worker-2 (3)`).
pub fn normalize_seat_token(raw: &str) -> String {
    let trimmed = raw.trim().trim_start_matches('@').trim();
    let base = match trimmed.find(" (") {
        Some(idx) => trimmed[..idx].trim(),
        None => trimmed,
    };
    base.to_ascii_lowercase()
}

/// Maps historical display names and seat aliases to canonical seat names.
#[derive(Clone, Debug, Default)]
pub struct AliasMap {
    aliases: BTreeMap<String, String>,
    /// The house's operator surface seat; `None` means
    /// [`rex_wave_api::presence::DEFAULT_OPERATOR_SURFACE_SEAT`].
    operator_seat: Option<SeatName>,
}

impl AliasMap {
    pub fn empty() -> Self {
        Self::default()
    }

    /// Builds an alias map from explicit `(alias, canonical)` pairs supplied by
    /// deployment config or tests.
    pub fn from_pairs<'a>(pairs: impl IntoIterator<Item = (&'a str, &'a str)>) -> Self {
        let mut map = Self::empty();
        for (alias, canonical) in pairs {
            map.insert(alias, canonical);
        }
        map
    }

    /// Names the house's operator surface seat (from its `HouseProfile`).
    pub fn with_operator_seat(mut self, seat: SeatName) -> Self {
        self.operator_seat = Some(seat);
        self
    }

    /// Returns `true` when `raw` names the house's operator surface seat.
    pub fn is_operator_surface(&self, raw: &str) -> bool {
        match &self.operator_seat {
            Some(seat) => raw
                .trim()
                .trim_start_matches('@')
                .eq_ignore_ascii_case(seat.as_str()),
            None => is_default_operator_surface_seat(raw),
        }
    }

    /// Builds an alias map from every durable `SeatRecord` in `PresenceState`,
    /// falling back to the house profile's static alias folds only for canonical
    /// seats that do not yet have a durable `SeatRecord` (such as `--offline`
    /// runs). Once a seat has a durable record, removed aliases stay removed.
    pub fn from_presence(presence: &PresenceState) -> Self {
        let mut map = Self::empty().with_operator_seat(presence.house().operator_seat.clone());
        for (canon_seat, alias_list) in &presence.house().aliases {
            if presence.seats().contains_key(canon_seat)
                || presence
                    .seats()
                    .values()
                    .any(|rec| rec.aliases.iter().any(|a| &a.value == canon_seat))
            {
                continue;
            }
            let canon = canon_seat.as_str();
            map.insert(canon, canon);
            for alias in alias_list {
                if !presence.seats().contains_key(alias)
                    && !presence
                        .seats()
                        .values()
                        .any(|rec| rec.aliases.iter().any(|a| &a.value == alias))
                {
                    map.insert(alias.as_str(), canon);
                }
            }
        }
        for (seat, rec) in presence.seats() {
            let canon = seat.as_str();
            map.insert(canon, canon);
            for alias in &rec.aliases {
                map.insert(alias.value.as_str(), canon);
            }
        }
        map
    }

    pub fn insert(&mut self, alias: &str, canonical: &str) {
        let key = normalize_seat_token(alias);
        let val = normalize_seat_token(canonical);
        if !key.is_empty() && !val.is_empty() {
            self.aliases.insert(key, val);
        }
    }

    pub fn is_empty(&self) -> bool {
        self.aliases.is_empty()
    }

    /// Returns `true` when `raw` matches a known canonical seat or alias entry.
    pub fn contains_known(&self, raw: &str) -> bool {
        let norm = normalize_seat_token(raw);
        if self.aliases.contains_key(&norm) {
            return true;
        }
        norm.strip_prefix("to-")
            .is_some_and(|stripped| self.aliases.contains_key(stripped))
    }

    pub fn entries(&self) -> &BTreeMap<String, String> {
        &self.aliases
    }

    pub fn canonicalize(&self, raw: &str) -> String {
        let norm = normalize_seat_token(raw);
        if let Some(mapped) = self.aliases.get(&norm) {
            return mapped.clone();
        }
        if let Some(stripped) = norm.strip_prefix("to-")
            && let Some(mapped) = self.aliases.get(stripped)
        {
            return mapped.clone();
        }
        norm
    }

    pub fn canonical_seat_name(&self, raw: &str) -> Option<SeatName> {
        let c = self.canonicalize(raw);
        SeatName::parse(c).ok()
    }
}

/// Normalized interchange letter path across bare filename, `mail/...`,
/// `to-<seat>/...`, and `interchange/...` spellings.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NormalizedLetterPath {
    pub canonical: String,
    pub basename: String,
}

/// Strips any house-root prefix ending at `/interchange/` (`~/house/interchange/`,
/// `/abs/root/interchange/`), unless the prefix is itself inside the interchange
/// (`mail/...`, `to-<seat>/...`).
fn strip_house_root_prefix(s: &str) -> Option<&str> {
    const MARKER: &str = "/interchange/";
    if s.starts_with("mail/") || s.starts_with("to-") {
        return None;
    }
    let idx = s.find(MARKER)?;
    Some(&s[idx + MARKER.len()..])
}

pub fn normalize_letter_path(raw: &str) -> Option<NormalizedLetterPath> {
    let mut s = raw.trim().replace('\\', "/");
    // Every round strips at least one byte, so the input length bounds the loop.
    let max_rounds = s.len();
    let mut rounds = 0usize;
    loop {
        assert!(
            rounds <= max_rounds,
            "normalize_letter_path: prefix stripping must shrink the path"
        );
        rounds += 1;
        let next = s
            .strip_prefix("./")
            .or_else(|| s.strip_prefix('/'))
            .or_else(|| strip_house_root_prefix(&s))
            .or_else(|| s.strip_prefix("interchange/"));
        match next {
            Some(rest) => s = rest.to_owned(),
            None => break,
        }
    }
    let canonical = s.trim_matches('/').to_owned();
    if canonical.is_empty() {
        return None;
    }
    let basename = canonical
        .rsplit('/')
        .next()
        .unwrap_or(canonical.as_str())
        .to_owned();
    Some(NormalizedLetterPath {
        canonical,
        basename,
    })
}

pub fn letter_paths_match(a: &str, b: &str) -> bool {
    let (Some(na), Some(nb)) = (normalize_letter_path(a), normalize_letter_path(b)) else {
        return false;
    };
    if na.canonical == nb.canonical {
        return true;
    }
    // A bare filename (`foo.md`) matches `mail/foo.md` or `to-cc/foo.md`,
    // whereas two distinct directory-qualified paths (`to-alice/foo.md` vs
    // `to-bob/foo.md`) do not match by path alone.
    let a_bare = !na.canonical.contains('/');
    let b_bare = !nb.canonical.contains('/');
    (a_bare || b_bare) && na.basename == nb.basename
}

/// One normalized ACK receipt extracted from an `acks.jsonl` line.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AckRecord {
    pub line_number: usize,
    pub seat: Option<String>,
    pub raw_seat: Option<String>,
    pub path: Option<NormalizedLetterPath>,
    pub sha256_full: Option<Sha256Hex>,
    pub sha16: Option<String>,
    /// Other short prefixes can only be resolved against a complete source scan.
    /// Live ACK matching remains limited to the established full and 16-hex forms.
    pub short_prefix: Option<String>,
    /// A historical digest annotation in the letter spelling is not an ACK digest.
    pub legacy_inline_sha16: bool,
    pub ts: Option<String>,
    pub at_ms: Option<rex_wave_api::UnixMs>,
    pub note: Option<String>,
}

impl AckRecord {
    pub fn digest_display(&self) -> Option<&str> {
        self.sha256_full
            .as_ref()
            .map(Sha256Hex::as_str)
            .or(self.sha16.as_deref())
    }

    pub fn matches_sha256(&self, sha256: &Sha256Hex) -> bool {
        if let Some(full) = &self.sha256_full {
            return full == sha256;
        }
        if let Some(short) = &self.sha16 {
            return short.as_str() == &sha256.as_str()[..16];
        }
        false
    }

    pub fn has_different_digest_than(&self, sha256: &Sha256Hex) -> bool {
        if let Some(full) = &self.sha256_full {
            return full != sha256;
        }
        if let Some(short) = &self.sha16 {
            return short.as_str() != &sha256.as_str()[..16];
        }
        false
    }
}

/// A malformed or non-JSON line encountered in `acks.jsonl` (reported, never fatal).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SkippedAckLine {
    pub line_number: usize,
    pub reason: String,
    pub raw_preview: String,
}

/// Full result of parsing an `acks.jsonl` file.
#[derive(Clone, Debug, Default)]
pub struct AcksParseReport {
    pub total_lines: usize,
    /// Physical lines plus extra batch members, counted from the raw JSON shape
    /// before parsing or filtering any receipt fields.
    pub expanded_rows: usize,
    pub blank_lines: usize,
    pub non_ack_rows: usize,
    pub records: Vec<AckRecord>,
    pub skipped_lines: Vec<SkippedAckLine>,
}

impl AcksParseReport {
    pub fn into_index(self) -> AckIndex {
        AckIndex::from_records(self.records)
    }

    pub fn index(&self) -> AckIndex {
        AckIndex::from_records(self.records.clone())
    }
}

const DIGEST_KEYS: [&str; 4] = ["sha256_full", "sha256", "sha256_16", "sha16"];
const SEAT_KEYS: [&str; 3] = ["acked_by", "seat", "by"];
const PATH_KEYS: [&str; 3] = ["letter", "path", "file"];

fn has_direct_receipt(obj: &serde_json::Map<String, serde_json::Value>) -> bool {
    PATH_KEYS
        .iter()
        .chain(&DIGEST_KEYS)
        .any(|key| obj.contains_key(*key))
}

fn inline_sha16(letter: &str) -> bool {
    letter
        .trim()
        .strip_suffix(')')
        .and_then(|s| s.rsplit_once(" (sha256 "))
        .is_some_and(|(path, hex)| {
            !path.is_empty() && hex.len() == 16 && hex.bytes().all(|b| b.is_ascii_hexdigit())
        })
}

fn extract_digests(obj: &serde_json::Map<String, serde_json::Value>, record: &mut AckRecord) {
    record.sha256_full = None;
    record.sha16 = None;
    record.short_prefix = None;
    for key in DIGEST_KEYS {
        let Some(raw) = obj.get(key).and_then(|v| v.as_str()).map(str::trim) else {
            continue;
        };
        let hex = raw.strip_prefix("sha256:").unwrap_or(raw);
        if !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            continue;
        }
        match hex.len() {
            64 => {
                let full = hex.to_ascii_lowercase();
                record.sha16 = Some(full[..16].to_owned());
                record.sha256_full = Sha256Hex::parse(full).ok();
                record.short_prefix = None;
                break;
            }
            16 => {
                record.sha16.get_or_insert_with(|| hex.to_ascii_lowercase());
                record.short_prefix = None;
            }
            1..=63 if record.sha16.is_none() && record.short_prefix.is_none() => {
                record.short_prefix = Some(hex.to_ascii_lowercase())
            }
            _ => {}
        }
    }
}

fn extract_seat(
    obj: &serde_json::Map<String, serde_json::Value>,
    aliases: &AliasMap,
) -> (Option<String>, Option<String>) {
    let mut raw_field = None;
    for key in SEAT_KEYS {
        let Some(value) = obj.get(key) else {
            continue;
        };
        let raw = value.as_str().unwrap_or_default().trim();
        if !raw.is_empty() {
            let canon = aliases.canonicalize(raw);
            return (Some(canon), Some(raw.to_owned()));
        }
        // A blank or malformed field is different from the historical schema
        // with no seat field, for which sandbox matching is path-based.
        raw_field = Some(String::new());
    }
    (None, raw_field)
}

fn extract_ts(obj: &serde_json::Map<String, serde_json::Value>) -> Option<String> {
    for key in ["ts", "date"] {
        if let Some(s) = obj
            .get(key)
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(s.to_owned());
        }
    }
    None
}

fn extract_single_path(
    obj: &serde_json::Map<String, serde_json::Value>,
) -> Option<NormalizedLetterPath> {
    for key in PATH_KEYS {
        if let Some(raw) = obj.get(key).and_then(|v| v.as_str())
            && let Some(norm) = normalize_letter_path(raw)
        {
            return Some(norm);
        }
    }
    None
}

fn extract_at_ms(obj: &serde_json::Map<String, serde_json::Value>) -> Option<rex_wave_api::UnixMs> {
    obj.get("at_ms")
        .and_then(|v| v.as_u64())
        .map(rex_wave_api::UnixMs)
}

fn extract_note(obj: &serde_json::Map<String, serde_json::Value>) -> Option<String> {
    obj.get("note")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

/// Extracts zero or more [`AckRecord`]s from a single parsed JSON object row.
pub fn parse_ack_value(
    val: &serde_json::Value,
    line_number: usize,
    aliases: &AliasMap,
) -> Option<Vec<AckRecord>> {
    let obj = val.as_object()?;
    let (seat, raw_seat) = extract_seat(obj, aliases);
    let mut parent = AckRecord {
        line_number,
        seat,
        raw_seat,
        path: extract_single_path(obj),
        sha256_full: None,
        sha16: None,
        short_prefix: None,
        legacy_inline_sha16: obj
            .get("letter")
            .and_then(|v| v.as_str())
            .is_some_and(inline_sha16),
        ts: extract_ts(obj),
        at_ms: extract_at_ms(obj),
        note: extract_note(obj),
    };
    extract_digests(obj, &mut parent);

    // Expand every item, including malformed receipts. An explicit invalid child
    // digest or seat must never silently inherit a valid parent field.
    let mut out = Vec::new();
    for array_key in ["letters", "items"] {
        let Some(arr) = obj.get(array_key).and_then(|v| v.as_array()) else {
            continue;
        };
        for item in arr {
            let mut record = parent.clone();
            record.path = None;
            record.legacy_inline_sha16 = false;
            if let Some(raw_path) = item.as_str() {
                record.path = normalize_letter_path(raw_path);
                record.legacy_inline_sha16 = inline_sha16(raw_path);
            } else if let Some(child) = item.as_object() {
                if SEAT_KEYS.iter().any(|key| child.contains_key(*key)) {
                    (record.seat, record.raw_seat) = extract_seat(child, aliases);
                }
                record.path = extract_single_path(child);
                record.legacy_inline_sha16 = child
                    .get("letter")
                    .and_then(|v| v.as_str())
                    .is_some_and(inline_sha16);
                if DIGEST_KEYS.iter().any(|key| child.contains_key(*key)) {
                    extract_digests(child, &mut record);
                }
                record.ts = extract_ts(child).or(record.ts);
                record.at_ms = extract_at_ms(child).or(record.at_ms);
                record.note = extract_note(child).or(record.note);
            }
            if record.path.is_none()
                && !item
                    .as_object()
                    .is_some_and(|child| DIGEST_KEYS.iter().any(|key| child.contains_key(*key)))
            {
                record.sha256_full = None;
                record.sha16 = None;
                record.short_prefix = None;
            }
            out.push(record);
        }
    }
    // Container-level seats describe the batch, not an additional receipt.
    if has_direct_receipt(obj)
        || (out.is_empty() && SEAT_KEYS.iter().any(|key| obj.contains_key(*key)))
    {
        out.insert(0, parent);
    }

    Some(out)
}

fn preview_line(raw: &str, max_chars: usize) -> String {
    let mut out = String::new();
    for (idx, ch) in raw.chars().enumerate() {
        if idx >= max_chars {
            out.push_str("...");
            break;
        }
        out.push(ch);
    }
    out
}

/// Parses an entire `acks.jsonl` document tolerantly across all historical
/// schemas, recording non-JSON lines in `skipped_lines` without aborting.
pub fn parse_acks_jsonl(contents: &str, aliases: &AliasMap) -> AcksParseReport {
    let mut report = AcksParseReport::default();

    for (idx, raw_line) in contents.lines().enumerate() {
        let line_number = idx + 1;
        report.total_lines += 1;
        report.expanded_rows += 1;
        let trimmed = raw_line.trim();
        if trimmed.is_empty() {
            report.blank_lines += 1;
            continue;
        }
        let val = match serde_json::from_str::<serde_json::Value>(trimmed) {
            Ok(v) => v,
            Err(e) => {
                report.skipped_lines.push(SkippedAckLine {
                    line_number,
                    reason: format!("non-JSON line: {e}"),
                    raw_preview: preview_line(trimmed, 120),
                });
                continue;
            }
        };
        if let Some(obj) = val.as_object() {
            let members: usize = ["letters", "items"]
                .iter()
                .filter_map(|key| obj.get(*key)?.as_array())
                .map(Vec::len)
                .sum();
            let receipts = members + usize::from(has_direct_receipt(obj));
            report.expanded_rows += receipts.saturating_sub(1);
        }
        match parse_ack_value(&val, line_number, aliases) {
            Some(records) if !records.is_empty() => {
                report.records.extend(records);
            }
            Some(_) | None => {
                report.non_ack_rows += 1;
            }
        }
    }

    report
}

/// Checks whether a single JSON object line matches a sandbox letter ACK for
/// `(to_seat, rel_path, sha256)` using tolerant schema, alias, and path matching.
pub fn ack_value_matches(
    val: &serde_json::Value,
    to_seat: &str,
    rel_path: &str,
    sha256: &Sha256Hex,
    aliases: &AliasMap,
) -> bool {
    let Some(records) = parse_ack_value(val, 0, aliases) else {
        return false;
    };
    let target_seat = aliases.canonicalize(to_seat);
    for rec in records {
        if rec.seat.is_none() && rec.raw_seat.is_some() {
            continue;
        }
        if let Some(rec_seat) = &rec.seat
            && rec_seat != &target_seat
        {
            continue;
        }
        if !rec.matches_sha256(sha256) {
            continue;
        }
        if let Some(rec_path) = &rec.path
            && !letter_paths_match(&rec_path.canonical, rel_path)
        {
            continue;
        }
        return true;
    }
    false
}

/// Fast read-only index over parsed `acks.jsonl` receipts keyed by
/// `(canonical_seat, sha256_full || sha16)` and normalized path.
#[derive(Clone, Debug, Default)]
pub struct AckIndex {
    records: Vec<AckRecord>,
    by_seat_full: BTreeSet<(String, String)>,
    by_seat_sha16: BTreeSet<(String, String)>,
    by_path_records: BTreeMap<String, Vec<usize>>,
    by_basename_records: BTreeMap<String, Vec<usize>>,
}

impl AckIndex {
    pub fn from_records(records: Vec<AckRecord>) -> Self {
        let mut by_seat_full = BTreeSet::new();
        let mut by_seat_sha16 = BTreeSet::new();
        let mut by_path_records: BTreeMap<String, Vec<usize>> = BTreeMap::new();
        let mut by_basename_records: BTreeMap<String, Vec<usize>> = BTreeMap::new();

        for (idx, rec) in records.iter().enumerate() {
            if let Some(seat) = &rec.seat {
                if let Some(full) = &rec.sha256_full {
                    by_seat_full.insert((seat.clone(), full.as_str().to_owned()));
                    by_seat_sha16.insert((seat.clone(), full.as_str()[..16].to_owned()));
                } else if let Some(short) = &rec.sha16 {
                    by_seat_sha16.insert((seat.clone(), short.clone()));
                }
            }
            if let Some(path) = &rec.path {
                by_path_records
                    .entry(path.canonical.clone())
                    .or_default()
                    .push(idx);
                by_basename_records
                    .entry(path.basename.clone())
                    .or_default()
                    .push(idx);
            }
        }

        Self {
            records,
            by_seat_full,
            by_seat_sha16,
            by_path_records,
            by_basename_records,
        }
    }

    pub fn records(&self) -> &[AckRecord] {
        &self.records
    }

    /// Deduplicates by `(canonical_seat, sha256_full || sha16)` regardless of
    /// whether the letter lives in `mail/` or `to-<seat>/`.
    pub fn is_acked_by_digest(&self, seat: &str, sha256: &Sha256Hex, aliases: &AliasMap) -> bool {
        let canon = aliases.canonicalize(seat);
        let full = sha256.as_str();
        let short = &full[..16];
        if self
            .by_seat_full
            .contains(&(canon.clone(), full.to_owned()))
        {
            return true;
        }
        // Only match a 16-hex receipt when that receipt did not record a
        // conflicting full 64-hex sha256.
        if !self
            .by_seat_sha16
            .contains(&(canon.clone(), short.to_owned()))
        {
            return false;
        }
        self.records
            .iter()
            .any(|rec| rec.seat.as_deref() == Some(canon.as_str()) && rec.matches_sha256(sha256))
    }

    /// Returns the prior ACKed digest when `rel_path` was previously ACKed (by
    /// `seat`, or by any seat if the file was overwritten in place) with a
    /// *different* SHA-256 than `current_sha256`, and `seat` has not ACKed
    /// `current_sha256` yet.
    pub fn mutated_after_ack(
        &self,
        seat: &str,
        rel_path: &str,
        current_sha256: &Sha256Hex,
        aliases: &AliasMap,
    ) -> Option<String> {
        if self.is_acked_by_digest(seat, current_sha256, aliases) {
            return None;
        }
        let norm = normalize_letter_path(rel_path)?;
        let canon_seat = aliases.canonicalize(seat);

        let mut candidate_indices: Vec<usize> = Vec::new();
        if let Some(exact) = self.by_path_records.get(&norm.canonical) {
            candidate_indices.extend_from_slice(exact);
        }
        if let Some(base) = self.by_basename_records.get(&norm.basename) {
            for &idx in base {
                if !candidate_indices.contains(&idx)
                    && let Some(rec_path) = &self.records[idx].path
                    && letter_paths_match(&rec_path.canonical, &norm.canonical)
                {
                    candidate_indices.push(idx);
                }
            }
        }

        // Prefer a prior ACK by the same recipient seat; fall back to any prior
        // ACK on that exact path (filename reuse / in-place overwrite).
        for &idx in &candidate_indices {
            let rec = &self.records[idx];
            if rec.seat.as_deref() == Some(canon_seat.as_str())
                && rec.has_different_digest_than(current_sha256)
            {
                return rec.digest_display().map(str::to_owned);
            }
        }
        for &idx in &candidate_indices {
            let rec = &self.records[idx];
            if rec.has_different_digest_than(current_sha256) {
                return rec.digest_display().map(str::to_owned);
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_blank_batch_acker_does_not_match_other_sandbox_seats() {
        let sha = Sha256Hex::parse("a".repeat(64)).unwrap();
        let aliases = AliasMap::empty();
        let mut row = serde_json::json!({"acked_by":"alice", "items":[{
            "letter":"mail/a.md", "sha256":sha, "acked_by":" "
        }]});
        for name in ["alice", "bob"] {
            assert!(!ack_value_matches(&row, name, "mail/a.md", &sha, &aliases));
        }
        let item = row["items"][0].as_object_mut().unwrap();
        item.remove("acked_by");
        assert!(ack_value_matches(
            &row,
            "alice",
            "mail/a.md",
            &sha,
            &aliases
        ));
        assert!(!ack_value_matches(&row, "bob", "mail/a.md", &sha, &aliases));
        // Legacy single receipts without a seat retain their path and digest match.
        assert!(ack_value_matches(
            &row["items"][0],
            "bob",
            "mail/a.md",
            &sha,
            &aliases
        ));
    }

    #[test]
    fn raw_row_accounting_survives_invalid_children_and_detects_a_dropped_record() {
        let sha = "a".repeat(64);
        let batch = serde_json::json!({
            "acked_by":"alice", "sha256":sha,
            "letters":["mail/a.md", {"letter":"mail/b.md","sha256":"invalid"}],
            "items":[{"letter":"mail/c.md","acked_by":" "}, null]
        });
        let mut report = parse_acks_jsonl(&batch.to_string(), &AliasMap::empty());
        assert_eq!(report.total_lines, 1);
        assert_eq!(report.expanded_rows, 5);
        assert_eq!(report.records.len(), report.expanded_rows);
        assert_eq!(report.records[1].digest_display(), Some(sha.as_str()));
        assert_eq!(report.records[2].digest_display(), None);
        assert!(report.records[3].seat.is_none());
        assert_eq!(report.records[4].digest_display(), None);
        report.records.pop();
        assert_eq!(report.expanded_rows.abs_diff(report.records.len()), 1);
    }
}
