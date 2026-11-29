//! Descriptor-confined Markdown mirror export and ledger persistence (`MirrorTarget`).

use super::*;
use crate::acks::{AckRecord, AliasMap, normalize_letter_path, parse_acks_jsonl};
use crate::{SANDBOX_DIR_MODE, SANDBOX_FILE_MODE, SandboxRoot};
use rex_wave_api::*;
use rex_wave_fs::{ConfinedDir, ProtectedRootsGuard, Protection, SafeName, SandboxError};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex as StdMutex};

pub(super) const MAX_ACKS_FILE_BYTES: u64 = 64 * 1024 * 1024;
pub(super) const MAX_INDEX_FILE_BYTES: u64 = 128 * 1024 * 1024;

fn mirror_ledger_lock(canon_root: &Path) -> Arc<StdMutex<()>> {
    static LOCKS: LazyLock<StdMutex<BTreeMap<PathBuf, Arc<StdMutex<()>>>>> =
        LazyLock::new(|| StdMutex::new(BTreeMap::new()));
    let mut map = LOCKS.lock().unwrap_or_else(|e| e.into_inner());
    map.entry(canon_root.to_path_buf())
        .or_insert_with(|| Arc::new(StdMutex::new(())))
        .clone()
}

/// Verified mirror + optional drop-folder target enforced by `protected-roots`.
#[derive(Clone, Debug)]
pub struct MirrorTarget {
    dir: ConfinedDir,
    guard: ProtectedRootsGuard,
    drop_dir: Option<PathBuf>,
}

impl MirrorTarget {
    pub fn from_sandbox(sandbox: &SandboxRoot, drop_dir: Option<PathBuf>) -> Self {
        Self {
            dir: sandbox.dir.clone(),
            guard: sandbox.guard.clone(),
            drop_dir,
        }
    }

    /// Opens (creating if missing ONLY after verifying outside `protected-roots`)
    /// a verified mirror directory and optional separate drop directory using an
    /// already-resolved [`ProtectedRootsGuard`].
    pub fn open_with_guard(
        mirror_path: &Path,
        drop_dir: Option<&Path>,
        guard: ProtectedRootsGuard,
    ) -> Result<Self, SandboxError> {
        let canon = verify_or_create_dir_outside(&guard, mirror_path)?;
        let dir = ConfinedDir::open(&canon).map_err(|e| SandboxError::Io(e.to_string()))?;

        let verified_drop = match drop_dir {
            Some(d) => {
                let drop_canon = verify_or_create_dir_outside(&guard, d)?;
                if drop_canon == canon {
                    None
                } else {
                    Some(drop_canon)
                }
            }
            None => None,
        };

        Ok(Self {
            dir,
            guard,
            drop_dir: verified_drop,
        })
    }

    /// Opens (creating if missing ONLY after verifying outside `protected-roots`)
    /// a verified mirror directory and optional separate drop directory.
    pub fn open_verified(
        mirror_path: &Path,
        drop_dir: Option<&Path>,
        protection: &Protection,
    ) -> Result<Self, SandboxError> {
        let guard = ProtectedRootsGuard::resolve(protection)?;
        Self::open_with_guard(mirror_path, drop_dir, guard)
    }

    pub fn path(&self) -> &Path {
        self.dir.path()
    }

    pub fn drop_dir(&self) -> Option<&Path> {
        self.drop_dir.as_deref()
    }

    pub fn guard(&self) -> &ProtectedRootsGuard {
        &self.guard
    }

    fn validate_subdir_names(&self, segments: &[&str]) -> Result<Vec<SafeName>, ApiError> {
        let names = segments
            .iter()
            .map(|seg| SafeName::parse(seg))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| {
                ApiError::Invalid(InvalidId {
                    what: "mirror subdir".into(),
                    reason: format!("invalid directory segment: {e}"),
                })
            })?;
        // Check protected descendants BEFORE creating or opening any directory on disk.
        let mut candidate = self.dir.path().to_path_buf();
        for seg in &names {
            candidate.push(seg.as_str());
            if self.guard.check(&candidate, &candidate).is_err() {
                return Err(ApiError::Denied {
                    principal: "mailbridge".into(),
                    action: format!("protected descendant refused: {}", candidate.display()),
                });
            }
        }
        Ok(names)
    }

    fn ensure_subdir_fd(&self, segments: &[&str]) -> Result<fs::File, ApiError> {
        let names = self.validate_subdir_names(segments)?;
        self.dir
            .open_subdir_fd(&names, Some(SANDBOX_DIR_MODE))
            .map_err(|e| match e.kind() {
                std::io::ErrorKind::InvalidInput => ApiError::Denied {
                    principal: "mailbridge".into(),
                    action: format!("write through symlink or non-directory: {e}"),
                },
                std::io::ErrorKind::NotADirectory => ApiError::conflict(e.to_string()),
                _ => ApiError::Internal(format!("openat mkdir {:?}: {e}", segments)),
            })
    }

    fn open_existing_subdir_fd(&self, segments: &[&str]) -> Result<Option<fs::File>, ApiError> {
        let names = self.validate_subdir_names(segments)?;
        match self.dir.open_subdir_fd(&names, None) {
            Ok(fd) => Ok(Some(fd)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) if e.kind() == std::io::ErrorKind::InvalidInput => Err(ApiError::Denied {
                principal: "mailbridge".into(),
                action: format!("read through symlink or non-directory: {e}"),
            }),
            Err(e) => Err(ApiError::Internal(format!("openat {:?}: {e}", segments))),
        }
    }

    pub(super) fn ensure_subdir_segments(&self, segments: &[&str]) -> Result<PathBuf, ApiError> {
        let _fd = self.ensure_subdir_fd(segments)?;
        let mut out = self.dir.path().to_path_buf();
        for seg in segments {
            out.push(seg);
        }
        Ok(out)
    }

    /// Exports immutable blob `<mirror>/objects/<sha256>.md` (`blobStore` in
    /// `MailStore.tla`) via descriptor-anchored `openat` + `linkat`. Returns
    /// `Ok(true)` when newly created, `Ok(false)` when already present.
    pub fn export_blob_if_absent(
        &self,
        sha256: &Sha256Hex,
        raw_bytes: &[u8],
    ) -> Result<bool, ApiError> {
        let objects_fd = self.ensure_subdir_fd(&["objects"])?;
        let leaf = format!("{}.md", sha256.as_str());
        let cand = self.dir.path().join("objects").join(&leaf);
        if self.guard.check(&cand, &cand).is_err() {
            return Err(ApiError::Denied {
                principal: "mailbridge".into(),
                action: format!("protected blob path refused: {}", cand.display()),
            });
        }
        rex_wave_fs::write_atomic_if_absent_at(
            &objects_fd,
            &leaf,
            raw_bytes,
            SANDBOX_FILE_MODE,
            true,
        )
        .map_err(|e| ApiError::Internal(format!("export blob {leaf}: {e}")))
    }

    /// Exports human-readable working-tree letter `<mirror>/<rel_path>`
    /// (`mirrorPath` in `MailStore.tla`) via descriptor-anchored `openat` + `linkat`.
    /// NEVER overwrites an existing working-tree file so `SingleHashPerPath`
    /// and in-place post-ack edits are preserved.
    pub fn export_working_tree_if_absent(
        &self,
        rel_path: &Path,
        raw_bytes: &[u8],
    ) -> Result<bool, ApiError> {
        let raw_str = rel_path.to_string_lossy();
        let norm = normalize_letter_path(&raw_str).ok_or_else(|| {
            ApiError::Invalid(InvalidId {
                what: "path".into(),
                reason: format!("invalid relative mail path '{}'", rel_path.display()),
            })
        })?;
        let parts: Vec<&str> = norm.canonical.split('/').collect();
        if parts.is_empty()
            || parts
                .iter()
                .any(|p| p.is_empty() || *p == "." || *p == "..")
        {
            return Err(ApiError::Invalid(InvalidId {
                what: "path".into(),
                reason: format!("unsafe relative mail path '{}'", norm.canonical),
            }));
        }
        let parent_segs = &parts[..parts.len() - 1];
        let file_name = parts[parts.len() - 1];
        if file_name
            .chars()
            .any(|c| c == '/' || c == '\\' || c.is_control())
        {
            return Err(ApiError::Invalid(InvalidId {
                what: "path".into(),
                reason: format!("unsafe filename '{file_name}'"),
            }));
        }
        let mut cand = self.dir.path().to_path_buf();
        for seg in &parts {
            cand.push(seg);
        }
        if self.guard.check(&cand, &cand).is_err() {
            return Err(ApiError::Denied {
                principal: "mailbridge".into(),
                action: format!("protected working-tree path refused: {}", cand.display()),
            });
        }
        let parent_fd = self.ensure_subdir_fd(parent_segs)?;
        rex_wave_fs::write_atomic_if_absent_at(
            &parent_fd,
            file_name,
            raw_bytes,
            SANDBOX_FILE_MODE,
            true,
        )
        .map_err(|e| ApiError::Internal(format!("export letter {}: {e}", norm.canonical)))
    }

    fn acquire_state_ledger_lock(&self, state_fd: &fs::File) -> Result<fs::File, ApiError> {
        let lock_path = self.dir.path().join("state").join(".ledger.lock");
        if self.guard.check(&lock_path, &lock_path).is_err() {
            return Err(ApiError::Denied {
                principal: "mailbridge".into(),
                action: format!("protected ledger lock refused: {}", lock_path.display()),
            });
        }
        let lock_file = rex_wave_fs::open_lock_at(state_fd, ".ledger.lock").map_err(|e| {
            if e.kind() == std::io::ErrorKind::InvalidInput {
                ApiError::Denied {
                    principal: "mailbridge".into(),
                    action: format!("lock through symlink: {e}"),
                }
            } else {
                ApiError::Internal(format!("openat .ledger.lock: {e}"))
            }
        })?;
        rex_wave_fs::lock_exclusive_blocking(&lock_file)
            .map_err(|e| ApiError::Internal(format!("flock .ledger.lock: {e}")))?;
        Ok(lock_file)
    }

    fn with_locked_state_ledger<T>(
        &self,
        file_name: &str,
        max_bytes: u64,
        f: impl FnOnce(&fs::File, fs::File, &[u8]) -> Result<T, ApiError>,
    ) -> Result<T, ApiError> {
        let cand = self.dir.path().join("state").join(file_name);
        if self.guard.check(&cand, &cand).is_err() {
            return Err(ApiError::Denied {
                principal: "mailbridge".into(),
                action: format!("protected {file_name} refused: {}", cand.display()),
            });
        }
        let state_fd = self.ensure_subdir_fd(&["state"])?;
        let proc_mtx = mirror_ledger_lock(self.dir.path());
        let _proc_guard = proc_mtx.lock().unwrap_or_else(|e| e.into_inner());
        let _flock_guard = self.acquire_state_ledger_lock(&state_fd)?;

        let (mut file, meta) =
            rex_wave_fs::open_rw_append_at(&state_fd, file_name, SANDBOX_FILE_MODE).map_err(
                |e| {
                    if e.kind() == std::io::ErrorKind::InvalidInput {
                        ApiError::Denied {
                            principal: "mailbridge".into(),
                            action: format!("open non-regular {file_name}: {e}"),
                        }
                    } else {
                        ApiError::Internal(format!("openat {file_name}: {e}"))
                    }
                },
            )?;
        if meta.len() > max_bytes {
            return Err(ApiError::Internal(format!(
                "{file_name} exceeds {max_bytes} bytes"
            )));
        }
        let mut existing_bytes = Vec::with_capacity(meta.len() as usize);
        (&mut file)
            .take(max_bytes + 1)
            .read_to_end(&mut existing_bytes)
            .map_err(|e| ApiError::Internal(format!("read {file_name}: {e}")))?;
        if existing_bytes.len() as u64 > max_bytes {
            return Err(ApiError::Internal(format!(
                "{file_name} exceeds {max_bytes} bytes"
            )));
        }
        f(&state_fd, file, &existing_bytes)
    }

    /// Exports a batch of ACK receipts to `<mirror>/state/acks.jsonl` idempotently
    /// under serialized process + file locking, anchored directly to a verified
    /// `state/` directory descriptor (`openat` + `O_NOFOLLOW`).
    pub fn append_acks_batch_if_absent(
        &self,
        acks: &[CommittedAckRecord],
    ) -> Result<usize, ApiError> {
        if acks.is_empty() {
            return Ok(0);
        }
        self.with_locked_state_ledger(
            "acks.jsonl",
            MAX_ACKS_FILE_BYTES,
            |state_fd, mut f, existing_bytes| {
                let aliases = AliasMap::empty();
                let text = String::from_utf8_lossy(existing_bytes);
                let parsed_report = parse_acks_jsonl(&text, &aliases);
                if !parsed_report.skipped_lines.is_empty() {
                    eprintln!(
                        "rex-wave mail: skipping {} malformed row(s) in state/acks.jsonl during export",
                        parsed_report.skipped_lines.len()
                    );
                }
                let idx = parsed_report.into_index();
                let mut seen_in_batch: BTreeSet<(SeatName, Sha256Hex)> = BTreeSet::new();
                let mut out_buf = Vec::new();
                let mut needs_leading_nl =
                    !existing_bytes.is_empty() && !existing_bytes.ends_with(b"\n");
                let mut appended_count = 0usize;

                for ack in acks {
                    if !seen_in_batch.insert((ack.seat.clone(), ack.sha256.clone())) {
                        continue;
                    }
                    if idx.is_acked_by_digest(ack.seat.as_str(), &ack.sha256, &aliases) {
                        continue;
                    }
                    let path_str = normalize_letter_path(&ack.path.to_string_lossy())
                        .map(|n| n.canonical)
                        .unwrap_or_else(|| ack.path.to_string_lossy().into_owned());
                    let obj = format_ack_jsonl_value(
                        &ack.seat,
                        &ack.sha256,
                        &path_str,
                        ack.at,
                        ack.note.as_deref(),
                    );
                    if needs_leading_nl {
                        out_buf.push(b'\n');
                        needs_leading_nl = false;
                    }
                    serde_json::to_writer(&mut out_buf, &obj)
                        .map_err(|e| ApiError::Internal(e.to_string()))?;
                    out_buf.push(b'\n');
                    appended_count += 1;
                }

                if appended_count > 0 {
                    f.write_all(&out_buf)
                        .map_err(|e| ApiError::Internal(format!("append acks.jsonl: {e}")))?;
                    f.sync_all()
                        .map_err(|e| ApiError::Internal(format!("fsync acks.jsonl: {e}")))?;
                    state_fd
                        .sync_all()
                        .map_err(|e| ApiError::Internal(format!("fsync state dir: {e}")))?;
                }
                Ok(appended_count)
            },
        )
    }

    /// Exports one ACK receipt to `<mirror>/state/acks.jsonl` idempotently.
    pub fn append_ack_if_absent(
        &self,
        seat: &SeatName,
        rel_path: &Path,
        sha256: &Sha256Hex,
        at: UnixMs,
        note: Option<&str>,
    ) -> Result<bool, ApiError> {
        let single = CommittedAckRecord {
            seq: Seq::ORIGIN,
            seat: seat.clone(),
            sha256: sha256.clone(),
            path: rel_path.to_path_buf(),
            note: note.map(str::to_owned),
            at,
        };
        Ok(self.append_acks_batch_if_absent(&[single])? > 0)
    }

    /// Exports provenance rows to `<mirror>/state/mail-index.jsonl` idempotently
    /// under serialized process + file locking anchored to `state/` descriptor,
    /// and repairs any torn/corrupt lines via atomic replacement when detected.
    pub fn append_index_batch_if_absent(
        &self,
        entries: &[MirrorIndexRecord],
    ) -> Result<usize, ApiError> {
        self.sync_index_batch(entries, false)
    }

    /// Synchronizes `entries` into `<mirror>/state/mail-index.jsonl` and atomically
    /// rewrites the ledger when any malformed/torn JSONL line is detected.
    pub fn sync_index_batch(
        &self,
        entries: &[MirrorIndexRecord],
        repair_malformed: bool,
    ) -> Result<usize, ApiError> {
        if entries.is_empty() && !repair_malformed {
            return Ok(0);
        }
        self.with_locked_state_ledger(
            "mail-index.jsonl",
            MAX_INDEX_FILE_BYTES,
            |state_fd, mut f, existing_bytes| {
                let mut existing_keys: HashSet<IndexRowKey> = HashSet::new();
                let mut valid_existing: Vec<MirrorIndexRecord> = Vec::new();
                let mut any_malformed = std::str::from_utf8(existing_bytes).is_err();
                for line in String::from_utf8_lossy(existing_bytes).lines() {
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    match serde_json::from_str::<MirrorIndexRecord>(trimmed) {
                        Ok(rec) => {
                            if existing_keys.insert(index_row_key(&rec)) {
                                valid_existing.push(rec);
                            }
                        }
                        Err(_) => {
                            any_malformed = true;
                        }
                    }
                }

                if any_malformed {
                    drop(f);
                    let mut clean_buf = Vec::new();
                    for rec in &valid_existing {
                        serde_json::to_writer(&mut clean_buf, rec)
                            .map_err(|e| ApiError::Internal(e.to_string()))?;
                        clean_buf.push(b'\n');
                    }
                    let mut appended = 0usize;
                    for entry in entries {
                        if !existing_keys.insert(index_row_key(entry)) {
                            continue;
                        }
                        serde_json::to_writer(&mut clean_buf, entry)
                            .map_err(|e| ApiError::Internal(e.to_string()))?;
                        clean_buf.push(b'\n');
                        appended += 1;
                    }
                    rex_wave_fs::write_atomic_at(
                        state_fd,
                        "mail-index.jsonl",
                        &clean_buf,
                        SANDBOX_FILE_MODE,
                        true,
                    )
                    .map_err(|e| ApiError::Internal(format!("repair mail-index.jsonl: {e}")))?;
                    return Ok(appended);
                }

                let mut out_buf = Vec::new();
                let mut needs_leading_nl =
                    !existing_bytes.is_empty() && !existing_bytes.ends_with(b"\n");
                let mut appended = 0usize;
                for entry in entries {
                    if !existing_keys.insert(index_row_key(entry)) {
                        continue;
                    }
                    if needs_leading_nl {
                        out_buf.push(b'\n');
                        needs_leading_nl = false;
                    }
                    serde_json::to_writer(&mut out_buf, entry)
                        .map_err(|e| ApiError::Internal(e.to_string()))?;
                    out_buf.push(b'\n');
                    appended += 1;
                }
                if appended > 0 {
                    f.write_all(&out_buf)
                        .map_err(|e| ApiError::Internal(format!("append mail-index.jsonl: {e}")))?;
                    f.sync_all()
                        .map_err(|e| ApiError::Internal(format!("fsync mail-index.jsonl: {e}")))?;
                    state_fd
                        .sync_all()
                        .map_err(|e| ApiError::Internal(format!("fsync state dir: {e}")))?;
                }
                Ok(appended)
            },
        )
    }

    /// Reads `<mirror>/state/acks.jsonl` safely via descriptor-anchored `openat`.
    pub fn read_acks(&self, aliases: &AliasMap) -> Result<Vec<AckRecord>, ApiError> {
        let Some(state_fd) = self.open_existing_subdir_fd(&["state"])? else {
            return Ok(Vec::new());
        };
        let (file, meta) = match rex_wave_fs::open_regular_at(&state_fd, "acks.jsonl") {
            Ok(pair) => pair,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) if e.kind() == std::io::ErrorKind::InvalidInput => {
                return Err(ApiError::Denied {
                    principal: "mailbridge".into(),
                    action: format!("read acks.jsonl refused: {e}"),
                });
            }
            Err(e) => return Err(ApiError::Internal(format!("read acks.jsonl: {e}"))),
        };
        let bytes = rex_wave_fs::read_open_bounded(
            Path::new("state/acks.jsonl"),
            file,
            &meta,
            MAX_ACKS_FILE_BYTES,
        )
        .map_err(|e| ApiError::Internal(format!("read acks.jsonl: {e}")))?;
        let text = String::from_utf8_lossy(&bytes);
        Ok(parse_acks_jsonl(&text, aliases).records)
    }

    /// Reads `<mirror>/state/mail-index.jsonl` safely via descriptor-anchored `openat`.
    pub fn read_mail_index(&self) -> Result<Vec<MirrorIndexRecord>, ApiError> {
        Ok(self.read_mail_index_checked()?.0)
    }

    /// Reads `<mirror>/state/mail-index.jsonl` and reports whether any malformed
    /// or non-UTF-8 line was encountered so `reconcile` can repair torn tails.
    pub fn read_mail_index_checked(&self) -> Result<(Vec<MirrorIndexRecord>, bool), ApiError> {
        let Some(state_fd) = self.open_existing_subdir_fd(&["state"])? else {
            return Ok((Vec::new(), false));
        };
        let (file, meta) = match rex_wave_fs::open_regular_at(&state_fd, "mail-index.jsonl") {
            Ok(pair) => pair,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok((Vec::new(), false)),
            Err(e) if e.kind() == std::io::ErrorKind::InvalidInput => {
                return Err(ApiError::Denied {
                    principal: "mailbridge".into(),
                    action: format!("read mail-index.jsonl refused: {e}"),
                });
            }
            Err(e) => return Err(ApiError::Internal(format!("read mail-index.jsonl: {e}"))),
        };
        let bytes = rex_wave_fs::read_open_bounded(
            Path::new("state/mail-index.jsonl"),
            file,
            &meta,
            MAX_INDEX_FILE_BYTES,
        )
        .map_err(|e| ApiError::Internal(format!("read mail-index.jsonl: {e}")))?;
        let non_utf8 = std::str::from_utf8(&bytes).is_err();
        let (records, bad_line) = parse_mail_index_jsonl_checked(&String::from_utf8_lossy(&bytes));
        Ok((records, non_utf8 || bad_line))
    }
}

pub(super) type IndexRowKey = (Sha256Hex, Option<IdemKey>, Vec<SeatName>, Vec<SeatName>);

pub(super) fn index_row_key(rec: &MirrorIndexRecord) -> IndexRowKey {
    (
        rec.sha256.clone(),
        rec.send_idem.clone(),
        rec.to.clone(),
        rec.cc.clone(),
    )
}

pub fn parse_mail_index_jsonl(contents: &str) -> Vec<MirrorIndexRecord> {
    parse_mail_index_jsonl_checked(contents).0
}

pub fn parse_mail_index_jsonl_checked(contents: &str) -> (Vec<MirrorIndexRecord>, bool) {
    let mut out = Vec::new();
    let mut had_malformed = false;
    for (idx, line) in contents.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        match serde_json::from_str::<MirrorIndexRecord>(trimmed) {
            Ok(rec) => out.push(rec),
            Err(e) => {
                had_malformed = true;
                eprintln!(
                    "rex-wave mail: skipping malformed row at state/mail-index.jsonl:{}: {e}",
                    idx + 1
                );
            }
        }
    }
    (out, had_malformed)
}

pub fn parse_mail_index_jsonl_strict(
    contents: &str,
) -> Result<Vec<MirrorIndexRecord>, SandboxError> {
    let mut out = Vec::new();
    for (idx, line) in contents.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let rec = serde_json::from_str::<MirrorIndexRecord>(trimmed).map_err(|e| {
            SandboxError::Io(format!(
                "corrupt row at state/mail-index.jsonl:{}: {e}",
                idx + 1
            ))
        })?;
        out.push(rec);
    }
    Ok(out)
}

pub(super) fn verify_or_create_dir_outside(
    guard: &ProtectedRootsGuard,
    path: &Path,
) -> Result<PathBuf, SandboxError> {
    let lex = rex_wave_fs::lexical_normalize(path)?;
    guard.check(&lex, path)?;
    if !rex_wave_fs::entry_exists(&lex) {
        let canon_prefix = rex_wave_fs::canonicalize_existing_prefix(&lex)?;
        guard.check(&canon_prefix, path)?;
        fs::create_dir_all(&lex).map_err(|e| SandboxError::Io(e.to_string()))?;
    }
    guard.verify_dir(&lex)
}
