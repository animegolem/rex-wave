//! Working-tree, drop-folder, and content-addressed blob scanners.

use super::*;
use crate::acks::{AliasMap, normalize_letter_path};
use crate::{MAX_LETTER_BYTES, sha256_bytes};
use rex_wave_api::*;
use rex_wave_fs::{ConfinedDir, EntryKind, FileId, ProtectedRootsGuard, SafeName};
use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::UNIX_EPOCH;

pub(super) static DROP_CLAIM_NONCE: AtomicU64 = AtomicU64::new(1);

/// Metadata fingerprint `(dev, ino, len, mtime_sec, mtime_nsec)` used to skip
/// re-reading and re-hashing unchanged mirror files across periodic reconciles.
pub type StatSig = (u64, u64, u64, i64, i64);

fn stat_sig(meta: &fs::Metadata) -> StatSig {
    (
        meta.dev(),
        meta.ino(),
        meta.len(),
        meta.mtime(),
        meta.mtime_nsec(),
    )
}

fn meta_mtime_ms(meta: &fs::Metadata) -> Option<UnixMs> {
    meta.modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| UnixMs(d.as_millis() as u64))
}

/// Persistent metadata -> `sha256` cache held outside `MailBridge`'s writer mutex.
#[derive(Clone, Debug, Default)]
pub struct DiskScanCache {
    pub blobs: BTreeMap<PathBuf, (StatSig, Option<UnixMs>)>,
    pub working: BTreeMap<PathBuf, (StatSig, Sha256Hex, Option<UnixMs>)>,
    pub pending_drops: BTreeMap<PathBuf, StatSig>,
}

/// Return tuple of [`scan_working_tree_cached`]:
/// `(unindexed_files, present_paths, current_sha_by_path, box_seats_by_sha)`.
pub type WorkingTreeScanResult = (
    Vec<DiskMailFile>,
    HashSet<String>,
    BTreeMap<String, Sha256Hex>,
    BTreeMap<Sha256Hex, Vec<SeatName>>,
);

/// Claim metadata for an exclusive drop-folder file that can be safely unlinked
/// via descriptor-anchored `unlinkat` once its content is durably committed.
#[derive(Clone, Debug)]
pub struct ClaimedDropFile {
    pub file_id: FileId,
    pub len: u64,
    pub dir_path: PathBuf,
    pub leaf_name: String,
}

/// One scanned disk file discovered in a mirror working tree, object store, or
/// drop folder.
#[derive(Clone, Debug)]
pub struct DiskMailFile {
    pub abs_path: PathBuf,
    pub rel_path: String,
    pub box_seat: Option<SeatName>,
    pub sha256: Sha256Hex,
    pub raw_bytes: Vec<u8>,
    pub mtime_ms: Option<UnixMs>,
    pub drop_claim: Option<ClaimedDropFile>,
}

fn strip_drop_claim_name(name: &str) -> Option<&str> {
    let rest = name.strip_prefix(".rex-claim-")?;
    let (_, orig) = rest.split_once("--")?;
    (!orig.is_empty() && !is_ignored_md_filename(orig)).then_some(orig)
}

/// Scans working-tree `.md` letters under `root` (`mail/`, `to-*/`, and root `*.md`),
/// ignoring dotfiles, `.#*` Emacs lockfiles, files currently locked by `.#<name>`,
/// `#*#` autosaves, `README*`, and symlinks.
pub fn scan_working_tree_dir(
    root: &Path,
    aliases: &AliasMap,
    is_drop_dir: bool,
) -> Result<Vec<DiskMailFile>, ApiError> {
    let mut dummy_cache = DiskScanCache::default();
    let empty_known = HashSet::new();
    let files = if is_drop_dir {
        scan_and_claim_drop_dir(
            Some(root),
            None,
            aliases,
            false,
            0,
            UnixMs(0),
            &mut dummy_cache.pending_drops,
        )?
    } else {
        scan_working_tree_cached(root, aliases, &empty_known, &mut dummy_cache)?.0
    };
    Ok(files)
}

/// Cached scan of `<mirror>` working-tree files outside the writer lock.
/// Files whose `(dev, ino, len, mtime)` matches `cache` AND whose `sha256` is
/// already in `known_shas` are recorded in `present_paths`, `current_by_path`,
/// and `box_seats_by_sha` without reading or hashing their contents.
pub fn scan_working_tree_cached(
    root: &Path,
    aliases: &AliasMap,
    known_shas: &HashSet<Sha256Hex>,
    cache: &mut DiskScanCache,
) -> Result<WorkingTreeScanResult, ApiError> {
    if rex_wave_fs::entry_kind(root).ok() != Some(EntryKind::Dir) {
        return Ok((Vec::new(), HashSet::new(), BTreeMap::new(), BTreeMap::new()));
    }
    let top = fs::read_dir(root)
        .map_err(|e| ApiError::Internal(format!("scan {}: {e}", root.display())))?;
    let mut dirs: Vec<(String, PathBuf)> = Vec::new();
    let mut candidates: Vec<(String, Option<SeatName>, PathBuf)> = Vec::new();

    for entry in top.flatten() {
        let fname = entry.file_name();
        let Some(name) = fname.to_str() else {
            continue;
        };
        if name.starts_with('.') || name == "objects" || name == "state" {
            continue;
        }
        let Ok(ft) = entry.file_type() else {
            continue;
        };
        if ft.is_symlink() {
            continue;
        }
        if ft.is_dir() && (name == "mail" || name.starts_with("to-")) {
            dirs.push((name.to_owned(), entry.path()));
        } else if ft.is_file() && !is_ignored_md_filename(name) {
            candidates.push((name.to_owned(), None, entry.path()));
        }
    }
    dirs.sort_by(|a, b| a.0.cmp(&b.0));

    for (dir_name, dir_path) in dirs {
        let box_seat = if dir_name == "mail" || dir_name == "to-desktop" {
            None
        } else {
            dir_name
                .strip_prefix("to-")
                .and_then(|raw| aliases.canonical_seat_name(raw))
        };
        let Ok(entries) = fs::read_dir(&dir_path) else {
            continue;
        };
        let mut files: Vec<(String, PathBuf)> = Vec::new();
        for f in entries.flatten() {
            let fname = f.file_name();
            let Some(name) = fname.to_str() else {
                continue;
            };
            if is_ignored_md_filename(name) {
                continue;
            }
            if f.file_type()
                .is_ok_and(|ft| ft.is_file() && !ft.is_symlink())
            {
                files.push((name.to_owned(), f.path()));
            }
        }
        files.sort_by(|a, b| a.0.cmp(&b.0));
        for (fname, fpath) in files {
            candidates.push((format!("{dir_name}/{fname}"), box_seat.clone(), fpath));
        }
    }

    let mut unindexed = Vec::new();
    let mut present_paths = HashSet::with_capacity(candidates.len());
    let mut current_by_path: BTreeMap<String, Sha256Hex> = BTreeMap::new();
    let mut box_seats_by_sha: BTreeMap<Sha256Hex, Vec<SeatName>> = BTreeMap::new();
    let mut next_cache = BTreeMap::new();

    for (rel_path, box_seat, fpath) in candidates {
        let canon_rel = normalize_letter_path(&rel_path).map(|n| n.canonical);
        if let Some(ref c) = canon_rel {
            present_paths.insert(c.clone());
        }
        if has_emacs_lock(&fpath) {
            continue;
        }
        let Ok((file, meta)) = rex_wave_fs::open_regular_nofollow(&fpath) else {
            continue;
        };
        let sig = stat_sig(&meta);
        if let Some((prev_sig, cached_sha, cached_mtime)) = cache.working.get(&fpath)
            && *prev_sig == sig
            && known_shas.contains(cached_sha)
        {
            if let Some(c) = canon_rel {
                current_by_path.insert(c, cached_sha.clone());
            }
            if let Some(seat) = box_seat {
                let list = box_seats_by_sha.entry(cached_sha.clone()).or_default();
                if !list.contains(&seat) {
                    list.push(seat);
                }
            }
            next_cache.insert(fpath, (sig, cached_sha.clone(), *cached_mtime));
            continue;
        }
        let Ok(raw_bytes) = rex_wave_fs::read_open_bounded(&fpath, file, &meta, MAX_LETTER_BYTES)
        else {
            continue;
        };
        let sha256 = sha256_bytes(&raw_bytes);
        let mtime_ms = meta_mtime_ms(&meta);
        if let Some(c) = canon_rel {
            current_by_path.insert(c, sha256.clone());
        }
        if let Some(ref seat) = box_seat {
            let list = box_seats_by_sha.entry(sha256.clone()).or_default();
            if !list.contains(seat) {
                list.push(seat.clone());
            }
        }
        next_cache.insert(fpath.clone(), (sig, sha256.clone(), mtime_ms));
        if !known_shas.contains(&sha256) {
            unindexed.push(DiskMailFile {
                abs_path: fpath,
                rel_path,
                box_seat,
                sha256,
                raw_bytes,
                mtime_ms,
                drop_claim: None,
            });
        }
    }
    cache.working = next_cache;
    unindexed.sort_by(|a, b| (&a.rel_path, &a.sha256).cmp(&(&b.rel_path, &b.sha256)));
    Ok((unindexed, present_paths, current_by_path, box_seats_by_sha))
}

fn check_drop_path_guard(guard: Option<&ProtectedRootsGuard>, path: &Path) -> Result<(), ApiError> {
    if let Some(g) = guard
        && g.check(path, path).is_err()
    {
        return Err(ApiError::Denied {
            principal: "mailbridge".into(),
            action: format!("drop path refused by protected-roots: {}", path.display()),
        });
    }
    Ok(())
}

/// Scans `<drop_dir>` (and recovers any interrupted `.rex-claim-*` files),
/// checking every directory and leaf against `guard` (`protected-roots`),
/// waiting for `drop_quiet_ms` (or two-pass `StatSig` stability) before claiming,
/// and atomically claiming via descriptor-anchored `renameat`.
#[allow(clippy::too_many_arguments)]
pub fn scan_and_claim_drop_dir(
    drop_root: Option<&Path>,
    guard: Option<&ProtectedRootsGuard>,
    aliases: &AliasMap,
    claim_for_consume: bool,
    drop_quiet_ms: u64,
    now: UnixMs,
    pending_drops: &mut BTreeMap<PathBuf, StatSig>,
) -> Result<Vec<DiskMailFile>, ApiError> {
    let Some(root) = drop_root else {
        pending_drops.clear();
        return Ok(Vec::new());
    };
    check_drop_path_guard(guard, root)?;
    if rex_wave_fs::entry_kind(root).ok() != Some(EntryKind::Dir) {
        pending_drops.clear();
        return Ok(Vec::new());
    };
    let confined = ConfinedDir::open(root).map_err(|e| ApiError::Denied {
        principal: "mailbridge".into(),
        action: format!("open drop_dir {}: {e}", root.display()),
    })?;
    let base = confined.path();
    check_drop_path_guard(guard, base)?;
    if let Some(g) = guard {
        g.verify_dir(base).map_err(|e| ApiError::Denied {
            principal: "mailbridge".into(),
            action: format!("verify drop_dir {}: {e}", base.display()),
        })?;
    }

    let top = fs::read_dir(base)
        .map_err(|e| ApiError::Internal(format!("scan {}: {e}", base.display())))?;
    let mut dirs: Vec<(String, PathBuf)> = Vec::new();
    let mut entries_to_process: Vec<(String, Option<SeatName>, PathBuf, String, bool)> = Vec::new();

    for entry in top.flatten() {
        let fname = entry.file_name();
        let Some(name) = fname.to_str() else {
            continue;
        };
        let Ok(ft) = entry.file_type() else {
            continue;
        };
        if ft.is_symlink() {
            continue;
        }
        let full_path = entry.path();
        if let Some(orig) = strip_drop_claim_name(name)
            && ft.is_file()
        {
            check_drop_path_guard(guard, &full_path)?;
            entries_to_process.push((
                format!("mail/{orig}"),
                None,
                base.to_path_buf(),
                name.to_owned(),
                true,
            ));
            continue;
        }
        if name.starts_with('.') || name == "objects" || name == "state" {
            continue;
        }
        if ft.is_dir() && (name == "mail" || name.starts_with("to-")) {
            check_drop_path_guard(guard, &full_path)?;
            dirs.push((name.to_owned(), full_path));
        } else if ft.is_file() && !is_ignored_md_filename(name) {
            check_drop_path_guard(guard, &full_path)?;
            entries_to_process.push((
                format!("mail/{name}"),
                None,
                base.to_path_buf(),
                name.to_owned(),
                false,
            ));
        }
    }
    dirs.sort_by(|a, b| a.0.cmp(&b.0));

    for (dir_name, dir_path) in dirs {
        let Ok(_) = SafeName::parse(&dir_name) else {
            continue;
        };
        if rex_wave_fs::dir_metadata_nofollow(&dir_path).is_err() {
            continue;
        }
        if let Some(g) = guard {
            g.verify_dir(&dir_path).map_err(|e| ApiError::Denied {
                principal: "mailbridge".into(),
                action: format!("verify drop subdir {}: {e}", dir_path.display()),
            })?;
        }
        let box_seat = if dir_name == "mail" || dir_name == "to-desktop" {
            None
        } else {
            dir_name
                .strip_prefix("to-")
                .and_then(|raw| aliases.canonical_seat_name(raw))
        };
        let Ok(sub) = fs::read_dir(&dir_path) else {
            continue;
        };
        for f in sub.flatten() {
            let fname = f.file_name();
            let Some(name) = fname.to_str() else {
                continue;
            };
            let Ok(ft) = f.file_type() else {
                continue;
            };
            if !ft.is_file() || ft.is_symlink() {
                continue;
            }
            let leaf_full = f.path();
            check_drop_path_guard(guard, &leaf_full)?;
            if let Some(orig) = strip_drop_claim_name(name) {
                entries_to_process.push((
                    format!("{dir_name}/{orig}"),
                    box_seat.clone(),
                    dir_path.clone(),
                    name.to_owned(),
                    true,
                ));
            } else if !is_ignored_md_filename(name) {
                entries_to_process.push((
                    format!("{dir_name}/{name}"),
                    box_seat.clone(),
                    dir_path.clone(),
                    name.to_owned(),
                    false,
                ));
            }
        }
    }

    let mut next_pending: BTreeMap<PathBuf, StatSig> = BTreeMap::new();
    let mut out = Vec::new();
    for (rel_path, box_seat, parent_dir_path, leaf_name, already_claimed) in entries_to_process {
        let fpath = parent_dir_path.join(&leaf_name);
        check_drop_path_guard(guard, &parent_dir_path)?;
        check_drop_path_guard(guard, &fpath)?;
        if !already_claimed && has_emacs_lock(&fpath) {
            continue;
        }
        let Ok(parent_fd) = rex_wave_fs::open_dir_nofollow(&parent_dir_path) else {
            continue;
        };
        let Ok((file, meta)) = rex_wave_fs::open_regular_at(&parent_fd, &leaf_name) else {
            continue;
        };
        let sig = stat_sig(&meta);
        let mtime_opt = meta_mtime_ms(&meta);
        if claim_for_consume && !already_claimed && drop_quiet_ms > 0 {
            let old_enough = mtime_opt
                .is_some_and(|m| now.0 >= m.0 && now.0.saturating_sub(m.0) >= drop_quiet_ms);
            let stable_two_passes = pending_drops.get(&fpath) == Some(&sig);
            if !old_enough && !stable_two_passes {
                next_pending.insert(fpath, sig);
                continue;
            }
        }

        let id = rex_wave_fs::file_id(&meta);
        let Ok(initial_bytes) =
            rex_wave_fs::read_open_bounded(&fpath, file, &meta, MAX_LETTER_BYTES)
        else {
            continue;
        };
        if initial_bytes.is_empty() {
            if claim_for_consume && !already_claimed && drop_quiet_ms > 0 {
                next_pending.insert(fpath, sig);
            }
            continue;
        }

        let (effective_path, raw_bytes, mtime_ms, drop_claim) =
            if claim_for_consume && !already_claimed {
                let nonce = DROP_CLAIM_NONCE.fetch_add(1, Ordering::Relaxed);
                let prefix = format!(".rex-claim-{}-{nonce:08x}--", std::process::id());
                let claim_cand = parent_dir_path.join(format!("{prefix}{leaf_name}"));
                check_drop_path_guard(guard, &claim_cand)?;
                let Ok((claim_name, cf, cmeta)) =
                    rex_wave_fs::claim_regular_at(&parent_fd, &leaf_name, id, &prefix)
                else {
                    continue;
                };
                let claim_path = parent_dir_path.join(&claim_name);
                let cid = rex_wave_fs::file_id(&cmeta);
                let Ok(cbytes) =
                    rex_wave_fs::read_open_bounded(&claim_path, cf, &cmeta, MAX_LETTER_BYTES)
                else {
                    continue;
                };
                if cbytes.is_empty() {
                    continue;
                }
                let len = cbytes.len() as u64;
                (
                    claim_path,
                    cbytes,
                    meta_mtime_ms(&cmeta),
                    Some(ClaimedDropFile {
                        file_id: cid,
                        len,
                        dir_path: parent_dir_path,
                        leaf_name: claim_name,
                    }),
                )
            } else if claim_for_consume && already_claimed {
                let len = initial_bytes.len() as u64;
                (
                    fpath,
                    initial_bytes,
                    mtime_opt,
                    Some(ClaimedDropFile {
                        file_id: id,
                        len,
                        dir_path: parent_dir_path,
                        leaf_name,
                    }),
                )
            } else {
                (fpath, initial_bytes, mtime_opt, None)
            };

        let sha256 = sha256_bytes(&raw_bytes);
        out.push(DiskMailFile {
            abs_path: effective_path,
            rel_path,
            box_seat,
            sha256,
            raw_bytes,
            mtime_ms,
            drop_claim,
        });
    }
    *pending_drops = next_pending;
    out.sort_by(|a, b| (&a.rel_path, &a.sha256).cmp(&(&b.rel_path, &b.sha256)));
    Ok(out)
}

/// Unlinks a claimed drop file via descriptor-anchored `unlinkat` ONLY if its
/// `(dev, ino)` and exact `sha256` still match what was committed and exported,
/// preventing data loss if an open writer appended more bytes in flight.
pub fn finish_claimed_drop_file(drop: &DiskMailFile, guard: Option<&ProtectedRootsGuard>) -> bool {
    let Some(claim) = drop.drop_claim.as_ref() else {
        return false;
    };
    if check_drop_path_guard(guard, &claim.dir_path).is_err()
        || check_drop_path_guard(guard, &drop.abs_path).is_err()
    {
        return false;
    }
    let Ok(dir_fd) = rex_wave_fs::open_dir_nofollow(&claim.dir_path) else {
        return false;
    };
    let Ok(Some(after_bytes)) = rex_wave_fs::read_claimed_at_if_unchanged(
        &dir_fd,
        &claim.leaf_name,
        claim.file_id,
        claim.len,
        MAX_LETTER_BYTES,
    ) else {
        return false;
    };
    if sha256_bytes(&after_bytes) != drop.sha256 {
        return false;
    }
    rex_wave_fs::unlink_regular_at(&dir_fd, &claim.leaf_name).is_ok()
}

/// Scans `<mirror>/objects/<sha256>.md` strictly verifying exact content-hash integrity.
pub fn scan_object_blobs(
    mirror_root: &Path,
) -> Result<Vec<(Sha256Hex, Vec<u8>, Option<UnixMs>)>, ApiError> {
    let mut dummy_cache = DiskScanCache::default();
    let empty_known = HashSet::new();
    let (blobs, _) =
        scan_object_blobs_cached(mirror_root, None, &empty_known, true, &mut dummy_cache)?;
    Ok(blobs)
}

/// Cached scan of `<mirror>/objects/<sha256>.md` outside the writer lock.
/// When `strict` is `true` (`rebuild`), any hash mismatch fails closed with `Conflict`.
/// When `strict` is `false` (live `reconcile`), a corrupt blob is checked against
/// `guard` and quarantined aside with a unique `.corrupt-<pid>-<ts>-<nonce>-` name.
pub fn scan_object_blobs_cached(
    mirror_root: &Path,
    guard: Option<&ProtectedRootsGuard>,
    known_shas: &HashSet<Sha256Hex>,
    strict: bool,
    cache: &mut DiskScanCache,
) -> Result<
    (
        Vec<(Sha256Hex, Vec<u8>, Option<UnixMs>)>,
        HashSet<Sha256Hex>,
    ),
    ApiError,
> {
    let objects_dir = mirror_root.join("objects");
    if rex_wave_fs::entry_kind(&objects_dir).ok() != Some(EntryKind::Dir) {
        return Ok((Vec::new(), HashSet::new()));
    }
    if let Some(g) = guard {
        g.verify_dir(&objects_dir).map_err(|e| ApiError::Denied {
            principal: "mailbridge".into(),
            action: format!("objects dir refused by protected-roots: {e}"),
        })?;
    }
    let entries = fs::read_dir(&objects_dir)
        .map_err(|e| ApiError::Internal(format!("scan {}: {e}", objects_dir.display())))?;
    let mut files: Vec<(Sha256Hex, String, PathBuf)> = Vec::new();
    for entry in entries.flatten() {
        let fname = entry.file_name();
        let Some(name) = fname.to_str() else {
            continue;
        };
        if name.starts_with('.') {
            continue;
        }
        let Some(stem) = name.strip_suffix(".md") else {
            continue;
        };
        let Ok(expected_sha) = Sha256Hex::parse(stem) else {
            continue;
        };
        if entry
            .file_type()
            .is_ok_and(|ft| ft.is_file() && !ft.is_symlink())
        {
            files.push((expected_sha, name.to_owned(), entry.path()));
        }
    }
    files.sort_by(|a, b| a.0.cmp(&b.0));

    let mut unindexed = Vec::new();
    let mut present_shas = HashSet::with_capacity(files.len());
    let mut next_cache = BTreeMap::new();

    for (expected_sha, leaf_name, path) in files {
        let (file, meta) = rex_wave_fs::open_regular_nofollow(&path)
            .map_err(|e| ApiError::Internal(format!("open blob {}: {e}", path.display())))?;
        let sig = stat_sig(&meta);
        if let Some((prev_sig, cached_mtime)) = cache.blobs.get(&path)
            && *prev_sig == sig
            && known_shas.contains(&expected_sha)
        {
            present_shas.insert(expected_sha);
            next_cache.insert(path, (sig, *cached_mtime));
            continue;
        }
        let id = rex_wave_fs::file_id(&meta);
        let bytes = rex_wave_fs::read_open_bounded(&path, file, &meta, MAX_LETTER_BYTES)
            .map_err(|e| ApiError::Internal(format!("read blob {}: {e}", path.display())))?;
        let actual_sha = sha256_bytes(&bytes);
        if actual_sha != expected_sha {
            if strict {
                return Err(ApiError::conflict(format!(
                    "corrupt object blob {}: expected sha256 {}, got {}",
                    path.display(),
                    expected_sha,
                    actual_sha
                )));
            }
            let pid = std::process::id();
            let ts_ms = rex_wave_runtime::now().0;
            let nonce = DROP_CLAIM_NONCE.fetch_add(1, Ordering::Relaxed);
            let qprefix = format!(".corrupt-{pid}-{ts_ms}-{nonce:08x}-");
            let dest_path = objects_dir.join(format!("{qprefix}{leaf_name}"));
            if let Some(g) = guard {
                g.check(&path, &path).map_err(|e| ApiError::Denied {
                    principal: "mailbridge".into(),
                    action: format!(
                        "quarantine corrupt blob refused on source {}: {e}",
                        path.display()
                    ),
                })?;
                g.check(&dest_path, &dest_path)
                    .map_err(|e| ApiError::Denied {
                        principal: "mailbridge".into(),
                        action: format!(
                            "quarantine corrupt blob refused on destination {}: {e}",
                            dest_path.display()
                        ),
                    })?;
            }
            let obj_fd = rex_wave_fs::open_dir_nofollow(&objects_dir).map_err(|e| {
                ApiError::Internal(format!("open objects dir {}: {e}", objects_dir.display()))
            })?;
            match rex_wave_fs::claim_regular_at(&obj_fd, &leaf_name, id, &qprefix) {
                Ok((quarantined_name, _, _)) => {
                    let _ = obj_fd.sync_all();
                    eprintln!(
                        "rex-wave mail: quarantined corrupt object blob {} -> {} (expected sha256 {}, got {})",
                        path.display(),
                        quarantined_name,
                        expected_sha,
                        actual_sha
                    );
                }
                Err(e)
                    if e.kind() == std::io::ErrorKind::NotFound
                        || e.to_string().contains("changed before claim") =>
                {
                    eprintln!(
                        "rex-wave mail: corrupt object blob {} changed or vanished before quarantine",
                        path.display()
                    );
                }
                Err(e) => {
                    return Err(ApiError::Internal(format!(
                        "quarantine corrupt object blob {}: {e}",
                        path.display()
                    )));
                }
            }
            continue;
        }
        let mtime_ms = meta_mtime_ms(&meta);
        present_shas.insert(actual_sha.clone());
        next_cache.insert(path, (sig, mtime_ms));
        if !known_shas.contains(&actual_sha) {
            unindexed.push((actual_sha, bytes, mtime_ms));
        }
    }
    cache.blobs = next_cache;
    Ok((unindexed, present_shas))
}
