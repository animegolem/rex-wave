use crate::io::{
    FileId, NOFOLLOW, entry_exists, file_id, opened, parent_of, read_open_bounded, sync_dir,
    verify_same_regular_nofollow,
};
use rustix::fd::AsFd;
use rustix::fs::{AtFlags, FileType, Mode, OFlags, linkat, openat, renameat, statat, unlinkat};
use rustix::io::Errno;
use std::fs::{self, File, Metadata, OpenOptions, Permissions};
use std::io::{self, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// How many temp names one atomic write tries before giving up.
pub(crate) const MAX_TEMP_ATTEMPTS: u32 = 64;

pub(crate) static TEMP_NONCE: AtomicU64 = AtomicU64::new(1);

pub(crate) fn validate_at_leaf_name(name: &str) -> io::Result<()> {
    if name.is_empty()
        || name.len() > 255
        || name == "."
        || name == ".."
        || name.as_bytes().iter().any(|&b| b == b'/' || b == 0)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid leaf file name '{name}'"),
        ));
    }
    Ok(())
}

fn open_regular_at_flags(
    dir_fd: &File,
    name: &str,
    flags: OFlags,
    mode: u32,
) -> io::Result<(File, Metadata)> {
    validate_at_leaf_name(name)?;
    #[allow(clippy::unnecessary_cast)]
    let raw_mode = mode as rustix::fs::RawMode;
    let mut attempt = 0u8;
    let fd = loop {
        match openat(dir_fd, name, flags, Mode::from_raw_mode(raw_mode)) {
            Ok(fd) => break fd,
            Err(Errno::NOENT) if flags.contains(OFlags::CREATE) && attempt < 4 => {
                attempt += 1;
                continue;
            }
            Err(e) if e == Errno::LOOP || e == Errno::MLINK => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("refusing to follow symlink '{name}'"),
                ));
            }
            Err(e) => return Err(io::Error::from(e)),
        }
    };
    let f = File::from(fd);
    let meta = f.metadata()?;
    if !meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("'{name}' is not a regular file"),
        ));
    }
    Ok((f, meta))
}

/// Open child directory `name` relative to `dir_fd` (`O_DIRECTORY | O_NOFOLLOW`).
pub fn open_sub_dir_at(dir_fd: &File, name: &str) -> io::Result<File> {
    validate_at_leaf_name(name)?;
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let fd = openat(dir_fd, name, flags, Mode::empty()).map_err(|e| {
        if e == Errno::LOOP || e == Errno::MLINK || e == Errno::NOTDIR {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("refusing non-directory or symlink segment '{name}'"),
            )
        } else {
            io::Error::from(e)
        }
    })?;
    let f = File::from(fd);
    if !f.metadata()?.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("'{name}' is not a directory"),
        ));
    }
    Ok(f)
}

/// Open regular file `name` read-only relative to `dir_fd` (`O_NOFOLLOW | O_NONBLOCK`).
pub fn open_regular_at(dir_fd: &File, name: &str) -> io::Result<(File, Metadata)> {
    open_regular_at_flags(
        dir_fd,
        name,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        0,
    )
}

/// Open (creating with `mode` when absent) regular file `name` for initial
/// bounded reading and subsequent appending relative to `dir_fd` (`O_NOFOLLOW`).
pub fn open_rw_append_at(dir_fd: &File, name: &str, mode: u32) -> io::Result<(File, Metadata)> {
    open_regular_at_flags(
        dir_fd,
        name,
        OFlags::RDWR
            | OFlags::APPEND
            | OFlags::CREATE
            | OFlags::NOFOLLOW
            | OFlags::NONBLOCK
            | OFlags::CLOEXEC,
        mode,
    )
}

/// Open (creating with `0600` when absent) advisory lock file `name` relative
/// to `dir_fd` (`O_NOFOLLOW`).
pub fn open_lock_at(dir_fd: &File, name: &str) -> io::Result<File> {
    let (f, _) = open_regular_at_flags(
        dir_fd,
        name,
        OFlags::RDWR | OFlags::CREATE | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        0o600,
    )?;
    f.set_permissions(Permissions::from_mode(0o600))?;
    Ok(f)
}

/// Create an exclusive temporary file inside `dir_fd`, write `bytes`, enforce
/// exact private permissions (`mode & 0o077 == 0`), `fsync`, and return its
/// leaf name. Unlinks the temp file on any write/sync failure.
pub(crate) fn write_temp_at<Fd: AsFd>(
    dir_fd: Fd,
    base_name: &str,
    bytes: &[u8],
    mode: u32,
) -> io::Result<String> {
    #[allow(clippy::unnecessary_cast)]
    let raw_mode = mode as rustix::fs::RawMode;
    let tmp_flags =
        OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let pid = std::process::id();
    let mut created = None;
    for _ in 0..MAX_TEMP_ATTEMPTS {
        let nonce = TEMP_NONCE.fetch_add(1, Ordering::Relaxed);
        let candidate = format!(".{base_name}.tmp.{pid}.{nonce}");
        let tmp_name = if candidate.len() > 255 {
            format!(".rex.tmp.{pid}.{nonce}")
        } else {
            candidate
        };
        match openat(&dir_fd, &tmp_name, tmp_flags, Mode::from_raw_mode(raw_mode)) {
            Ok(fd) => {
                created = Some((tmp_name, File::from(fd)));
                break;
            }
            Err(Errno::EXIST) => continue,
            Err(e) => return Err(io::Error::from(e)),
        }
    }
    let Some((tmp_name, mut tmp_file)) = created else {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("no free temp name beside '{base_name}'"),
        ));
    };
    let private = mode & 0o077 == 0;
    let filled = (if private {
        tmp_file.set_permissions(Permissions::from_mode(mode))
    } else {
        Ok(())
    })
    .and_then(|()| tmp_file.write_all(bytes))
    .and_then(|()| tmp_file.sync_all());
    drop(tmp_file);
    if let Err(e) = filled {
        let _ = unlinkat(&dir_fd, &tmp_name, AtFlags::empty());
        return Err(e);
    }
    Ok(tmp_name)
}

/// Create `name` inside `dir_fd` holding `bytes` only if nothing exists there,
/// using `openat(O_CREAT|O_EXCL|O_NOFOLLOW)` + `linkat` + `unlinkat` on `dir_fd`.
pub fn write_atomic_if_absent_at(
    dir_fd: &File,
    name: &str,
    bytes: &[u8],
    mode: u32,
    sync_dir: bool,
) -> io::Result<bool> {
    validate_at_leaf_name(name)?;
    match statat(dir_fd, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(_) => return Ok(false),
        Err(Errno::NOENT) => {}
        Err(e) => return Err(io::Error::from(e)),
    }
    let tmp_name = write_temp_at(dir_fd, name, bytes, mode)?;
    let linked = linkat(dir_fd, &tmp_name, dir_fd, name, AtFlags::empty());
    let _ = unlinkat(dir_fd, &tmp_name, AtFlags::empty());
    match linked {
        Ok(()) => {
            if sync_dir {
                dir_fd.sync_all()?;
            }
            Ok(true)
        }
        Err(Errno::EXIST) => Ok(false),
        Err(e) => Err(io::Error::from(e)),
    }
}

/// Atomically write or replace regular file `name` inside `dir_fd` using
/// `openat(O_CREAT|O_EXCL|O_NOFOLLOW)` + `fsync` + `renameat`, refusing to
/// overwrite a symlink or directory at `name`.
pub fn write_atomic_at(
    dir_fd: &File,
    name: &str,
    bytes: &[u8],
    mode: u32,
    sync_dir: bool,
) -> io::Result<()> {
    validate_at_leaf_name(name)?;
    match statat(dir_fd, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(st) => {
            if FileType::from_raw_mode(st.st_mode) != FileType::RegularFile {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("refusing to overwrite non-regular file '{name}'"),
                ));
            }
        }
        Err(Errno::NOENT) => {}
        Err(e) => return Err(io::Error::from(e)),
    }
    let tmp_name = write_temp_at(dir_fd, name, bytes, mode)?;
    if let Err(e) = renameat(dir_fd, &tmp_name, dir_fd, name) {
        let _ = unlinkat(dir_fd, &tmp_name, AtFlags::empty());
        return Err(io::Error::from(e));
    }
    if sync_dir {
        dir_fd.sync_all()?;
    }
    Ok(())
}

/// Atomically claim regular file `name` inside `dir_fd` via `renameat` after
/// verifying `open_regular_at(dir_fd, name)` matches `expected` `(dev, ino)`.
pub fn claim_regular_at(
    dir_fd: &File,
    name: &str,
    expected: FileId,
    claim_prefix: &str,
) -> io::Result<(String, File, Metadata)> {
    validate_at_leaf_name(name)?;
    let (_verify_f, verify_meta) = open_regular_at(dir_fd, name)?;
    if file_id(&verify_meta) != expected {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("'{name}' changed before claim"),
        ));
    }
    let claim_name = format!("{claim_prefix}{name}");
    validate_at_leaf_name(&claim_name)?;
    match statat(dir_fd, &claim_name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(st) if FileType::from_raw_mode(st.st_mode) == FileType::Symlink => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("refusing to replace symlink '{claim_name}'"),
            ));
        }
        Ok(_) | Err(Errno::NOENT) => {}
        Err(e) => return Err(io::Error::from(e)),
    }
    renameat(dir_fd, name, dir_fd, &claim_name).map_err(io::Error::from)?;
    let (claimed_f, claimed_meta) = open_regular_at(dir_fd, &claim_name)?;
    Ok((claim_name, claimed_f, claimed_meta))
}

/// Read `name` inside `dir_fd` (`O_NOFOLLOW`) and return its bytes ONLY if
/// `(dev, ino)` and `len` match `expected` and `expected_len`. Caller verifies
/// content hash before invoking [`unlink_regular_at`].
pub fn read_claimed_at_if_unchanged(
    dir_fd: &File,
    name: &str,
    expected: FileId,
    expected_len: u64,
    max_bytes: u64,
) -> io::Result<Option<Vec<u8>>> {
    let Ok((file, meta)) = open_regular_at(dir_fd, name) else {
        return Ok(None);
    };
    if file_id(&meta) != expected || meta.len() != expected_len {
        return Ok(None);
    }
    let bytes = read_open_bounded(Path::new(name), file, &meta, max_bytes)?;
    Ok(Some(bytes))
}

/// Unlink regular file `name` inside `dir_fd` via `unlinkat`.
pub fn unlink_regular_at(dir_fd: &File, name: &str) -> io::Result<()> {
    validate_at_leaf_name(name)?;
    unlinkat(dir_fd, name, AtFlags::empty()).map_err(io::Error::from)
}

/// Atomically claim `path` by renaming it to `<parent>/<claim_prefix><orig_name>`
/// after verifying `path` still refers to regular file `expected` (`O_NOFOLLOW`).
pub fn claim_regular_sibling(
    path: &Path,
    expected: FileId,
    claim_prefix: &str,
) -> io::Result<PathBuf> {
    verify_same_regular_nofollow(path, expected)?;
    let parent = parent_of(path)?;
    let orig_name = path.file_name().and_then(|s| s.to_str()).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{} has non-UTF-8 or missing file name", path.display()),
        )
    })?;
    let claim_path = parent.join(format!("{claim_prefix}{orig_name}"));
    refuse_symlink_leaf(&claim_path)?;
    fs::rename(path, &claim_path)?;
    Ok(claim_path)
}

/// Create a fresh, exclusive temp file beside `path` (never following a
/// symlink), fill it with `bytes` at `mode`, and sync it. Returns its path.
fn write_temp_sibling(path: &Path, bytes: &[u8], mode: u32) -> io::Result<PathBuf> {
    let parent = parent_of(path)?;
    let name = path.file_name().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{} has no file name", path.display()),
        )
    })?;
    for _ in 0..MAX_TEMP_ATTEMPTS {
        let nonce = TEMP_NONCE.fetch_add(1, Ordering::Relaxed);
        let mut tmp_name = std::ffi::OsString::from(".");
        tmp_name.push(name);
        tmp_name.push(format!(".tmp.{}.{nonce}", std::process::id()));
        let tmp = parent.join(tmp_name);
        let mut file = match OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(mode)
            .custom_flags(NOFOLLOW)
            .open(&tmp)
        {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(opened(&tmp, e)),
        };
        let private = mode & 0o077 == 0;
        let filled = (if private {
            file.set_permissions(Permissions::from_mode(mode))
        } else {
            Ok(())
        })
        .and_then(|()| file.write_all(bytes))
        .and_then(|()| file.sync_all());
        if let Err(e) = filled {
            drop(file);
            let _ = fs::remove_file(&tmp);
            return Err(e);
        }
        return Ok(tmp);
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        format!(
            "no free temp name beside {} after {MAX_TEMP_ATTEMPTS} tries",
            path.display()
        ),
    ))
}

fn refuse_symlink_leaf(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("refusing to replace symlink {}", path.display()),
        )),
        Ok(_) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Replace `path` with `bytes` atomically: exclusive temp sibling, `mode`,
/// `fsync`, `rename`, and (when `sync_dir`) `fsync` of the parent. Refuses a
/// symlink at `path`. `rename` never writes through a link, so a link
/// planted after that check is replaced, not followed.
pub fn write_atomic_path(
    path: &Path,
    bytes: &[u8],
    mode: u32,
    sync_dir_flag: bool,
) -> io::Result<()> {
    refuse_symlink_leaf(path)?;
    let tmp = write_temp_sibling(path, bytes, mode)?;
    if let Err(e) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(e);
    }
    if sync_dir_flag {
        sync_dir(parent_of(path)?)?;
    }
    Ok(())
}

/// Create `path` holding `bytes` only if nothing is there: temp sibling,
/// then `link`, which fails on any existing entry (a symlink included)
/// instead of replacing it. Returns false when `path` already existed.
pub fn write_atomic_if_absent_path(
    path: &Path,
    bytes: &[u8],
    mode: u32,
    sync_dir_flag: bool,
) -> io::Result<bool> {
    if entry_exists(path) {
        return Ok(false);
    }
    let tmp = write_temp_sibling(path, bytes, mode)?;
    let linked = fs::hard_link(&tmp, path);
    let _ = fs::remove_file(&tmp);
    match linked {
        Ok(()) => {
            if sync_dir_flag {
                sync_dir(parent_of(path)?)?;
            }
            Ok(true)
        }
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Ok(false),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};

    #[test]
    fn atomic_writes_replace_or_refuse() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("t.json");
        write_atomic_path(&target, b"one", 0o600, true).unwrap();
        write_atomic_path(&target, b"two", 0o600, true).unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"two");
        assert_eq!(
            fs::metadata(&target).unwrap().permissions().mode() & 0o777,
            0o600
        );

        assert!(!write_atomic_if_absent_path(&target, b"three", 0o644, true).unwrap());
        assert_eq!(fs::read(&target).unwrap(), b"two");
        let fresh = dir.path().join("fresh");
        assert!(write_atomic_if_absent_path(&fresh, b"x", 0o644, true).unwrap());

        let victim = dir.path().join("victim");
        fs::write(&victim, b"keep").unwrap();
        let link = dir.path().join("link");
        symlink(&victim, &link).unwrap();
        assert!(write_atomic_path(&link, b"evil", 0o600, false).is_err());
        assert!(!write_atomic_if_absent_path(&link, b"evil", 0o600, false).unwrap());
        assert_eq!(fs::read(&victim).unwrap(), b"keep");

        let leftovers: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().contains(".tmp."))
            .collect();
        assert!(leftovers.is_empty());

        // Descriptor-relative atomic write + overwrite check.
        let dir_fd = crate::io::open_dir_nofollow(dir.path()).unwrap();
        write_atomic_at(&dir_fd, "at.json", b"v1", 0o600, true).unwrap();
        assert!(!write_atomic_if_absent_at(&dir_fd, "at.json", b"v2", 0o600, true).unwrap());
        let (_f, meta) = open_regular_at(&dir_fd, "at.json").unwrap();
        assert_eq!(meta.size(), 2);
    }
}
