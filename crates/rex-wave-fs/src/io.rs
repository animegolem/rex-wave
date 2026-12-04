use rustix::fs::OFlags;
use rustix::io::Errno;
use std::fs::{self, File, Metadata, OpenOptions, Permissions};
use std::io::{self, Read};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

/// Flags for every handle this crate opens by name: never follow a symlink
/// at the leaf, and never block on opening a FIFO a hostile peer planted.
#[allow(clippy::unnecessary_cast)]
pub(crate) const NOFOLLOW: i32 =
    (OFlags::NOFOLLOW.bits() | OFlags::NONBLOCK.bits() | OFlags::CLOEXEC.bits()) as i32;

#[allow(clippy::unnecessary_cast)]
pub(crate) const O_DIRECTORY: i32 = OFlags::DIRECTORY.bits() as i32;

/// True when `err` is the refusal an `O_NOFOLLOW` open returns for a
/// symlink leaf (`ELOOP`; `EMLINK` on some BSDs).
pub(crate) fn is_symlink_refusal(err: &io::Error) -> bool {
    err.raw_os_error()
        .map(Errno::from_raw_os_error)
        .is_some_and(|e| e == Errno::LOOP || e == Errno::MLINK)
}

pub(crate) fn is_errno(err: &io::Error, target: Errno) -> bool {
    err.raw_os_error()
        .map(Errno::from_raw_os_error)
        .is_some_and(|e| e == target)
}

pub(crate) fn opened(path: &Path, err: io::Error) -> io::Error {
    if is_symlink_refusal(&err) {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("refusing to follow symlink {}", path.display()),
        )
    } else {
        err
    }
}

pub(crate) fn not_regular(path: &Path) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        format!("{} is not a regular file", path.display()),
    )
}

pub(crate) fn parent_of(path: &Path) -> io::Result<&Path> {
    match path.parent() {
        Some(p) if p.as_os_str().is_empty() => Ok(Path::new(".")),
        Some(p) => Ok(p),
        None => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{} has no parent directory", path.display()),
        )),
    }
}

/// The real, symlink-free absolute location of an existing `path`.
pub(crate) fn real_path(path: &Path) -> io::Result<PathBuf> {
    fs::canonicalize(path)
}

/// Open `path` read-only without following a symlink at the leaf, then
/// judge the opened handle (`fstat`), so nothing can swap the file between
/// the check and the read.
pub fn open_regular_nofollow(path: &Path) -> io::Result<(File, Metadata)> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(NOFOLLOW)
        .open(path)
        .map_err(|e| opened(path, e))?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(not_regular(path));
    }
    Ok((file, meta))
}

/// Read a regular file of at most `max_bytes` through an `O_NOFOLLOW`
/// handle. A larger file is `InvalidData`, never a silent truncation.
pub fn read_regular_bounded(path: &Path, max_bytes: u64) -> io::Result<Vec<u8>> {
    let (file, meta) = open_regular_nofollow(path)?;
    read_open_bounded(path, file, &meta, max_bytes)
}

/// [`read_regular_bounded`] for a secret: also refuses (`PermissionDenied`)
/// a file whose handle shows any group or other permission bit, or another
/// owner than `expected_uid`.
pub fn read_private_regular(
    path: &Path,
    expected_uid: Option<u32>,
    max_bytes: u64,
) -> io::Result<Vec<u8>> {
    let (file, meta) = open_regular_nofollow(path)?;
    if let Some(uid) = expected_uid
        && meta.uid() != uid
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("{} is owned by another uid", path.display()),
        ));
    }
    if meta.permissions().mode() & 0o077 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("{} must be mode 0600", path.display()),
        ));
    }
    read_open_bounded(path, file, &meta, max_bytes)
}

/// `(dev, ino)` identity of an opened file handle.
pub type FileId = (u64, u64);

pub fn file_id(meta: &Metadata) -> FileId {
    (meta.dev(), meta.ino())
}

/// Read at most `max_bytes` from an already-opened handle.
pub fn read_open_bounded(
    path: &Path,
    mut file: File,
    meta: &Metadata,
    max_bytes: u64,
) -> io::Result<Vec<u8>> {
    let too_big = || {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{} is larger than {max_bytes} bytes", path.display()),
        )
    };
    if meta.is_file() && meta.len() > max_bytes {
        return Err(too_big());
    }
    let cap = if meta.is_file() {
        usize::try_from(meta.len().min(max_bytes)).unwrap_or(0)
    } else {
        0
    };
    let mut buf = Vec::with_capacity(cap);
    if max_bytes == u64::MAX {
        file.read_to_end(&mut buf)?;
    } else {
        file.take(max_bytes + 1).read_to_end(&mut buf)?;
        if buf.len() as u64 > max_bytes {
            return Err(too_big());
        }
    }
    Ok(buf)
}

/// [`read_regular_bounded`], decoded as UTF-8 (`InvalidData` otherwise).
pub fn read_regular_string(path: &Path, max_bytes: u64) -> io::Result<String> {
    let bytes = read_regular_bounded(path, max_bytes)?;
    String::from_utf8(bytes).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{} is not UTF-8", path.display()),
        )
    })
}

/// Bounded read for an operator-chosen CLI input path: follows symlinks and
/// accepts pipes, process substitution, and `/dev/stdin`, while refusing
/// directories and inputs larger than `max_bytes`.
pub fn read_input_bounded(path: &Path, max_bytes: u64) -> io::Result<Vec<u8>> {
    let file = File::open(path)?;
    let meta = file.metadata()?;
    if meta.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{} is a directory", path.display()),
        ));
    }
    read_open_bounded(path, file, &meta, max_bytes)
}

/// [`read_input_bounded`], decoded as UTF-8 (`InvalidData` otherwise).
pub fn read_input_string(path: &Path, max_bytes: u64) -> io::Result<String> {
    let bytes = read_input_bounded(path, max_bytes)?;
    String::from_utf8(bytes).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{} is not UTF-8", path.display()),
        )
    })
}

/// Open (creating with `mode` when absent) `path` for appending without
/// following a symlink at the leaf, and refuse a handle that is not a
/// regular file.
pub fn open_append_nofollow(path: &Path, mode: u32) -> io::Result<(File, Metadata)> {
    let file = OpenOptions::new()
        .append(true)
        .create(true)
        .mode(mode)
        .custom_flags(NOFOLLOW)
        .open(path)
        .map_err(|e| opened(path, e))?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(not_regular(path));
    }
    Ok((file, meta))
}

/// Open (creating with `mode` when absent) `path` for both initial bounded
/// reading and subsequent appending without following a symlink at the leaf.
pub fn open_rw_append_nofollow(path: &Path, mode: u32) -> io::Result<(File, Metadata)> {
    let file = OpenOptions::new()
        .read(true)
        .append(true)
        .create(true)
        .mode(mode)
        .custom_flags(NOFOLLOW)
        .open(path)
        .map_err(|e| opened(path, e))?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(not_regular(path));
    }
    Ok((file, meta))
}

/// Verify that `path` still names the exact regular file `expected` without
/// following a symlink at `path`.
pub fn verify_same_regular_nofollow(path: &Path, expected: FileId) -> io::Result<()> {
    let (_file, meta) = open_regular_nofollow(path)?;
    if file_id(&meta) != expected {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{} was replaced underneath watcher", path.display()),
        ));
    }
    Ok(())
}

/// Open (creating if absent) a private `0600` advisory lock file without
/// following a symlink at `path`.
pub fn open_lock_nofollow(path: &Path) -> io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(NOFOLLOW)
        .open(path)
        .map_err(|e| opened(path, e))?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(not_regular(path));
    }
    file.set_permissions(Permissions::from_mode(0o600))?;
    Ok(file)
}

/// Acquire an exclusive advisory `flock` on an already-opened lock file handle.
pub fn lock_exclusive_blocking(file: &File) -> io::Result<()> {
    rustix::fs::flock(file, rustix::fs::FlockOperation::LockExclusive).map_err(io::Error::from)
}

/// Open the directory at `path` (`O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC`)
/// and return its open handle after verifying `fstat` reports a directory.
pub fn open_dir_nofollow(path: &Path) -> io::Result<File> {
    let not_dir = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{} is not a real directory", path.display()),
        )
    };
    let dir = OpenOptions::new()
        .read(true)
        .custom_flags(NOFOLLOW | O_DIRECTORY)
        .open(path)
        .map_err(|e| {
            if is_symlink_refusal(&e) || is_errno(&e, Errno::NOTDIR) {
                not_dir()
            } else {
                e
            }
        })?;
    if !dir.metadata()?.is_dir() {
        return Err(not_dir());
    }
    Ok(dir)
}

/// Open the directory at `path` without following a symlink there and
/// return its metadata from the handle: for permission and owner checks.
pub fn dir_metadata_nofollow(path: &Path) -> io::Result<Metadata> {
    open_dir_nofollow(path)?.metadata()
}

/// Create `dir` (and missing parents) with mode `0700` when absent, then open
/// `dir` with `O_DIRECTORY | O_NOFOLLOW` and `fchmod` the opened handle to
/// `0700` so a symlink at `dir` is refused rather than followed.
pub fn ensure_private_dir(dir: &Path) -> io::Result<()> {
    create_missing_private_dir(dir)?;
    let handle = open_dir_nofollow(dir)?;
    handle.set_permissions(Permissions::from_mode(0o700))
}

/// Create `path` (and any missing ancestors) with mode `0700` when `path` does
/// not exist yet, without altering permissions of any pre-existing directory.
pub fn create_missing_private_dir(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::DirBuilderExt as _;
    if entry_kind(path)? == EntryKind::Missing {
        match fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(path)
        {
            Ok(()) => {}
            Err(e)
                if e.kind() == io::ErrorKind::AlreadyExists
                    && entry_kind(path)? == EntryKind::Dir => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// `fsync` a directory so a rename or link inside it survives a crash.
pub fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// What sits at `path` itself, a symlink never followed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntryKind {
    Missing,
    File,
    Dir,
    Symlink,
    Other,
}

/// Classify the entry at `path` without following a symlink there. Use it
/// for presence checks (lock files are dangling symlinks); never to decide
/// whether a later open is safe — open the handle and judge that instead.
pub fn entry_kind(path: &Path) -> io::Result<EntryKind> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            let ft = meta.file_type();
            Ok(if ft.is_symlink() {
                EntryKind::Symlink
            } else if ft.is_file() {
                EntryKind::File
            } else if ft.is_dir() {
                EntryKind::Dir
            } else {
                EntryKind::Other
            })
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(EntryKind::Missing),
        Err(e) => Err(e),
    }
}

/// True when anything — a dangling symlink included — exists at `path`.
pub fn entry_exists(path: &Path) -> bool {
    !matches!(entry_kind(path), Ok(EntryKind::Missing) | Err(_))
}

/// The owner uid of the Unix socket at `path`, refusing anything else
/// (sockets cannot be opened, so this is the one `lstat`-based judgment).
pub fn socket_owner_uid(path: &Path) -> io::Result<u32> {
    use std::os::unix::fs::FileTypeExt as _;
    let meta = fs::symlink_metadata(path)?;
    if !meta.file_type().is_socket() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{} is not a socket", path.display()),
        ));
    }
    Ok(meta.uid())
}

/// Derive the current process's effective Unix uid directly via `geteuid()`,
/// independent of any replaceable filesystem entry or `TMPDIR`.
pub fn current_process_uid() -> io::Result<u32> {
    Ok(rustix::process::geteuid().as_raw())
}

/// Detaches a single-threaded daemon process into a new POSIX session (`setsid`)
/// with no controlling terminal so closing the launching TUI's terminal/PTY
/// never delivers `SIGHUP` or job-control signals to the background daemon.
pub fn detach_session() -> io::Result<()> {
    rustix::process::setsid()
        .map(|_sid| ())
        .map_err(io::Error::from)
}

/// Reads at most `max_tail_bytes` from the end of `path` (`O_NOFOLLOW`), clamped
/// to bytes written at or after `start_offset`.
pub fn read_regular_tail(
    path: &Path,
    start_offset: u64,
    max_tail_bytes: usize,
) -> io::Result<Vec<u8>> {
    use std::io::{Seek as _, SeekFrom};

    let (mut file, meta) = open_regular_nofollow(path)?;
    let len = meta.len();
    let tail_floor = len.saturating_sub(max_tail_bytes as u64);
    let from = if start_offset <= len {
        start_offset.max(tail_floor)
    } else {
        tail_floor
    };
    file.seek(SeekFrom::Start(from))?;
    let mut buf = Vec::with_capacity(max_tail_bytes.min(8192));
    file.take(max_tail_bytes as u64).read_to_end(&mut buf)?;
    Ok(buf)
}

/// Opens `<state_dir>/<file_name>` (`0600`, `O_WRONLY | O_APPEND`) anchored to
/// a verified private directory descriptor (`O_DIRECTORY | O_NOFOLLOW`),
/// rotating `<file_name>` to `<file_name>.1` when its size reaches `max_bytes`.
///
/// Refuses symlink directories, directories not owned by `geteuid()` or
/// writable by group/others (`mode & 0o022 != 0`), symlink or non-regular log
/// entries, foreign-owned files, and hard-linked files (`nlink != 1`).
pub fn open_verified_private_log(
    state_dir: &Path,
    file_name: &str,
    max_bytes: u64,
) -> io::Result<File> {
    use rustix::fs::{
        AtFlags, FileType, Mode, RawMode, fcntl_getfl, fcntl_setfl, openat, renameat, statat,
    };

    crate::at::validate_at_leaf_name(file_name)?;
    let euid = current_process_uid()?;
    create_missing_private_dir(state_dir)
        .map_err(|e| io::Error::new(e.kind(), format!("create state dir: {e}")))?;
    let dir_fd = open_dir_nofollow(state_dir)
        .map_err(|e| io::Error::new(e.kind(), format!("open state dir: {e}")))?;
    let dir_meta = dir_fd.metadata()?;
    if dir_meta.uid() != euid {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "state directory {} is owned by uid {}, expected {euid}",
                state_dir.display(),
                dir_meta.uid()
            ),
        ));
    }
    let dir_mode = dir_meta.permissions().mode() & 0o777;
    if (dir_mode & 0o022) != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "state directory {} is group- or world-writable (mode {:04o})",
                state_dir.display(),
                dir_mode
            ),
        ));
    }

    match statat(&dir_fd, file_name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(st) => {
            #[allow(clippy::unnecessary_cast)]
            let ft = FileType::from_raw_mode(st.st_mode as RawMode);
            if ft != FileType::RegularFile {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "refusing non-regular or symlink log entry {}/{file_name}",
                        state_dir.display()
                    ),
                ));
            }
            if st.st_uid != euid {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!(
                        "log file {}/{file_name} is owned by uid {}, expected {euid}",
                        state_dir.display(),
                        st.st_uid
                    ),
                ));
            }
            #[allow(clippy::unnecessary_cast)]
            let nlink = st.st_nlink as u64;
            if nlink != 1 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "refusing hard-linked log file {}/{file_name} (nlink={nlink})",
                        state_dir.display()
                    ),
                ));
            }
            #[allow(clippy::unnecessary_cast)]
            let cur_size = st.st_size.max(0) as u64;
            if max_bytes > 0 && cur_size >= max_bytes {
                let rotated = format!("{file_name}.1");
                crate::at::validate_at_leaf_name(&rotated)?;
                match statat(&dir_fd, &rotated, AtFlags::SYMLINK_NOFOLLOW) {
                    Ok(rot_st) => {
                        #[allow(clippy::unnecessary_cast)]
                        let rot_ft = FileType::from_raw_mode(rot_st.st_mode as RawMode);
                        #[allow(clippy::unnecessary_cast)]
                        let rot_nlink = rot_st.st_nlink as u64;
                        if rot_ft != FileType::RegularFile
                            || rot_st.st_uid != euid
                            || rot_nlink != 1
                        {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidInput,
                                format!(
                                    "refusing unsafe rotated log target {}/{rotated}",
                                    state_dir.display()
                                ),
                            ));
                        }
                    }
                    Err(Errno::NOENT) => {}
                    Err(e) => return Err(io::Error::from(e)),
                }
                renameat(&dir_fd, file_name, &dir_fd, &rotated).map_err(io::Error::from)?;
            }
        }
        Err(Errno::NOENT) => {}
        Err(e) => return Err(io::Error::from(e)),
    }

    let flags = OFlags::WRONLY
        | OFlags::APPEND
        | OFlags::CREATE
        | OFlags::NOFOLLOW
        | OFlags::NONBLOCK
        | OFlags::CLOEXEC;
    #[allow(clippy::unnecessary_cast)]
    let raw_mode = 0o600 as RawMode;
    let mut open_attempt = 0u8;
    let fd = loop {
        match openat(&dir_fd, file_name, flags, Mode::from_raw_mode(raw_mode)) {
            Ok(fd) => break fd,
            // On macOS/APFS (`vn_open_auth`), concurrent `openat(..., O_CREAT | O_NOFOLLOW)`
            // against a newly created file can transiently lose a VFS lookup race with ENOENT.
            Err(Errno::NOENT) if open_attempt < 4 => {
                open_attempt += 1;
                continue;
            }
            Err(e) if e == Errno::LOOP || e == Errno::MLINK => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "refusing to follow symlink {}/{file_name}",
                        state_dir.display()
                    ),
                ));
            }
            Err(e) => return Err(io::Error::from(e)),
        }
    };
    let file = File::from(fd);
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{}/{file_name} is not a regular file", state_dir.display()),
        ));
    }
    if meta.uid() != euid {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "{}/{file_name} is owned by uid {}, expected {euid}",
                state_dir.display(),
                meta.uid()
            ),
        ));
    }
    if meta.nlink() != 1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "refusing hard-linked log file {}/{file_name} (nlink={})",
                state_dir.display(),
                meta.nlink()
            ),
        ));
    }
    if (meta.permissions().mode() & 0o777) != 0o600 {
        file.set_permissions(Permissions::from_mode(0o600))?;
    }
    if let Ok(cur_fl) = fcntl_getfl(&file)
        && cur_fl.contains(OFlags::NONBLOCK)
    {
        let _ = fcntl_setfl(&file, cur_fl & !OFlags::NONBLOCK);
    }
    Ok(file)
}

/// Clause B-4: true when `name` is an Emacs lock (`.#*`), autosave (`#*#`),
/// or backup (`*~`) file that should be ignored during directory scans.
pub fn is_emacs_lock_or_autosave(name: &str) -> bool {
    name.starts_with(".#") || (name.starts_with('#') && name.ends_with('#')) || name.ends_with('~')
}

/// Clause B-4: path of the Emacs interlock symlink `.#<file>` beside `path`.
pub fn emacs_lock_path(path: &Path) -> Option<PathBuf> {
    let fname = path.file_name()?.to_str()?;
    let mut lock_name = String::with_capacity(fname.len() + 2);
    lock_name.push_str(".#");
    lock_name.push_str(fname);
    Some(match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p.join(lock_name),
        _ => PathBuf::from(lock_name),
    })
}

/// Clause B-4: true when an Emacs interlock symlink `.#<file>` exists beside `path`
/// (including dangling symlinks, which is how Emacs stores lock targets).
pub fn has_emacs_lock(path: &Path) -> bool {
    emacs_lock_path(path).is_some_and(|p| entry_exists(&p))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    fn tmp() -> tempfile::TempDir {
        tempfile::tempdir().unwrap()
    }

    #[test]
    fn bounded_read_refuses_symlink_oversize_and_non_regular() {
        let dir = tmp();
        let file = dir.path().join("f");
        fs::write(&file, b"hello").unwrap();
        assert_eq!(read_regular_bounded(&file, 5).unwrap(), b"hello");
        let big = read_regular_bounded(&file, 4).unwrap_err();
        assert_eq!(big.kind(), io::ErrorKind::InvalidData);

        let link = dir.path().join("l");
        symlink(&file, &link).unwrap();
        let err = read_regular_bounded(&link, 64).unwrap_err();
        assert!(err.to_string().contains("symlink"), "{err}");

        let err = read_regular_bounded(dir.path(), 64).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

        fs::write(&file, [0xff, 0xfe]).unwrap();
        assert_eq!(
            read_regular_string(&file, 64).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[test]
    fn fifo_is_refused_without_blocking() {
        let dir = tmp();
        let fifo = dir.path().join("p");
        {
            let _fork_guard = crate::TEST_FORK_LOCK
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let status = std::process::Command::new("mkfifo")
                .arg(&fifo)
                .status()
                .unwrap();
            assert!(status.success());
        }
        assert_eq!(
            read_regular_bounded(&fifo, 64).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[test]
    fn append_refuses_symlink_and_creates_with_mode() {
        use std::io::Write as _;
        let dir = tmp();
        let log = dir.path().join("log");
        let (mut f, meta) = open_append_nofollow(&log, 0o600).unwrap();
        f.write_all(b"a").unwrap();
        assert_eq!(meta.permissions().mode() & 0o777, 0o600);

        let victim = dir.path().join("victim");
        fs::write(&victim, b"keep").unwrap();
        let link = dir.path().join("link");
        symlink(&victim, &link).unwrap();
        assert!(open_append_nofollow(&link, 0o600).is_err());
        assert_eq!(fs::read(&victim).unwrap(), b"keep");
    }

    #[test]
    fn entry_kind_and_emacs_lock_see_dangling_symlinks() {
        let dir = tmp();
        let target = dir.path().join("board.org");
        fs::write(&target, b"").unwrap();
        assert!(!has_emacs_lock(&target));

        let lock = dir.path().join(".#board.org");
        symlink("user@host.1:2", &lock).unwrap();
        assert_eq!(entry_kind(&lock).unwrap(), EntryKind::Symlink);
        assert!(entry_exists(&lock));
        assert!(has_emacs_lock(&target));
        assert!(is_emacs_lock_or_autosave(".#board.org"));
        assert!(is_emacs_lock_or_autosave("#board.org#"));
        assert!(is_emacs_lock_or_autosave("board.org~"));
        assert!(!is_emacs_lock_or_autosave("board.org"));
        assert!(!entry_exists(&dir.path().join("none")));

        assert!(dir_metadata_nofollow(dir.path()).is_ok());
        let dlink = dir.path().join("dl");
        symlink(dir.path(), &dlink).unwrap();
        let plain = dir.path().join("plain");
        fs::write(&plain, b"").unwrap();
        for not_dir in [&dlink, &plain] {
            assert_eq!(
                dir_metadata_nofollow(not_dir).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
            assert_eq!(
                ensure_private_dir(not_dir).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
        }
        let victim_dir = dir.path().join("victim-dir");
        fs::create_dir(&victim_dir).unwrap();
        fs::set_permissions(&victim_dir, Permissions::from_mode(0o755)).unwrap();
        let victim_link = dir.path().join("victim-link");
        symlink(&victim_dir, &victim_link).unwrap();
        assert!(ensure_private_dir(&victim_link).is_err());
        assert_eq!(
            fs::metadata(&victim_dir).unwrap().permissions().mode() & 0o777,
            0o755,
            "ensure_private_dir must never chmod through a symlink"
        );
    }

    #[test]
    fn verified_private_log_enforces_mode_rotates_and_refuses_symlinks_or_hardlinks() {
        use std::io::Write as _;
        let dir = tmp();
        let state = dir.path().join("state");

        let mut f = open_verified_private_log(&state, "daemon.log", 16).unwrap();
        f.write_all(b"0123456789abcdef\n").unwrap();
        drop(f);
        assert_eq!(
            fs::symlink_metadata(state.join("daemon.log"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );

        // Next open exceeds 16 bytes -> rotates to daemon.log.1 and opens fresh daemon.log.
        let mut f2 = open_verified_private_log(&state, "daemon.log", 16).unwrap();
        f2.write_all(b"fresh\n").unwrap();
        drop(f2);
        assert_eq!(
            fs::read(state.join("daemon.log.1")).unwrap(),
            b"0123456789abcdef\n"
        );
        assert_eq!(fs::read(state.join("daemon.log")).unwrap(), b"fresh\n");

        // Refuse hard-linked log file.
        let hard = state.join("hardlink.txt");
        fs::hard_link(state.join("daemon.log"), &hard).unwrap();
        assert!(open_verified_private_log(&state, "daemon.log", 16).is_err());
        fs::remove_file(&hard).unwrap();

        // Refuse symlink leaf.
        fs::remove_file(state.join("daemon.log")).unwrap();
        let victim = dir.path().join("victim");
        fs::write(&victim, b"untouched").unwrap();
        symlink(&victim, state.join("daemon.log")).unwrap();
        assert!(open_verified_private_log(&state, "daemon.log", 16).is_err());
        assert_eq!(fs::read(&victim).unwrap(), b"untouched");
        fs::remove_file(state.join("daemon.log")).unwrap();

        // Refuse group-writable state directory.
        fs::set_permissions(&state, Permissions::from_mode(0o775)).unwrap();
        assert!(open_verified_private_log(&state, "daemon.log", 16).is_err());
    }
}
