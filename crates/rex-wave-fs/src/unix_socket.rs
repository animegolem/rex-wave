use crate::at::{MAX_TEMP_ATTEMPTS, TEMP_NONCE};
use crate::io::{
    EntryKind, create_missing_private_dir, current_process_uid, entry_kind, is_errno,
    open_dir_nofollow, parent_of,
};
use rustix::fs::{
    AtFlags, FileType, Mode, OFlags, chmodat, fchmod, linkat, mkdirat, openat, statat, unlinkat,
};
use rustix::io::Errno;
use std::fs::{self, File};
use std::io;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::Ordering;

#[allow(clippy::unnecessary_cast)]
pub(crate) fn stat_file_id(st: &rustix::fs::Stat) -> (u64, u64) {
    (st.st_dev as u64, st.st_ino as u64)
}

fn next_stage_token_128() -> u128 {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher as _, Hasher as _};

    let n = TEMP_NONCE.fetch_add(1, Ordering::Relaxed);
    let mut h1 = RandomState::new().build_hasher();
    h1.write_u32(std::process::id());
    h1.write_u64(n);
    let mut h2 = RandomState::new().build_hasher();
    h2.write_u64(n.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    (u128::from(h1.finish()) << 64) | u128::from(h2.finish())
}

/// Private `0700` temporary staging subdirectory anchored to `host_dir` that
/// cleans up `child_name` and removes itself on drop.
pub(crate) struct OwnedSubdir {
    host_dir: File,
    pub(crate) name: String,
    dir: File,
    child_name: String,
}

impl OwnedSubdir {
    pub(crate) fn create(
        host_dir: File,
        prefix: &str,
        hex_chars: usize,
        uid: u32,
        child_name: impl Into<String>,
    ) -> io::Result<Self> {
        let mut created_name: Option<String> = None;
        for _ in 0..MAX_TEMP_ATTEMPTS {
            let tok = format!("{:032x}", next_stage_token_128());
            let candidate = format!("{prefix}{}", &tok[..hex_chars.min(32)]);
            match mkdirat(&host_dir, &candidate, Mode::from_raw_mode(0o700)) {
                Ok(()) => {
                    created_name = Some(candidate);
                    break;
                }
                Err(Errno::EXIST) => continue,
                Err(e) => return Err(io::Error::from(e)),
            }
        }
        let name = created_name.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::AlreadyExists,
                "exhausted temporary staging directory names",
            )
        })?;

        let open_and_verify = || -> io::Result<File> {
            let fd = openat(
                &host_dir,
                &name,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .map_err(io::Error::from)?;
            let dir = File::from(fd);
            fchmod(&dir, Mode::from_raw_mode(0o700)).map_err(io::Error::from)?;
            let meta = dir.metadata()?;
            if !meta.is_dir() || meta.uid() != uid || (meta.permissions().mode() & 0o777 != 0o700) {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "staging directory failed ownership or 0700 mode check",
                ));
            }
            Ok(dir)
        };

        let dir = match open_and_verify() {
            Ok(d) => d,
            Err(e) => {
                let _ = unlinkat(&host_dir, &name, AtFlags::REMOVEDIR);
                return Err(e);
            }
        };

        Ok(Self {
            host_dir,
            name,
            dir,
            child_name: child_name.into(),
        })
    }

    pub(crate) fn dir(&self) -> &File {
        &self.dir
    }
}

impl Drop for OwnedSubdir {
    fn drop(&mut self) {
        let _ = unlinkat(&self.dir, &self.child_name, AtFlags::empty());
        let _ = unlinkat(&self.host_dir, &self.name, AtFlags::REMOVEDIR);
    }
}

/// Descriptor-pinned parent directory and exclusive startup lock for safe
/// Unix-domain socket setup. Consumed by [`Self::bind`] to produce a
/// [`BoundUnixSocket`] RAII cleanup guard.
pub struct PreparedUnixSocket {
    parent_dir: File,
    lock_file: File,
    file_name: std::ffi::OsString,
    uid: u32,
}

/// RAII guard for a Unix-domain socket published by [`PreparedUnixSocket::bind`].
/// Drops the exclusive startup lock and unlinks the socket (only if the inode
/// still matches) when dropped, unless [`Self::disarm`] is called.
pub struct BoundUnixSocket {
    parent_dir: File,
    _lock_file: File,
    file_name: std::ffi::OsString,
    uid: u32,
    bound_id: (u64, u64),
    armed: bool,
}

impl Drop for BoundUnixSocket {
    fn drop(&mut self) {
        if self.armed {
            let _ = self.cleanup_bound();
        }
    }
}

impl BoundUnixSocket {
    pub fn uid(&self) -> u32 {
        self.uid
    }

    /// Detach this guard without unlinking the bound socket on drop.
    pub fn disarm(mut self) {
        self.armed = false;
    }

    /// Remove the bound socket from the held `parent_dir`, acting only if the
    /// entry still matches the bound socket inode. Idempotent once removed.
    pub fn cleanup_bound(&self) -> io::Result<()> {
        match statat(&self.parent_dir, &self.file_name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(st)
                if FileType::from_raw_mode(st.st_mode) == FileType::Socket
                    && stat_file_id(&st) == self.bound_id =>
            {
                match unlinkat(&self.parent_dir, &self.file_name, AtFlags::empty()) {
                    Ok(()) | Err(Errno::NOENT) => Ok(()),
                    Err(e) => Err(io::Error::from(e)),
                }
            }
            Ok(_) | Err(Errno::NOENT) => Ok(()),
            Err(e) => Err(io::Error::from(e)),
        }
    }
}

impl PreparedUnixSocket {
    pub fn uid(&self) -> u32 {
        self.uid
    }

    /// Unlink any stale socket, stage a new listening socket inside a private
    /// `0700` subdirectory on the destination filesystem, tighten its mode to
    /// `0600` before publication, link it into `self.parent_dir`, and return
    /// `(UnixListener, BoundUnixSocket)`.
    pub fn bind(
        self,
        display_path: &Path,
    ) -> io::Result<(std::os::unix::net::UnixListener, BoundUnixSocket)> {
        self.unlink_stale(display_path)?;

        let stage = BindStage::create(&self.parent_dir, self.uid, display_path)?;
        let listener = std::os::unix::net::UnixListener::bind(&stage.bind_addr)?;
        chmod_socket_nofollow(
            stage.dir(),
            std::ffi::OsStr::new("s"),
            self.uid,
            display_path,
        )?;
        let staged_st =
            statat(stage.dir(), "s", AtFlags::SYMLINK_NOFOLLOW).map_err(io::Error::from)?;
        if FileType::from_raw_mode(staged_st.st_mode) != FileType::Socket
            || staged_st.st_uid != self.uid
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "staged socket for {} failed type or uid check",
                    display_path.display()
                ),
            ));
        }
        let id = stat_file_id(&staged_st);

        match linkat(
            stage.dir(),
            "s",
            &self.parent_dir,
            &self.file_name,
            AtFlags::empty(),
        ) {
            Ok(()) => {}
            Err(Errno::EXIST) => {
                return Err(io::Error::new(
                    io::ErrorKind::AddrInUse,
                    format!("socket {} already exists", display_path.display()),
                ));
            }
            Err(e) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "refusing to bind socket {}: cannot publish into held directory ({e})",
                        display_path.display()
                    ),
                ));
            }
        }

        let bound = BoundUnixSocket {
            parent_dir: self.parent_dir,
            _lock_file: self.lock_file,
            file_name: self.file_name,
            uid: self.uid,
            bound_id: id,
            armed: true,
        };
        Ok((listener, bound))
    }

    pub fn unlink_stale(&self, display_path: &Path) -> io::Result<()> {
        match statat(&self.parent_dir, &self.file_name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(st) => {
                if FileType::from_raw_mode(st.st_mode) != FileType::Socket {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!(
                            "refusing to unlink non-socket entry at {}",
                            display_path.display()
                        ),
                    ));
                }
                if st.st_uid != self.uid {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!(
                            "refusing to unlink socket {} owned by another uid",
                            display_path.display()
                        ),
                    ));
                }
                if probe_socket_is_stale(&self.parent_dir, &self.file_name, self.uid, display_path)?
                {
                    unlinkat(&self.parent_dir, &self.file_name, AtFlags::empty())
                        .map_err(io::Error::from)?;
                }
            }
            Err(Errno::NOENT) => {}
            Err(e) => return Err(io::Error::from(e)),
        }
        Ok(())
    }
}

fn chmod_socket_nofollow(
    dir: &File,
    name: &std::ffi::OsStr,
    uid: u32,
    display_path: &Path,
) -> io::Result<()> {
    let st = statat(dir, name, AtFlags::SYMLINK_NOFOLLOW).map_err(io::Error::from)?;
    if FileType::from_raw_mode(st.st_mode) != FileType::Socket {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{} is not a socket", display_path.display()),
        ));
    }
    if st.st_uid != uid {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("{} is owned by another uid", display_path.display()),
        ));
    }
    match chmodat(
        dir,
        name,
        Mode::from_raw_mode(0o600),
        AtFlags::SYMLINK_NOFOLLOW,
    ) {
        Ok(()) => Ok(()),
        Err(e) if e == Errno::OPNOTSUPP || e == Errno::NOSYS || e == Errno::INVAL => {
            chmodat(dir, name, Mode::from_raw_mode(0o600), AtFlags::empty())
                .map_err(io::Error::from)
        }
        Err(e) => Err(io::Error::from(e)),
    }
}

#[cfg(target_os = "linux")]
fn proc_fd_stage_sock_path(stage_dir: &File) -> Option<PathBuf> {
    use std::os::fd::AsRawFd as _;
    use std::os::unix::net::SocketAddr;

    let fd_dir = PathBuf::from(format!("/proc/self/fd/{}", stage_dir.as_raw_fd()));
    let (Ok(stage_meta), Ok(fd_meta)) = (stage_dir.metadata(), fs::metadata(&fd_dir)) else {
        return None;
    };
    if (stage_meta.dev(), stage_meta.ino()) != (fd_meta.dev(), fd_meta.ino()) {
        return None;
    }
    let target = fd_dir.join("s");
    SocketAddr::from_pathname(&target).ok()?;
    Some(target)
}

fn proc_fd_dir_usable(dir: &File) -> bool {
    #[cfg(target_os = "linux")]
    {
        proc_fd_stage_sock_path(dir).is_some()
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = dir;
        false
    }
}

fn proc_fd_ancestor_usable(anc: &Path) -> bool {
    #[cfg(target_os = "linux")]
    {
        use rustix::fs::{fstat, open};
        use std::os::fd::AsRawFd as _;
        use std::os::unix::net::SocketAddr;

        let Ok(fd) = open(
            anc,
            OFlags::PATH | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
        ) else {
            return false;
        };
        let Ok(anc_st) = fstat(&fd) else {
            return false;
        };
        let fd_dir = PathBuf::from(format!("/proc/self/fd/{}", fd.as_raw_fd()));
        let Ok(fd_meta) = fs::metadata(&fd_dir) else {
            return false;
        };
        if stat_file_id(&anc_st) != (fd_meta.dev(), fd_meta.ino()) {
            return false;
        }
        SocketAddr::from_pathname(fd_dir.join("s")).is_ok()
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = anc;
        false
    }
}

fn ensure_same_device_as_verified_tmp(
    dir_meta: &fs::Metadata,
    uid: u32,
    display_path: &Path,
) -> io::Result<(File, PathBuf)> {
    let (tmp_dir, tmp_path) = open_verified_sticky_tmp_root(uid).map_err(|e| {
        io::Error::new(
            e.kind(),
            format!(
                "socket {}: cannot anchor verified /tmp root ({e})",
                display_path.display()
            ),
        )
    })?;
    let tmp_meta = tmp_dir.metadata()?;
    if dir_meta.dev() != tmp_meta.dev() {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!(
                "refusing to bind Unix socket {}: cross-filesystem socket staging cannot be anchored without /proc/self/fd",
                display_path.display()
            ),
        ));
    }
    Ok((tmp_dir, tmp_path))
}

struct BindStage {
    stage: OwnedSubdir,
    bind_addr: PathBuf,
}

impl BindStage {
    fn create(parent_dir: &File, uid: u32, display_path: &Path) -> io::Result<Self> {
        #[cfg(target_os = "linux")]
        if proc_fd_dir_usable(parent_dir) {
            let dest_stage = OwnedSubdir::create(parent_dir.try_clone()?, ".s", 16, uid, "s")?;
            if let Some(fd_sock) = proc_fd_stage_sock_path(dest_stage.dir()) {
                return Ok(Self {
                    stage: dest_stage,
                    bind_addr: fd_sock,
                });
            }
        }

        let parent_meta = parent_dir.metadata()?;
        let (tmp_dir, tmp_path) =
            ensure_same_device_as_verified_tmp(&parent_meta, uid, display_path)?;
        let tmp_stage = OwnedSubdir::create(tmp_dir, ".b", 32, uid, "s")?;
        let bind_addr = tmp_path.join(&tmp_stage.name).join("s");
        std::os::unix::net::SocketAddr::from_pathname(&bind_addr)?;
        Ok(Self {
            stage: tmp_stage,
            bind_addr,
        })
    }

    fn dir(&self) -> &File {
        self.stage.dir()
    }
}

enum HeldProbeOutcome {
    Listening,
    Stale,
    Gone,
}

pub(crate) fn open_verified_sticky_tmp_root(uid: u32) -> io::Result<(File, PathBuf)> {
    let tmp_root = fs::canonicalize("/tmp")?;
    let mut cur = open_dir_nofollow(Path::new("/"))?;
    let root_meta = cur.metadata()?;
    let root_owner_ok = root_meta.uid() == 0 || (uid == 0 && root_meta.uid() == uid);
    if !root_meta.is_dir() || !root_owner_ok || (root_meta.permissions().mode() & 0o022 != 0) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "root directory / failed ownership or mode verification",
        ));
    }

    let mut built = PathBuf::from("/");
    for comp in tmp_root.components() {
        match comp {
            Component::RootDir => {}
            Component::Normal(seg) => {
                let next_fd = openat(
                    &cur,
                    seg,
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .map_err(io::Error::from)?;
                let next = File::from(next_fd);
                let meta = next.metadata()?;
                let mode = meta.permissions().mode();
                let owner_ok = meta.uid() == 0;
                let mode_ok = (mode & 0o022 == 0) || (mode & 0o1000 != 0);
                if !meta.is_dir() || !owner_ok || !mode_ok {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!(
                            "temporary ancestor {} failed root-ownership or sticky-mode verification",
                            built.join(seg).display()
                        ),
                    ));
                }
                built.push(seg);
                cur = next;
            }
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "unexpected component in canonical /tmp: {}",
                        tmp_root.display()
                    ),
                ));
            }
        }
    }
    Ok((cur, built))
}

fn connect_probe_at(probe_addr: &Path, display_path: &Path) -> io::Result<HeldProbeOutcome> {
    match std::os::unix::net::UnixStream::connect(probe_addr) {
        Ok(_) => Ok(HeldProbeOutcome::Listening),
        Err(e)
            if e.kind() == io::ErrorKind::ConnectionRefused || is_errno(&e, Errno::CONNREFUSED) =>
        {
            Ok(HeldProbeOutcome::Stale)
        }
        Err(e) => Err(io::Error::new(
            e.kind(),
            format!(
                "refusing to unlink socket {} after inconclusive liveness probe: {e}",
                display_path.display()
            ),
        )),
    }
}

fn connect_held_socket(
    parent_dir: &File,
    file_name: &std::ffi::OsStr,
    uid: u32,
    expected_id: (u64, u64),
    display_path: &Path,
) -> io::Result<HeldProbeOutcome> {
    #[cfg(target_os = "linux")]
    {
        let stage = OwnedSubdir::create(parent_dir.try_clone()?, ".p", 16, uid, "s")?;
        if let Some(fd_sock) = proc_fd_stage_sock_path(stage.dir()) {
            match linkat(parent_dir, file_name, stage.dir(), "s", AtFlags::empty()) {
                Ok(()) => {}
                Err(Errno::NOENT) => return Ok(HeldProbeOutcome::Gone),
                Err(e) => {
                    return Err(io::Error::new(
                        io::ErrorKind::AddrInUse,
                        format!(
                            "refusing to unlink socket {}: cannot anchor liveness probe to held directory ({e})",
                            display_path.display()
                        ),
                    ));
                }
            }
            let linked_st =
                statat(stage.dir(), "s", AtFlags::SYMLINK_NOFOLLOW).map_err(io::Error::from)?;
            if stat_file_id(&linked_st) != expected_id {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "refusing to unlink socket {}: socket identity changed while staging probe",
                        display_path.display()
                    ),
                ));
            }
            return connect_probe_at(&fd_sock, display_path);
        }
    }

    let (tmp_dir, tmp_path) = open_verified_sticky_tmp_root(uid).map_err(|e| {
        io::Error::new(
            io::ErrorKind::AddrInUse,
            format!(
                "refusing to unlink socket {}: cannot anchor probe staging root ({e})",
                display_path.display()
            ),
        )
    })?;
    let probe_stage = OwnedSubdir::create(tmp_dir, ".p", 32, uid, "s")?;
    match linkat(
        parent_dir,
        file_name,
        probe_stage.dir(),
        "s",
        AtFlags::empty(),
    ) {
        Ok(()) => {}
        Err(Errno::NOENT) => return Ok(HeldProbeOutcome::Gone),
        Err(e) => {
            return Err(io::Error::new(
                io::ErrorKind::AddrInUse,
                format!(
                    "refusing to unlink pre-existing socket {}: cannot anchor liveness probe across filesystems ({e})",
                    display_path.display()
                ),
            ));
        }
    }

    let linked_st =
        statat(probe_stage.dir(), "s", AtFlags::SYMLINK_NOFOLLOW).map_err(io::Error::from)?;
    if stat_file_id(&linked_st) != expected_id {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "refusing to unlink socket {}: socket identity changed while staging probe",
                display_path.display()
            ),
        ));
    }

    let probe_addr = tmp_path.join(&probe_stage.name).join("s");
    connect_probe_at(&probe_addr, display_path)
}

fn probe_socket_is_stale(
    parent_dir: &File,
    file_name: &std::ffi::OsStr,
    uid: u32,
    display_path: &Path,
) -> io::Result<bool> {
    let st_before = match statat(parent_dir, file_name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(st) => st,
        Err(Errno::NOENT) => return Ok(false),
        Err(e) => return Err(io::Error::from(e)),
    };
    if FileType::from_raw_mode(st_before.st_mode) != FileType::Socket {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "refusing to unlink non-socket entry at {}",
                display_path.display()
            ),
        ));
    }
    if st_before.st_uid != uid {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "refusing to unlink socket {} owned by another uid",
                display_path.display()
            ),
        ));
    }
    let expected_id = stat_file_id(&st_before);

    match connect_held_socket(parent_dir, file_name, uid, expected_id, display_path)? {
        HeldProbeOutcome::Listening => Err(io::Error::new(
            io::ErrorKind::AddrInUse,
            format!(
                "another daemon is already listening on {}",
                display_path.display()
            ),
        )),
        HeldProbeOutcome::Gone => Ok(false),
        HeldProbeOutcome::Stale => match statat(parent_dir, file_name, AtFlags::SYMLINK_NOFOLLOW) {
            Err(Errno::NOENT) => Ok(false),
            Err(e) => Err(io::Error::from(e)),
            Ok(st_after) => {
                if FileType::from_raw_mode(st_after.st_mode) != FileType::Socket
                    || stat_file_id(&st_after) != expected_id
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!(
                            "refusing to unlink socket {}: socket identity changed during probe",
                            display_path.display()
                        ),
                    ));
                }
                Ok(true)
            }
        },
    }
}

/// Validate `path` and its parent directory for a Unix-domain socket without
/// unlinking or binding yet.
pub fn validate_unix_socket_target(path: &Path) -> io::Result<PreparedUnixSocket> {
    let uid = current_process_uid()?;
    let file_name = path
        .file_name()
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{} has no socket file name", path.display()),
            )
        })?
        .to_os_string();
    std::os::unix::net::SocketAddr::from_pathname(path)?;
    let parent = parent_of(path)?;
    {
        let mut anc = parent;
        while entry_kind(anc)? == EntryKind::Missing {
            match anc.parent() {
                Some(p) if !p.as_os_str().is_empty() => anc = p,
                _ => {
                    anc = Path::new(".");
                    break;
                }
            }
        }
        let anc_meta = fs::metadata(anc)?;
        if !proc_fd_ancestor_usable(anc) {
            ensure_same_device_as_verified_tmp(&anc_meta, uid, path)?;
        }
    }
    create_missing_private_dir(parent)?;
    let parent_dir = open_dir_nofollow(parent).map_err(|e| {
        if e.kind() == io::ErrorKind::InvalidInput {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "socket parent {} must be a real directory",
                    parent.display()
                ),
            )
        } else {
            e
        }
    })?;
    let parent_meta = parent_dir.metadata()?;
    if parent_meta.uid() != uid {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "socket parent {} is owned by uid {}, expected {}",
                parent.display(),
                parent_meta.uid(),
                uid
            ),
        ));
    }
    if parent_meta.permissions().mode() & 0o022 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "socket parent {} must not be group- or world-writable (mode {:o})",
                parent.display(),
                parent_meta.permissions().mode() & 0o7777
            ),
        ));
    }
    if !proc_fd_dir_usable(&parent_dir) {
        ensure_same_device_as_verified_tmp(&parent_meta, uid, path)?;
    }

    let mut lock_name = file_name.clone();
    lock_name.push(".lock");
    let mut lock_attempt = 0u8;
    let lock_fd = loop {
        match openat(
            &parent_dir,
            &lock_name,
            OFlags::RDWR | OFlags::CREATE | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::from_raw_mode(0o600),
        ) {
            Ok(fd) => break fd,
            Err(Errno::NOENT) if lock_attempt < 4 => {
                lock_attempt += 1;
                continue;
            }
            Err(e) if e == Errno::LOOP || e == Errno::MLINK => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("refusing symlinked socket lock in {}", parent.display()),
                ));
            }
            Err(e) => return Err(io::Error::from(e)),
        }
    };
    let lock_file = File::from(lock_fd);
    if !lock_file.metadata()?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("socket lock in {} is not a regular file", parent.display()),
        ));
    }
    match lock_file.try_lock() {
        Ok(()) => {}
        Err(fs::TryLockError::WouldBlock) => {
            return Err(io::Error::new(
                io::ErrorKind::AddrInUse,
                format!(
                    "another daemon is starting or listening on {}",
                    path.display()
                ),
            ));
        }
        Err(fs::TryLockError::Error(e)) => return Err(e),
    }

    match statat(&parent_dir, &file_name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(st) => {
            if FileType::from_raw_mode(st.st_mode) != FileType::Socket {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("refusing to unlink non-socket entry at {}", path.display()),
                ));
            }
            if st.st_uid != uid {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!(
                        "refusing to unlink socket {} owned by another uid",
                        path.display()
                    ),
                ));
            }
            probe_socket_is_stale(&parent_dir, &file_name, uid, path)?;
        }
        Err(Errno::NOENT) => {}
        Err(e) => return Err(io::Error::from(e)),
    }

    Ok(PreparedUnixSocket {
        parent_dir,
        lock_file,
        file_name,
        uid,
    })
}

/// Validate `path` and unlink any dead stale socket owned by this UID before
/// `UnixListener::bind`.
pub fn prepare_unix_socket(path: &Path) -> io::Result<PreparedUnixSocket> {
    let prepared = validate_unix_socket_target(path)?;
    prepared.unlink_stale(path)?;
    Ok(prepared)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::ensure_private_dir;
    use std::fs::Permissions;

    #[test]
    fn diverged_display_path_refuses_to_unlink_held_socket() {
        let _fork_guard = crate::TEST_FORK_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        use std::os::unix::net::UnixListener;

        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let held_dir = dir.path().join("held");
        let decoy_dir = dir.path().join("decoy");
        ensure_private_dir(&held_dir).unwrap();
        ensure_private_dir(&decoy_dir).unwrap();

        let held_sock = held_dir.join("daemon.sock");
        let decoy_sock = decoy_dir.join("daemon.sock");

        let prepared = validate_unix_socket_target(&held_sock).unwrap();
        let live_listener = UnixListener::bind(&held_sock).unwrap();

        {
            let _dead_listener = UnixListener::bind(&decoy_sock).unwrap();
        }
        assert_eq!(entry_kind(&decoy_sock).unwrap(), EntryKind::Other);

        let err = prepared.unlink_stale(&decoy_sock).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::AddrInUse);
        assert_eq!(
            entry_kind(&held_sock).unwrap(),
            EntryKind::Other,
            "diverged dead socket path must never unlink live socket in held directory"
        );
        drop(live_listener);

        let outer = dir.path().join("outer");
        let outer_sub = outer.join("sub");
        ensure_private_dir(&outer).unwrap();
        ensure_private_dir(&outer_sub).unwrap();
        let orig_sock_path = outer_sub.join("daemon.sock");
        let prepared_moved = validate_unix_socket_target(&orig_sock_path).unwrap();
        let moved_dir = dir.path().join("outer_moved");
        let moved_sock_path = moved_dir.join("sub").join("daemon.sock");
        let live_in_moved = UnixListener::bind(&orig_sock_path).unwrap();

        fs::rename(&outer, &moved_dir).unwrap();
        ensure_private_dir(&outer).unwrap();
        ensure_private_dir(&outer_sub).unwrap();
        {
            let _dead_at_orig_path = UnixListener::bind(&orig_sock_path).unwrap();
        }
        assert_eq!(entry_kind(&orig_sock_path).unwrap(), EntryKind::Other);

        let err_moved = prepared_moved.unlink_stale(&orig_sock_path).unwrap_err();
        assert_eq!(
            err_moved.kind(),
            io::ErrorKind::AddrInUse,
            "probe anchored to held directory must detect live listener even after ancestor rename"
        );
        assert_eq!(entry_kind(&moved_sock_path).unwrap(), EntryKind::Other);

        drop(live_in_moved);
        prepared_moved.unlink_stale(&orig_sock_path).unwrap();
        assert_eq!(entry_kind(&moved_sock_path).unwrap(), EntryKind::Missing);
        assert_eq!(
            entry_kind(&orig_sock_path).unwrap(),
            EntryKind::Other,
            "unlink_stale must only remove stale socket in held directory"
        );

        fs::remove_file(&orig_sock_path).unwrap();
        fs::remove_dir(&outer_sub).unwrap();
        fs::remove_dir(&outer).unwrap();
        let victim_bind_dir = dir.path().join("victim_bind_dir");
        ensure_private_dir(&victim_bind_dir).unwrap();
        let victim_sub = victim_bind_dir.join("sub");
        ensure_private_dir(&victim_sub).unwrap();
        std::os::unix::fs::symlink(&victim_bind_dir, &outer).unwrap();

        let (rebound, bound_moved) = prepared_moved.bind(&orig_sock_path).unwrap();
        assert_eq!(
            fs::read_dir(&victim_sub).unwrap().count(),
            0,
            "bind must never create or stage sockets along a diverged pathname"
        );
        assert_eq!(entry_kind(&moved_sock_path).unwrap(), EntryKind::Other);
        assert_eq!(
            fs::symlink_metadata(&moved_sock_path)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        let _client = std::os::unix::net::UnixStream::connect(&moved_sock_path).unwrap();
        drop(rebound);
        bound_moved.cleanup_bound().unwrap();
        assert_eq!(entry_kind(&moved_sock_path).unwrap(), EntryKind::Missing);

        // Overlong caller-visible socket path (> SUN_LEN) is rejected up front.
        let overlong = dir.path().join("x".repeat(130)).join("daemon.sock");
        assert!(validate_unix_socket_target(&overlong).is_err());

        // BoundUnixSocket removes bound socket on drop automatically.
        let drop_sock = held_dir.join("early-fail.sock");
        {
            let prepared = validate_unix_socket_target(&drop_sock).unwrap();
            let (_l, _bound) = prepared.bind(&drop_sock).unwrap();
            assert_eq!(entry_kind(&drop_sock).unwrap(), EntryKind::Other);
        }
        assert_eq!(
            entry_kind(&drop_sock).unwrap(),
            EntryKind::Missing,
            "BoundUnixSocket must unlink bound socket when dropped"
        );

        // Write+search (`0300`, no read bit) ancestor allows creating a `0700` child socket directory.
        let wx_anc = dir.path().join("wx_only_anc");
        fs::create_dir(&wx_anc).unwrap();
        fs::set_permissions(&wx_anc, Permissions::from_mode(0o300)).unwrap();
        let wx_sock = wx_anc.join("state").join("daemon.sock");
        let wx_res = prepare_unix_socket(&wx_sock).and_then(|p| p.bind(&wx_sock));
        match wx_res {
            Ok((wx_listener, wx_bound)) => {
                drop(wx_listener);
                wx_bound.cleanup_bound().unwrap();
            }
            Err(e) => {
                fs::set_permissions(&wx_anc, Permissions::from_mode(0o700)).unwrap();
                panic!("0300 ancestor must allow creating 0700 child socket dir: {e}");
            }
        }
        fs::set_permissions(&wx_anc, Permissions::from_mode(0o700)).unwrap();
    }
}
