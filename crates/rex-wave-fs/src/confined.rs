use crate::at::{open_regular_at, write_atomic_at, write_atomic_if_absent_at};
use crate::io::{dir_metadata_nofollow, open_dir_nofollow, read_open_bounded, real_path};
use crate::name::{RelPath, SafeName};
use rustix::fs::{Mode, OFlags, mkdirat, openat};
use rustix::io::Errno;
use std::fs::{self, File, Metadata};
use std::io;
use std::path::{Path, PathBuf};

/// A directory verified at open to be a real directory (not a symlink),
/// held by its symlink-free absolute path. Every lookup and mutation beneath it
/// takes validated [`SafeName`]/[`RelPath`] segments and walks descriptor-by-descriptor
/// via `openat(O_DIRECTORY | O_NOFOLLOW)` before operating on the leaf with `*_at`,
/// eliminating intermediate-directory TOCTOU swap windows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfinedDir {
    root: PathBuf,
}

impl ConfinedDir {
    /// Hold an existing directory. `root` may be reached through symlinks;
    /// the held path is its real location.
    pub fn open(root: &Path) -> io::Result<Self> {
        let real = real_path(root)?;
        dir_metadata_nofollow(&real)?;
        Ok(Self { root: real })
    }

    /// Create `root` (and missing parents) with `mode`, then hold it.
    pub fn create(root: &Path, mode: u32) -> io::Result<Self> {
        use std::os::unix::fs::DirBuilderExt as _;
        fs::DirBuilder::new()
            .recursive(true)
            .mode(mode)
            .create(root)?;
        Self::open(root)
    }

    pub fn path(&self) -> &Path {
        &self.root
    }

    fn joined_path(&self, segments: &[SafeName]) -> PathBuf {
        let mut out = self.root.clone();
        for seg in segments {
            out.push(seg.as_str());
        }
        out
    }

    /// The path `rel` names beneath the root, with every parent verified via
    /// descriptor-anchored `O_DIRECTORY | O_NOFOLLOW` traversal.
    pub fn resolve(&self, rel: &RelPath) -> io::Result<PathBuf> {
        let _parent_fd = self.open_subdir_fd(rel.parent_segments(), None)?;
        Ok(self.joined_path(rel.segments()))
    }

    pub fn open_regular(&self, rel: &RelPath) -> io::Result<(File, Metadata)> {
        let parent_fd = self.open_subdir_fd(rel.parent_segments(), None)?;
        open_regular_at(&parent_fd, rel.file_name().as_str())
    }

    pub fn read_regular(&self, rel: &RelPath, max_bytes: u64) -> io::Result<Vec<u8>> {
        let (file, meta) = self.open_regular(rel)?;
        let display = self.joined_path(rel.segments());
        read_open_bounded(&display, file, &meta, max_bytes)
    }

    pub fn read_string(&self, rel: &RelPath, max_bytes: u64) -> io::Result<String> {
        let bytes = self.read_regular(rel, max_bytes)?;
        let display = self.joined_path(rel.segments());
        String::from_utf8(bytes).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{} is not UTF-8", display.display()),
            )
        })
    }

    pub fn write_atomic(
        &self,
        rel: &RelPath,
        bytes: &[u8],
        mode: u32,
        sync_dir: bool,
    ) -> io::Result<()> {
        let parent_fd = self.open_subdir_fd(rel.parent_segments(), None)?;
        write_atomic_at(&parent_fd, rel.file_name().as_str(), bytes, mode, sync_dir)
    }

    pub fn write_atomic_if_absent(
        &self,
        rel: &RelPath,
        bytes: &[u8],
        mode: u32,
        sync_dir: bool,
    ) -> io::Result<bool> {
        let parent_fd = self.open_subdir_fd(rel.parent_segments(), None)?;
        write_atomic_if_absent_at(&parent_fd, rel.file_name().as_str(), bytes, mode, sync_dir)
    }

    /// Ensure every directory in `rel` exists beneath the root (creating
    /// missing ones with `mode`), refusing symlinks; returns its path.
    pub fn ensure_subdir(&self, rel: &RelPath, mode: u32) -> io::Result<PathBuf> {
        let _fd = self.open_subdir_fd(rel.segments(), Some(mode))?;
        Ok(self.joined_path(rel.segments()))
    }

    /// Descriptor-anchored directory walk beneath `self.root`: opens `self.root`
    /// with `O_DIRECTORY | O_NOFOLLOW` and steps through `segments` via `openat`
    /// (`mkdirat` when `create` is `Some`), returning the verified open handle
    /// without re-traversing any pathname.
    pub fn open_subdir_fd(&self, segments: &[SafeName], create: Option<u32>) -> io::Result<File> {
        let mut cur = open_dir_nofollow(&self.root)?;
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        for seg in segments {
            let next_fd = match openat(&cur, seg.as_str(), flags, Mode::empty()) {
                Ok(fd) => fd,
                Err(Errno::NOENT) if create.is_some() => {
                    let mode = create.expect("checked by guard");
                    #[allow(clippy::unnecessary_cast)]
                    let raw_mode = mode as rustix::fs::RawMode;
                    match mkdirat(&cur, seg.as_str(), Mode::from_raw_mode(raw_mode)) {
                        Ok(()) | Err(Errno::EXIST) => {}
                        Err(e) => return Err(io::Error::from(e)),
                    }
                    openat(&cur, seg.as_str(), flags, Mode::empty()).map_err(|e| {
                        if e == Errno::LOOP || e == Errno::MLINK || e == Errno::NOTDIR {
                            io::Error::new(
                                io::ErrorKind::InvalidInput,
                                format!("refusing symlink or non-directory '{}'", seg.as_str()),
                            )
                        } else {
                            io::Error::from(e)
                        }
                    })?
                }
                Err(Errno::NOENT) => {
                    return Err(io::Error::new(
                        io::ErrorKind::NotFound,
                        format!("segment '{}' does not exist", seg.as_str()),
                    ));
                }
                Err(e) if e == Errno::LOOP || e == Errno::MLINK || e == Errno::NOTDIR => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("refusing symlink or non-directory '{}'", seg.as_str()),
                    ));
                }
                Err(e) => return Err(io::Error::from(e)),
            };
            let next_file = File::from(next_fd);
            if !next_file.metadata()?.is_dir() {
                return Err(io::Error::new(
                    io::ErrorKind::NotADirectory,
                    format!("'{}' is not a directory", seg.as_str()),
                ));
            }
            cur = next_file;
        }
        Ok(cur)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn confined_dir_refuses_symlinked_segments() {
        let dir = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let root = ConfinedDir::create(&dir.path().join("root"), 0o700).unwrap();
        let rel = RelPath::parse("state/bells/a.json").unwrap();
        root.ensure_subdir(&RelPath::parse("state/bells").unwrap(), 0o700)
            .unwrap();
        root.write_atomic(&rel, b"{}", 0o600, true).unwrap();
        assert_eq!(root.read_string(&rel, 16).unwrap(), "{}");
        assert!(
            !root
                .write_atomic_if_absent(&rel, b"x", 0o600, false)
                .unwrap()
        );

        symlink(outside.path(), root.path().join("escape")).unwrap();
        let through = RelPath::parse("escape/x").unwrap();
        assert!(root.write_atomic(&through, b"x", 0o600, false).is_err());
        assert!(root.ensure_subdir(&through, 0o700).is_err());
        assert!(fs::read_dir(outside.path()).unwrap().next().is_none());

        let missing = RelPath::parse("nope/x").unwrap();
        assert_eq!(
            root.read_regular(&missing, 1).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
    }
}
