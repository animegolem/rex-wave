use crate::at::{open_regular_at, unlink_regular_at, validate_at_leaf_name};
use crate::io::{current_process_uid, file_id, open_dir_nofollow, read_open_bounded};
use crate::unix_socket::{OwnedSubdir, open_verified_sticky_tmp_root};
use rustix::fs::{AtFlags, Mode, OFlags, linkat, openat};
use std::fs::File;
use std::io::{self, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

/// Private `0700` execution staging handle inside root-verified sticky `/tmp`,
/// guaranteeing that `Command::new(staged.path())` runs the exact `O_NOFOLLOW`
/// regular file handle verified at open time with zero pathname swap window.
/// Dropping this handle removes both the staged file and its temporary directory.
pub struct StagedExecutable {
    _stage: OwnedSubdir,
    exec_path: PathBuf,
}

impl StagedExecutable {
    pub fn path(&self) -> &Path {
        &self.exec_path
    }
}

/// Opens `leaf_name` inside `dir` via descriptor-confined `O_DIRECTORY | O_NOFOLLOW`
/// and `openat(..., O_NOFOLLOW)`, verifies regular-file executable permissions and size,
/// and stages it into a root-verified `0700` private `/tmp` directory (hard-linking and
/// verifying identical `(dev, ino)` when on the same device, or copying directly from
/// the already-open file descriptor without re-opening any pathname).
pub fn stage_verified_executable(
    dir: &Path,
    leaf_name: &str,
    max_bytes: u64,
) -> io::Result<StagedExecutable> {
    validate_at_leaf_name(leaf_name)?;
    let parent_dir = open_dir_nofollow(dir)?;
    stage_verified_executable_at(&parent_dir, dir, leaf_name, max_bytes)
}

/// Stages `leaf_name` directly from an already-opened, verified directory descriptor
/// `parent_dir` (e.g. returned by [`crate::ProtectedRootsGuard::open_verified_dir`])
/// with zero pathname re-open between ancestor verification and staging.
pub fn stage_verified_executable_at(
    parent_dir: &File,
    display_dir: &Path,
    leaf_name: &str,
    max_bytes: u64,
) -> io::Result<StagedExecutable> {
    validate_at_leaf_name(leaf_name)?;
    let (file, meta) = open_regular_at(parent_dir, leaf_name)?;
    if (meta.permissions().mode() & 0o111) == 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "{} is not executable",
                display_dir.join(leaf_name).display()
            ),
        ));
    }
    if meta.len() > max_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "{} exceeds max executable size ({max_bytes} bytes)",
                display_dir.join(leaf_name).display()
            ),
        ));
    }

    let expected_id = file_id(&meta);
    let uid = current_process_uid()?;
    let (tmp_dir, tmp_path) = open_verified_sticky_tmp_root(uid)?;
    let stage = OwnedSubdir::create(tmp_dir, ".rex-exec-", 24, uid, leaf_name)?;
    let exec_path = tmp_path.join(&stage.name).join(leaf_name);

    let linked_same_inode = match linkat(
        parent_dir,
        leaf_name,
        stage.dir(),
        leaf_name,
        AtFlags::empty(),
    ) {
        Ok(()) => match open_regular_at(stage.dir(), leaf_name) {
            Ok((_chk_f, chk_meta)) => file_id(&chk_meta) == expected_id,
            Err(_) => false,
        },
        Err(_) => false,
    };

    if !linked_same_inode {
        let _ = unlink_regular_at(stage.dir(), leaf_name);
        let full_display = display_dir.join(leaf_name);
        let bytes = read_open_bounded(&full_display, file, &meta, max_bytes)?;
        let out_fd = openat(
            stage.dir(),
            leaf_name,
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::from_raw_mode(0o500),
        )
        .map_err(io::Error::from)?;
        let mut out_file = File::from(out_fd);
        out_file.write_all(&bytes)?;
        out_file.sync_all()?;
        drop(out_file);
    }

    Ok(StagedExecutable {
        _stage: stage,
        exec_path,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::{self, Permissions};

    #[test]
    fn staged_executable_cleans_up_temp_dir_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("my-courier");
        fs::write(&bin, b"#!/bin/sh\necho ok\n").unwrap();
        fs::set_permissions(&bin, Permissions::from_mode(0o755)).unwrap();

        let staged_path;
        let staged_dir;
        {
            let staged = stage_verified_executable(dir.path(), "my-courier", 1024).unwrap();
            staged_path = staged.path().to_path_buf();
            staged_dir = staged_path.parent().unwrap().to_path_buf();
            assert!(staged_path.is_file());
            assert!(staged_dir.is_dir());
        }
        assert!(
            !staged_path.exists(),
            "staged executable file must be unlinked on drop"
        );
        assert!(
            !staged_dir.exists(),
            "staged executable temp dir must be removed on drop without leaking"
        );
    }
}
