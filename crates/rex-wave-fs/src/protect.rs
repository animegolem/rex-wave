use crate::at::write_temp_at;
use crate::io::{EntryKind, entry_kind, read_regular_string, real_path};
use std::collections::BTreeSet;
use std::path::{Component, Path, PathBuf};

/// The most entries, folders and names together, one deployment may protect.
pub const MAX_PROTECTED_ROOTS: usize = 64;

/// The largest protected-roots file read, in bytes.
pub const MAX_PROTECTED_ROOTS_FILE_BYTES: u64 = 64 * 1024;

/// The most symlinks followed while resolving one protected folder.
const MAX_LINK_HOPS: usize = 40;

#[derive(Debug, thiserror::Error)]
pub enum SandboxError {
    #[error("{0} is, contains, or is under a protected folder")]
    Production(PathBuf),
    #[error("protected roots: {0}")]
    Config(String),
    #[error("{0} lacks the .rex-wave-sandbox marker")]
    Unmarked(PathBuf),
    #[error("io: {0}")]
    Io(String),
}

/// What a sandbox may never touch on this machine, as a deployment lists it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Protection {
    /// Absolute folders. A sandbox may not be one, contain one, or sit inside one.
    pub roots: Vec<PathBuf>,
    /// Folder names refused anywhere in a sandbox path.
    pub names: Vec<String>,
}

/// A [`Protection`] resolved once against the filesystem and the home
/// folder, so every later check sees the same answer.
#[derive(Clone, Debug)]
pub struct ProtectedRootsGuard {
    roots: Vec<(PathBuf, bool)>,
    names: Vec<String>,
    homes: Vec<(PathBuf, bool)>,
    names_ci: bool,
}

/// Resolve every symlink on the way to `path`, component by component, the
/// way the filesystem would, including links whose targets do not exist yet.
/// Components that do not exist are kept as written. A folder whose real
/// location cannot be established is an error, never a guess.
pub fn resolve_links(path: &Path) -> Result<PathBuf, SandboxError> {
    let unresolved = |at: &Path, why: &dyn std::fmt::Display| {
        SandboxError::Config(format!("cannot resolve `{}`: {why}", at.display()))
    };
    let mut out = PathBuf::new();
    let mut pending: Vec<std::ffi::OsString> = Vec::new();
    for comp in path.components().rev() {
        pending.push(comp.as_os_str().to_owned());
    }
    let mut hops = 0;
    while let Some(seg) = pending.pop() {
        match Path::new(&seg).components().next() {
            Some(Component::Prefix(_) | Component::RootDir) => {
                out.push(&seg);
                continue;
            }
            Some(Component::CurDir) | None => continue,
            Some(Component::ParentDir) => {
                out.pop();
                continue;
            }
            Some(Component::Normal(_)) => {}
        }
        let next = out.join(&seg);
        match entry_kind(&next) {
            Ok(EntryKind::Symlink) => {
                hops += 1;
                if hops > MAX_LINK_HOPS {
                    return Err(unresolved(path, &"too many symlinks"));
                }
                let target = std::fs::read_link(&next).map_err(|e| unresolved(&next, &e))?;
                if target.is_absolute() {
                    out = PathBuf::new();
                }
                for comp in target.components().rev() {
                    pending.push(comp.as_os_str().to_owned());
                }
            }
            Ok(_) => out = next,
            Err(e) => return Err(unresolved(&next, &e)),
        }
    }
    Ok(out)
}

/// A protected folder must be absolute and free of `..`, because removing
/// `..` by spelling can name a different folder than the filesystem would.
fn checked_root(path: &Path) -> Result<PathBuf, SandboxError> {
    if !path.is_absolute() {
        return Err(SandboxError::Config(format!(
            "`{}` is not an absolute path",
            path.display()
        )));
    }
    if path.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err(SandboxError::Config(format!(
            "`{}` contains `..`",
            path.display()
        )));
    }
    lexical_normalize(path)
}

fn checked_name(name: &str) -> Result<String, SandboxError> {
    crate::SafeName::parse(name)
        .map(|n| n.as_str().to_owned())
        .map_err(|_| SandboxError::Config(format!("`{name}` is not a single folder name")))
}

/// Absolute form of `path` with `.` dropped and `..` applied by spelling.
pub fn lexical_normalize(path: &Path) -> Result<PathBuf, SandboxError> {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|e| SandboxError::Io(e.to_string()))?
            .join(path)
    };
    let mut out = PathBuf::new();
    for comp in abs.components() {
        match comp {
            Component::Prefix(p) => out.push(p.as_os_str()),
            Component::RootDir => out.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            Component::Normal(seg) => out.push(seg),
        }
    }
    Ok(out)
}

fn home_dirs() -> BTreeSet<PathBuf> {
    let mut homes = BTreeSet::new();
    if let Some(h) = std::env::var_os("HOME") {
        let hp = PathBuf::from(h);
        if !hp.as_os_str().is_empty() {
            if let Ok(canon) = real_path(&hp) {
                homes.insert(canon);
            }
            if let Ok(lex) = lexical_normalize(&hp) {
                homes.insert(lex);
            }
        }
    }
    homes
}

/// Parse a protected-roots file, one entry per line. Blank lines and lines
/// starting with `#` are skipped. `name: <folder name>` refuses that name
/// anywhere in a sandbox path. Every other line is a folder: an absolute
/// path, or one starting with `~/` for `home`, and never containing `..`.
pub fn parse_protected_roots(text: &str, home: Option<&Path>) -> Result<Protection, SandboxError> {
    let mut roots = BTreeSet::new();
    let mut names = BTreeSet::new();
    for (index, raw) in text.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let at_line = |e: SandboxError| match e {
            SandboxError::Config(detail) => {
                SandboxError::Config(format!("line {}: {detail}", index + 1))
            }
            other => other,
        };
        if let Some(name) = line.strip_prefix("name:") {
            names.insert(checked_name(name.trim()).map_err(at_line)?);
        } else {
            let path = match line.strip_prefix("~/") {
                Some(rest) => home
                    .ok_or_else(|| {
                        SandboxError::Config(format!(
                            "line {}: `~/` needs HOME to be set",
                            index + 1
                        ))
                    })?
                    .join(rest),
                None => PathBuf::from(line),
            };
            roots.insert(checked_root(&path).map_err(at_line)?);
        }
        if roots.len() + names.len() > MAX_PROTECTED_ROOTS {
            return Err(SandboxError::Config(format!(
                "more than {MAX_PROTECTED_ROOTS} protected entries"
            )));
        }
    }
    Ok(Protection {
        roots: roots.into_iter().collect(),
        names: names.into_iter().collect(),
    })
}

/// Where a deployment lists what it protects: `rex-wave/protected-roots`
/// under `xdg_config_home`, or under `home/.config`. A relative
/// `xdg_config_home` is ignored, as the XDG specification requires.
pub fn protected_roots_file(
    xdg_config_home: Option<&Path>,
    home: Option<&Path>,
) -> Result<PathBuf, SandboxError> {
    let base = match (xdg_config_home, home) {
        (Some(dir), _) if dir.is_absolute() => dir.to_path_buf(),
        (_, Some(home)) if home.is_absolute() => home.join(".config"),
        _ => {
            return Err(SandboxError::Config(
                "cannot locate the protected-roots file: set HOME or XDG_CONFIG_HOME to an absolute path".into(),
            ));
        }
    };
    Ok(base.join("rex-wave").join("protected-roots"))
}

/// Read a protected-roots file. A file that is missing, unreadable or
/// malformed is an error and never an empty list: running with nothing
/// protected takes an explicit, empty file.
pub fn load_protected_roots_from(
    file: &Path,
    home: Option<&Path>,
) -> Result<Protection, SandboxError> {
    let text = read_regular_string(file, MAX_PROTECTED_ROOTS_FILE_BYTES).map_err(|e| {
        let hint = if e.kind() == std::io::ErrorKind::NotFound {
            " (create it; it may be empty if there is nothing to protect)"
        } else {
            ""
        };
        SandboxError::Config(format!("{}: {e}{hint}", file.display()))
    })?;
    parse_protected_roots(&text, home)
        .map_err(|e| SandboxError::Config(format!("{}: {e}", file.display())))
}

/// Read this deployment's protected-roots file, located from the environment.
pub fn load_protected_roots() -> Result<Protection, SandboxError> {
    let env_path = |key: &str| {
        std::env::var_os(key)
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
    };
    let home = env_path("HOME");
    let file = protected_roots_file(env_path("XDG_CONFIG_HOME").as_deref(), home.as_deref())?;
    load_protected_roots_from(&file, home.as_deref())
}

fn deepest_existing_ancestor(path: &Path) -> &Path {
    let mut anc = path;
    while !anc.exists() {
        let Some(p) = anc.parent() else {
            break;
        };
        anc = p;
    }
    anc
}

fn path_matches_prefix(path: &Path, prefix: &Path, ci: bool) -> bool {
    path.starts_with(prefix) || (ci && starts_with_ascii_ci(path, prefix))
}

fn is_symlink_or_notdir(err: rustix::io::Errno) -> bool {
    err == rustix::io::Errno::LOOP
        || err == rustix::io::Errno::MLINK
        || err == rustix::io::Errno::NOTDIR
}

fn readlink_path(
    dir_fd: &rustix::fd::OwnedFd,
    seg: &std::ffi::OsStr,
) -> Result<PathBuf, rustix::io::Errno> {
    use std::os::unix::ffi::OsStringExt as _;
    let cstr = rustix::fs::readlinkat(dir_fd, seg, Vec::new())?;
    Ok(PathBuf::from(std::ffi::OsString::from_vec(
        cstr.into_bytes(),
    )))
}

impl ProtectedRootsGuard {
    pub fn resolve(protection: &Protection) -> Result<Self, SandboxError> {
        if protection.roots.len() + protection.names.len() > MAX_PROTECTED_ROOTS {
            return Err(SandboxError::Config(format!(
                "more than {MAX_PROTECTED_ROOTS} protected entries"
            )));
        }
        // Hold each folder under both its given and its resolved name, so a
        // symlinked location cannot be used to step around it.
        let mut roots_set = BTreeSet::new();
        for root in &protection.roots {
            let given = checked_root(root)?;
            roots_set.insert(resolve_links(&given)?);
            roots_set.insert(given);
        }
        let mut names = BTreeSet::new();
        for name in &protection.names {
            names.insert(checked_name(name)?);
        }
        let roots: Vec<(PathBuf, bool)> = roots_set
            .into_iter()
            .map(|p| {
                let ci = is_case_insensitive_volume(deepest_existing_ancestor(&p));
                (p, ci)
            })
            .collect();
        let homes: Vec<(PathBuf, bool)> = home_dirs()
            .into_iter()
            .map(|h| {
                let ci = is_case_insensitive_volume(deepest_existing_ancestor(&h));
                (h, ci)
            })
            .collect();
        let names_ci = roots.iter().any(|(_, ci)| *ci)
            || homes.iter().any(|(_, ci)| *ci)
            || is_case_insensitive_volume(deepest_existing_ancestor(&std::env::temp_dir()));
        Ok(Self {
            roots,
            names: names.into_iter().collect(),
            homes,
            names_ci,
        })
    }

    fn has_protected_name(&self, candidate: &Path, ci: bool) -> bool {
        let ignore_case = self.names_ci || ci;
        candidate.components().any(|c| {
            self.names.iter().any(|name| {
                c.as_os_str() == name.as_str()
                    || (ignore_case
                        && c.as_os_str()
                            .to_str()
                            .is_some_and(|s| s.eq_ignore_ascii_case(name)))
            })
        })
    }

    /// Refuse `candidate` (reported as `reported`) when it is the filesystem
    /// root or a home folder, carries a protected name, or is, contains or
    /// sits under a protected folder.
    pub fn check(&self, candidate: &Path, reported: &Path) -> Result<(), SandboxError> {
        let refused = || Err(SandboxError::Production(reported.to_path_buf()));
        let cand_ci = is_case_insensitive_volume(deepest_existing_ancestor(candidate));
        if candidate.parent().is_none()
            || self
                .homes
                .iter()
                .any(|(home, hci)| path_matches_prefix(home, candidate, *hci || cand_ci))
        {
            return refused();
        }
        if self.has_protected_name(candidate, cand_ci) {
            return refused();
        }
        for (prod, pci) in &self.roots {
            let ci = *pci || cand_ci;
            if path_matches_prefix(candidate, prod, ci) || path_matches_prefix(prod, candidate, ci)
            {
                return refused();
            }
        }
        Ok(())
    }

    /// Judge a target path (whether or not it exists on disk yet) by its
    /// lexical spelling, any symlink at `path`, and its deepest existing
    /// canonical ancestor.
    pub fn verify_target_path(&self, path: &Path) -> Result<(), SandboxError> {
        let lex = lexical_normalize(path)?;
        self.check(&lex, path)?;

        if let Ok(target) = std::fs::read_link(path) {
            let base = lex.parent().unwrap_or(Path::new("/"));
            let pointed = lexical_normalize(&base.join(target))?;
            self.check(&pointed, path)?;
        }

        let mut ancestor = lex.as_path();
        while let Some(parent) = ancestor.parent() {
            if let Ok(canon_anc) = real_path(ancestor) {
                let resolved = match lex.strip_prefix(ancestor) {
                    Ok(suffix) if !suffix.as_os_str().is_empty() => canon_anc.join(suffix),
                    _ => canon_anc,
                };
                self.check(&resolved, path)?;
                break;
            }
            ancestor = parent;
        }
        Ok(())
    }

    /// Judge an existing directory by its spelling, the target of a symlink
    /// at it, its deepest existing ancestor and its real location, and
    /// return that real location.
    pub fn verify_dir(&self, path: &Path) -> Result<PathBuf, SandboxError> {
        self.verify_target_path(path)?;

        let canon = real_path(path).map_err(|e| SandboxError::Io(e.to_string()))?;
        self.check(&canon, path)?;
        let meta = std::fs::metadata(&canon).map_err(|e| SandboxError::Io(e.to_string()))?;
        if !meta.is_dir() {
            return Err(SandboxError::Io(format!(
                "{} is not a directory",
                canon.display()
            )));
        }
        Ok(canon)
    }

    /// Descriptor-anchored counterpart to [`Self::verify_dir`]: walks from `/`
    /// component-by-component via `openat(O_DIRECTORY | O_NOFOLLOW)`, resolves
    /// intermediate ancestor symlinks safely via `readlinkat` while refusing a
    /// symlink on the final target directory, verifies both path and `(dev, ino)`
    /// against protected roots at every step, and returns the held directory
    /// handle `(File, real_path)` so callers never reopen by pathname.
    pub fn open_verified_dir(&self, path: &Path) -> Result<(std::fs::File, PathBuf), SandboxError> {
        use rustix::fs::{Mode, OFlags, fstat, openat};
        use std::os::unix::fs::MetadataExt as _;

        let abs_path = if path.is_absolute() {
            path.to_path_buf()
        } else {
            std::env::current_dir()
                .map_err(|e| SandboxError::Io(e.to_string()))?
                .join(path)
        };
        let lex = lexical_normalize(&abs_path)?;
        if matches!(entry_kind(&abs_path), Ok(EntryKind::Symlink))
            || matches!(entry_kind(&lex), Ok(EntryKind::Symlink))
        {
            return Err(SandboxError::Io(format!(
                "refusing symlink directory {}",
                path.display()
            )));
        }
        let _ = self.verify_dir(&abs_path)?;

        let mut forbidden_inodes = BTreeSet::new();
        for (prod, _) in &self.roots {
            if let Ok(m) = std::fs::metadata(prod) {
                forbidden_inodes.insert((m.dev(), m.ino()));
            }
        }
        let mut home_inodes = BTreeSet::new();
        for (home, _) in &self.homes {
            if let Ok(m) = std::fs::metadata(home) {
                home_inodes.insert((m.dev(), m.ino()));
            }
        }

        let open_root = || -> Result<rustix::fd::OwnedFd, SandboxError> {
            let f = std::fs::File::open("/").map_err(|e| SandboxError::Io(e.to_string()))?;
            Ok(f.into())
        };
        let check_step =
            |fd: &rustix::fd::OwnedFd, cur: &Path, is_final: bool| -> Result<(), SandboxError> {
                let st = fstat(fd).map_err(|e| SandboxError::Io(e.to_string()))?;
                let id = (st.st_dev as u64, st.st_ino as u64);
                if forbidden_inodes.contains(&id) {
                    return Err(SandboxError::Production(path.to_path_buf()));
                }
                if is_final && (cur.parent().is_none() || home_inodes.contains(&id)) {
                    return Err(SandboxError::Production(path.to_path_buf()));
                }
                if self.has_protected_name(cur, false) {
                    return Err(SandboxError::Production(path.to_path_buf()));
                }
                for (prod, pci) in &self.roots {
                    if path_matches_prefix(cur, prod, *pci)
                        || (is_final && path_matches_prefix(prod, cur, *pci))
                    {
                        return Err(SandboxError::Production(path.to_path_buf()));
                    }
                }
                if is_final {
                    self.check(cur, path)?;
                }
                Ok(())
            };

        let mut dir_fd = open_root()?;
        let mut cur_path = PathBuf::from("/");
        let mut ancestors: Vec<(rustix::fd::OwnedFd, PathBuf)> = Vec::new();
        let mut pending: Vec<(std::ffi::OsString, bool)> = abs_path
            .components()
            .rev()
            .map(|c| (c.as_os_str().to_owned(), false))
            .collect();
        let mut hops = 0usize;
        let dir_flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;

        while let Some((seg, from_symlink)) = pending.pop() {
            match Path::new(&seg).components().next() {
                Some(Component::Prefix(_) | Component::RootDir | Component::CurDir) | None => {
                    continue;
                }
                Some(Component::ParentDir) => {
                    if let Some((prev_fd, prev_path)) = ancestors.pop() {
                        dir_fd = prev_fd;
                        cur_path = prev_path;
                    }
                    check_step(&dir_fd, &cur_path, pending.is_empty())?;
                    continue;
                }
                Some(Component::Normal(_)) => {}
            }

            let is_final_target = pending.is_empty() && !from_symlink;
            let next_fd = match openat(&dir_fd, &seg, dir_flags, Mode::empty()) {
                Ok(fd) => fd,
                Err(e) if !is_final_target && is_symlink_or_notdir(e) => {
                    let target = readlink_path(&dir_fd, &seg).map_err(|_| {
                        SandboxError::Io(format!(
                            "{} is not a directory",
                            cur_path.join(&seg).display()
                        ))
                    })?;
                    hops += 1;
                    if hops > MAX_LINK_HOPS {
                        return Err(SandboxError::Config(format!(
                            "cannot resolve `{}`: too many symlinks",
                            path.display()
                        )));
                    }
                    if target.is_absolute() {
                        ancestors.clear();
                        dir_fd = open_root()?;
                        cur_path = PathBuf::from("/");
                    }
                    for comp in target.components().rev() {
                        pending.push((comp.as_os_str().to_owned(), true));
                    }
                    continue;
                }
                Err(e) if is_symlink_or_notdir(e) => {
                    return Err(SandboxError::Io(format!(
                        "refusing symlink or non-directory {}",
                        cur_path.join(&seg).display()
                    )));
                }
                Err(e) => {
                    return Err(SandboxError::Io(format!(
                        "open {}: {e}",
                        cur_path.join(&seg).display()
                    )));
                }
            };

            let next_path = cur_path.join(&seg);
            check_step(&next_fd, &next_path, pending.is_empty())?;
            let prev_fd = std::mem::replace(&mut dir_fd, next_fd);
            let prev_path = std::mem::replace(&mut cur_path, next_path);
            ancestors.push((prev_fd, prev_path));
        }

        check_step(&dir_fd, &cur_path, true)?;
        let file = std::fs::File::from(dir_fd);
        let meta = file
            .metadata()
            .map_err(|e| SandboxError::Io(e.to_string()))?;
        if !meta.is_dir() {
            return Err(SandboxError::Io(format!(
                "{} is not a directory",
                cur_path.display()
            )));
        }
        Ok((file, cur_path))
    }

    /// Place `raw` (absolute, or relative to `root`) strictly beneath the
    /// real directory `root`, refusing `..`, any symlink on the way, and
    /// protected locations. Returns `(path, slash-joined relative path,
    /// exists)`.
    pub fn confine(
        &self,
        root: &Path,
        raw: &Path,
    ) -> Result<(PathBuf, String, bool), SandboxError> {
        if raw.as_os_str().is_empty() || raw.components().any(|c| matches!(c, Component::ParentDir))
        {
            return Err(SandboxError::Io("invalid path outside sandbox".into()));
        }
        let joined = if raw.is_absolute() {
            raw.to_path_buf()
        } else {
            root.join(raw)
        };
        let lex = lexical_normalize(&joined)?;
        self.check(&lex, raw)?;
        if !lex.starts_with(root) || lex == root {
            return Err(SandboxError::Production(raw.to_path_buf()));
        }

        let mut walk = root.to_path_buf();
        if let Ok(rel_parts) = lex.strip_prefix(root) {
            for comp in rel_parts.components() {
                walk.push(comp.as_os_str());
                if matches!(entry_kind(&walk), Ok(EntryKind::Symlink)) {
                    return Err(SandboxError::Production(raw.to_path_buf()));
                }
            }
        }

        match real_path(&lex) {
            Ok(canon) => {
                self.check(&canon, raw)?;
                if !canon.starts_with(root) || canon == root {
                    return Err(SandboxError::Production(raw.to_path_buf()));
                }
                let rel = relative_slash(root, &canon)?;
                Ok((canon, rel, true))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                if let Some(parent) = lex.parent()
                    && let Ok(canon_parent) = real_path(parent)
                {
                    if !canon_parent.starts_with(root) {
                        return Err(SandboxError::Production(raw.to_path_buf()));
                    }
                    if let Some(fname) = lex.file_name() {
                        self.check(&canon_parent.join(fname), raw)?;
                    }
                }
                let rel = relative_slash(root, &lex)?;
                Ok((lex, rel, false))
            }
            Err(e) => Err(SandboxError::Io(e.to_string())),
        }
    }
}

fn relative_slash(root: &Path, target: &Path) -> Result<String, SandboxError> {
    let stripped = target
        .strip_prefix(root)
        .map_err(|_| SandboxError::Production(target.to_path_buf()))?;
    let mut parts = Vec::new();
    for comp in stripped.components() {
        match comp {
            Component::Normal(seg) => {
                let s = seg
                    .to_str()
                    .ok_or_else(|| SandboxError::Io("non-utf8 path".into()))?;
                parts.push(s);
            }
            _ => return Err(SandboxError::Io("unexpected path component".into())),
        }
    }
    if parts.is_empty() {
        return Err(SandboxError::Io("empty relative path".into()));
    }
    Ok(parts.join("/"))
}

/// An output file location verified to lie outside one protected folder.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutsidePath {
    path: PathBuf,
}

#[derive(Debug, thiserror::Error)]
pub enum OutsideError {
    #[error("{0} contains '..' parent traversal")]
    ParentDir(PathBuf),
    #[error("{0} is a symlink")]
    Symlink(PathBuf),
    #[error("{0} is inside {1}")]
    Inside(PathBuf, PathBuf),
    #[error("{0} has no file name")]
    NoFileName(PathBuf),
    #[error("{0}")]
    Io(String),
}

/// Make `path` absolute against `current_dir` WITHOUT collapsing `..` first,
/// then resolve symlinks and `..` left-to-right in filesystem order.
pub fn resolve_path_preserving_symlinks(path: &Path) -> Result<PathBuf, SandboxError> {
    let abs_raw = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|e| SandboxError::Io(e.to_string()))?
            .join(path)
    };
    resolve_links(&abs_raw)
}

/// Resolve `path` in filesystem order (so `./link/../repo` follows `link`
/// before applying `..`), then `canonicalize` its deepest existing prefix to
/// normalize filesystem case on case-insensitive volumes such as macOS APFS.
pub fn canonicalize_existing_prefix(path: &Path) -> Result<PathBuf, SandboxError> {
    let resolved = resolve_path_preserving_symlinks(path)?;
    let mut anc = resolved.as_path();
    loop {
        if let Ok(canon_anc) = real_path(anc) {
            return Ok(match resolved.strip_prefix(anc) {
                Ok(suffix) if !suffix.as_os_str().is_empty() => canon_anc.join(suffix),
                _ => canon_anc,
            });
        }
        let Some(parent) = anc.parent() else {
            break;
        };
        anc = parent;
    }
    Ok(resolved)
}

fn flip_ascii_case_first(s: &str) -> Option<String> {
    let mut out = String::with_capacity(s.len());
    let mut flipped = false;
    for ch in s.chars() {
        if !flipped && ch.is_ascii_alphabetic() {
            out.push(if ch.is_ascii_lowercase() {
                ch.to_ascii_uppercase()
            } else {
                ch.to_ascii_lowercase()
            });
            flipped = true;
        } else {
            out.push(ch);
        }
    }
    flipped.then_some(out)
}

/// Probe whether `existing_dir` resides on a case-insensitive filesystem by
/// toggling the ASCII case of one existing path component and checking whether
/// it resolves to the same `(dev, ino)` inode.
pub fn is_case_insensitive_dir(existing_dir: &Path) -> bool {
    is_case_insensitive_volume(existing_dir)
}

fn is_case_insensitive_volume(existing_dir: &Path) -> bool {
    use std::os::unix::fs::MetadataExt as _;
    let Ok(orig) = std::fs::metadata(existing_dir) else {
        return false;
    };
    let mut cur = existing_dir;
    while let Some(parent) = cur.parent() {
        if let Some(name) = cur.file_name().and_then(|n| n.to_str())
            && let Some(toggled_name) = flip_ascii_case_first(name)
        {
            let suffix = existing_dir.strip_prefix(cur).unwrap_or(Path::new(""));
            let mut probe = parent.join(toggled_name);
            if !suffix.as_os_str().is_empty() {
                probe = probe.join(suffix);
            }
            return std::fs::metadata(&probe)
                .is_ok_and(|m| (m.dev(), m.ino()) == (orig.dev(), orig.ino()));
        }
        cur = parent;
    }
    false
}

fn starts_with_ascii_ci(path: &Path, root: &Path) -> bool {
    let mut p_comps = path.components();
    for r in root.components() {
        let Some(p) = p_comps.next() else {
            return false;
        };
        let eq = match (p.as_os_str().to_str(), r.as_os_str().to_str()) {
            (Some(ps), Some(rs)) => ps.eq_ignore_ascii_case(rs),
            _ => p.as_os_str() == r.as_os_str(),
        };
        if !eq {
            return false;
        }
    }
    true
}

impl OutsidePath {
    /// Verify that `out` (absolute, or relative to the current directory)
    /// names a file outside `protected_root`, judged by spelling, symlink
    /// resolution, and `canonicalize` of the deepest existing ancestor (which
    /// normalizes case on case-insensitive volumes such as macOS APFS). A
    /// symlink at `out` itself is refused.
    pub fn verify(out: &Path, protected_root: &Path) -> Result<Self, OutsideError> {
        if out.components().any(|c| matches!(c, Component::ParentDir)) {
            return Err(OutsideError::ParentDir(out.to_path_buf()));
        }
        let abs = lexical_normalize(out).map_err(|e| OutsideError::Io(e.to_string()))?;
        let file_name = abs
            .file_name()
            .ok_or_else(|| OutsideError::NoFileName(out.to_path_buf()))?
            .to_os_string();
        if matches!(entry_kind(&abs), Ok(EntryKind::Symlink)) {
            return Err(OutsideError::Symlink(out.to_path_buf()));
        }
        let parent = abs.parent().unwrap_or(Path::new("/"));
        let real_parent = resolve_links(parent).map_err(|e| OutsideError::Io(e.to_string()))?;
        let real = real_parent.join(&file_name);
        if matches!(entry_kind(&real), Ok(EntryKind::Symlink)) {
            return Err(OutsideError::Symlink(out.to_path_buf()));
        }
        let canon =
            canonicalize_existing_prefix(&abs).map_err(|e| OutsideError::Io(e.to_string()))?;
        if matches!(entry_kind(&canon), Ok(EntryKind::Symlink)) {
            return Err(OutsideError::Symlink(out.to_path_buf()));
        }

        let protected = [
            lexical_normalize(protected_root).map_err(|e| OutsideError::Io(e.to_string()))?,
            resolve_links(protected_root).map_err(|e| OutsideError::Io(e.to_string()))?,
            canonicalize_existing_prefix(protected_root)
                .map_err(|e| OutsideError::Io(e.to_string()))?,
        ];
        let mut deepest_existing = canon.as_path();
        while !deepest_existing.exists() {
            let Some(p) = deepest_existing.parent() else {
                break;
            };
            deepest_existing = p;
        }
        let ci = is_case_insensitive_volume(deepest_existing);

        for cand in [&abs, &real, &canon] {
            for root in &protected {
                if cand.starts_with(root) || (ci && starts_with_ascii_ci(cand, root)) {
                    return Err(OutsideError::Inside(out.to_path_buf(), root.clone()));
                }
            }
        }
        Ok(Self { path: canon })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

fn walk_outside_parent_confined(
    out: &Path,
    protected_root: &Path,
) -> Result<(rustix::fd::OwnedFd, PathBuf, std::ffi::OsString, PathBuf), OutsideError> {
    use rustix::fs::{Mode, OFlags, fstat, mkdirat, openat};
    use std::os::unix::fs::MetadataExt as _;

    let _verified = OutsidePath::verify(out, protected_root)?;
    let abs = lexical_normalize(out).map_err(|e| OutsideError::Io(e.to_string()))?;
    let file_name = abs
        .file_name()
        .ok_or_else(|| OutsideError::NoFileName(out.to_path_buf()))?
        .to_os_string();
    let parent = abs.parent().unwrap_or(Path::new("/"));

    let canon_protected = canonicalize_existing_prefix(protected_root)
        .map_err(|e| OutsideError::Io(e.to_string()))?;
    let protected_dev_ino = std::fs::metadata(&canon_protected)
        .ok()
        .map(|m| (m.dev(), m.ino()));
    let ci = is_case_insensitive_volume(deepest_existing_ancestor(&canon_protected));

    let open_root = || -> Result<rustix::fd::OwnedFd, OutsideError> {
        let f = std::fs::File::open("/").map_err(|e| OutsideError::Io(e.to_string()))?;
        Ok(f.into())
    };
    let check_dir = |fd: &rustix::fd::OwnedFd, path: &Path| -> Result<(), OutsideError> {
        let st = fstat(fd).map_err(|e| OutsideError::Io(e.to_string()))?;
        if Some((st.st_dev as u64, st.st_ino as u64)) == protected_dev_ino
            || path_matches_prefix(path, &canon_protected, ci)
        {
            return Err(OutsideError::Inside(
                out.to_path_buf(),
                canon_protected.clone(),
            ));
        }
        Ok(())
    };

    let mut dir_fd = open_root()?;
    let mut cur_path = PathBuf::from("/");
    let mut ancestors: Vec<(rustix::fd::OwnedFd, PathBuf)> = Vec::new();
    let mut pending: Vec<(std::ffi::OsString, bool)> = parent
        .components()
        .rev()
        .map(|c| (c.as_os_str().to_owned(), false))
        .collect();
    let mut hops = 0usize;

    while let Some((seg, from_symlink)) = pending.pop() {
        match Path::new(&seg).components().next() {
            Some(Component::Prefix(_) | Component::RootDir | Component::CurDir) | None => continue,
            Some(Component::ParentDir) => {
                if !from_symlink {
                    return Err(OutsideError::ParentDir(out.to_path_buf()));
                }
                if let Some((prev_fd, prev_path)) = ancestors.pop() {
                    dir_fd = prev_fd;
                    cur_path = prev_path;
                }
                check_dir(&dir_fd, &cur_path)?;
                continue;
            }
            Some(Component::Normal(_)) => {}
        }

        let dir_flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let next_fd = match openat(&dir_fd, &seg, dir_flags, Mode::empty()) {
            Ok(fd) => fd,
            Err(rustix::io::Errno::NOENT) => {
                let candidate_dir = cur_path.join(&seg);
                if path_matches_prefix(&candidate_dir, &canon_protected, ci) {
                    return Err(OutsideError::Inside(
                        out.to_path_buf(),
                        canon_protected.clone(),
                    ));
                }
                match mkdirat(&dir_fd, &seg, Mode::from_raw_mode(0o755)) {
                    Ok(()) | Err(rustix::io::Errno::EXIST) => {}
                    Err(e) => {
                        return Err(OutsideError::Io(format!(
                            "mkdir {}: {e}",
                            seg.to_string_lossy()
                        )));
                    }
                }
                openat(&dir_fd, &seg, dir_flags, Mode::empty()).map_err(|e| {
                    if is_symlink_or_notdir(e) {
                        OutsideError::Symlink(candidate_dir.clone())
                    } else {
                        OutsideError::Io(format!("open dir {}: {e}", candidate_dir.display()))
                    }
                })?
            }
            Err(e) if is_symlink_or_notdir(e) => {
                let target = readlink_path(&dir_fd, &seg).map_err(|_| {
                    OutsideError::Io(format!(
                        "{} is not a directory",
                        cur_path.join(&seg).display()
                    ))
                })?;
                hops += 1;
                if hops > MAX_LINK_HOPS {
                    return Err(OutsideError::Io("too many symlinks".into()));
                }
                if target.is_absolute() {
                    ancestors.clear();
                    dir_fd = open_root()?;
                    cur_path = PathBuf::from("/");
                }
                for comp in target.components().rev() {
                    pending.push((comp.as_os_str().to_owned(), true));
                }
                continue;
            }
            Err(e) => {
                return Err(OutsideError::Io(format!(
                    "open {}: {e}",
                    cur_path.join(&seg).display()
                )));
            }
        };

        let next_path = cur_path.join(&seg);
        check_dir(&next_fd, &next_path)?;
        let prev_fd = std::mem::replace(&mut dir_fd, next_fd);
        let prev_path = std::mem::replace(&mut cur_path, next_path);
        ancestors.push((prev_fd, prev_path));
    }

    let final_path = cur_path.join(&file_name);
    if path_matches_prefix(&final_path, &canon_protected, ci) {
        return Err(OutsideError::Inside(
            out.to_path_buf(),
            canon_protected.clone(),
        ));
    }
    Ok((dir_fd, cur_path, file_name, final_path))
}

/// Descriptor-relative startup open for `mail shadow --watch --out`:
/// walks from `/` component-by-component with `openat(O_DIRECTORY | O_NOFOLLOW)`,
/// resolves directory symlinks (including `..` inside symlink targets against the
/// held ancestor descriptor stack), creates missing directories via `mkdirat`,
/// verifies at every step that the held directory is outside `protected_root`,
/// and opens/creates the leaf via `openat(O_RDWR | O_APPEND | O_CREAT | O_NOFOLLOW)`.
pub fn open_outside_rw_append_confined(
    out: &Path,
    protected_root: &Path,
    mode: u32,
) -> Result<(PathBuf, std::fs::File, std::fs::Metadata), OutsideError> {
    use rustix::fs::{Mode, OFlags, openat};

    let (dir_fd, _parent_path, file_name, final_path) =
        walk_outside_parent_confined(out, protected_root)?;

    let leaf_flags = OFlags::RDWR
        | OFlags::APPEND
        | OFlags::CREATE
        | OFlags::NOFOLLOW
        | OFlags::NONBLOCK
        | OFlags::CLOEXEC;
    #[allow(clippy::unnecessary_cast)]
    let raw_mode = mode as rustix::fs::RawMode;
    let mut leaf_attempt = 0u8;
    let leaf_fd = loop {
        match openat(
            &dir_fd,
            &file_name,
            leaf_flags,
            Mode::from_raw_mode(raw_mode),
        ) {
            Ok(fd) => break fd,
            Err(rustix::io::Errno::NOENT) if leaf_attempt < 4 => {
                leaf_attempt += 1;
                continue;
            }
            Err(e) if e == rustix::io::Errno::LOOP || e == rustix::io::Errno::MLINK => {
                return Err(OutsideError::Symlink(out.to_path_buf()));
            }
            Err(e) => {
                return Err(OutsideError::Io(format!(
                    "open {}: {e}",
                    final_path.display()
                )));
            }
        }
    };
    let file = std::fs::File::from(leaf_fd);
    let meta = file
        .metadata()
        .map_err(|e| OutsideError::Io(e.to_string()))?;
    if !meta.is_file() {
        return Err(OutsideError::Io(format!(
            "{} is not a regular file",
            final_path.display()
        )));
    }
    Ok((final_path, file, meta))
}

/// Descriptor-confined atomic snapshot write outside `protected_root`:
/// creates any missing parent directories via `mkdirat` on verified descriptors,
/// then creates the exclusive temporary sibling and renames it into place via
/// `openat` + `renameat` relative to the held parent descriptor so no pathname
/// traversal occurs after verification.
pub fn write_outside_atomic_confined(
    out: &Path,
    protected_root: &Path,
    bytes: &[u8],
    mode: u32,
) -> Result<PathBuf, OutsideError> {
    use rustix::fs::{AtFlags, FileType, renameat, statat, unlinkat};

    let (dir_fd, _parent_path, file_name, final_path) =
        walk_outside_parent_confined(out, protected_root)?;

    let check_not_symlink = || -> Result<(), OutsideError> {
        match statat(&dir_fd, &file_name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(st) if FileType::from_raw_mode(st.st_mode) == FileType::Symlink => {
                Err(OutsideError::Symlink(out.to_path_buf()))
            }
            Ok(_) | Err(rustix::io::Errno::NOENT) => Ok(()),
            Err(e) => Err(OutsideError::Io(format!(
                "stat {}: {e}",
                final_path.display()
            ))),
        }
    };
    check_not_symlink()?;

    let tmp_name = write_temp_at(&dir_fd, "rex-wave", bytes, mode)
        .map_err(|e| OutsideError::Io(format!("write {}: {e}", final_path.display())))?;

    if let Err(e) = check_not_symlink() {
        let _ = unlinkat(&dir_fd, &tmp_name, AtFlags::empty());
        return Err(e);
    }

    if let Err(e) = renameat(&dir_fd, &tmp_name, &dir_fd, &file_name) {
        let _ = unlinkat(&dir_fd, &tmp_name, AtFlags::empty());
        return Err(OutsideError::Io(format!(
            "rename {}: {e}",
            final_path.display()
        )));
    }
    Ok(final_path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn outside_path_refuses_inside_symlink_and_dotdot() {
        let dir = tempfile::tempdir().unwrap();
        let base = real_path(dir.path()).unwrap();
        let protected = base.join("interchange");
        std::fs::create_dir_all(protected.join("mail")).unwrap();
        let free = base.join("out");
        std::fs::create_dir_all(&free).unwrap();

        let ok = OutsidePath::verify(&free.join("shadow.jsonl"), &protected).unwrap();
        assert_eq!(ok.path(), free.join("shadow.jsonl"));
        let not_yet = OutsidePath::verify(&free.join("new/dir/x.jsonl"), &protected).unwrap();
        assert_eq!(not_yet.path(), free.join("new/dir/x.jsonl"));

        assert!(matches!(
            OutsidePath::verify(&protected.join("mail/x"), &protected),
            Err(OutsideError::Inside(..))
        ));
        assert!(matches!(
            OutsidePath::verify(&free.join("../interchange/x"), &protected),
            Err(OutsideError::ParentDir(_))
        ));

        let hop = base.join("hop");
        symlink(&protected, &hop).unwrap();
        assert!(matches!(
            OutsidePath::verify(&hop.join("later/x"), &protected),
            Err(OutsideError::Inside(..))
        ));
        let leaf = free.join("leaf");
        symlink(protected.join("acks.jsonl"), &leaf).unwrap();
        assert!(matches!(
            OutsidePath::verify(&leaf, &protected),
            Err(OutsideError::Symlink(_))
        ));

        if is_case_insensitive_volume(&base) {
            let house = base.join("House");
            let inter = house.join("interchange");
            std::fs::create_dir_all(&inter).unwrap();
            let upper_direct = base.join("HOUSE").join("INTERCHANGE").join("shadow.jsonl");
            assert!(matches!(
                OutsidePath::verify(&upper_direct, &inter),
                Err(OutsideError::Inside(..))
            ));
            let upper_sub = base
                .join("HOUSE")
                .join("INTERCHANGE")
                .join("not-yet")
                .join("shadow.jsonl");
            assert!(matches!(
                OutsidePath::verify(&upper_sub, &inter),
                Err(OutsideError::Inside(..))
            ));
        }
    }

    #[test]
    fn guard_refuses_home_root_names_and_nested_roots() {
        let dir = tempfile::tempdir().unwrap();
        let base = real_path(dir.path()).unwrap();
        let prot = base.join("prod");
        let guard = ProtectedRootsGuard::resolve(&Protection {
            roots: vec![prot.clone()],
            names: vec!["secret".into()],
        })
        .unwrap();
        assert!(guard.check(Path::new("/"), Path::new("/")).is_err());
        assert!(guard.check(&prot.join("x"), &prot).is_err());
        assert!(guard.check(&base, &base).is_err());
        assert!(guard.check(&base.join("a/secret/b"), &base).is_err());
        assert!(guard.check(&base.join("sandbox"), &base).is_ok());
        if is_case_insensitive_volume(&base) {
            assert!(
                guard.check(&base.join("PROD/x"), &prot).is_err(),
                "case-variant of protected root must be refused on case-insensitive volume"
            );
            assert!(
                guard.check(&base.join("a/SECRET/b"), &base).is_err(),
                "case-variant of protected folder name must be refused on case-insensitive volume"
            );
        }
    }

    #[test]
    fn confined_outside_open_allows_relative_parent_symlink_outside_and_refuses_into_protected() {
        let dir = tempfile::tempdir().unwrap();
        let base = real_path(dir.path()).unwrap();
        let protected = base.join("interchange");
        let ui = base.join("ui");
        let logs = base.join("logs");
        std::fs::create_dir_all(&protected).unwrap();
        std::fs::create_dir_all(&ui).unwrap();
        std::fs::create_dir_all(&logs).unwrap();

        symlink("../logs", ui.join("logs")).unwrap();
        let out_via_rel_link = ui.join("logs/sub/shadow.jsonl");
        let (final_path, _f, meta) =
            open_outside_rw_append_confined(&out_via_rel_link, &protected, 0o644).unwrap();
        assert!(meta.is_file());
        assert_eq!(final_path, logs.join("sub/shadow.jsonl"));

        let snap_path = write_outside_atomic_confined(
            &ui.join("logs/sub/snap.jsonl"),
            &protected,
            b"{}\n",
            0o644,
        )
        .unwrap();
        assert_eq!(snap_path, logs.join("sub/snap.jsonl"));

        symlink("../interchange", ui.join("escape")).unwrap();
        let escape_err = open_outside_rw_append_confined(
            &ui.join("escape/newdir/shadow.jsonl"),
            &protected,
            0o644,
        )
        .unwrap_err();
        assert!(
            matches!(escape_err, OutsideError::Inside(..)),
            "got {escape_err:?}"
        );
        assert!(!protected.join("newdir").exists());
    }
}
