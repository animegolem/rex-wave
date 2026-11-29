//! `couriers.d/` executable discovery, protected-roots validation, and
//! process-group guarded subprocess execution.

use super::protocol::*;
use rex_wave_fs::{EntryKind, ProtectedRootsGuard, SafeName, load_protected_roots};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};

/// One discovered entry inside `couriers.d/`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiscoveredCourier {
    pub name: String,
    pub path: PathBuf,
    pub executable: bool,
}

fn is_executable_file(path: &Path) -> Result<bool, std::io::Error> {
    let (_file, meta) = rex_wave_fs::open_regular_nofollow(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        Ok((meta.permissions().mode() & 0o111) != 0)
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        Ok(true)
    }
}

/// Discovers regular non-symlink entries in `dir`, rejecting directories or files
/// inside `protected-roots` when `guard` is provided.
pub fn discover_couriers_dir(
    dir: &Path,
    guard: Option<&ProtectedRootsGuard>,
) -> Vec<DiscoveredCourier> {
    if rex_wave_fs::entry_kind(dir).ok() != Some(EntryKind::Dir) {
        return Vec::new();
    }
    let verified_dir = match guard {
        Some(g) => match g.verify_dir(dir) {
            Ok(d) => d,
            Err(_) => return Vec::new(),
        },
        None => dir.to_path_buf(),
    };
    let Ok(rd) = std::fs::read_dir(&verified_dir) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in rd.flatten() {
        let name_os = entry.file_name();
        let Some(name) = name_os.to_str() else {
            continue;
        };
        if name.starts_with('.') || name.ends_with('~') {
            continue;
        }
        if SafeName::parse(name).is_err() {
            continue;
        }
        let full = entry.path();
        if rex_wave_fs::entry_kind(&full).ok() != Some(EntryKind::File) {
            continue;
        }
        if let Some(g) = guard
            && g.check(&full, &full).is_err()
        {
            continue;
        }
        let executable = is_executable_file(&full).unwrap_or(false);
        out.push(DiscoveredCourier {
            name: name.to_owned(),
            path: full,
            executable,
        });
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

/// Resolves one named executable adapter inside `couriers_dir` with descriptor-anchored
/// `O_DIRECTORY | O_NOFOLLOW` + `protected-roots` verification.
pub fn resolve_courier_executable(
    dir: &Path,
    adapter_name: &str,
    guard: Option<&ProtectedRootsGuard>,
) -> Result<Option<PathBuf>, String> {
    SafeName::parse(adapter_name)
        .map_err(|e| format!("invalid courier adapter name '{adapter_name}': {e}"))?;
    match rex_wave_fs::entry_kind(dir) {
        Ok(EntryKind::Dir) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Ok(_) => {
            return Err(format!(
                "couriers_dir {} is not a real directory",
                dir.display()
            ));
        }
        Err(e) => return Err(format!("inspect couriers_dir {}: {e}", dir.display())),
    }
    let (dir_file, verified_dir) = match guard {
        Some(g) => g
            .open_verified_dir(dir)
            .map_err(|e| format!("couriers_dir rejected by protected-roots: {e}"))?,
        None => {
            let f = rex_wave_fs::open_dir_nofollow(dir)
                .map_err(|e| format!("open couriers_dir {}: {e}", dir.display()))?;
            (f, dir.to_path_buf())
        }
    };
    let full = verified_dir.join(adapter_name);
    if let Some(g) = guard
        && let Err(e) = g.check(&full, &full)
    {
        return Err(format!("courier adapter rejected by protected-roots: {e}"));
    }
    match rex_wave_fs::open_regular_at(&dir_file, adapter_name) {
        Ok((_file, meta)) => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                if (meta.permissions().mode() & 0o111) != 0 {
                    Ok(Some(full))
                } else {
                    Ok(None)
                }
            }
            #[cfg(not(unix))]
            {
                let _ = meta;
                Ok(Some(full))
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("open courier {}: {e}", full.display())),
    }
}

async fn read_bounded_into<R: AsyncRead + Unpin>(
    mut reader: R,
    dst: Arc<std::sync::Mutex<(Vec<u8>, bool)>>,
    limit: usize,
) {
    let mut buf = [0u8; 4096];
    loop {
        match reader.read(&mut buf).await {
            Ok(0) => break,
            Ok(n) => {
                let mut guard = dst.lock().unwrap_or_else(|e| e.into_inner());
                let avail = limit.saturating_sub(guard.0.len());
                if avail > 0 {
                    let take = avail.min(n);
                    guard.0.extend_from_slice(&buf[..take]);
                    if n > take {
                        guard.1 = true;
                    }
                } else {
                    guard.1 = true;
                }
            }
            Err(_) => break,
        }
    }
}

#[cfg(unix)]
fn signal_process_group(raw_pid: u32, sig: rustix::process::Signal) {
    if let Ok(raw_i32) = i32::try_from(raw_pid)
        && let Some(pid) = rustix::process::Pid::from_raw(raw_i32)
    {
        let _ = rustix::process::kill_process_group(pid, sig);
    }
}

async fn reap_process_group_hard(child_pid: Option<u32>, grace_ms: u64) {
    #[cfg(unix)]
    if let Some(pid) = child_pid {
        // Post-wait group signaling reaps descendants that stayed in `child_pid`'s
        // process group. A grandchild that called `setsid()` leaves the group (leaving
        // only the negligible theoretical PGID-reuse window after leader wait), which is
        // already bounded on the caller side by `PIPE_DRAIN_GRACE_MS` + reader `abort()`.
        signal_process_group(pid, rustix::process::Signal::TERM);
        if grace_ms > 0 {
            tokio::time::sleep(Duration::from_millis(grace_ms)).await;
        }
        signal_process_group(pid, rustix::process::Signal::KILL);
    }
    #[cfg(not(unix))]
    {
        let _ = (child_pid, grace_ms);
    }
}

struct CourierSubprocessGuard {
    armed: bool,
    child_pid: Option<u32>,
    stdout_handle: tokio::task::AbortHandle,
    stderr_handle: tokio::task::AbortHandle,
}

impl Drop for CourierSubprocessGuard {
    fn drop(&mut self) {
        if self.armed {
            #[cfg(unix)]
            if let Some(pid) = self.child_pid {
                signal_process_group(pid, rustix::process::Signal::KILL);
            }
            self.stdout_handle.abort();
            self.stderr_handle.abort();
        }
    }
}

/// Spawns a verified `couriers.d/<adapter>` executable in its own process group,
/// binding execution to the `O_NOFOLLOW` descriptor via [`rex_wave_fs::stage_verified_executable`],
/// enforcing `ProtectedRootsGuard` fail-closed, bounding both `child.wait()` and pipe
/// drain under `timeout`, and redacting any active `canary_token` from diagnostics.
pub async fn invoke_courier_script(
    path: &Path,
    claim: &DeliveryClaim,
    timeout: Duration,
    guard: Option<&ProtectedRootsGuard>,
) -> CourierReply {
    let secret = claim.canary_token.as_deref();
    let owned_guard: ProtectedRootsGuard;
    let effective_guard: &ProtectedRootsGuard = match guard {
        Some(g) => g,
        None => match load_protected_roots().and_then(|p| ProtectedRootsGuard::resolve(&p)) {
            Ok(g) => {
                owned_guard = g;
                &owned_guard
            }
            Err(e) => {
                return CourierReply::pre_spawn_unknown(
                    "protected-roots-unavailable",
                    Some(format!("failed to load protected-roots: {e}")),
                )
                .redact_secret(secret);
            }
        },
    };
    invoke_courier_script_guarded(path, claim, timeout, effective_guard).await
}

pub(super) async fn invoke_courier_script_guarded(
    path: &Path,
    claim: &DeliveryClaim,
    timeout: Duration,
    guard: &ProtectedRootsGuard,
) -> CourierReply {
    let secret = claim.canary_token.as_deref();
    if rex_wave_fs::entry_kind(path).ok() != Some(EntryKind::File) {
        return CourierReply::pre_spawn_unknown(
            "invalid-adapter",
            Some(format!("{} is not a regular file", path.display())),
        )
        .redact_secret(secret);
    }
    if let Err(e) = guard.check(path, path) {
        return CourierReply::pre_spawn_unknown(
            "protected-root",
            Some(format!("adapter rejected by protected-roots: {e}")),
        )
        .redact_secret(secret);
    }
    let Some(parent) = path.parent() else {
        return CourierReply::pre_spawn_unknown(
            "invalid-adapter",
            Some(format!("{} has no parent directory", path.display())),
        )
        .redact_secret(secret);
    };
    let Some(leaf) = path.file_name().and_then(|n| n.to_str()) else {
        return CourierReply::pre_spawn_unknown(
            "invalid-adapter",
            Some(format!("{} has invalid UTF-8 file name", path.display())),
        )
        .redact_secret(secret);
    };
    let (parent_dir_file, canon_parent) = match guard.open_verified_dir(parent) {
        Ok(pair) => pair,
        Err(e) => {
            return CourierReply::pre_spawn_unknown(
                "protected-root",
                Some(format!("adapter parent rejected by protected-roots: {e}")),
            )
            .redact_secret(secret);
        }
    };
    let canon_candidate = canon_parent.join(leaf);
    if let Err(e) = guard.check(&canon_candidate, path) {
        return CourierReply::pre_spawn_unknown(
            "protected-root",
            Some(format!("adapter rejected by protected-roots: {e}")),
        )
        .redact_secret(secret);
    }

    let staged = match rex_wave_fs::stage_verified_executable_at(
        &parent_dir_file,
        &canon_parent,
        leaf,
        MAX_COURIER_EXECUTABLE_BYTES,
    ) {
        Ok(s) => s,
        Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => {
            return CourierReply::pre_spawn_unknown("not-executable", Some(e.to_string()))
                .redact_secret(secret);
        }
        Err(e) => {
            return CourierReply::pre_spawn_unknown("open-failed", Some(e.to_string()))
                .redact_secret(secret);
        }
    };
    drop(parent_dir_file);

    let mut payload = match serde_json::to_vec(claim) {
        Ok(bytes) => bytes,
        Err(e) => {
            return CourierReply::pre_spawn_unknown("serialize-failed", Some(e.to_string()))
                .redact_secret(secret);
        }
    };
    payload.push(b'\n');

    let mut cmd = tokio::process::Command::new(staged.path());
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .env_remove("REX_WAVE_TOKEN")
        .env_remove("REX_WAVE_BB_TOKEN")
        .env_remove("REX_WAVE_T3_TOKEN")
        .env_remove("REX_WAVE_WORKER_THREAD_ID")
        .env("REX_WAVE_COURIER_SCHEMA", COURIER_CLAIM_SCHEMA.to_string())
        .env("REX_WAVE_COURIER_ORIGIN", &canon_candidate)
        .env("REX_WAVE_SEAT", claim.seat.as_str())
        .env("REX_WAVE_MACHINE_ID", &claim.machine_id)
        .env("REX_WAVE_INCARNATION_ID", claim.incarnation_id.as_str());
    #[cfg(unix)]
    {
        cmd.process_group(0);
    }

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            return CourierReply::pre_spawn_unknown(
                "spawn-failed",
                Some(format!("spawn {}: {e}", canon_candidate.display())),
            )
            .redact_secret(secret);
        }
    };
    let child_pid = child.id();

    let mut stdin = child.stdin.take();
    let stdout = child.stdout.take();
    let stderr = child.stderr.take();

    let stdout_buf = Arc::new(std::sync::Mutex::new((Vec::new(), false)));
    let stderr_buf = Arc::new(std::sync::Mutex::new((Vec::new(), false)));
    let stdout_buf_task = stdout_buf.clone();
    let stderr_buf_task = stderr_buf.clone();

    let stdout_task = tokio::spawn(async move {
        if let Some(r) = stdout {
            read_bounded_into(r, stdout_buf_task, MAX_COURIER_STDOUT_BYTES).await;
        }
    });
    let stderr_task = tokio::spawn(async move {
        if let Some(r) = stderr {
            read_bounded_into(r, stderr_buf_task, MAX_COURIER_STDERR_BYTES).await;
        }
    });
    let mut subproc_guard = CourierSubprocessGuard {
        armed: true,
        child_pid,
        stdout_handle: stdout_task.abort_handle(),
        stderr_handle: stderr_task.abort_handle(),
    };

    let deadline = tokio::time::Instant::now() + timeout;
    let wait_fut = async {
        if let Some(mut s) = stdin.take() {
            let _ = s.write_all(&payload).await;
            let _ = s.shutdown().await;
            drop(s);
        }
        child.wait().await
    };

    let reply = match tokio::time::timeout_at(deadline, wait_fut).await {
        Ok(Ok(status)) => {
            // Bound stdout/stderr drain so a background descendant holding a pipe open
            // can never stall CourierHub past `PIPE_DRAIN_GRACE_MS` or `deadline`.
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let drain_budget = Duration::from_millis(PIPE_DRAIN_GRACE_MS).min(remaining);
            let drain_both = async {
                let _ = stdout_task.await;
                let _ = stderr_task.await;
            };
            if tokio::time::timeout(drain_budget, drain_both)
                .await
                .is_err()
            {
                reap_process_group_hard(child_pid, 50).await;
                subproc_guard.stdout_handle.abort();
                subproc_guard.stderr_handle.abort();
            }
            subproc_guard.armed = false;

            let (stdout_bytes, stdout_truncated) =
                stdout_buf.lock().unwrap_or_else(|e| e.into_inner()).clone();
            let (stderr_bytes, stderr_truncated) =
                stderr_buf.lock().unwrap_or_else(|e| e.into_inner()).clone();
            if !status.success() {
                let code_str = status
                    .code()
                    .map_or_else(|| "signal".to_owned(), |c| c.to_string());
                let detail = if secret.is_some() && (stderr_truncated || stdout_truncated) {
                    Some(
                        "[diagnostic omitted: output exceeded capture cap during canary ring]"
                            .into(),
                    )
                } else {
                    let stderr_text = String::from_utf8_lossy(&stderr_bytes).trim().to_owned();
                    if !stderr_text.is_empty() {
                        clean_opt_text(Some(redact_raw_secret(stderr_text, secret)), 512)
                    } else {
                        let stdout_text = String::from_utf8_lossy(&stdout_bytes).trim().to_owned();
                        clean_opt_text(Some(redact_raw_secret(stdout_text, secret)), 512)
                    }
                };
                CourierReply::unknown(format!("exit-{code_str}"), detail)
            } else {
                let mut parsed = parse_courier_stdout_redacted(&stdout_bytes, secret);
                if secret.is_some() && stdout_truncated {
                    if parsed.reason.is_some() {
                        parsed.reason = Some("redacted-cap".into());
                    }
                    if parsed.detail.is_some() {
                        parsed.detail = Some(
                            "[diagnostic omitted: output exceeded capture cap during canary ring]"
                                .into(),
                        );
                    }
                }
                parsed
            }
        }
        Ok(Err(e)) => {
            reap_process_group_hard(child_pid, 0).await;
            subproc_guard.stdout_handle.abort();
            subproc_guard.stderr_handle.abort();
            subproc_guard.armed = false;
            CourierReply::unknown("wait-failed", Some(e.to_string()))
        }
        Err(_) => {
            // Router-enforced timeout: SIGTERM -> grace -> unconditional SIGKILL on the
            // entire process group so surviving descendants are always reaped.
            #[cfg(unix)]
            if let Some(pid) = child_pid {
                signal_process_group(pid, rustix::process::Signal::TERM);
            }
            let _ = tokio::time::timeout(Duration::from_millis(KILL_GRACE_MS), child.wait()).await;
            #[cfg(unix)]
            if let Some(pid) = child_pid {
                signal_process_group(pid, rustix::process::Signal::KILL);
            }
            let _ = child.kill().await;
            let _ = tokio::time::timeout(Duration::from_millis(250), child.wait()).await;
            subproc_guard.stdout_handle.abort();
            subproc_guard.stderr_handle.abort();
            subproc_guard.armed = false;
            CourierReply::unknown(
                "timeout",
                Some(format!(
                    "adapter {} exceeded {}ms timeout",
                    canon_candidate.display(),
                    timeout.as_millis()
                )),
            )
        }
    };
    drop(staged);
    reply.redact_secret(secret)
}
