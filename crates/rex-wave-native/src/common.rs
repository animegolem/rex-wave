//! Shared native runner primitives re-exported from [`rex_wave_host_common`]
//! plus native Claude/Codex lifecycle and activity helpers.

use rex_wave_api::read::AgentEventKind;
use rex_wave_api::wave::{Activity, Observation, PendingInteraction};
use rex_wave_api::{ApiError, HostInteractionId, HostThreadId, RoleName, WaveSlug};
use rex_wave_host_common::{PgidSlot, claim_and_kill_pgid};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

pub use rex_wave_host_common::backend::{
    BoundedLine, ErasedBackend, MAX_ARCHIVED_WORKERS, MAX_STDOUT_LINE_BYTES, ObserverItem,
    STDIN_WRITE_TIMEOUT, StdinLine, WorkerRegistry, flush_observer, format_thread_id,
    has_non_empty_granted_permissions, parse_prefixed_thread_id,
    provision_worker_token as provision_native_worker_token, read_bounded_line,
    reject_non_empty_granted_permissions, revoke_worker_token as revoke_native_worker_token,
    spawn_stdin_writer, spawn_worker_observer, truncate_summary, write_stdin_line,
};
pub use rex_wave_host_common::env::{SCRUBBED_DAEMON_ENV, scrub_daemon_env};
pub use rex_wave_host_common::feed::ThreadEventLog;

/// Explicit worker lifecycle state shared by native Claude and Codex runners,
/// replacing independent `retiring` / `retired` / `dead` atomic booleans.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeLifecycle {
    /// Active (or cleanly resumable between turns).
    Live,
    /// Child process exited unresumably before retirement.
    Dead,
    /// Retirement has started; process group teardown is in progress.
    Retiring,
    /// Retirement completed and the terminal `Archived` observation was emitted.
    Retired,
}

impl NativeLifecycle {
    pub fn is_retiring_or_retired(self) -> bool {
        matches!(self, Self::Retiring | Self::Retired)
    }

    pub fn is_retired(self) -> bool {
        matches!(self, Self::Retired)
    }

    pub fn is_dead(self) -> bool {
        matches!(self, Self::Dead)
    }

    /// Transitions `Live -> Dead`; never overwrites `Retiring` or `Retired`.
    pub fn mark_dead(&mut self) {
        if *self == Self::Live {
            *self = Self::Dead;
        }
    }

    /// Transitions `Live | Dead -> Retiring`; preserves `Retired`.
    pub fn begin_retire(&mut self) {
        if !matches!(self, Self::Retired) {
            *self = Self::Retiring;
        }
    }

    /// Transitions to `Retired`, returning `true` iff this call performed the
    /// one-time transition (so callers emit `Observation::Archived` at most once).
    pub fn finish_retire(&mut self) -> bool {
        if *self == Self::Retired {
            false
        } else {
            *self = Self::Retired;
            true
        }
    }
}

pub fn push_cancelled_prompts(log_lock: &Mutex<ThreadEventLog>, cancelled: Vec<String>, why: &str) {
    if cancelled.is_empty() {
        return;
    }
    let mut log = log_lock.lock().unwrap_or_else(|e| e.into_inner());
    for queued in cancelled {
        let preview = truncate_summary(queued.trim(), 160);
        log.push_event(AgentEventKind::Other {
            bb_type: format!("cancelled_queued_prompt ({why}): {preview}"),
        });
    }
}

pub fn emit_worker_activity(
    log_lock: &Mutex<ThreadEventLog>,
    observer: &mpsc::UnboundedSender<ObserverItem>,
    thread: &HostThreadId,
    activity: Activity,
    include_settled: bool,
) {
    let (host_seq, settled_seq) = {
        let mut log = log_lock.lock().unwrap_or_else(|e| e.into_inner());
        log.activity = activity.clone();
        match &activity {
            Activity::Blocked { interaction } => {
                log.pending = Some(interaction.clone());
            }
            _ => {
                log.pending = None;
            }
        }
        let hseq = log.next_host_seq();
        let sseq = include_settled.then(|| log.last_event_seq()).flatten();
        (hseq, sseq)
    };
    let _ = observer.send(ObserverItem::Observe(
        Observation::activity_with_seq_and_bounds(
            activity,
            thread.clone(),
            Some(host_seq),
            settled_seq,
            Vec::new(),
        ),
    ));
}

pub fn emit_post_resolve_activity(
    log_lock: &Mutex<ThreadEventLog>,
    observer: &mpsc::UnboundedSender<ObserverItem>,
    thread: &HostThreadId,
    resolved_id: &HostInteractionId,
    next_blocked: Option<PendingInteraction>,
) {
    match next_blocked {
        Some(next_interaction) => {
            emit_worker_activity(
                log_lock,
                observer,
                thread,
                Activity::Blocked {
                    interaction: next_interaction,
                },
                false,
            );
        }
        None => {
            let still_blocked_on_this = {
                let log = log_lock.lock().unwrap_or_else(|e| e.into_inner());
                matches!(
                    &log.activity,
                    Activity::Blocked { interaction: cur } if &cur.id == resolved_id
                )
            };
            if still_blocked_on_this {
                emit_worker_activity(log_lock, observer, thread, Activity::Working, false);
            }
        }
    }
}

/// Returns or creates the per-thread async spawn serialization mutex for a
/// native bridge.
pub fn thread_spawn_lock(
    locks: &Mutex<HashMap<HostThreadId, Arc<tokio::sync::Mutex<()>>>>,
    thread: &HostThreadId,
) -> Arc<tokio::sync::Mutex<()>> {
    let mut guard = locks.lock().unwrap_or_else(|e| e.into_inner());
    guard
        .entry(thread.clone())
        .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
        .clone()
}

/// Looks up the active `ThreadEventLog` for `(wave, role)` inside a native
/// bridge's `WorkerRegistry`.
pub fn lookup_worker_log<W, F>(
    registry: &Mutex<WorkerRegistry<W>>,
    wave: &WaveSlug,
    role: &RoleName,
    harness_label: &str,
    get_log: F,
) -> Result<Arc<Mutex<ThreadEventLog>>, ApiError>
where
    F: FnOnce(&W) -> Arc<Mutex<ThreadEventLog>>,
{
    registry
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get_role(wave, role)
        .map(|w| get_log(&w))
        .ok_or_else(|| ApiError::NotFound {
            what: format!("{harness_label} worker @{wave}/{role}"),
        })
}

/// RAII rollback guard for native worker spawns: if dropped before `disarm()`,
/// runs the harness-specific core-state teardown callback, kills the spawned
/// process group, and revokes the provisioned worker capability token.
pub struct SpawnRollbackGuard<F: FnOnce()> {
    state_dir: Option<PathBuf>,
    thread: HostThreadId,
    pgid_slot: PgidSlot,
    on_abort: Option<F>,
}

impl<F: FnOnce()> SpawnRollbackGuard<F> {
    pub fn new(
        state_dir: Option<PathBuf>,
        thread: HostThreadId,
        pgid_slot: PgidSlot,
        on_abort: F,
    ) -> Self {
        Self {
            state_dir,
            thread,
            pgid_slot,
            on_abort: Some(on_abort),
        }
    }

    pub fn disarm(&mut self) {
        self.on_abort = None;
    }
}

impl<F: FnOnce()> Drop for SpawnRollbackGuard<F> {
    fn drop(&mut self) {
        let Some(on_abort) = self.on_abort.take() else {
            return;
        };
        on_abort();
        claim_and_kill_pgid(&self.pgid_slot);
        revoke_native_worker_token(self.state_dir.as_deref(), &self.thread);
    }
}
