//! Room task-thread decision logic: lease claims, heartbeats, transitions,
//! updates, CAS revision checks, and dependency graph validation.

use crate::mentions::resolve_mentions_for_room;
use crate::state::{RoomState, TaskLifecycle, TaskRecord};
use rex_wave_api::room::*;
use rex_wave_api::*;
use rex_wave_runtime::DecideCtx;

const DEFAULT_TASK_LEASE_TTL_MS: u64 = 300_000;

fn validate_ttl(ttl_ms: Option<u64>) -> Result<u64, ApiError> {
    match ttl_ms {
        Some(0) => Err(ApiError::Invalid(InvalidId {
            what: "ttl_ms".into(),
            reason: "must be >= 1 ms".into(),
        })),
        Some(ms) => Ok(ms),
        None => Ok(DEFAULT_TASK_LEASE_TTL_MS),
    }
}

fn require_task(state: &RoomState, seq: Seq) -> Result<&TaskRecord, ApiError> {
    state.tasks.get(&seq).ok_or_else(|| ApiError::NotFound {
        what: format!("task seq {} in room", seq.0),
    })
}

fn check_expected_rev(task: &TaskRecord, expected_rev: Option<u64>) -> Result<(), ApiError> {
    if let Some(expected) = expected_rev
        && expected != task.rev
    {
        return Err(ApiError::conflict_with(
            format!(
                "task seq {} is at rev {}, expected {expected}",
                task.seq.0, task.rev
            ),
            ConflictData::RevisionConflict {
                expected,
                actual: task.rev,
            },
        ));
    }
    Ok(())
}

fn lease_fenced_err(task: &TaskRecord, expected: LeaseEpoch, detail: String) -> ApiError {
    let (actual, holder) = task.current_epoch_and_holder();
    ApiError::conflict_with(
        detail,
        ConflictData::LeaseFenced {
            expected,
            actual,
            holder,
        },
    )
}

pub(crate) fn validate_dep_seq(
    state: &RoomState,
    task_seq: Seq,
    dep: Seq,
    what: &str,
) -> Result<(), ApiError> {
    if dep == task_seq {
        return Err(ApiError::Invalid(InvalidId {
            what: what.into(),
            reason: format!("task seq {} cannot depend on itself", task_seq.0),
        }));
    }
    if !state.tasks.contains_key(&dep) {
        if state.posts.contains_key(&dep) {
            return Err(ApiError::Invalid(InvalidId {
                what: what.into(),
                reason: format!("seq {} is a message, not a task root in this room", dep.0),
            }));
        }
        return Err(ApiError::NotFound {
            what: format!("task seq {} in room", dep.0),
        });
    }
    Ok(())
}

pub(crate) fn decide_task_claim(
    state: &RoomState,
    c: &TaskClaim,
    ctx: &DecideCtx,
) -> Result<Vec<RoomEvent>, ApiError> {
    if c.force && !ctx.by().is_operator() {
        return Err(ApiError::Denied {
            principal: ctx.by().to_string(),
            action: format!("force-claim task seq {}", c.task.0),
        });
    }
    let ttl_ms = validate_ttl(c.ttl_ms)?;
    let task = require_task(state, c.task)?;
    check_expected_rev(task, c.expected_rev)?;

    match &task.lifecycle {
        TaskLifecycle::Open | TaskLifecycle::Review | TaskLifecycle::Blocked => {}
        TaskLifecycle::Claimed(lease) => {
            if lease.expires_at > ctx.at() {
                return Err(lease_fenced_err(
                    task,
                    LeaseEpoch(0),
                    format!(
                        "task seq {} is actively claimed by {} at epoch {}",
                        c.task.0, lease.holder, lease.epoch.0
                    ),
                ));
            }
        }
        TaskLifecycle::Done | TaskLifecycle::Cancelled => {
            return Err(ApiError::conflict(format!(
                "cannot claim terminal task seq {} in status {:?}",
                c.task.0,
                task.status()
            )));
        }
    }

    let unmet = state.unmet_needs(task);
    let force_allowed = c.force && ctx.by().is_operator();
    if !unmet.is_empty() && !force_allowed {
        return Err(ApiError::conflict_with(
            format!("task seq {} has unmet dependencies: {:?}", c.task.0, unmet),
            ConflictData::UnmetNeeds { unmet },
        ));
    }

    let lease = TaskLease {
        holder: ctx.by().clone(),
        epoch: task.last_epoch.next(),
        claimed_at: ctx.at(),
        expires_at: UnixMs(ctx.at().0.saturating_add(ttl_ms)),
    };
    Ok(vec![RoomEvent::TaskClaimed {
        task: c.task,
        rev: task.rev + 1,
        lease,
    }])
}

pub(crate) fn decide_task_heartbeat(
    state: &RoomState,
    c: &TaskHeartbeat,
    ctx: &DecideCtx,
) -> Result<Vec<RoomEvent>, ApiError> {
    let ttl_ms = validate_ttl(c.ttl_ms)?;
    let task = require_task(state, c.task)?;
    let valid_lease = task
        .active_lease(ctx.at())
        .is_some_and(|l| l.holder == *ctx.by() && l.epoch == c.epoch);
    if !valid_lease {
        let (actual, _) = task.current_epoch_and_holder();
        return Err(lease_fenced_err(
            task,
            c.epoch,
            format!(
                "task seq {} lease fenced for {} at epoch {} (current epoch {})",
                c.task.0,
                ctx.by(),
                c.epoch.0,
                actual.0
            ),
        ));
    }
    Ok(vec![RoomEvent::TaskHeartbeat {
        task: c.task,
        epoch: c.epoch,
        expires_at: UnixMs(ctx.at().0.saturating_add(ttl_ms)),
    }])
}

pub(crate) fn decide_task_transition(
    state: &RoomState,
    id: &RoomId,
    c: &TaskTransition,
    ctx: &DecideCtx,
) -> Result<Vec<RoomEvent>, ApiError> {
    if c.status == TaskStatus::Claimed {
        return Err(ApiError::Invalid(InvalidId {
            what: "status".into(),
            reason: "use task_claim to claim a task with a TTL lease".into(),
        }));
    }
    let task = require_task(state, c.task)?;
    check_expected_rev(task, c.expected_rev)?;

    let is_operator = ctx.by().is_operator();
    let active_lease = task.active_lease(ctx.at());

    if let Some(req_epoch) = c.epoch {
        let matches_active = active_lease
            .is_some_and(|l| l.epoch == req_epoch && (is_operator || l.holder == *ctx.by()));
        if !matches_active {
            let (actual, _) = task.current_epoch_and_holder();
            return Err(lease_fenced_err(
                task,
                req_epoch,
                format!(
                    "task seq {} lease fenced at epoch {} (current epoch {})",
                    c.task.0, req_epoch.0, actual.0
                ),
            ));
        }
    } else if !is_operator && let Some(lease) = active_lease {
        return Err(lease_fenced_err(
            task,
            LeaseEpoch(0),
            format!(
                "task seq {} is actively claimed by {} at epoch {}; matching epoch required",
                c.task.0, lease.holder, lease.epoch.0
            ),
        ));
    }

    if task.status() == c.status && c.note.is_none() {
        return Ok(vec![]);
    }

    let mut events = vec![RoomEvent::TaskTransitioned {
        task: c.task,
        rev: task.rev + 1,
        status: c.status,
    }];
    if let Some(note) = &c.note {
        let mentions = resolve_mentions_for_room(id, ctx.by(), note, &state.members);
        events.push(RoomEvent::Posted {
            body: note.clone(),
            mentions,
            re: Some(c.task),
            after: None,
            labels: Vec::new(),
            task: None,
            idem: None,
            origin: PostOrigin::Direct,
        });
    }
    Ok(events)
}

pub(crate) fn decide_task_update(
    state: &RoomState,
    c: &TaskUpdate,
) -> Result<Vec<RoomEvent>, ApiError> {
    if c.due_ms.is_some() && c.clear_due {
        return Err(ApiError::Invalid(InvalidId {
            what: "due_ms".into(),
            reason: "cannot set both due_ms and clear_due".into(),
        }));
    }
    let task = require_task(state, c.task)?;
    check_expected_rev(task, c.expected_rev)?;

    for &dep in &c.needs_add {
        validate_dep_seq(state, c.task, dep, "needs_add")?;
    }

    let mut new_needs = task.needs.clone();
    if !c.needs_remove.is_empty() {
        new_needs.retain(|d| !c.needs_remove.contains(d));
    }
    for &dep in &c.needs_add {
        if !new_needs.contains(&dep) {
            new_needs.push(dep);
        }
    }

    if state.creates_cycle(c.task, &new_needs) {
        return Err(ApiError::Invalid(InvalidId {
            what: "needs".into(),
            reason: format!("dependency cycle detected involving task seq {}", c.task.0),
        }));
    }

    let eff_title = c.title.as_ref().filter(|t| *t != &task.title).cloned();
    let eff_priority = c.priority.filter(|p| *p != task.priority);
    let eff_clear_due = c.clear_due && task.due_ms.is_some();
    let eff_due_ms = c.due_ms.filter(|d| Some(*d) != task.due_ms);
    let eff_needs_remove: Vec<Seq> = task
        .needs
        .iter()
        .copied()
        .filter(|d| !new_needs.contains(d))
        .collect();
    let eff_needs_add: Vec<Seq> = new_needs
        .iter()
        .copied()
        .filter(|d| !task.needs.contains(d))
        .collect();

    if eff_title.is_none()
        && eff_priority.is_none()
        && !eff_clear_due
        && eff_due_ms.is_none()
        && eff_needs_add.is_empty()
        && eff_needs_remove.is_empty()
    {
        return Ok(vec![]);
    }

    Ok(vec![RoomEvent::TaskUpdated {
        task: c.task,
        rev: task.rev + 1,
        title: eff_title,
        needs_add: eff_needs_add,
        needs_remove: eff_needs_remove,
        priority: eff_priority,
        due_ms: eff_due_ms,
        clear_due: eff_clear_due,
    }])
}
