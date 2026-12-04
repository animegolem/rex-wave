//! `Rooms` decider: room creation/membership policy, posts, labels, and
//! delegation of task-thread commands to [`crate::tasks`].

use crate::mentions::{mint_task_org_id, resolve_mentions_for_room, unique_handle};
use crate::state::{OpenedRoom, PostRecord, RoomState, TaskLifecycle, TaskRecord};
use crate::tasks::{
    decide_task_claim, decide_task_heartbeat, decide_task_transition, decide_task_update,
    validate_dep_seq,
};
use rex_wave_api::board::Priority;
use rex_wave_api::room::*;
use rex_wave_api::*;
use rex_wave_runtime::{DecideCtx, Decider, EntryMeta};
use std::collections::{BTreeMap, BTreeSet};

pub struct Rooms;

fn ensure_dm_access(pair: &PrincipalPair, by: &Principal) -> Result<(), ApiError> {
    if pair.contains(by) || by.is_operator_or_system() {
        Ok(())
    } else {
        Err(ApiError::Denied {
            principal: by.to_string(),
            action: "access direct message room".into(),
        })
    }
}

fn ensure_wave_name_policy(
    id: &RoomId,
    origin: &RoomOrigin,
    by: &Principal,
) -> Result<(), ApiError> {
    if let RoomId::Channel { name, .. } = id
        && name.as_str().starts_with("wave-")
        && !matches!(origin, RoomOrigin::Wave { .. })
    {
        return Err(ApiError::Denied {
            principal: by.to_string(),
            action: format!("open reserved wave channel #{name} without wave origin"),
        });
    }
    if id.is_mail_channel() && !by.is_operator_or_system() {
        return Err(ApiError::Denied {
            principal: by.to_string(),
            action: "open reserved mail channel without system or operator authority".into(),
        });
    }
    Ok(())
}

fn ensure_private_room_read_access(
    state: &RoomState,
    id: &RoomId,
    by: &Principal,
    action: &str,
) -> Result<(), ApiError> {
    if let RoomId::Direct { pair } = id {
        ensure_dm_access(pair, by)?;
    }
    if state.is_mail_room(id) && !state.has_member(by) && !by.is_operator_or_system() {
        return Err(ApiError::Denied {
            principal: by.to_string(),
            action: format!("{action} in private mail channel without membership"),
        });
    }
    Ok(())
}

fn ensure_existing_room_write_access(
    state: &RoomState,
    id: &RoomId,
    by: &Principal,
    action: &str,
) -> Result<(), ApiError> {
    if let RoomId::Direct { pair } = id {
        ensure_dm_access(pair, by)?;
    }
    let Some(opened) = &state.opened else {
        return Err(ApiError::NotFound {
            what: format!("room {id:?}"),
        });
    };
    if state.is_mail_room(id) && !state.has_member(by) && !by.is_operator_or_system() {
        return Err(ApiError::Denied {
            principal: by.to_string(),
            action: format!("{action} in private mail channel without membership"),
        });
    }
    if let RoomOrigin::Wave { wave } = &opened.origin {
        let allowed = state.has_member(by) || by.is_operator_or_system();
        if !allowed {
            return Err(ApiError::Denied {
                principal: by.to_string(),
                action: format!("{action} in wave room #wave-{wave} without membership"),
            });
        }
    }
    Ok(())
}

fn auto_join_if_needed(
    by: &Principal,
    members: &mut BTreeMap<Handle, Principal>,
    events: &mut Vec<RoomEvent>,
) -> Result<(), ApiError> {
    if !matches!(by, Principal::System { .. }) && !members.values().any(|p| p == by) {
        let handle = unique_handle(by, members)?;
        members.insert(handle.clone(), by.clone());
        events.push(RoomEvent::MemberJoined {
            member: by.clone(),
            handle,
        });
    }
    Ok(())
}

fn open_dm_events(
    id: RoomId,
    pair: &PrincipalPair,
    topic: Option<String>,
    members: &mut BTreeMap<Handle, Principal>,
) -> Result<Vec<RoomEvent>, ApiError> {
    let mut events = vec![RoomEvent::Opened {
        id,
        origin: RoomOrigin::Manual,
        topic,
    }];
    let (a, b): (Principal, Principal) = pair.clone().into();
    for member in [a, b] {
        if !members.values().any(|p| p == &member) {
            let handle = unique_handle(&member, members)?;
            members.insert(handle.clone(), member.clone());
            events.push(RoomEvent::MemberJoined { member, handle });
        }
    }
    Ok(events)
}

impl Decider for Rooms {
    type State = RoomState;
    type Cmd = RoomCommand;
    type Event = RoomEvent;

    fn address(cmd: &RoomCommand, ctx: &DecideCtx) -> Result<StreamId, ApiError> {
        Ok(StreamId::Room {
            room: cmd.room().resolve(ctx.by())?,
        })
    }

    fn idem(cmd: &RoomCommand) -> Option<IdemKey> {
        cmd.effective_idem()
    }

    fn authorize_replay(
        state: &RoomState,
        cmd: &RoomCommand,
        ctx: &DecideCtx,
    ) -> Result<(), ApiError> {
        let id = cmd.room().resolve(ctx.by())?;
        ensure_private_room_read_access(state, &id, ctx.by(), "replay command")?;
        if let Some(RoomOrigin::Wave { wave }) = state.origin() {
            if !state.has_member(ctx.by()) && !ctx.by().is_operator_or_system() {
                return Err(ApiError::Denied {
                    principal: ctx.by().to_string(),
                    action: format!("replay command in wave room #wave-{wave} without membership"),
                });
            }
        } else if !state.is_opened() {
            ensure_wave_name_policy(&id, &RoomOrigin::Manual, ctx.by())?;
        }
        Ok(())
    }

    fn decide(
        state: &RoomState,
        cmd: &RoomCommand,
        ctx: &DecideCtx,
    ) -> Result<Vec<RoomEvent>, ApiError> {
        match cmd {
            RoomCommand::RoomEnsure(c) => decide_room_ensure(state, c, ctx),
            RoomCommand::RoomJoin(c) => decide_room_join(state, c, ctx),
            RoomCommand::RoomLeave(c) => decide_room_leave(state, c, ctx),
            RoomCommand::RoomPost(c) => decide_room_post(state, c, ctx),
            RoomCommand::RoomLabel(c) => decide_room_label(state, c, ctx),
            RoomCommand::TaskClaim(c) => {
                let id = c.room.resolve(ctx.by())?;
                ensure_existing_room_write_access(state, &id, ctx.by(), "claim task")?;
                decide_task_claim(state, c, ctx)
            }
            RoomCommand::TaskHeartbeat(c) => {
                let id = c.room.resolve(ctx.by())?;
                ensure_existing_room_write_access(state, &id, ctx.by(), "heartbeat task")?;
                decide_task_heartbeat(state, c, ctx)
            }
            RoomCommand::TaskTransition(c) => {
                let id = c.room.resolve(ctx.by())?;
                ensure_existing_room_write_access(state, &id, ctx.by(), "transition task")?;
                decide_task_transition(state, &id, c, ctx)
            }
            RoomCommand::TaskUpdate(c) => {
                let id = c.room.resolve(ctx.by())?;
                ensure_existing_room_write_access(state, &id, ctx.by(), "update task")?;
                decide_task_update(state, c)
            }
            RoomCommand::RoomTasks(c) => {
                let id = c.room.resolve(ctx.by())?;
                ensure_private_room_read_access(state, &id, ctx.by(), "list tasks")?;
                if !state.is_opened() {
                    return Err(ApiError::NotFound {
                        what: format!("room {id:?}"),
                    });
                }
                Ok(vec![])
            }
        }
    }

    fn evolve(state: &mut RoomState, event: &RoomEvent, meta: &EntryMeta) {
        state.head = meta.seq;
        match event {
            RoomEvent::Opened { id, origin, topic } => {
                state.opened = Some(OpenedRoom {
                    id: id.clone(),
                    origin: origin.clone(),
                    opener: meta.by.clone(),
                    topic: topic.clone(),
                });
            }
            RoomEvent::MemberJoined { member, handle } => {
                state.members.retain(|_, p| p != member);
                state.members.insert(handle.clone(), member.clone());
            }
            RoomEvent::MemberLeft { member } => state.members.retain(|_, p| p != member),
            RoomEvent::Posted {
                body,
                re,
                labels,
                task,
                ..
            } => {
                let root = re.and_then(|parent| {
                    state
                        .posts
                        .get(&parent)
                        .map(|p| p.re.unwrap_or(p.seq))
                        .or(Some(parent))
                });
                state.posts.insert(
                    meta.seq,
                    PostRecord {
                        seq: meta.seq,
                        at: meta.at,
                        by: meta.by.clone(),
                        body: body.clone(),
                        re: root,
                        labels: labels.iter().cloned().collect(),
                    },
                );
                state.last_post_seq = Some(meta.seq);
                match root {
                    Some(thread_root) => {
                        state.thread_tails.insert(thread_root, meta.seq);
                    }
                    None => {
                        state.thread_tails.insert(meta.seq, meta.seq);
                    }
                }
                if let Some(spec) = task {
                    let org_id = spec.org_id.clone().unwrap_or_else(|| {
                        OrgId::mint_deterministic(&format!("room-task:{}", meta.seq.0))
                    });
                    state.org_ids.insert(org_id.clone(), meta.seq);
                    state.tasks.insert(
                        meta.seq,
                        TaskRecord {
                            seq: meta.seq,
                            org_id,
                            rev: 1,
                            title: spec.title.clone(),
                            lifecycle: TaskLifecycle::Open,
                            priority: spec.priority.unwrap_or(Priority::Normal),
                            due_ms: spec.due_ms,
                            needs: spec.needs.clone(),
                            last_epoch: LeaseEpoch(0),
                            created_by: meta.by.clone(),
                            created_at: meta.at,
                            updated_at: meta.at,
                        },
                    );
                }
            }
            RoomEvent::TopicSet { topic } => {
                if let Some(opened) = &mut state.opened {
                    opened.topic = Some(topic.clone());
                }
            }
            RoomEvent::Labeled { target, after, .. } => {
                if let Some(post) = state.posts.get_mut(target) {
                    post.labels = after.iter().cloned().collect();
                }
                if let Some(task) = state.tasks.get_mut(target) {
                    task.updated_at = meta.at;
                }
            }
            RoomEvent::TaskClaimed { task, rev, lease } => {
                if let Some(rec) = state.tasks.get_mut(task) {
                    rec.lifecycle = TaskLifecycle::Claimed(lease.clone());
                    rec.rev = *rev;
                    rec.last_epoch = rec.last_epoch.max(lease.epoch);
                    rec.updated_at = meta.at;
                }
            }
            RoomEvent::TaskHeartbeat {
                task,
                epoch,
                expires_at,
            } => {
                if let Some(rec) = state.tasks.get_mut(task)
                    && let Some(lease) = rec.lifecycle.lease_mut_if_epoch(*epoch)
                {
                    lease.expires_at = *expires_at;
                    rec.updated_at = meta.at;
                }
            }
            RoomEvent::TaskTransitioned { task, rev, status } => {
                if let Some(rec) = state.tasks.get_mut(task) {
                    if let Some(next) = TaskLifecycle::from_non_claimed_status(*status) {
                        rec.lifecycle = next;
                    }
                    rec.rev = *rev;
                    rec.updated_at = meta.at;
                }
            }
            RoomEvent::TaskUpdated {
                task,
                rev,
                title,
                needs_add,
                needs_remove,
                priority,
                due_ms,
                clear_due,
            } => {
                if let Some(rec) = state.tasks.get_mut(task) {
                    rec.rev = *rev;
                    if let Some(t) = title {
                        rec.title = t.clone();
                    }
                    if !needs_remove.is_empty() {
                        rec.needs.retain(|d| !needs_remove.contains(d));
                    }
                    for dep in needs_add {
                        if !rec.needs.contains(dep) {
                            rec.needs.push(*dep);
                        }
                    }
                    if let Some(p) = priority {
                        rec.priority = *p;
                    }
                    if *clear_due {
                        rec.due_ms = None;
                    } else if let Some(due) = due_ms {
                        rec.due_ms = Some(*due);
                    }
                    rec.updated_at = meta.at;
                }
            }
        }
    }

    fn reply(
        state: &RoomState,
        cmd: RoomCommand,
        committed: &[Envelope],
        ctx: &DecideCtx,
    ) -> WireReply {
        match cmd {
            RoomCommand::RoomEnsure(_) => {
                let opened = state
                    .opened
                    .as_ref()
                    .expect("RoomEnsure guarantees opened state");
                WireReply::RoomEnsure(RoomInfo {
                    id: opened.id.clone(),
                    origin: opened.origin.clone(),
                    topic: opened.topic.clone(),
                    head: state.head,
                    members: state
                        .members
                        .iter()
                        .map(|(h, p)| (h.clone(), p.clone()))
                        .collect(),
                })
            }
            RoomCommand::RoomPost(_) => {
                let env = committed
                    .iter()
                    .rev()
                    .find(|e| matches!(e.event, Event::Room(RoomEvent::Posted { .. })))
                    .expect("RoomPost commits or replays a Posted event");
                let StreamId::Room { room } = &env.stream else {
                    unreachable!()
                };
                let Event::Room(RoomEvent::Posted {
                    mentions, re, task, ..
                }) = &env.event
                else {
                    unreachable!()
                };
                WireReply::RoomPost(Posted {
                    room: room.clone(),
                    seq: env.seq,
                    mentions: mentions.clone(),
                    re: *re,
                    org_id: task.as_ref().and_then(|t| t.org_id.clone()),
                    delivery_notice: None,
                })
            }
            RoomCommand::RoomJoin(_) => WireReply::RoomJoin(Ack),
            RoomCommand::RoomLeave(_) => WireReply::RoomLeave(Ack),
            RoomCommand::RoomLabel(c) => {
                if let Some(env) = committed
                    .iter()
                    .rev()
                    .find(|e| matches!(e.event, Event::Room(RoomEvent::Labeled { .. })))
                {
                    let StreamId::Room { room } = &env.stream else {
                        unreachable!()
                    };
                    let Event::Room(RoomEvent::Labeled { target, after, .. }) = &env.event else {
                        unreachable!()
                    };
                    return WireReply::RoomLabel(Labeled {
                        room: room.clone(),
                        seq: *target,
                        labels: after.clone(),
                    });
                }
                let opened = state
                    .opened
                    .as_ref()
                    .expect("RoomLabel verified room is open");
                let labels = state
                    .posts
                    .get(&c.seq)
                    .map(|p| p.labels.iter().cloned().collect())
                    .unwrap_or_default();
                WireReply::RoomLabel(Labeled {
                    room: opened.id.clone(),
                    seq: c.seq,
                    labels,
                })
            }
            RoomCommand::TaskClaim(_) => {
                let env = committed
                    .iter()
                    .rev()
                    .find(|e| matches!(e.event, Event::Room(RoomEvent::TaskClaimed { .. })))
                    .expect("TaskClaim commits or replays a TaskClaimed event");
                let StreamId::Room { room } = &env.stream else {
                    unreachable!()
                };
                let Event::Room(RoomEvent::TaskClaimed { task, rev, lease }) = &env.event else {
                    unreachable!()
                };
                let org_id = state.tasks[task].org_id.clone();
                WireReply::TaskClaim(TaskLeaseReceipt {
                    room: room.clone(),
                    task: *task,
                    org_id,
                    rev: *rev,
                    epoch: lease.epoch,
                    expires_at: lease.expires_at,
                })
            }
            RoomCommand::TaskHeartbeat(_) => {
                let env = committed
                    .iter()
                    .rev()
                    .find(|e| matches!(e.event, Event::Room(RoomEvent::TaskHeartbeat { .. })))
                    .expect("TaskHeartbeat commits a TaskHeartbeat event");
                let StreamId::Room { room } = &env.stream else {
                    unreachable!()
                };
                let Event::Room(RoomEvent::TaskHeartbeat {
                    task,
                    epoch,
                    expires_at,
                }) = &env.event
                else {
                    unreachable!()
                };
                let rec = &state.tasks[task];
                WireReply::TaskHeartbeat(TaskLeaseReceipt {
                    room: room.clone(),
                    task: *task,
                    org_id: rec.org_id.clone(),
                    rev: rec.rev,
                    epoch: *epoch,
                    expires_at: *expires_at,
                })
            }
            RoomCommand::TaskTransition(c) => {
                let task_seq = committed
                    .iter()
                    .find_map(|e| match &e.event {
                        Event::Room(RoomEvent::TaskTransitioned { task, .. }) => Some(*task),
                        _ => None,
                    })
                    .unwrap_or(c.task);
                let at = committed.last().map(|e| e.at).unwrap_or_else(|| ctx.at());
                WireReply::TaskTransition(
                    state
                        .task_view_at(task_seq, at)
                        .expect("TaskTransition verified task exists"),
                )
            }
            RoomCommand::TaskUpdate(c) => {
                let task_seq = committed
                    .iter()
                    .find_map(|e| match &e.event {
                        Event::Room(RoomEvent::TaskUpdated { task, .. }) => Some(*task),
                        _ => None,
                    })
                    .unwrap_or(c.task);
                let at = committed.last().map(|e| e.at).unwrap_or_else(|| ctx.at());
                WireReply::TaskUpdate(
                    state
                        .task_view_at(task_seq, at)
                        .expect("TaskUpdate verified task exists"),
                )
            }
            RoomCommand::RoomTasks(c) => WireReply::RoomTasks(
                state
                    .task_list_page_at(c.filter.as_ref(), c.limit, ctx.at())
                    .expect("RoomTasks verified room is open"),
            ),
        }
    }

    fn wrap(event: RoomEvent) -> Event {
        Event::Room(event)
    }

    fn unwrap(event: &Event) -> Option<&RoomEvent> {
        match event {
            Event::Room(e) => Some(e),
            _ => None,
        }
    }
}

fn decide_room_ensure(
    state: &RoomState,
    c: &RoomEnsure,
    ctx: &DecideCtx,
) -> Result<Vec<RoomEvent>, ApiError> {
    let id = c.room.resolve(ctx.by())?;
    if matches!(c.origin, Some(RoomOrigin::Wave { .. })) {
        if *ctx.by()
            != (Principal::System {
                part: SystemPart::WaveConductor,
            })
        {
            return Err(ApiError::Denied {
                principal: ctx.by().to_string(),
                action: "create wave room".into(),
            });
        }
        if matches!(id, RoomId::Direct { .. }) {
            return Err(ApiError::Invalid(InvalidId {
                what: "room origin".into(),
                reason: "direct message rooms cannot have wave origin".into(),
            }));
        }
    }
    if matches!(c.origin, Some(RoomOrigin::Mail { .. })) {
        if !ctx.by().is_operator_or_system() {
            return Err(ApiError::Denied {
                principal: ctx.by().to_string(),
                action: "create mail channel".into(),
            });
        }
        if !id.is_mail_channel() {
            return Err(ApiError::Invalid(InvalidId {
                what: "room origin".into(),
                reason: "mail channel origin requires a global #mail-* channel".into(),
            }));
        }
    }
    if let RoomId::Direct { pair } = &id {
        ensure_dm_access(pair, ctx.by())?;
    }

    if let Some(opened) = &state.opened {
        ensure_private_room_read_access(state, &id, ctx.by(), "ensure room")?;
        if let Some(req_origin) = &c.origin
            && req_origin != &opened.origin
        {
            return Err(ApiError::conflict(format!(
                "room origin already fixed as {:?}",
                opened.origin
            )));
        }
        if let Some(topic) = &c.topic
            && opened.topic.as_ref() != Some(topic)
        {
            ensure_existing_room_write_access(state, &id, ctx.by(), "set room topic")?;
            return Ok(vec![RoomEvent::TopicSet {
                topic: topic.clone(),
            }]);
        }
        return Ok(vec![]);
    }

    let mut members = state.members.clone();
    match &id {
        RoomId::Direct { pair } => open_dm_events(id.clone(), pair, c.topic.clone(), &mut members),
        RoomId::Channel { .. } => {
            let origin = c.origin.clone().unwrap_or(RoomOrigin::Manual);
            ensure_wave_name_policy(&id, &origin, ctx.by())?;
            let mut events = vec![RoomEvent::Opened {
                id,
                origin,
                topic: c.topic.clone(),
            }];
            auto_join_if_needed(ctx.by(), &mut members, &mut events)?;
            Ok(events)
        }
    }
}

fn decide_room_join(
    state: &RoomState,
    c: &RoomJoin,
    ctx: &DecideCtx,
) -> Result<Vec<RoomEvent>, ApiError> {
    let id = c.room.resolve(ctx.by())?;
    if matches!(id, RoomId::Direct { .. }) {
        return Err(ApiError::conflict(
            "direct message membership is fixed to the pair",
        ));
    }

    let target = c.member.clone().unwrap_or_else(|| ctx.by().clone());
    let origin = state.origin().unwrap_or(&RoomOrigin::Manual);
    let is_mail = state.is_mail_room(&id);

    if target == *ctx.by() {
        if is_mail && !ctx.by().is_operator_or_system() && !state.has_member(ctx.by()) {
            return Err(ApiError::Denied {
                principal: ctx.by().to_string(),
                action: "self-join private mail channel".into(),
            });
        }
        if let RoomOrigin::Wave { wave } = origin {
            let allowed = ctx.by().is_operator_or_system()
                || matches!(ctx.by(), Principal::Worker { wave: w, .. } if w == wave)
                || state.opener() == Some(ctx.by())
                || state.has_member(ctx.by());
            if !allowed {
                return Err(ApiError::Denied {
                    principal: ctx.by().to_string(),
                    action: format!("self-join wave room #wave-{wave}"),
                });
            }
        }
    } else {
        let can_invite = if is_mail {
            ctx.by().is_operator_or_system()
        } else {
            ctx.by().is_operator_or_system() || state.opener() == Some(ctx.by())
        };
        if !can_invite {
            return Err(ApiError::Denied {
                principal: ctx.by().to_string(),
                action: "join another principal to room".into(),
            });
        }
    }
    if let RoomOrigin::Mail { audience } = origin
        && !audience.contains(&target)
    {
        return Err(ApiError::conflict(
            "private mail channel membership is fixed to its audience",
        ));
    }

    let mut events = Vec::new();
    if !state.is_opened() {
        ensure_wave_name_policy(&id, &RoomOrigin::Manual, ctx.by())?;
        events.push(RoomEvent::Opened {
            id,
            origin: RoomOrigin::Manual,
            topic: None,
        });
    }

    match &c.handle {
        Some(handle) => {
            if state.members.get(handle) == Some(&target) {
                return Ok(vec![]);
            }
            if state.members.contains_key(handle) {
                return Err(ApiError::conflict(format!(
                    "handle @{handle} is already in use in this room"
                )));
            }
            events.push(RoomEvent::MemberJoined {
                member: target,
                handle: handle.clone(),
            });
        }
        None => {
            if state.has_member(&target) {
                return Ok(vec![]);
            }
            let handle = unique_handle(&target, &state.members)?;
            events.push(RoomEvent::MemberJoined {
                member: target,
                handle,
            });
        }
    }
    Ok(events)
}

fn decide_room_leave(
    state: &RoomState,
    c: &RoomLeave,
    ctx: &DecideCtx,
) -> Result<Vec<RoomEvent>, ApiError> {
    let id = c.room.resolve(ctx.by())?;
    if let RoomId::Direct { pair } = &id {
        ensure_dm_access(pair, ctx.by())?;
        return Err(ApiError::conflict("cannot leave a direct message room"));
    }
    if state.is_mail_room(&id) {
        ensure_private_room_read_access(state, &id, ctx.by(), "leave room")?;
        return Err(ApiError::conflict("cannot leave a private mail channel"));
    }
    if state.is_opened() {
        ensure_existing_room_write_access(state, &id, ctx.by(), "leave room")?;
    }
    if !state.has_member(ctx.by()) {
        return Err(ApiError::conflict(format!(
            "{} is not a member of room",
            ctx.by()
        )));
    }
    Ok(vec![RoomEvent::MemberLeft {
        member: ctx.by().clone(),
    }])
}

fn decide_room_post(
    state: &RoomState,
    c: &RoomPost,
    ctx: &DecideCtx,
) -> Result<Vec<RoomEvent>, ApiError> {
    let id = c.room.resolve(ctx.by())?;

    // Authorize room access before inspecting `re` or `after` so unauthorized
    // callers cannot probe message existence or read newer bodies via ConflictData.
    let mut events = Vec::new();
    let mut members = state.members.clone();
    match &id {
        RoomId::Direct { pair } => {
            ensure_dm_access(pair, ctx.by())?;
            if !state.is_opened() {
                events.extend(open_dm_events(id.clone(), pair, None, &mut members)?);
            }
        }
        RoomId::Channel { .. } => {
            if state.is_opened() {
                ensure_existing_room_write_access(state, &id, ctx.by(), "post")?;
            } else {
                ensure_wave_name_policy(&id, &RoomOrigin::Manual, ctx.by())?;
                events.push(RoomEvent::Opened {
                    id: id.clone(),
                    origin: RoomOrigin::Manual,
                    topic: None,
                });
            }
            auto_join_if_needed(ctx.by(), &mut members, &mut events)?;
        }
    }

    if c.task.is_some() && c.re.is_some() {
        return Err(ApiError::Invalid(InvalidId {
            what: "task".into(),
            reason: "a task must be a thread root (re must be omitted)".into(),
        }));
    }

    let canonical_re = match c.re {
        Some(reply_seq) => {
            let Some(target) = state.posts.get(&reply_seq) else {
                return Err(ApiError::NotFound {
                    what: format!("message seq {} in room", reply_seq.0),
                });
            };
            Some(target.re.unwrap_or(target.seq))
        }
        None => None,
    };

    if let Some(expected_after) = c.after {
        let latest_seq = match canonical_re {
            Some(root) => state.thread_tails.get(&root).copied().unwrap_or(root),
            None => state.last_post_seq.unwrap_or(Seq::ORIGIN),
        };
        if latest_seq > expected_after {
            let newer = &state.posts[&latest_seq];
            return Err(ApiError::conflict_with(
                format!(
                    "newer message seq {} arrived after expected seq {}",
                    latest_seq.0, expected_after.0
                ),
                ConflictData::NewerMessage {
                    expected: expected_after,
                    latest: latest_seq,
                    newer_message: Box::new(newer.to_summary()),
                },
            ));
        }
    }

    let post_seq = Seq(state.head.0 + events.len() as u64 + 1);
    let normalized_task = match &c.task {
        Some(spec) => {
            let mut needs = Vec::with_capacity(spec.needs.len());
            for &dep in &spec.needs {
                validate_dep_seq(state, post_seq, dep, "needs")?;
                if !needs.contains(&dep) {
                    needs.push(dep);
                }
            }
            let org_id = match &spec.org_id {
                Some(oid) => {
                    if state.org_ids.contains_key(oid) {
                        return Err(ApiError::conflict(format!(
                            "org id `{oid}` is already used by another task in this room"
                        )));
                    }
                    oid.clone()
                }
                None => mint_task_org_id(&id, post_seq, &state.org_ids),
            };
            Some(TaskSpec {
                title: spec.title.clone(),
                org_id: Some(org_id),
                needs,
                priority: spec.priority,
                due_ms: spec.due_ms,
            })
        }
        None => None,
    };

    let labels: Vec<Label> = c
        .labels
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if c.origin == PostOrigin::MirroredTurn
        && !matches!(
            ctx.by(),
            Principal::Worker { .. } | Principal::System { .. }
        )
    {
        return Err(ApiError::Denied {
            principal: ctx.by().to_string(),
            action: "post with mirrored_turn origin".into(),
        });
    }
    let mentions = resolve_mentions_for_room(&id, ctx.by(), &c.body, &members);
    events.push(RoomEvent::Posted {
        body: c.body.clone(),
        mentions,
        re: canonical_re,
        after: c.after,
        labels,
        task: normalized_task,
        idem: c.idem.clone(),
        origin: c.origin,
    });
    Ok(events)
}

fn decide_room_label(
    state: &RoomState,
    c: &RoomLabel,
    ctx: &DecideCtx,
) -> Result<Vec<RoomEvent>, ApiError> {
    let id = c.room.resolve(ctx.by())?;
    ensure_existing_room_write_access(state, &id, ctx.by(), "label message")?;
    let Some(post) = state.posts.get(&c.seq) else {
        return Err(ApiError::NotFound {
            what: format!("message seq {} in room", c.seq.0),
        });
    };
    let before_set = &post.labels;
    let mut after_set = before_set.clone();
    for lbl in &c.remove {
        after_set.remove(lbl);
    }
    for lbl in &c.add {
        after_set.insert(lbl.clone());
    }
    let added: Vec<Label> = after_set.difference(before_set).cloned().collect();
    let removed: Vec<Label> = before_set.difference(&after_set).cloned().collect();
    if added.is_empty() && removed.is_empty() {
        return Ok(vec![]);
    }
    Ok(vec![RoomEvent::Labeled {
        target: c.seq,
        added,
        removed,
        before: before_set.iter().cloned().collect(),
        after: after_set.into_iter().collect(),
    }])
}
