//! Live and offline room projection for dissolved mail messages, parameterized
//! over shared channel-audience policy and `RoomPost` construction.

use super::*;
use rex_wave_api::mail::*;
use rex_wave_api::room::{
    PostOrigin, RoomEnsure, RoomEvent, RoomId, RoomJoin, RoomOrigin, RoomPost, RoomRef,
};
use rex_wave_api::*;
use rex_wave_runtime::{DecideCtx, Service};
use rex_wave_store::Journal;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap};

/// Outcome of projecting a dissolved mail message into its target room, separating
/// permanent audience collisions from retryable transient or interrupted operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoomProjectionOutcome {
    Posted(Seq),
    PermanentCollision,
    TransientFailure,
}

impl RoomProjectionOutcome {
    pub fn posted_seq(self) -> Option<Seq> {
        match self {
            Self::Posted(s) => Some(s),
            Self::PermanentCollision | Self::TransientFailure => None,
        }
    }
}

/// Action required to synchronize a mail channel's membership before posting.
enum ChannelAudiencePlan {
    JoinMissing(Vec<Principal>),
    PermanentCollision,
}

fn plan_channel_audience(
    origin: &RoomOrigin,
    existing_seats: &BTreeSet<Principal>,
    expected_participants: &BTreeSet<Principal>,
) -> ChannelAudiencePlan {
    match origin {
        RoomOrigin::Mail { audience } => {
            let recorded_set: BTreeSet<Principal> = audience.iter().cloned().collect();
            if recorded_set != *expected_participants {
                return ChannelAudiencePlan::PermanentCollision;
            }
            let missing = expected_participants
                .iter()
                .filter(|m| !existing_seats.contains(*m))
                .cloned()
                .collect();
            ChannelAudiencePlan::JoinMissing(missing)
        }
        RoomOrigin::Manual => {
            if !existing_seats.is_empty() && existing_seats != expected_participants {
                return ChannelAudiencePlan::PermanentCollision;
            }
            let missing = if existing_seats.is_empty() {
                expected_participants.iter().cloned().collect()
            } else {
                Vec::new()
            };
            ChannelAudiencePlan::JoinMissing(missing)
        }
        RoomOrigin::Wave { .. } => ChannelAudiencePlan::PermanentCollision,
    }
}

fn build_mail_room_post(
    room: &RoomId,
    msg: &MailMessage,
    parent_seq: Option<Seq>,
    idem: IdemKey,
) -> RoomPost {
    RoomPost {
        room: RoomRef::Id { id: room.clone() },
        body: format_mail_room_body(msg),
        re: parent_seq,
        after: None,
        labels: mail_room_labels(msg),
        task: None,
        idem: Some(idem),
        origin: PostOrigin::Direct,
    }
}

pub(super) fn order_items_parent_first<T, F, K, FK>(
    items: Vec<T>,
    get_msg: F,
    get_key: FK,
) -> Vec<T>
where
    F: Fn(&T) -> &MailMessage,
    K: Ord + Clone,
    FK: Fn(&T) -> K,
{
    let n = items.len();
    if n <= 1 {
        return items;
    }
    // Pre-index exact `sha256` and `id` in O(N) so parent lookup is O(1) for the
    // common case and only falls back to a linear scan for >=8-hex prefixes.
    let mut by_sha: HashMap<&Sha256Hex, usize> = HashMap::with_capacity(n);
    let mut by_id: HashMap<&str, usize> = HashMap::with_capacity(n);
    for (idx, item) in items.iter().enumerate() {
        let msg = get_msg(item);
        by_sha.entry(&msg.sha256).or_insert(idx);
        if !msg.id.is_empty() {
            by_id.entry(msg.id.as_str()).or_insert(idx);
        }
    }

    let resolve_parent = |in_reply_to: &str| -> Option<usize> {
        let trimmed = in_reply_to.trim();
        if trimmed.is_empty() {
            return None;
        }
        if let Ok(sha) = Sha256Hex::parse(trimmed.to_ascii_lowercase())
            && let Some(&idx) = by_sha.get(&sha)
        {
            return Some(idx);
        }
        if let Some(&idx) = by_id.get(trimmed) {
            return Some(idx);
        }
        let lower = trimmed.to_ascii_lowercase();
        if lower.len() >= 8 && lower.bytes().all(|b| b.is_ascii_hexdigit()) {
            let mut matched = None;
            for (idx, item) in items.iter().enumerate() {
                if get_msg(item).sha256.as_str().starts_with(&lower) {
                    if matched.is_some() {
                        return None;
                    }
                    matched = Some(idx);
                }
            }
            return matched;
        }
        None
    };

    let mut indegree = vec![0usize; n];
    let mut children: Vec<Vec<usize>> = vec![Vec::new(); n];
    for (i, item) in items.iter().enumerate() {
        if let Some(ref parent_ref) = get_msg(item).in_reply_to
            && let Some(p) = resolve_parent(parent_ref)
            && p != i
        {
            children[p].push(i);
            indegree[i] += 1;
        }
    }
    let keys: Vec<K> = items.iter().map(&get_key).collect();
    let mut heap: BinaryHeap<Reverse<(K, usize)>> = BinaryHeap::new();
    for (i, &deg) in indegree.iter().enumerate() {
        if deg == 0 {
            heap.push(Reverse((keys[i].clone(), i)));
        }
    }
    let mut order = Vec::with_capacity(n);
    let mut visited = vec![false; n];
    while let Some(Reverse((_, u))) = heap.pop() {
        if visited[u] {
            continue;
        }
        visited[u] = true;
        order.push(u);
        for &v in &children[u] {
            indegree[v] = indegree[v].saturating_sub(1);
            if indegree[v] == 0 {
                heap.push(Reverse((keys[v].clone(), v)));
            }
        }
    }
    if order.len() < n {
        let mut rem: Vec<usize> = (0..n).filter(|&i| !visited[i]).collect();
        rem.sort_by(|&a, &b| keys[a].cmp(&keys[b]));
        order.extend(rem);
    }
    let mut slots: Vec<Option<T>> = items.into_iter().map(Some).collect();
    order
        .into_iter()
        .filter_map(|idx| slots[idx].take())
        .collect()
}

/// Projects a dissolved [`MailMessage`] into its target room via a live `RoomCommand` service,
/// persisting `RoomOrigin::Mail { audience }` on open and resuming partial member joins cleanly.
pub async fn project_message_to_room_service(
    room_svc: &dyn Service<RoomCommand>,
    msg: &MailMessage,
    parent_seq: Option<Seq>,
    caller_ctx: Option<&DecideCtx>,
) -> Option<Seq> {
    project_message_to_room_service_checked(room_svc, msg, parent_seq, caller_ctx)
        .await
        .posted_seq()
}

pub async fn project_message_to_room_service_checked(
    room_svc: &dyn Service<RoomCommand>,
    msg: &MailMessage,
    parent_seq: Option<Seq>,
    caller_ctx: Option<&DecideCtx>,
) -> RoomProjectionOutcome {
    let Some(room) = msg.room.clone() else {
        return RoomProjectionOutcome::PermanentCollision;
    };
    let sys_ctx = DecideCtx::for_system_part(SystemPart::MailBridge);
    if matches!(room, RoomId::Channel { .. }) {
        let expected_participants = mail_room_participants(msg);
        let audience_vec: Vec<Principal> = expected_participants.iter().cloned().collect();
        let ensure_res = room_svc
            .dispatch(
                RoomCommand::RoomEnsure(RoomEnsure {
                    room: RoomRef::Id { id: room.clone() },
                    origin: Some(RoomOrigin::Mail {
                        audience: audience_vec,
                    }),
                    topic: msg.topic.clone(),
                }),
                sys_ctx.clone(),
            )
            .await;
        let view = match ensure_res {
            Ok(WireReply::RoomEnsure(v)) => v,
            Err(ApiError::Conflict { .. }) => {
                match room_svc
                    .dispatch(
                        RoomCommand::RoomEnsure(RoomEnsure {
                            room: RoomRef::Id { id: room.clone() },
                            origin: None,
                            topic: None,
                        }),
                        sys_ctx.clone(),
                    )
                    .await
                {
                    Ok(WireReply::RoomEnsure(v)) => v,
                    _ => return RoomProjectionOutcome::TransientFailure,
                }
            }
            _ => return RoomProjectionOutcome::TransientFailure,
        };

        let existing_seats: BTreeSet<Principal> = view
            .members
            .iter()
            .map(|(_, p)| p)
            .filter(|p| matches!(p, Principal::Seat { .. }))
            .cloned()
            .collect();

        let to_join =
            match plan_channel_audience(&view.origin, &existing_seats, &expected_participants) {
                ChannelAudiencePlan::PermanentCollision => {
                    return RoomProjectionOutcome::PermanentCollision;
                }
                ChannelAudiencePlan::JoinMissing(missing) => missing,
            };
        for member in to_join {
            let join_res = room_svc
                .dispatch(
                    RoomCommand::RoomJoin(RoomJoin {
                        room: RoomRef::Id { id: room.clone() },
                        member: Some(member),
                        handle: None,
                    }),
                    sys_ctx.clone(),
                )
                .await;
            if join_res.is_err() {
                return RoomProjectionOutcome::TransientFailure;
            }
        }
    }

    let Ok(idem) = IdemKey::parse(format!("mail:{}", msg.sha256)) else {
        return RoomProjectionOutcome::PermanentCollision;
    };
    let post = build_mail_room_post(&room, msg, parent_seq, idem);
    let primary_ctx = match caller_ctx {
        Some(c) => match &room {
            RoomId::Direct { pair } if pair.contains(c.by()) || c.by().is_operator_or_system() => {
                c.clone()
            }
            RoomId::Channel { .. } => c.clone(),
            _ => sys_ctx.clone(),
        },
        None => sys_ctx.clone(),
    };
    match room_svc
        .dispatch(RoomCommand::RoomPost(post.clone()), primary_ctx)
        .await
    {
        Ok(WireReply::RoomPost(posted)) => RoomProjectionOutcome::Posted(posted.seq),
        Err(ApiError::Denied { .. }) => {
            if let Ok(WireReply::RoomPost(posted)) = room_svc
                .dispatch(RoomCommand::RoomPost(post), sys_ctx)
                .await
            {
                RoomProjectionOutcome::Posted(posted.seq)
            } else {
                RoomProjectionOutcome::TransientFailure
            }
        }
        _ => RoomProjectionOutcome::TransientFailure,
    }
}

/// Projects a batch of dissolved [`MailMessage`]s directly into `StreamId::Room`
/// streams on an offline `Journal` using the exact [`rex_wave_rooms::Rooms`] decider
/// so live room state and rebuilt room state are 100% identical.
pub fn project_messages_to_journal_rooms(
    journal: &Journal,
    messages: &[MailMessage],
) -> Result<(usize, usize), ApiError> {
    project_messages_to_journal_rooms_with_authors(journal, messages, &BTreeMap::new())
}

pub fn project_messages_to_journal_rooms_with_authors(
    journal: &Journal,
    messages: &[MailMessage],
    send_authors: &BTreeMap<Sha256Hex, Principal>,
) -> Result<(usize, usize), ApiError> {
    use rex_wave_rooms::Rooms;
    use rex_wave_runtime::{Decider, EntryMeta};

    let evolve_env = |state: &mut <Rooms as Decider>::State, env: &Envelope| {
        if let Some(ev) = <Rooms as Decider>::unwrap(&env.event) {
            <Rooms as Decider>::evolve(
                state,
                ev,
                &EntryMeta {
                    seq: env.seq,
                    at: env.at,
                    by: env.by.clone(),
                },
            );
        }
    };

    let append_room_cmd = |state: &mut <Rooms as Decider>::State,
                           writer: &mut rex_wave_store::StreamWriter,
                           cmd: &RoomCommand,
                           by: &Principal,
                           at: UnixMs,
                           idem: Option<&IdemKey>|
     -> Result<Vec<Envelope>, ApiError> {
        let ctx = DecideCtx::for_internal_replay(by.clone(), at);
        let evs = <Rooms as Decider>::decide(state, cmd, &ctx)?;
        if evs.is_empty() {
            return Ok(Vec::new());
        }
        let wrapped = evs.into_iter().map(<Rooms as Decider>::wrap).collect();
        let app = writer
            .append(by, at, idem, wrapped)
            .map_err(|e| ApiError::Internal(e.to_string()))?;
        let envs = app.envelopes().to_vec();
        for env in &envs {
            evolve_env(state, env);
        }
        Ok(envs)
    };

    let mut by_room: BTreeMap<RoomId, Vec<(usize, &MailMessage)>> = BTreeMap::new();
    for (input_ord, msg) in messages.iter().enumerate() {
        if let Some(ref room) = msg.room {
            by_room
                .entry(room.clone())
                .or_default()
                .push((input_ord, msg));
        }
    }

    let mut dm_rooms = 0usize;
    let mut thread_channels = 0usize;
    let sys_by = Principal::System {
        part: SystemPart::MailBridge,
    };

    for (room, raw_room_msgs) in by_room {
        let ordered = order_items_parent_first(
            raw_room_msgs,
            |(_, m)| *m,
            |(ord, m)| (m.created_at, *ord, m.sha256.clone()),
        );
        let room_msgs: Vec<&MailMessage> = ordered.into_iter().map(|(_, m)| m).collect();
        let stream = StreamId::Room { room: room.clone() };
        let mut writer = journal
            .claim(stream.clone())
            .map_err(|e| ApiError::Internal(format!("claim room stream: {e}")))?;

        let mut room_state = <Rooms as Decider>::State::default();
        let mut seq_by_sha: BTreeMap<Sha256Hex, Seq> = BTreeMap::new();
        let mut seq_by_id: BTreeMap<String, Seq> = BTreeMap::new();
        let mut id_by_sha: BTreeMap<Sha256Hex, String> = BTreeMap::new();
        for m in &room_msgs {
            if !m.id.is_empty() {
                id_by_sha.insert(m.sha256.clone(), m.id.clone());
            }
        }

        let mut after = Seq::ORIGIN;
        loop {
            let page = journal
                .read(&stream, after, 512)
                .map_err(|e| ApiError::Internal(e.to_string()))?;
            if page.is_empty() {
                break;
            }
            for env in &page {
                after = env.seq;
                evolve_env(&mut room_state, env);
                if let Event::Room(RoomEvent::Posted {
                    idem: Some(idem), ..
                }) = &env.event
                    && let Some(hex) = idem.as_str().strip_prefix("mail:")
                    && let Ok(sha) = Sha256Hex::parse(hex)
                {
                    seq_by_sha.insert(sha.clone(), env.seq);
                    if let Some(id) = id_by_sha.get(&sha) {
                        seq_by_id.insert(id.clone(), env.seq);
                    }
                }
            }
        }

        let mut room_projected_any = room_state.is_opened();

        for msg in room_msgs {
            let idem = IdemKey::parse(format!("mail:{}", msg.sha256))?;
            if let Some(existing) = writer
                .lookup(&idem)
                .map_err(|e| ApiError::Internal(e.to_string()))?
            {
                if let Some(post_env) = existing
                    .iter()
                    .find(|e| matches!(e.event, Event::Room(RoomEvent::Posted { .. })))
                {
                    seq_by_sha.insert(msg.sha256.clone(), post_env.seq);
                    if !msg.id.is_empty() {
                        seq_by_id.insert(msg.id.clone(), post_env.seq);
                    }
                }
                continue;
            }

            if matches!(room, RoomId::Channel { .. }) {
                let expected_participants = mail_room_participants(msg);
                let audience_vec: Vec<Principal> = expected_participants.iter().cloned().collect();
                let ensure_cmd = RoomCommand::RoomEnsure(RoomEnsure {
                    room: RoomRef::Id { id: room.clone() },
                    origin: (!room_state.is_opened()).then_some(RoomOrigin::Mail {
                        audience: audience_vec,
                    }),
                    topic: msg.topic.clone(),
                });
                append_room_cmd(
                    &mut room_state,
                    &mut writer,
                    &ensure_cmd,
                    &sys_by,
                    msg.created_at,
                    None,
                )?;
                let existing_seats: BTreeSet<Principal> = room_state
                    .member_principals()
                    .filter(|p| matches!(p, Principal::Seat { .. }))
                    .cloned()
                    .collect();
                for member in &expected_participants {
                    if !existing_seats.contains(member) {
                        let join_cmd = RoomCommand::RoomJoin(RoomJoin {
                            room: RoomRef::Id { id: room.clone() },
                            member: Some(member.clone()),
                            handle: None,
                        });
                        if append_room_cmd(
                            &mut room_state,
                            &mut writer,
                            &join_cmd,
                            &sys_by,
                            msg.created_at,
                            None,
                        )
                        .is_err()
                        {
                            break;
                        }
                    }
                }
                let final_seats: BTreeSet<Principal> = room_state
                    .member_principals()
                    .filter(|p| matches!(p, Principal::Seat { .. }))
                    .cloned()
                    .collect();
                if final_seats != expected_participants {
                    continue;
                }
            }

            let re = msg.in_reply_to.as_deref().and_then(|parent_ref| {
                resolve_parent_seq_in_maps(parent_ref, &seq_by_sha, &seq_by_id)
            });
            let post_cmd =
                RoomCommand::RoomPost(build_mail_room_post(&room, msg, re, idem.clone()));
            let desired_author = send_authors
                .get(&msg.sha256)
                .cloned()
                .unwrap_or_else(|| sys_by.clone());
            let committed = match append_room_cmd(
                &mut room_state,
                &mut writer,
                &post_cmd,
                &desired_author,
                msg.created_at,
                Some(&idem),
            ) {
                Ok(envs) => envs,
                Err(ApiError::Denied { .. }) => append_room_cmd(
                    &mut room_state,
                    &mut writer,
                    &post_cmd,
                    &sys_by,
                    msg.created_at,
                    Some(&idem),
                )?,
                Err(e) => return Err(e),
            };
            for env in committed {
                if matches!(env.event, Event::Room(RoomEvent::Posted { .. })) {
                    room_projected_any = true;
                    seq_by_sha.insert(msg.sha256.clone(), env.seq);
                    if !msg.id.is_empty() {
                        seq_by_id.insert(msg.id.clone(), env.seq);
                    }
                }
            }
        }

        if room_projected_any {
            match &room {
                RoomId::Direct { .. } => dm_rooms += 1,
                RoomId::Channel { .. } => thread_channels += 1,
            }
        }
    }

    Ok((dm_rooms, thread_channels))
}
