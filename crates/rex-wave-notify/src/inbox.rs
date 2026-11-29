//! Per-principal [`Inbox`] decider: ranked notifications, read cursors, and
//! sidebar archive markers.

use crate::drafts::{DraftPolicy, draft_policy, rank};
use rex_wave_api::notify::*;
use rex_wave_api::*;
use rex_wave_runtime::{DecideCtx, Decider, EntryMeta};
use std::collections::{BTreeMap, BTreeSet};

pub struct Inbox;

#[derive(Default)]
pub struct InboxState {
    items: BTreeMap<NotificationId, Notification>,
    by_dedupe: BTreeMap<String, NotificationId>,
    cursors: BTreeMap<room::RoomId, Seq>,
    archived: BTreeSet<ArchiveTarget>,
    next_id: u64,
    latest_at: UnixMs,
    head: Seq,
}

fn should_reopen_dismissed_status(prev: &NotifyKind, next: &NotifyKind) -> bool {
    match (prev, next) {
        (
            NotifyKind::MailUnrung {
                unread_count: prev_n,
                oldest_at: prev_at,
                ..
            },
            NotifyKind::MailUnrung {
                unread_count: new_n,
                oldest_at: new_at,
                ..
            },
        ) => new_n > prev_n || new_at > prev_at,
        (
            NotifyKind::TransportDown { detail: prev_d, .. },
            NotifyKind::TransportDown { detail: new_d, .. },
        )
        | (
            NotifyKind::OrgConflict { detail: prev_d, .. },
            NotifyKind::OrgConflict { detail: new_d, .. },
        ) => prev_d != new_d,
        _ => false,
    }
}

fn decide_raise(state: &InboxState, c: &InboxRaise) -> Vec<InboxEvent> {
    // Structural Operator attention guard: mail delivery failures and courier
    // degradations escalate to hub_owner_seat/sender and surface passively in
    // TUI Settings, never raising interrupting Operator cards.
    if matches!(c.draft.kind, NotifyKind::MailDeliveryFailed { .. }) && c.to.is_operator() {
        return vec![];
    }

    let policy = draft_policy(&c.draft);
    let fresh_rank = rank(&c.draft.kind, 0);

    if let Some(&existing_id) = state.by_dedupe.get(&c.draft.dedupe)
        && let Some(existing) = state.items.get(&existing_id)
    {
        return match policy {
            DraftPolicy::MonotonicWorker { seq: new_seq } => {
                let prev_seq = match &existing.draft.kind {
                    NotifyKind::WorkerStuck { seq, .. } | NotifyKind::WorkerRefused { seq, .. } => {
                        Some(*seq)
                    }
                    _ => None,
                };
                if prev_seq.is_some_and(|prev| new_seq <= prev) {
                    return vec![];
                }
                let mut events = vec![InboxEvent::Updated {
                    id: existing_id,
                    rank: fresh_rank,
                    draft: c.draft.clone(),
                }];
                if existing.state != NotifyState::Unread {
                    events.push(InboxEvent::StateSet {
                        ids: vec![existing_id],
                        state: NotifyState::Unread,
                    });
                }
                events
            }
            DraftPolicy::Interaction { resolved } => {
                if matches!(existing.state, NotifyState::Done | NotifyState::Dismissed) {
                    return vec![];
                }
                let mut events = Vec::new();
                if existing.draft != c.draft {
                    events.push(InboxEvent::Updated {
                        id: existing_id,
                        rank: fresh_rank,
                        draft: c.draft.clone(),
                    });
                }
                if resolved && existing.state != NotifyState::Done {
                    events.push(InboxEvent::StateSet {
                        ids: vec![existing_id],
                        state: NotifyState::Done,
                    });
                }
                events
            }
            DraftPolicy::Status { resolved: true } => {
                if matches!(existing.state, NotifyState::Done | NotifyState::Dismissed)
                    && existing.draft == c.draft
                {
                    return vec![];
                }
                let mut events = Vec::new();
                if existing.draft != c.draft {
                    events.push(InboxEvent::Updated {
                        id: existing_id,
                        rank: fresh_rank,
                        draft: c.draft.clone(),
                    });
                }
                if existing.state != NotifyState::Done {
                    events.push(InboxEvent::StateSet {
                        ids: vec![existing_id],
                        state: NotifyState::Done,
                    });
                }
                events
            }
            DraftPolicy::Status { resolved: false } => {
                if existing.draft == c.draft {
                    return vec![];
                }
                let should_reopen = match existing.state {
                    NotifyState::Done => true,
                    NotifyState::Dismissed => {
                        should_reopen_dismissed_status(&existing.draft.kind, &c.draft.kind)
                    }
                    NotifyState::Unread | NotifyState::Seen => false,
                };
                let mut events = vec![InboxEvent::Updated {
                    id: existing_id,
                    rank: fresh_rank,
                    draft: c.draft.clone(),
                }];
                if should_reopen {
                    events.push(InboxEvent::StateSet {
                        ids: vec![existing_id],
                        state: NotifyState::Unread,
                    });
                }
                events
            }
            DraftPolicy::Standard => {
                if existing.draft == c.draft {
                    vec![]
                } else {
                    vec![InboxEvent::Updated {
                        id: existing_id,
                        rank: fresh_rank,
                        draft: c.draft.clone(),
                    }]
                }
            }
        };
    }

    if policy.is_resolved_only() {
        return vec![];
    }

    if let NotifyKind::WorkerStuck { seq: new_seq, .. } = &c.draft.kind {
        let prefix = format!("{}:", c.draft.dedupe);
        let mut best_legacy: Option<(Seq, NotificationId)> = None;
        for (k, &id) in state.by_dedupe.range(prefix.clone()..) {
            let Some(rest) = k.strip_prefix(&prefix) else {
                break;
            };
            if let Ok(parsed) = rest.parse::<u64>() {
                let seq = Seq(parsed);
                if best_legacy.is_none_or(|(prev, _)| seq > prev) {
                    best_legacy = Some((seq, id));
                }
            }
        }
        if let Some((legacy_seq, legacy_id)) = best_legacy
            && let Some(existing) = state.items.get(&legacy_id)
        {
            if *new_seq <= legacy_seq {
                return vec![];
            }
            let mut events = vec![InboxEvent::Updated {
                id: legacy_id,
                rank: fresh_rank,
                draft: c.draft.clone(),
            }];
            if existing.state != NotifyState::Unread {
                events.push(InboxEvent::StateSet {
                    ids: vec![legacy_id],
                    state: NotifyState::Unread,
                });
            }
            return events;
        }
    }

    let id = NotificationId(state.next_id + 1);
    let mut events = vec![InboxEvent::Raised {
        id,
        rank: fresh_rank,
        draft: c.draft.clone(),
    }];
    // Keep InboxRaise and InboxMarkRead commutative: a late notification for a
    // room message already covered by the owner's read cursor lands as Seen.
    if let NotifyKind::Mention { room, seq } | NotifyKind::DirectMessage { room, seq } =
        &c.draft.kind
        && state
            .cursors
            .get(room)
            .is_some_and(|cursor| *seq <= *cursor)
    {
        events.push(InboxEvent::StateSet {
            ids: vec![id],
            state: NotifyState::Seen,
        });
    }
    events
}

impl Decider for Inbox {
    type State = InboxState;
    type Cmd = InboxCommand;
    type Event = InboxEvent;

    fn address(cmd: &InboxCommand, ctx: &DecideCtx) -> Result<StreamId, ApiError> {
        let owner = match cmd {
            InboxCommand::InboxRaise(c) => c.to.clone(),
            _ => ctx.by().clone(),
        };
        Ok(StreamId::Inbox { owner })
    }

    fn idem(_cmd: &InboxCommand) -> Option<IdemKey> {
        None
    }

    fn decide(
        state: &InboxState,
        cmd: &InboxCommand,
        _ctx: &DecideCtx,
    ) -> Result<Vec<InboxEvent>, ApiError> {
        match cmd {
            InboxCommand::InboxRaise(c) => Ok(decide_raise(state, c)),

            InboxCommand::InboxAck(c) => {
                let mut seen = BTreeSet::new();
                let mut changed = Vec::new();
                for id in &c.ids {
                    if seen.insert(*id)
                        && let Some(existing) = state.items.get(id)
                        && existing.state != c.state
                    {
                        changed.push(*id);
                    }
                }
                if changed.is_empty() {
                    Ok(vec![])
                } else {
                    Ok(vec![InboxEvent::StateSet {
                        ids: changed,
                        state: c.state,
                    }])
                }
            }

            InboxCommand::InboxMarkRead(c) => {
                let mut events = Vec::new();
                let current = state.cursors.get(&c.room).copied().unwrap_or(Seq::ORIGIN);
                if c.upto > current {
                    events.push(InboxEvent::CursorAdvanced {
                        room: c.room.clone(),
                        upto: c.upto,
                    });
                }
                let seen_ids: Vec<NotificationId> = state
                    .items
                    .values()
                    .filter(|n| {
                        n.state == NotifyState::Unread
                            && matches!(
                                &n.draft.kind,
                                NotifyKind::Mention { room, seq }
                                    | NotifyKind::DirectMessage { room, seq }
                                    if room == &c.room && *seq <= c.upto
                            )
                    })
                    .map(|n| n.id)
                    .collect();
                if !seen_ids.is_empty() {
                    events.push(InboxEvent::StateSet {
                        ids: seen_ids,
                        state: NotifyState::Seen,
                    });
                }
                Ok(events)
            }

            InboxCommand::SetArchived(c) => {
                if state.archived.contains(&c.target) == c.archived {
                    Ok(vec![])
                } else {
                    Ok(vec![InboxEvent::ArchivedSet {
                        target: c.target.clone(),
                        archived: c.archived,
                    }])
                }
            }

            InboxCommand::InboxList(_) => Ok(vec![]),
        }
    }

    fn evolve(state: &mut InboxState, event: &InboxEvent, meta: &EntryMeta) {
        state.head = meta.seq;
        if meta.at > state.latest_at {
            state.latest_at = meta.at;
        }
        match event {
            InboxEvent::Raised { id, rank, draft } => {
                state.next_id = state.next_id.max(id.0);
                state.by_dedupe.insert(draft.dedupe.clone(), *id);
                state.items.insert(
                    *id,
                    Notification {
                        id: *id,
                        at: meta.at,
                        rank: *rank,
                        state: NotifyState::Unread,
                        draft: draft.clone(),
                    },
                );
            }
            InboxEvent::Updated { id, rank, draft } => {
                let (prev_state, prev_at) = state
                    .items
                    .get(id)
                    .map_or((NotifyState::Unread, meta.at), |n| (n.state, n.at));
                let policy = draft_policy(draft);
                let next_at = match policy {
                    DraftPolicy::MonotonicWorker { .. } => meta.at,
                    DraftPolicy::Status { .. }
                        if matches!(prev_state, NotifyState::Done | NotifyState::Dismissed) =>
                    {
                        meta.at
                    }
                    _ => prev_at,
                };
                if let Some(old) = state.items.get(id)
                    && old.draft.dedupe != draft.dedupe
                {
                    state.by_dedupe.remove(&old.draft.dedupe);
                }
                state.by_dedupe.insert(draft.dedupe.clone(), *id);
                state.items.insert(
                    *id,
                    Notification {
                        id: *id,
                        at: next_at,
                        rank: *rank,
                        state: prev_state,
                        draft: draft.clone(),
                    },
                );
            }
            InboxEvent::StateSet {
                ids,
                state: next_state,
            } => {
                for id in ids {
                    if let Some(item) = state.items.get_mut(id) {
                        item.state = *next_state;
                    }
                }
            }
            InboxEvent::CursorAdvanced { room, upto } => {
                let cur = state.cursors.entry(room.clone()).or_default();
                if *cur < *upto {
                    *cur = *upto;
                }
            }
            InboxEvent::ArchivedSet { target, archived } => {
                if *archived {
                    state.archived.insert(target.clone());
                } else {
                    state.archived.remove(target);
                }
            }
        }
    }

    fn reply(
        state: &InboxState,
        cmd: InboxCommand,
        _committed: &[Envelope],
        _ctx: &DecideCtx,
    ) -> WireReply {
        match cmd {
            InboxCommand::InboxList(q) => {
                let unread = state
                    .items
                    .values()
                    .filter(|n| n.state == NotifyState::Unread)
                    .count() as u32;
                let limit = q.limit.unwrap_or(200).clamp(1, 1000) as usize;
                let mut items: Vec<Notification> = state
                    .items
                    .values()
                    .filter(|n| {
                        q.include_done
                            || !matches!(n.state, NotifyState::Done | NotifyState::Dismissed)
                    })
                    .map(|n| {
                        let age_ms = state.latest_at.0.saturating_sub(n.at.0);
                        let mut projected = n.clone();
                        projected.rank = rank(&n.draft.kind, age_ms);
                        projected
                    })
                    .collect();
                items.sort_by(|a, b| (b.rank, b.at, b.id).cmp(&(a.rank, a.at, a.id)));
                let total_count = items.len();
                items.truncate(limit);
                let truncated = items.len() < total_count;
                let cursors = state.cursors.iter().map(|(r, s)| (r.clone(), *s)).collect();
                WireReply::InboxList(InboxPage {
                    head: state.head,
                    items,
                    unread,
                    cursors,
                    total_count,
                    truncated,
                })
            }
            InboxCommand::InboxAck(_) => WireReply::InboxAck(Ack),
            InboxCommand::InboxMarkRead(_) => WireReply::InboxMarkRead(Ack),
            InboxCommand::SetArchived(_) => WireReply::SetArchived(Ack),
            InboxCommand::InboxRaise(_) => WireReply::InboxRaise(Ack),
        }
    }

    fn wrap(event: InboxEvent) -> Event {
        Event::Inbox(event)
    }

    fn unwrap(event: &Event) -> Option<&InboxEvent> {
        match event {
            Event::Inbox(e) => Some(e),
            _ => None,
        }
    }
}
