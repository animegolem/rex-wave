//! Room state model (`RoomState`, `OpenedRoom`, `TaskRecord`, `TaskLifecycle`)
//! and client-side message history pagination (`room_history`).

use rex_wave_api::board::{Priority, Title};
use rex_wave_api::read::Read;
use rex_wave_api::room::*;
use rex_wave_api::*;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug)]
pub(crate) struct PostRecord {
    pub(crate) seq: Seq,
    pub(crate) at: UnixMs,
    pub(crate) by: Principal,
    pub(crate) body: Body,
    pub(crate) re: Option<Seq>,
    pub(crate) labels: BTreeSet<Label>,
}

impl PostRecord {
    pub(crate) fn to_summary(&self) -> RoomMessageSummary {
        RoomMessageSummary {
            seq: self.seq,
            at: self.at,
            by: self.by.clone(),
            body: self.body.clone(),
            re: self.re,
            labels: self.labels.iter().cloned().collect(),
        }
    }
}

/// Explicit task lifecycle making illegal `(status, lease)` combinations
/// unrepresentable: only `Claimed` carries a [`TaskLease`].
#[derive(Clone, Debug)]
pub(crate) enum TaskLifecycle {
    Open,
    Claimed(TaskLease),
    Review,
    Blocked,
    Done,
    Cancelled,
}

impl TaskLifecycle {
    pub(crate) fn status(&self) -> TaskStatus {
        match self {
            TaskLifecycle::Open => TaskStatus::Open,
            TaskLifecycle::Claimed(_) => TaskStatus::Claimed,
            TaskLifecycle::Review => TaskStatus::Review,
            TaskLifecycle::Blocked => TaskStatus::Blocked,
            TaskLifecycle::Done => TaskStatus::Done,
            TaskLifecycle::Cancelled => TaskStatus::Cancelled,
        }
    }

    pub(crate) fn lease(&self) -> Option<&TaskLease> {
        match self {
            TaskLifecycle::Claimed(lease) => Some(lease),
            _ => None,
        }
    }

    pub(crate) fn active_lease(&self, at: UnixMs) -> Option<&TaskLease> {
        match self {
            TaskLifecycle::Claimed(lease) if lease.expires_at > at => Some(lease),
            _ => None,
        }
    }

    pub(crate) fn is_lease_expired(&self, at: UnixMs) -> bool {
        matches!(self, TaskLifecycle::Claimed(lease) if lease.expires_at <= at)
    }

    pub(crate) fn lease_mut_if_epoch(&mut self, epoch: LeaseEpoch) -> Option<&mut TaskLease> {
        match self {
            TaskLifecycle::Claimed(lease) if lease.epoch == epoch => Some(lease),
            _ => None,
        }
    }

    pub(crate) fn from_non_claimed_status(status: TaskStatus) -> Option<Self> {
        match status {
            TaskStatus::Open => Some(TaskLifecycle::Open),
            TaskStatus::Review => Some(TaskLifecycle::Review),
            TaskStatus::Blocked => Some(TaskLifecycle::Blocked),
            TaskStatus::Done => Some(TaskLifecycle::Done),
            TaskStatus::Cancelled => Some(TaskLifecycle::Cancelled),
            TaskStatus::Claimed => None,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct TaskRecord {
    pub(crate) seq: Seq,
    pub(crate) org_id: OrgId,
    pub(crate) rev: u64,
    pub(crate) title: Title,
    pub(crate) lifecycle: TaskLifecycle,
    pub(crate) priority: Priority,
    pub(crate) due_ms: Option<UnixMs>,
    pub(crate) needs: Vec<Seq>,
    pub(crate) last_epoch: LeaseEpoch,
    pub(crate) created_by: Principal,
    pub(crate) created_at: UnixMs,
    pub(crate) updated_at: UnixMs,
}

impl TaskRecord {
    pub(crate) fn status(&self) -> TaskStatus {
        self.lifecycle.status()
    }

    pub(crate) fn lease(&self) -> Option<&TaskLease> {
        self.lifecycle.lease()
    }

    pub(crate) fn active_lease(&self, at: UnixMs) -> Option<&TaskLease> {
        self.lifecycle.active_lease(at)
    }

    pub(crate) fn current_epoch_and_holder(&self) -> (LeaseEpoch, Option<Principal>) {
        match self.lease() {
            Some(l) => (l.epoch, Some(l.holder.clone())),
            None => (self.last_epoch, None),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct OpenedRoom {
    pub(crate) id: RoomId,
    pub(crate) origin: RoomOrigin,
    pub(crate) opener: Principal,
    pub(crate) topic: Option<String>,
}

#[derive(Default)]
pub struct RoomState {
    pub(crate) opened: Option<OpenedRoom>,
    pub(crate) members: BTreeMap<Handle, Principal>,
    pub(crate) posts: BTreeMap<Seq, PostRecord>,
    pub(crate) last_post_seq: Option<Seq>,
    pub(crate) thread_tails: BTreeMap<Seq, Seq>,
    pub(crate) tasks: BTreeMap<Seq, TaskRecord>,
    pub(crate) org_ids: BTreeMap<OrgId, Seq>,
    pub(crate) head: Seq,
}

impl RoomState {
    pub fn is_opened(&self) -> bool {
        self.opened.is_some()
    }

    pub fn member_principals(&self) -> impl Iterator<Item = &Principal> {
        self.members.values()
    }

    pub(crate) fn origin(&self) -> Option<&RoomOrigin> {
        self.opened.as_ref().map(|o| &o.origin)
    }

    pub(crate) fn opener(&self) -> Option<&Principal> {
        self.opened.as_ref().map(|o| &o.opener)
    }

    pub(crate) fn is_mail_room(&self, id: &RoomId) -> bool {
        id.is_mail_channel() || matches!(self.origin(), Some(RoomOrigin::Mail { .. }))
    }

    pub(crate) fn has_member(&self, who: &Principal) -> bool {
        self.members.values().any(|p| p == who)
    }

    /// Project a single task thread at timestamp `at` (evaluating lease expiry
    /// and dependency readiness purely from `at`).
    pub fn task_view_at(&self, seq: Seq, at: UnixMs) -> Option<TaskView> {
        let opened = self.opened.as_ref()?;
        let rec = self.tasks.get(&seq)?;
        let labels = self
            .posts
            .get(&seq)
            .map(|p| p.labels.iter().cloned().collect())
            .unwrap_or_default();
        let lease_expired = rec.lifecycle.is_lease_expired(at);
        let all_needs_done = rec.needs.iter().all(|dep| {
            self.tasks
                .get(dep)
                .is_some_and(|t| t.status() == TaskStatus::Done)
        });
        let unheld_or_expired = matches!(rec.lifecycle, TaskLifecycle::Open) || lease_expired;
        Some(TaskView {
            room: opened.id.clone(),
            seq: rec.seq,
            org_id: rec.org_id.clone(),
            rev: rec.rev,
            title: rec.title.clone(),
            status: rec.status(),
            priority: rec.priority,
            due_ms: rec.due_ms,
            needs: rec.needs.clone(),
            labels,
            lease: rec.lease().cloned(),
            ready: all_needs_done && unheld_or_expired,
            lease_expired,
            created_by: rec.created_by.clone(),
            created_at: rec.created_at,
            updated_at: rec.updated_at,
        })
    }

    /// Project the filtered task list of an opened room at timestamp `at`.
    pub fn task_list_at(&self, filter: Option<&TaskFilter>, at: UnixMs) -> Option<TaskListView> {
        self.task_list_page_at(filter, None, at)
    }

    /// Project the filtered, optionally capped task list of an opened room at
    /// timestamp `at`, reporting the full matching `total_count` and whether
    /// `limit` truncated the returned slice.
    pub fn task_list_page_at(
        &self,
        filter: Option<&TaskFilter>,
        limit: Option<u32>,
        at: UnixMs,
    ) -> Option<TaskListView> {
        let opened = self.opened.as_ref()?;
        let mut tasks = Vec::new();
        for &seq in self.tasks.keys() {
            let Some(view) = self.task_view_at(seq, at) else {
                continue;
            };
            if let Some(f) = filter {
                if let Some(want_status) = f.status
                    && view.status != want_status
                {
                    continue;
                }
                if f.ready_only && !view.ready {
                    continue;
                }
                if let Some(want_holder) = &f.holder {
                    let held = view
                        .lease
                        .as_ref()
                        .is_some_and(|l| &l.holder == want_holder && !view.lease_expired);
                    if !held {
                        continue;
                    }
                }
                if let Some(want_label) = &f.label
                    && !view.labels.contains(want_label)
                {
                    continue;
                }
            }
            tasks.push(view);
        }
        let total_count = tasks.len();
        if let Some(cap) = limit {
            tasks.truncate(cap.clamp(1, 1000) as usize);
        }
        let truncated = tasks.len() < total_count;
        Some(TaskListView {
            room: opened.id.clone(),
            head: self.head,
            tasks,
            total_count,
            truncated,
        })
    }

    pub(crate) fn creates_cycle(&self, task: Seq, candidate_needs: &[Seq]) -> bool {
        let mut visited = BTreeSet::new();
        let mut stack: Vec<Seq> = candidate_needs.to_vec();
        while let Some(node) = stack.pop() {
            if node == task {
                return true;
            }
            if !visited.insert(node) {
                continue;
            }
            if let Some(rec) = self.tasks.get(&node) {
                stack.extend(rec.needs.iter().copied());
            }
        }
        false
    }

    pub(crate) fn unmet_needs(&self, task: &TaskRecord) -> Vec<Seq> {
        task.needs
            .iter()
            .copied()
            .filter(|dep| {
                self.tasks
                    .get(dep)
                    .is_none_or(|t| t.status() != TaskStatus::Done)
            })
            .collect()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoomMessage {
    pub room: RoomId,
    pub seq: Seq,
    pub at: UnixMs,
    pub by: Principal,
    pub body: Body,
    pub mentions: Mentions,
    pub reply_to: Option<Seq>,
}

fn extract_messages(entries: &[Envelope]) -> Vec<RoomMessage> {
    let mut out = Vec::new();
    for env in entries {
        if let (
            StreamId::Room { room },
            Event::Room(RoomEvent::Posted {
                body, mentions, re, ..
            }),
        ) = (&env.stream, &env.event)
        {
            out.push(RoomMessage {
                room: room.clone(),
                seq: env.seq,
                at: env.at,
                by: env.by.clone(),
                body: body.clone(),
                mentions: mentions.clone(),
                reply_to: *re,
            });
        }
    }
    out
}

pub async fn room_history<C: Client>(
    client: &C,
    room: RoomRef,
    after: Seq,
    limit: Option<u32>,
) -> Result<Vec<RoomMessage>, ApiError> {
    let want = limit.unwrap_or(200).clamp(1, 1000) as usize;
    let mut cursor = after;
    let mut messages = Vec::new();

    loop {
        let remaining = want.saturating_sub(messages.len());
        if remaining == 0 {
            break;
        }
        let batch = remaining.clamp(64, 1000) as u32;
        let page = client
            .call(Read::room_ref(
                room.clone(),
                client.me(),
                cursor,
                None,
                Some(batch),
            )?)
            .await?;
        let Some(last) = page.entries.last() else {
            break;
        };
        cursor = last.seq;
        let fetched = page.entries.len();
        for msg in extract_messages(&page.entries) {
            messages.push(msg);
            if messages.len() == want {
                return Ok(messages);
            }
        }
        if fetched < batch as usize {
            break;
        }
    }
    Ok(messages)
}
