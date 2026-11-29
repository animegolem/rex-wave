//! [`Herald`] reactor: explicit replay/live mode state machine and native
//! `Reactor::poll_delay`/`poll` reconnect-grace flushing with zero shared locks.

use crate::drafts::{DraftPolicy, RECONNECT_GRACE_MS, draft_policy};
use crate::view::{HeraldView, RaisedMailUnrungState, classify};
use rex_wave_api::notify::*;
use rex_wave_api::*;
use rex_wave_runtime::{LocalClient, Reactor};
use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

const POLL_BASE_BACKOFF_MS: u64 = 250;
const POLL_MAX_BACKOFF_MS: u64 = 5_000;

/// Coalesced per-`(principal, dedupe)` replay slot modeling the explicit 2-step
/// lifecycle (`Single` vs `ActiveThenResolve`) when a card is raised and then
/// resolved during cold replay.
enum ReplaySlot {
    Single(NotificationDraft),
    ActiveThenResolve {
        active: NotificationDraft,
        resolve: NotificationDraft,
    },
}

impl ReplaySlot {
    fn first(&self) -> &NotificationDraft {
        match self {
            ReplaySlot::Single(d) => d,
            ReplaySlot::ActiveThenResolve { active, .. } => active,
        }
    }
}

struct ReplayEntry {
    to: Principal,
    slot: ReplaySlot,
}

#[derive(Default)]
struct ReplayBuffer {
    items: VecDeque<ReplayEntry>,
    index: BTreeMap<(Principal, String), usize>,
    popped: usize,
}

impl ReplayBuffer {
    fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    fn upsert(&mut self, to: Principal, draft: NotificationDraft, has_persisted_card: bool) {
        let key = (to.clone(), draft.dedupe.clone());
        let policy = draft_policy(&draft);
        if let Some(&abs_idx) = self.index.get(&key)
            && let Some(rel_idx) = abs_idx.checked_sub(self.popped)
            && let Some(entry) = self.items.get_mut(rel_idx)
        {
            match policy {
                DraftPolicy::Interaction { resolved } => {
                    if matches!(entry.slot, ReplaySlot::ActiveThenResolve { .. })
                        || draft_policy(entry.slot.first()).is_resolved_only()
                    {
                        return;
                    }
                    if resolved {
                        let active = match std::mem::replace(
                            &mut entry.slot,
                            ReplaySlot::Single(draft.clone()),
                        ) {
                            ReplaySlot::Single(a) => a,
                            ReplaySlot::ActiveThenResolve { active, .. } => active,
                        };
                        entry.slot = ReplaySlot::ActiveThenResolve {
                            active,
                            resolve: draft,
                        };
                    } else {
                        entry.slot = ReplaySlot::Single(draft);
                    }
                }
                DraftPolicy::Status { resolved } => {
                    if resolved {
                        if has_persisted_card || draft_policy(entry.slot.first()).is_resolved_only()
                        {
                            entry.slot = ReplaySlot::Single(draft);
                        } else {
                            let active = match std::mem::replace(
                                &mut entry.slot,
                                ReplaySlot::Single(draft.clone()),
                            ) {
                                ReplaySlot::Single(a) => a,
                                ReplaySlot::ActiveThenResolve { active, .. } => active,
                            };
                            entry.slot = ReplaySlot::ActiveThenResolve {
                                active,
                                resolve: draft,
                            };
                        }
                    } else {
                        entry.slot = ReplaySlot::Single(draft);
                    }
                }
                DraftPolicy::MonotonicWorker { .. } | DraftPolicy::Standard => {
                    entry.slot = ReplaySlot::Single(draft);
                }
            }
            return;
        }
        if !has_persisted_card && policy.is_resolved_only() {
            return;
        }
        let abs_idx = self.popped + self.items.len();
        self.index.insert(key, abs_idx);
        self.items.push_back(ReplayEntry {
            to,
            slot: ReplaySlot::Single(draft),
        });
    }

    fn peek(&self) -> Option<(Principal, NotificationDraft)> {
        self.items
            .front()
            .map(|entry| (entry.to.clone(), entry.slot.first().clone()))
    }

    fn pop_committed(&mut self) {
        if let Some(front) = self.items.front_mut()
            && let ReplaySlot::ActiveThenResolve { resolve, .. } = &mut front.slot
        {
            let next = resolve.clone();
            front.slot = ReplaySlot::Single(next);
            return;
        }
        if let Some(entry) = self.items.pop_front() {
            let key = (entry.to, entry.slot.first().dedupe.clone());
            if self.index.get(&key) == Some(&self.popped) {
                self.index.remove(&key);
            }
            self.popped += 1;
        }
        if self.items.is_empty() {
            self.index.clear();
            self.popped = 0;
        }
    }
}

enum HeraldMode {
    Replaying(ReplayBuffer),
    Live { pending_replay: ReplayBuffer },
}

pub struct Herald {
    view: HeraldView,
    mode: HeraldMode,
    poll_err_streak: u32,
    poll_retry_at: Option<UnixMs>,
}

impl Herald {
    pub fn new() -> Self {
        Self::with_grace(Duration::from_millis(RECONNECT_GRACE_MS))
    }

    /// A [`Herald`] whose `MailUnrung` reconnect grace window is `grace`
    /// instead of [`RECONNECT_GRACE_MS`].
    pub fn with_grace(grace: Duration) -> Self {
        let grace_ms = u64::try_from(grace.as_millis()).expect("grace window fits in u64 ms");
        assert!(grace_ms > 0, "reconnect grace window must be positive");
        let view = HeraldView::with_grace_ms(grace_ms);
        Herald {
            view,
            mode: HeraldMode::Replaying(ReplayBuffer::default()),
            poll_err_streak: 0,
            poll_retry_at: None,
        }
    }

    /// Names the house's operator surface seat: letters to it never raise
    /// `MailUnrung` cards. Defaults to [`presence::DEFAULT_OPERATOR_SURFACE_SEAT`].
    pub fn with_operator_surface_seat(mut self, seat: SeatName) -> Self {
        self.view.operator_surface_seat = Some(seat);
        self
    }

    /// Evaluates pending `MailUnrung` reconnect grace windows at `now` and raises
    /// any newly due informational cards through `client`.
    pub async fn flush_due_at(
        &mut self,
        now: UnixMs,
        client: &LocalClient,
    ) -> Result<(), ApiError> {
        let pending = self.view.pending_mail_unrung_transitions(now);
        for (tr, raises) in pending {
            for (to, draft) in raises {
                client.call(InboxRaise { to, draft }).await?;
            }
            self.view.restore_mail_unrung_state(tr.seat, tr.next_state);
        }
        Ok(())
    }

    pub fn next_grace_deadline(&self, now: UnixMs) -> Option<UnixMs> {
        self.view.next_grace_deadline(now)
    }

    async fn flush_pending_replay(&mut self, client: &LocalClient) -> Result<(), ApiError> {
        let HeraldMode::Live { pending_replay } = &mut self.mode else {
            return Ok(());
        };
        loop {
            let Some((to, draft)) = pending_replay.peek() else {
                break;
            };
            client.call(InboxRaise { to, draft }).await?;
            pending_replay.pop_committed();
        }
        Ok(())
    }
}

impl Default for Herald {
    fn default() -> Self {
        Self::new()
    }
}

impl Reactor for Herald {
    const NAME: &'static str = "herald";

    fn interest(&self) -> Interest {
        Interest::Everything
    }

    fn poll_delay(&self) -> Option<Duration> {
        let HeraldMode::Live { pending_replay } = &self.mode else {
            return None;
        };
        let now = rex_wave_runtime::now();
        if let Some(retry_at) = self.poll_retry_at {
            return Some(Duration::from_millis(retry_at.0.saturating_sub(now.0)));
        }
        if !pending_replay.is_empty() || self.view.has_due_mail_unrung(now) {
            return Some(Duration::ZERO);
        }
        let deadline = self.view.next_grace_deadline(now)?;
        let rem_ms = deadline.0.saturating_sub(now.0).saturating_add(5);
        Some(Duration::from_millis(rem_ms))
    }

    async fn poll(&mut self, client: &LocalClient) -> Result<(), ApiError> {
        if !matches!(self.mode, HeraldMode::Live { .. }) {
            return Ok(());
        }
        let result = async {
            self.flush_pending_replay(client).await?;
            self.flush_due_at(rex_wave_runtime::now(), client).await
        }
        .await;
        match result {
            Ok(()) => {
                self.poll_err_streak = 0;
                self.poll_retry_at = None;
                Ok(())
            }
            Err(err) => {
                if self.poll_err_streak == 0 {
                    eprintln!("rex-wave herald: grace flush failed: {err}");
                }
                self.poll_err_streak = self.poll_err_streak.saturating_add(1);
                let shift = self.poll_err_streak.saturating_sub(1).min(5);
                let backoff_ms = POLL_BASE_BACKOFF_MS
                    .saturating_mul(1u64 << shift)
                    .min(POLL_MAX_BACKOFF_MS);
                let now = rex_wave_runtime::now();
                self.poll_retry_at = Some(UnixMs(now.0.saturating_add(backoff_ms)));
                Err(err)
            }
        }
    }

    async fn react(&mut self, frame: Frame, client: &LocalClient) -> Result<(), ApiError> {
        match frame {
            Frame::Committed(env) => match &mut self.mode {
                HeraldMode::Replaying(buf) => {
                    self.view.observe_replay(&env);
                    let drafts = classify(&env, &self.view);
                    for (to, draft) in drafts {
                        let has_persisted = self.view.has_persisted_inbox_card(&to, &draft.dedupe);
                        buf.upsert(to, draft, has_persisted);
                    }
                    Ok(())
                }
                HeraldMode::Live { .. } => {
                    self.view.observe(&env);
                    let live_raises = classify(&env, &self.view);
                    let mail_unrung_prev: BTreeMap<SeatName, Option<RaisedMailUnrungState>> = self
                        .view
                        .last_mail_unrung_transitions()
                        .iter()
                        .map(|tr| (tr.seat.clone(), tr.prev_state.clone()))
                        .collect();

                    self.flush_pending_replay(client).await?;

                    for (to, draft) in live_raises {
                        let mail_unrung_seat = match &draft.kind {
                            NotifyKind::MailUnrung { seat, .. } => Some(seat.clone()),
                            _ => None,
                        };
                        if let Err(err) = client.call(InboxRaise { to, draft }).await {
                            // Roll back to the exact pre-observe state so both failed raises
                            // AND failed resolutions (unread_count == 0) retry cleanly.
                            if let Some(seat) = mail_unrung_seat
                                && let Some(prev) = mail_unrung_prev.get(&seat)
                            {
                                self.view.restore_mail_unrung_state(seat, prev.clone());
                            }
                            return Err(err);
                        }
                    }
                    Ok(())
                }
            },
            Frame::CaughtUp { .. } => {
                let mut buf = match &mut self.mode {
                    HeraldMode::Replaying(b) => std::mem::take(b),
                    HeraldMode::Live { pending_replay } => std::mem::take(pending_replay),
                };
                self.view.reconcile_unrung_after_replay();
                let now = self.view.latest_at;
                for (to, draft) in self.view.due_mail_unrung(now) {
                    let has_persisted = self.view.has_persisted_inbox_card(&to, &draft.dedupe);
                    buf.upsert(to, draft, has_persisted);
                }
                self.mode = HeraldMode::Live {
                    pending_replay: buf,
                };
                self.flush_pending_replay(client).await
            }
            _ => Ok(()),
        }
    }
}
