//! Unified in-memory per-thread `AgentFeed` log with live broadcast and clean EOF
//! notification on worker close/archive, shared by ACP and native runners.

use rex_wave_api::read::{AgentEvent, AgentEventKind, ThreadContextUsage, ThreadPageView};
use rex_wave_api::wave::{Activity, PendingInteraction};
use rex_wave_api::{Frame, FrameStream, HostSeq, HostThreadId, RoleName, WaveSlug};
use rex_wave_runtime::frame_channel;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use tokio::sync::{broadcast, watch};

const MAX_RETAINED_EVENTS: usize = 16_384;
const MAX_ARCHIVED_EVENTS: usize = 256;
const LIVE_BROADCAST_CAPACITY: usize = 256;
const LIVE_CHANNEL_CAPACITY: usize = 128;

/// In-memory per-thread event log backing `AgentFeed::page` and `AgentFeed::live`.
pub struct ThreadEventLog {
    pub thread: HostThreadId,
    pub wave: WaveSlug,
    pub role: RoleName,
    pub attempt: u32,
    events: VecDeque<AgentEvent>,
    next_event_seq: u64,
    next_host_seq: u64,
    pub usage: Option<ThreadContextUsage>,
    pub activity: Activity,
    pub pending: Option<PendingInteraction>,
    closed: bool,
    tx: broadcast::Sender<AgentEvent>,
    closed_tx: watch::Sender<bool>,
}

impl ThreadEventLog {
    pub fn new(thread: HostThreadId, wave: WaveSlug, role: RoleName, attempt: u32) -> Self {
        let (tx, _) = broadcast::channel(LIVE_BROADCAST_CAPACITY);
        let (closed_tx, _) = watch::channel(false);
        Self {
            thread,
            wave,
            role,
            attempt,
            events: VecDeque::new(),
            next_event_seq: 1,
            next_host_seq: 0,
            usage: None,
            activity: Activity::Working,
            pending: None,
            closed: false,
            tx,
            closed_tx,
        }
    }

    pub fn push_event(&mut self, kind: AgentEventKind) -> AgentEvent {
        let seq = HostSeq(self.next_event_seq);
        self.next_event_seq = self.next_event_seq.saturating_add(1);
        if let AgentEventKind::Usage { ref usage } = kind {
            self.usage = Some(usage.clone());
        }
        let ev = AgentEvent {
            seq,
            at: rex_wave_runtime::now(),
            kind,
        };
        if self.events.len() >= MAX_RETAINED_EVENTS {
            self.events.pop_front();
        }
        self.events.push_back(ev.clone());
        let _ = self.tx.send(ev.clone());
        ev
    }

    pub fn set_activity(&mut self, activity: Activity) {
        let effective = match (&self.activity, activity) {
            (Activity::Refused { reason }, Activity::Errored { .. }) => Activity::Refused {
                reason: reason.clone(),
            },
            (_, next) => next,
        };
        self.pending = match &effective {
            Activity::Blocked { interaction } => Some(interaction.clone()),
            _ => None,
        };
        self.activity = effective;
    }

    /// Trims archived event history and closes all live subscribers cleanly (EOF)
    /// once any remaining tail events have drained.
    pub fn trim_archived(&mut self) {
        self.closed = true;
        self.pending = None;
        while self.events.len() > MAX_ARCHIVED_EVENTS {
            self.events.pop_front();
        }
        let _ = self.closed_tx.send(true);
    }

    pub fn next_host_seq(&mut self) -> u64 {
        self.next_host_seq = self.next_host_seq.saturating_add(1);
        self.next_host_seq
    }

    pub fn last_event_seq(&self) -> Option<u64> {
        self.events.back().map(|e| e.seq.0)
    }

    pub fn page(&self, after: Option<HostSeq>, limit: u32) -> ThreadPageView {
        let mut out: Vec<AgentEvent> = self
            .events
            .iter()
            .filter(|ev| after.is_none_or(|a| ev.seq > a))
            .cloned()
            .collect();
        if limit > 0 && out.len() > limit as usize {
            out.truncate(limit as usize);
        }
        let next = out.last().map(|e| e.seq);
        ThreadPageView {
            thread: self.thread.clone(),
            activity: self.activity.clone(),
            events: out,
            usage: self.usage.clone(),
            pending: self.pending.clone(),
            next,
        }
    }

    pub fn subscribe_live(log: Arc<Mutex<Self>>) -> FrameStream {
        let (wave, role, backlog, is_closed, mut rx, mut closed_rx) = {
            let guard = log.lock().unwrap_or_else(|e| e.into_inner());
            (
                guard.wave.clone(),
                guard.role.clone(),
                guard.events.iter().cloned().collect::<Vec<_>>(),
                guard.closed,
                guard.tx.subscribe(),
                guard.closed_tx.subscribe(),
            )
        };
        let (frame_tx, stream) = frame_channel(LIVE_CHANNEL_CAPACITY);
        tokio::spawn(async move {
            let mut last_seq = HostSeq(0);
            for ev in backlog {
                last_seq = ev.seq;
                if frame_tx
                    .send(Ok(Frame::Agent {
                        wave: wave.clone(),
                        role: role.clone(),
                        event: ev,
                    }))
                    .await
                    .is_err()
                {
                    return;
                }
            }
            if is_closed {
                return;
            }
            loop {
                tokio::select! {
                    biased;
                    () = frame_tx.closed() => break,
                    item = rx.recv() => match item {
                        Ok(ev) => {
                            if ev.seq <= last_seq {
                                continue;
                            }
                            last_seq = ev.seq;
                            if frame_tx
                                .send(Ok(Frame::Agent {
                                    wave: wave.clone(),
                                    role: role.clone(),
                                    event: ev,
                                }))
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => {
                            let missed: Vec<AgentEvent> = {
                                let guard = log.lock().unwrap_or_else(|e| e.into_inner());
                                guard
                                    .events
                                    .iter()
                                    .filter(|e| e.seq > last_seq)
                                    .cloned()
                                    .collect()
                            };
                            for ev in missed {
                                last_seq = ev.seq;
                                if frame_tx
                                    .send(Ok(Frame::Agent {
                                        wave: wave.clone(),
                                        role: role.clone(),
                                        event: ev,
                                    }))
                                    .await
                                    .is_err()
                                {
                                    return;
                                }
                            }
                        }
                        Err(broadcast::error::RecvError::Closed) => break,
                    },
                    changed = closed_rx.changed() => {
                        if changed.is_err() || *closed_rx.borrow() {
                            let tail: Vec<AgentEvent> = {
                                let guard = log.lock().unwrap_or_else(|e| e.into_inner());
                                guard
                                    .events
                                    .iter()
                                    .filter(|e| e.seq > last_seq)
                                    .cloned()
                                    .collect()
                            };
                            for ev in tail {
                                if frame_tx
                                    .send(Ok(Frame::Agent {
                                        wave: wave.clone(),
                                        role: role.clone(),
                                        event: ev,
                                    }))
                                    .await
                                    .is_err()
                                {
                                    return;
                                }
                            }
                            break;
                        }
                    }
                }
            }
        });
        stream
    }
}
