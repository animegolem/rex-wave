//! # rex-wave-runtime, how every subsystem becomes an actor
//!
//! A subsystem writes **one pure type**, a [`Decider`]:
//!
//! ```text
//! decide(&State, &Cmd, &Ctx) -> Result<Vec<Event>>     // pure policy
//! evolve(&mut State, &Event, &EntryMeta)               // pure fold
//! reply(&State, Cmd, &[Envelope]) -> WireReply         // pure projection
//! ```
//!
//! and gets, from [`Registry<D>`]:
//! * one tokio task per stream (room, wave, board, inbox), spawned on demand,
//!   rehydrated by replaying its journal, passivated when idle;
//! * single-writer appends through the stream's unique `StreamWriter`;
//! * live publication to the [`Hub`] after commit (journal first, doorbell second);
//! * idempotent retries via `IdemKey`.
//!
//! Side effects (spawn a BB thread, write a sandbox letter, wake an idle
//! worker) never happen in a decider. They happen in a [`Reactor`]: a task that
//! watches frames through the same `Client` API every frontend uses, performs
//! the effect idempotently, and reports back with a command.
//!
//! The [`Router`] is the only place that knows which service owns which
//! family. It is built with a struct literal, so adding a family to the
//! registry fails the build until it gets an owner. Any slot can be a
//! [`Remote`] service, which is how Kanban splits out.
//!
//! No shared state sits behind a lock here: the registry, each stream, and the
//! sidebar projection are actors that own their maps, and the stage slot is a
//! `watch` channel.

mod actor;
mod config;
mod feed_router;
mod hub;
mod reactor;
mod read;
mod router;
mod sidebar;

pub use actor::Registry;
pub use config::{
    ConfigDecider, ConfigExportPlan, ConfigHook, ConfigService, ConfigState,
    replay_config_from_journal,
};
pub use feed_router::{FeedRouter, ThreadIdResolver, fallback_parked_room_and_since};
pub use hub::Hub;
pub use reactor::{Reactor, spawn_reactor};
pub use read::{
    AgentFeed, NoAgentFeed, ReadSide, can_read, can_read_in, can_read_visible, can_read_visible_in,
    frame_channel, labeled_event_matches, labels_match, mask_unauthorized_as_not_found,
};
pub use router::{BridgeBackend, LocalClient, Remote, Router, Session, Unavailable, authorize};
pub use sidebar::SidebarProjection;

use rex_wave_api::{
    ApiError, Envelope, Event, IdemKey, Principal, Seq, StreamId, UnixMs, WireReply,
};
use std::future::Future;
use std::pin::Pin;

pub type BoxFut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Context the router stamps on every command. Never caller-supplied:
/// only the router (and `test-support` in tests) can build one.
#[derive(Clone, Debug)]
pub struct DecideCtx {
    by: Principal,
    at: UnixMs,
}

impl DecideCtx {
    pub(crate) fn new(by: Principal, at: UnixMs) -> Self {
        Self { by, at }
    }

    /// Stamps a daemon-internal system context for internal sync/health hooks.
    pub fn for_system_part(part: rex_wave_api::SystemPart) -> Self {
        Self {
            by: Principal::System { part },
            at: now(),
        }
    }

    /// Reconstructs an already-authenticated context when replaying a committed
    /// journal action into a secondary projection stream after a crash.
    pub fn for_internal_replay(by: Principal, at: UnixMs) -> Self {
        Self { by, at }
    }

    /// A context for driving a decider directly in a test. Compiled out of
    /// non-test builds unless the `test-support` dev feature is enabled.
    #[cfg(any(test, feature = "test-support"))]
    pub fn for_test(by: Principal, at: UnixMs) -> Self {
        Self { by, at }
    }

    /// Who issued the command.
    pub fn by(&self) -> &Principal {
        &self.by
    }

    /// When the router received it.
    pub fn at(&self) -> UnixMs {
        self.at
    }
}

/// Journal metadata visible to `evolve`.
#[derive(Clone, Debug)]
pub struct EntryMeta {
    pub seq: Seq,
    pub at: UnixMs,
    pub by: Principal,
}

/// The one thing a subsystem implements. All methods are pure.
pub trait Decider: Send + Sync + 'static {
    type State: Default + Send + 'static;
    type Cmd: Send + 'static;
    type Event: Clone + Send + 'static;

    /// Which actor (stream) a command addresses. May use `ctx.by` (DMs, inboxes).
    fn address(cmd: &Self::Cmd, ctx: &DecideCtx) -> Result<StreamId, ApiError>;
    /// Idempotency key carried by the command, if any.
    fn idem(cmd: &Self::Cmd) -> Option<IdemKey>;
    /// Authorize an idempotent replay before [`Registry`] returns a cached
    /// `IdemKey` reply without invoking [`Self::decide`].
    fn authorize_replay(
        _state: &Self::State,
        _cmd: &Self::Cmd,
        _ctx: &DecideCtx,
    ) -> Result<(), ApiError> {
        Ok(())
    }
    /// Policy: validate against current state and emit events. No I/O.
    /// Returning no events is how read-only commands (views) work.
    fn decide(
        state: &Self::State,
        cmd: &Self::Cmd,
        ctx: &DecideCtx,
    ) -> Result<Vec<Self::Event>, ApiError>;
    /// Fold one committed event into state. Must be total.
    fn evolve(state: &mut Self::State, event: &Self::Event, meta: &EntryMeta);
    /// Build the reply from post-commit state and the committed envelopes
    /// (or the earlier ones, for an idempotent retry).
    fn reply(
        state: &Self::State,
        cmd: Self::Cmd,
        committed: &[Envelope],
        ctx: &DecideCtx,
    ) -> WireReply;

    fn wrap(event: Self::Event) -> Event;
    fn unwrap(event: &Event) -> Option<&Self::Event>;
}

/// A typed, dyn-compatible owner of one command family. Local registries and
/// remote forwarders both implement it.
pub trait Service<C>: Send + Sync + 'static {
    fn dispatch(&self, cmd: C, ctx: DecideCtx) -> BoxFut<'_, Result<WireReply, ApiError>>;
}

pub fn now() -> UnixMs {
    UnixMs::now_wall()
}

fn store_error(e: rex_wave_store::StoreError) -> ApiError {
    match e {
        rex_wave_store::StoreError::HeadMoved { .. } => ApiError::conflict(e.to_string()),
        other => ApiError::Internal(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::StreamExt;
    use rex_wave_api::config::{ConfigGet, ConfigSet, ConfigShow, RexConfig};
    use rex_wave_api::read::{ThreadPageView, Wait};
    use rex_wave_api::room::{Body, Mentions, PostOrigin, RoomEvent, RoomOrigin, RoomRef};
    use rex_wave_api::{
        Client, ConfigCommand, Cursor, Frame, Interest, RoleName, RunnerKind, SeatName, WaveSlug,
    };
    use rex_wave_store::Journal;
    use std::sync::Arc;
    use std::time::Duration;

    fn seat(name: &str) -> Principal {
        Principal::Seat {
            seat: SeatName::parse(name).unwrap(),
        }
    }

    #[tokio::test]
    async fn filter_mentions_respects_temporal_channel_membership() {
        let journal = Journal::in_memory().unwrap();
        let hub = Hub::new(64);
        let alice = seat("alice");
        let bob = seat("bob");
        let room = RoomRef::parse_str("#eng").unwrap().resolve(&bob).unwrap();
        let stream = StreamId::Room { room: room.clone() };

        // Seq 1: open, Seq 2: bob posts @all BEFORE alice joins,
        // Seq 3: alice joins, Seq 4: bob posts @all WHILE alice is a member,
        // Seq 5: alice leaves, Seq 6: bob posts @all AFTER alice leaves.
        {
            let mut w = journal.claim(stream.clone()).unwrap();
            let all_mentions = Mentions {
                principals: Default::default(),
                all: true,
            };
            w.append(
                &bob,
                UnixMs(1_000),
                None,
                vec![
                    Event::Room(RoomEvent::Opened {
                        id: room.clone(),
                        origin: RoomOrigin::Manual,
                        topic: None,
                    }),
                    Event::Room(RoomEvent::Posted {
                        body: Body::parse("before alice joined").unwrap(),
                        mentions: all_mentions.clone(),
                        re: None,
                        after: None,
                        labels: Vec::new(),
                        task: None,
                        idem: None,
                        origin: PostOrigin::Direct,
                    }),
                    Event::Room(RoomEvent::MemberJoined {
                        member: alice.clone(),
                        handle: rex_wave_api::Handle::parse("alice").unwrap(),
                    }),
                    Event::Room(RoomEvent::Posted {
                        body: Body::parse("while alice is member").unwrap(),
                        mentions: all_mentions.clone(),
                        re: None,
                        after: None,
                        labels: Vec::new(),
                        task: None,
                        idem: None,
                        origin: PostOrigin::Direct,
                    }),
                    Event::Room(RoomEvent::MemberLeft {
                        member: alice.clone(),
                    }),
                    Event::Room(RoomEvent::Posted {
                        body: Body::parse("after alice left").unwrap(),
                        mentions: all_mentions,
                        re: None,
                        after: None,
                        labels: Vec::new(),
                        task: None,
                        idem: None,
                        origin: PostOrigin::Direct,
                    }),
                ],
            )
            .unwrap();
        }

        let sidebar = SidebarProjection::spawn(journal.clone(), hub.clone());
        let read = Arc::new(ReadSide {
            journal: journal.clone(),
            hub: hub.clone(),
            sidebar,
            agents: Arc::new(NoAgentFeed),
        });
        let router = Arc::new(Router::unavailable_with(read));
        let alice_client = LocalClient::new(router, alice.clone());

        // Full replay from origin must ONLY yield seq 4 (not seq 2 or seq 6).
        let page = alice_client
            .call(Wait {
                timeout_ms: Some(0),
                ..Wait::new(Interest::Mentions, Cursor::default())
            })
            .await
            .unwrap();
        let seqs: Vec<Seq> = page.entries.iter().map(|e| e.seq).collect();
        assert_eq!(seqs, vec![Seq(4)]);

        // Mid-stream resume from seq 3 (after join, before leave) MUST still yield seq 4
        // even though the sidebar's final state says alice is no longer a member.
        let resumed = alice_client
            .call(Wait {
                timeout_ms: Some(0),
                ..Wait::new(
                    Interest::Mentions,
                    Cursor::default().with(stream.clone(), Seq(3)),
                )
            })
            .await
            .unwrap();
        let resumed_seqs: Vec<Seq> = resumed.entries.iter().map(|e| e.seq).collect();
        assert_eq!(resumed_seqs, vec![Seq(4)]);

        // Even if alice later re-joins (so sidebar says member), replaying from origin
        // must STILL not match seq 2 (posted before she ever joined).
        {
            let mut w = journal.claim(stream.clone()).unwrap();
            let app = w
                .append(
                    &alice,
                    UnixMs(2_000),
                    None,
                    vec![Event::Room(RoomEvent::MemberJoined {
                        member: alice.clone(),
                        handle: rex_wave_api::Handle::parse("alice").unwrap(),
                    })],
                )
                .unwrap();
            hub.publish(app.envelopes());
        }
        tokio::task::yield_now().await;
        let replay_after_rejoin = alice_client
            .call(Wait {
                timeout_ms: Some(0),
                ..Wait::new(Interest::Mentions, Cursor::default())
            })
            .await
            .unwrap();
        let seqs_after: Vec<Seq> = replay_after_rejoin.entries.iter().map(|e| e.seq).collect();
        assert_eq!(seqs_after, vec![Seq(4)]);
    }

    #[tokio::test]
    async fn sidebar_chunked_posts_binary_search_unread_counts_accurately() {
        let journal = Journal::in_memory().unwrap();
        let hub = Hub::new(256);
        let alice = seat("alice");
        let bob = seat("bob");
        let room = RoomRef::parse_str("#busy")
            .unwrap()
            .resolve(&alice)
            .unwrap();
        let stream = StreamId::Room { room: room.clone() };
        let sidebar = SidebarProjection::spawn(journal.clone(), hub.clone());

        let mut events = vec![
            Event::Room(RoomEvent::Opened {
                id: room.clone(),
                origin: RoomOrigin::Manual,
                topic: None,
            }),
            Event::Room(RoomEvent::MemberJoined {
                member: alice.clone(),
                handle: rex_wave_api::Handle::parse("alice").unwrap(),
            }),
        ];
        // Push 140 posts (> 2 chunks of 64) to exercise cross-chunk binary search.
        for i in 1..=140u32 {
            events.push(Event::Room(RoomEvent::Posted {
                body: Body::parse(format!("msg {i}")).unwrap(),
                mentions: Mentions {
                    principals: Default::default(),
                    all: i % 10 == 0,
                },
                re: None,
                after: None,
                labels: Vec::new(),
                task: None,
                idem: None,
                origin: PostOrigin::Direct,
            }));
        }
        let mut w = journal.claim(stream).unwrap();
        let app = w.append(&bob, UnixMs(1_000), None, events).unwrap();
        hub.publish(app.envelopes());

        // Advance alice's read cursor to seq 72 (first post is seq 3, so 70 posts <= 72, 70 posts > 72).
        let mut iw = journal
            .claim(StreamId::Inbox {
                owner: alice.clone(),
            })
            .unwrap();
        let iapp = iw
            .append(
                &alice,
                UnixMs(1_001),
                None,
                vec![Event::Inbox(
                    rex_wave_api::notify::InboxEvent::CursorAdvanced {
                        room: room.clone(),
                        upto: Seq(72),
                    },
                )],
            )
            .unwrap();
        hub.publish(iapp.envelopes());

        let snap = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let s = sidebar.snapshot(&alice);
                if let Some(ch) = s.channels.iter().find(|c| c.room == room)
                    && ch.unread == 70
                {
                    return ch.clone();
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(snap.unread, 70);
        // Posts 71..=140 contain 7 multiples of 10 (80, 90, 100, 110, 120, 130, 140).
        assert_eq!(snap.mentions, 7);
    }

    #[tokio::test]
    async fn config_service_propagates_persist_error_and_recovers() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct FlakyHook {
            fail_commit: AtomicBool,
        }
        impl ConfigHook for FlakyHook {
            fn validate_candidate<'a>(
                &'a self,
                _current: &'a RexConfig,
                _next: &'a RexConfig,
                _will_export: bool,
            ) -> BoxFut<'a, Result<Option<ConfigExportPlan>, ApiError>> {
                Box::pin(async { Ok(None) })
            }
            fn on_committed<'a>(
                &'a self,
                _head: Seq,
                _config: &'a RexConfig,
                _plan: Option<ConfigExportPlan>,
            ) -> BoxFut<'a, Result<(), ApiError>> {
                let fail = self.fail_commit.load(Ordering::SeqCst);
                Box::pin(async move {
                    if fail {
                        Err(ApiError::Internal("disk full".into()))
                    } else {
                        Ok(())
                    }
                })
            }
            fn augment_snapshot<'a>(
                &'a self,
                _snap: &'a mut rex_wave_api::config::ConfigSnapshot,
            ) -> BoxFut<'a, ()> {
                Box::pin(async {})
            }
        }

        let journal = Journal::in_memory().unwrap();
        let hub = Hub::new(32);
        let hook = Arc::new(FlakyHook {
            fail_commit: AtomicBool::new(true),
        });
        let svc = ConfigService::with_hook(journal, hub, Some(hook.clone())).unwrap();
        let op = DecideCtx::for_test(
            Principal::Operator {
                seat: SeatName::parse("owner").unwrap(),
            },
            UnixMs(1_000),
        );

        let WireReply::ConfigSet(snap1) = svc
            .dispatch(
                ConfigCommand::ConfigSet(ConfigSet {
                    key: "runners.default_runner".into(),
                    value: Some("native".into()),
                    idem: None,
                }),
                op.clone(),
            )
            .await
            .unwrap()
        else {
            panic!("expected ConfigSet reply");
        };
        assert!(
            snap1
                .persist_error
                .as_deref()
                .is_some_and(|e| e.contains("disk full"))
        );

        let WireReply::ConfigShow(shown) = svc
            .dispatch(ConfigCommand::ConfigShow(ConfigShow {}), op.clone())
            .await
            .unwrap()
        else {
            panic!("expected ConfigShow reply");
        };
        assert!(shown.persist_error.is_some());

        hook.fail_commit.store(false, Ordering::SeqCst);
        let WireReply::ConfigSet(snap2) = svc
            .dispatch(
                ConfigCommand::ConfigSet(ConfigSet {
                    key: "runners.default_runner".into(),
                    value: Some("t3".into()),
                    idem: None,
                }),
                op.clone(),
            )
            .await
            .unwrap()
        else {
            panic!("expected ConfigSet reply");
        };
        assert_eq!(snap2.persist_error, None);

        let WireReply::ConfigGet(val) = svc
            .dispatch(
                ConfigCommand::ConfigGet(ConfigGet {
                    key: "runners.default_runner".into(),
                }),
                op,
            )
            .await
            .unwrap()
        else {
            panic!("expected ConfigGet reply");
        };
        assert_eq!(val.value.as_deref(), Some("t3"));
    }

    #[tokio::test]
    async fn feed_router_routes_by_resolver_and_falls_back_on_not_found() {
        struct StubFeed {
            label: &'static str,
            found: bool,
        }
        impl AgentFeed for StubFeed {
            fn page(
                &self,
                _wave: &WaveSlug,
                _role: &RoleName,
                _after: Option<rex_wave_api::HostSeq>,
                _limit: u32,
            ) -> BoxFut<'_, Result<ThreadPageView, ApiError>> {
                let found = self.found;
                let label = self.label;
                Box::pin(async move {
                    if !found {
                        return Err(ApiError::NotFound { what: label.into() });
                    }
                    Ok(ThreadPageView {
                        thread: rex_wave_api::HostThreadId::parse(format!("th-{label}")).unwrap(),
                        activity: rex_wave_api::wave::Activity::Idle,
                        events: Vec::new(),
                        usage: None,
                        pending: None,
                        next: None,
                    })
                })
            }
            fn live(
                &self,
                _wave: &WaveSlug,
                _role: &RoleName,
            ) -> BoxFut<'_, Result<rex_wave_api::FrameStream, ApiError>> {
                let found = self.found;
                let label = self.label;
                Box::pin(async move {
                    if !found {
                        return Err(ApiError::NotFound { what: label.into() });
                    }
                    let (_tx, stream) = frame_channel(4);
                    Ok(stream)
                })
            }
        }

        let wave = WaveSlug::parse("w1").unwrap();
        let role = RoleName::parse("coder").unwrap();

        let fallback_router = FeedRouter::new([
            (
                RunnerKind::Bb,
                Arc::new(StubFeed {
                    label: "bb",
                    found: false,
                }) as Arc<dyn AgentFeed>,
            ),
            (
                RunnerKind::T3,
                Arc::new(StubFeed {
                    label: "t3",
                    found: true,
                }) as Arc<dyn AgentFeed>,
            ),
        ]);
        let page = fallback_router.page(&wave, &role, None, 10).await.unwrap();
        assert_eq!(page.thread.as_str(), "th-t3");

        let resolved_router = fallback_router.with_thread_resolver(Arc::new(|_, _| {
            Box::pin(async { Some(rex_wave_api::HostThreadId::parse("t3:thread-1").unwrap()) })
        }));
        let page2 = resolved_router.page(&wave, &role, None, 10).await.unwrap();
        assert_eq!(page2.thread.as_str(), "th-t3");
        let _ = resolved_router.live(&wave, &role).await.unwrap();
    }

    #[tokio::test]
    async fn watch_journal_recovers_from_hub_broadcast_lag() {
        let journal = Journal::in_memory().unwrap();
        let hub = Hub::new(2);
        let alice = seat("alice");
        let room = RoomRef::parse_str("#lag").unwrap().resolve(&alice).unwrap();
        let stream = StreamId::Room { room: room.clone() };
        let sidebar = SidebarProjection::spawn(journal.clone(), hub.clone());
        let read = Arc::new(ReadSide {
            journal: journal.clone(),
            hub: hub.clone(),
            sidebar,
            agents: Arc::new(NoAgentFeed),
        });
        let router = Arc::new(Router::unavailable_with(read));
        let client = LocalClient::new(router, alice.clone());

        let mut frames = client
            .watch(
                Interest::Room {
                    room: RoomRef::Id { id: room.clone() },
                },
                Cursor::default(),
            )
            .await
            .unwrap();
        assert!(matches!(
            frames.next().await,
            Some(Ok(Frame::CaughtUp { .. }))
        ));

        // Commit 8 events in a burst (> Hub capacity of 2) so the watcher lags and must replay.
        let mut w = journal.claim(stream).unwrap();
        let mut evs = vec![Event::Room(RoomEvent::Opened {
            id: room,
            origin: RoomOrigin::Manual,
            topic: None,
        })];
        for i in 1..=7u32 {
            evs.push(Event::Room(RoomEvent::Posted {
                body: Body::parse(format!("burst {i}")).unwrap(),
                mentions: Mentions::default(),
                re: None,
                after: None,
                labels: Vec::new(),
                task: None,
                idem: None,
                origin: PostOrigin::Direct,
            }));
        }
        let app = w.append(&alice, UnixMs(1_000), None, evs).unwrap();
        hub.publish(app.envelopes());

        let mut got_seqs = Vec::new();
        for _ in 0..8 {
            match tokio::time::timeout(Duration::from_secs(2), frames.next())
                .await
                .unwrap()
            {
                Some(Ok(Frame::Committed(env))) => got_seqs.push(env.seq.0),
                other => panic!("expected Committed frame, got {other:?}"),
            }
        }
        assert_eq!(got_seqs, vec![1, 2, 3, 4, 5, 6, 7, 8]);
    }

    #[tokio::test]
    async fn stream_actor_head_moved_evicts_stale_actor_and_respawns_fresh() {
        let dir = std::env::temp_dir().join(format!(
            "rex-wave-runtime-head-moved-{}",
            std::process::id()
        ));
        let _ = std::fs::create_dir_all(&dir);
        let db_path = dir.join("journal.sqlite3");
        let _ = std::fs::remove_file(&db_path);

        let j1 = Journal::open(&db_path).unwrap();
        let j2 = Journal::open(&db_path).unwrap();
        let hub = Hub::new(32);
        let reg = Registry::<ConfigDecider>::new(j1, hub);
        let op = DecideCtx::for_test(
            Principal::Operator {
                seat: SeatName::parse("owner").unwrap(),
            },
            UnixMs(1_000),
        );

        // Hydrate the StreamActor for StreamId::Config on j1.
        let _ = reg
            .dispatch(
                ConfigCommand::ConfigSet(ConfigSet {
                    key: "runners.default_runner".into(),
                    value: Some("t3".into()),
                    idem: None,
                }),
                op.clone(),
            )
            .await
            .unwrap();

        // Simulate another process advancing StreamId::Config directly via j2.
        {
            let mut ext_writer = j2.claim(StreamId::Config).unwrap();
            let mut cfg = RexConfig::default();
            cfg.set_key("runners.default_runner", Some("bb")).unwrap();
            ext_writer
                .append(
                    op.by(),
                    UnixMs(2_000),
                    None,
                    vec![Event::Config(rex_wave_api::config::ConfigEvent::Updated {
                        key: "runners.default_runner".into(),
                        value: Some("bb".into()),
                        config: Box::new(cfg),
                    })],
                )
                .unwrap();
        }

        // Next write on reg sees HeadMoved -> Conflict, and evicts the stale actor.
        let err = reg
            .dispatch(
                ConfigCommand::ConfigSet(ConfigSet {
                    key: "runners.default_runner".into(),
                    value: Some("native".into()),
                    idem: None,
                }),
                op.clone(),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, ApiError::Conflict { .. }));

        // Subsequent command respawns a fresh actor rehydrated from SQLite (seeing "bb") and succeeds.
        let WireReply::ConfigGet(val) = reg
            .dispatch(
                ConfigCommand::ConfigGet(ConfigGet {
                    key: "runners.default_runner".into(),
                }),
                op,
            )
            .await
            .unwrap()
        else {
            panic!("expected ConfigGet");
        };
        assert_eq!(val.value.as_deref(), Some("bb"));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
