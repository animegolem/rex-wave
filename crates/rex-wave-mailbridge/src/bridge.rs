//! Dissolved + sandboxed canon mail service (`MailBridge`).

use crate::acks::{AliasMap, normalize_letter_path};
use crate::couriers;
use crate::legacy::{
    atomic_write_if_absent, is_valid_token, project, read_letter, render_letter, scan_sandbox_acks,
    wake_id,
};
use crate::mail::*;
use crate::presence::{Presence, PresenceState};
use crate::{MAX_LETTER_BYTES, MAX_PROMOTE_SPAN, SandboxRoot, sha256_bytes, sha256_short16};
use rex_wave_api::mail::*;
use rex_wave_api::*;
use rex_wave_fs::SandboxError;
use rex_wave_runtime::{BoxFut, DecideCtx, Hub, Service, can_read_in};
use rex_wave_store::{Appended, Journal, StreamWriter};
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::Mutex;

fn canonical_bell_key(schedule_id: &str, mark: &str) -> String {
    let sched = schedule_id.trim();
    let m = mark.trim();
    if m.is_empty() || sched.ends_with(&format!("@{m}")) {
        sched.to_owned()
    } else {
        format!("{sched}@{m}")
    }
}

pub(crate) fn bell_digest16(seat: &SeatName, canonical_key: &str) -> String {
    sha256_short16(&format!("bell/1\n{seat}\n{canonical_key}"))
}

fn scoped_send_idem_key(by: &Principal, raw_idem: &IdemKey) -> Result<IdemKey, ApiError> {
    let principal_key = match by {
        Principal::Operator { seat } => format!("operator:{seat}"),
        Principal::Seat { seat } => format!("seat:{seat}"),
        Principal::Worker { wave, role } => format!("worker:{wave}/{role}"),
        Principal::System { part } => format!("system:{part:?}"),
    };
    let digest = sha256_bytes(
        format!("mail-send-idem/1\n{principal_key}\0{}", raw_idem.as_str()).as_bytes(),
    );
    Ok(IdemKey::parse(format!("send:{}", &digest.as_str()[..32]))?)
}

fn send_request_matches_committed(candidate: &MailMessage, existing: &MailMessage) -> bool {
    candidate.from == existing.from
        && candidate.to == existing.to
        && candidate.cc == existing.cc
        && candidate.subject == existing.subject
        && candidate.body == existing.body
        && candidate.priority == existing.priority
        && candidate.topic == existing.topic
        && candidate.in_reply_to == existing.in_reply_to
        && candidate.refs == existing.refs
}

fn authorize_dissolved_ack(
    ctx: &DecideCtx,
    requested_seat: Option<&SeatName>,
    entry: &CommittedMailEntry,
) -> Result<SeatName, ApiError> {
    match ctx.by() {
        Principal::Worker { .. } => Err(ApiError::Denied {
            principal: ctx.by().to_string(),
            action: "ack mail as worker".into(),
        }),
        Principal::Seat { seat } => {
            if let Some(explicit) = requested_seat
                && explicit != seat
            {
                return Err(ApiError::Denied {
                    principal: ctx.by().to_string(),
                    action: format!("ack mail on behalf of @{explicit}"),
                });
            }
            let is_recipient = entry.message.to.contains(seat) || entry.message.cc.contains(seat);
            if !is_recipient {
                return Err(ApiError::Denied {
                    principal: ctx.by().to_string(),
                    action: format!("ack mail {} not addressed to @{seat}", entry.message.sha256),
                });
            }
            Ok(seat.clone())
        }
        Principal::Operator { seat } => {
            if let Some(explicit) = requested_seat {
                Ok(explicit.clone())
            } else if entry.message.to.contains(seat) || entry.message.cc.contains(seat) {
                Ok(seat.clone())
            } else {
                Err(ApiError::Denied {
                    principal: ctx.by().to_string(),
                    action: format!(
                        "ack mail {} addressed to another seat without explicit --seat",
                        entry.message.sha256
                    ),
                })
            }
        }
        Principal::System { .. } => {
            if let Some(explicit) = requested_seat {
                Ok(explicit.clone())
            } else if entry.message.to.len() == 1 {
                Ok(entry.message.to[0].clone())
            } else {
                Err(ApiError::Invalid(InvalidId {
                    what: "seat".into(),
                    reason: "explicit seat required for system ack".into(),
                }))
            }
        }
    }
}

struct MailWriterState {
    writer: StreamWriter,
    mail: MailState,
}

pub struct MailBridge {
    root: SandboxRoot,
    reader: Journal,
    state: Mutex<MailWriterState>,
    presence_cache: std::sync::Mutex<(Seq, PresenceState)>,
    scan_cache: std::sync::Mutex<DiskScanCache>,
    hub: Option<Hub>,
    room_svc: Option<Arc<dyn Service<RoomCommand>>>,
    config_watch: Option<tokio::sync::watch::Receiver<rex_wave_api::config::RexConfig>>,
    house: rex_wave_api::presence::HouseProfile,
    drop_dir: Option<PathBuf>,
    drop_quiet_ms: u64,
    export_enabled: Arc<AtomicBool>,
}

impl MailBridge {
    /// Fallible constructor propagating any journal replay failure immediately.
    pub fn open(
        root: SandboxRoot,
        reader: Journal,
        writer: StreamWriter,
    ) -> Result<Self, ApiError> {
        let mail = MailState::from_journal(&reader)?;
        let house = rex_wave_api::presence::HouseProfile::default();
        Ok(MailBridge {
            root,
            reader,
            state: Mutex::new(MailWriterState { writer, mail }),
            presence_cache: std::sync::Mutex::new((
                Seq::ORIGIN,
                PresenceState::with_house_profile(house.clone()),
            )),
            scan_cache: std::sync::Mutex::new(DiskScanCache::default()),
            hub: None,
            room_svc: None,
            config_watch: None,
            house,
            drop_dir: None,
            drop_quiet_ms: 0,
            export_enabled: Arc::new(AtomicBool::new(true)),
        })
    }

    pub fn open_with_hub(
        root: SandboxRoot,
        reader: Journal,
        writer: StreamWriter,
        hub: Hub,
    ) -> Result<Self, ApiError> {
        let mut bridge = Self::open(root, reader, writer)?;
        bridge.hub = Some(hub);
        Ok(bridge)
    }

    pub fn with_room_service(mut self, room_svc: Arc<dyn Service<RoomCommand>>) -> Self {
        self.room_svc = Some(room_svc);
        self
    }

    pub fn with_config_watch(
        mut self,
        rx: tokio::sync::watch::Receiver<rex_wave_api::config::RexConfig>,
    ) -> Self {
        self.config_watch = Some(rx);
        self
    }

    pub fn with_house_profile(mut self, house: rex_wave_api::presence::HouseProfile) -> Self {
        *self
            .presence_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = (
            Seq::ORIGIN,
            PresenceState::with_house_profile(house.clone()),
        );
        self.house = house;
        self
    }

    pub fn with_drop_dir(mut self, drop_dir: Option<PathBuf>) -> Self {
        self.drop_dir = drop_dir;
        self
    }

    /// Sets the minimum quiet age (or two-pass `StatSig` stability) required before
    /// claiming a newly written file in `drop_dir`.
    pub fn with_drop_quiet_ms(mut self, quiet_ms: u64) -> Self {
        self.drop_quiet_ms = quiet_ms;
        self
    }

    /// Runtime toggle for mirror export (useful for deterministic crash/recovery tests).
    pub fn set_export_enabled(&self, enabled: bool) {
        self.export_enabled.store(enabled, Ordering::Release);
    }

    pub async fn mail_state_snapshot(&self) -> MailState {
        self.state.lock().await.mail.clone()
    }

    /// Returns live courier health counters (merged with discovered executables)
    /// and recent loud delivery failures for `ConfigSnapshot` / `⚙ Settings`.
    pub async fn courier_health_and_failures(
        &self,
        discovered: &[(String, bool)],
        failure_limit: usize,
    ) -> (
        Vec<rex_wave_api::config::CourierHealthStatus>,
        Vec<MailDeliveryFailure>,
    ) {
        let st = self.state.lock().await;
        (
            st.mail.courier_health_list(discovered),
            st.mail.recent_failures(failure_limit),
        )
    }

    fn should_export(&self) -> bool {
        if !self.export_enabled.load(Ordering::Acquire) {
            return false;
        }
        if let Some(ref rx) = self.config_watch {
            return rx.borrow().mail.export_enabled;
        }
        true
    }

    fn active_mirror(&self) -> Result<MirrorTarget, ApiError> {
        let (cfg_mirror, cfg_drop) = match &self.config_watch {
            Some(rx) => {
                let cfg = rx.borrow();
                (cfg.mail.mirror_dir.clone(), cfg.mail.drop_dir.clone())
            }
            None => (None, None),
        };
        let effective_drop = cfg_drop.or_else(|| self.drop_dir.clone());
        if let Some(mirror_path) = cfg_mirror {
            return MirrorTarget::open_with_guard(
                &mirror_path,
                effective_drop.as_deref(),
                self.root.guard.clone(),
            )
            .map_err(|e| match e {
                SandboxError::Production(_) | SandboxError::Config(_) => ApiError::Denied {
                    principal: "mailbridge".into(),
                    action: format!("mirror_dir refused by protected-roots: {e}"),
                },
                other => ApiError::Internal(format!("open mirror_dir: {other}")),
            });
        }
        if let Some(ref drop_path) = effective_drop {
            let lex = rex_wave_fs::lexical_normalize(drop_path).map_err(|e| {
                ApiError::Invalid(InvalidId {
                    what: "drop_dir".into(),
                    reason: e.to_string(),
                })
            })?;
            self.root
                .guard
                .check(&lex, drop_path)
                .map_err(|e| ApiError::Denied {
                    principal: "mailbridge".into(),
                    action: format!("drop_dir refused by protected-roots: {e}"),
                })?;
            if rex_wave_fs::entry_exists(&lex) {
                self.root
                    .guard
                    .verify_dir(&lex)
                    .map_err(|e| ApiError::Denied {
                        principal: "mailbridge".into(),
                        action: format!("drop_dir refused: {e}"),
                    })?;
            }
        }
        Ok(MirrorTarget::from_sandbox(&self.root, effective_drop))
    }

    fn replay_presence(&self) -> PresenceState {
        let mut guard = self
            .presence_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (ref mut after, ref mut state) = *guard;
        while let Ok(page) = self.reader.read(&StreamId::Presence, *after, 512) {
            let Some(last) = page.last() else {
                break;
            };
            *after = last.seq;
            for env in &page {
                if let Event::Presence(ev) = &env.event {
                    let meta = rex_wave_runtime::EntryMeta {
                        seq: env.seq,
                        at: env.at,
                        by: env.by.clone(),
                    };
                    <Presence as rex_wave_runtime::Decider>::evolve(state, ev, &meta);
                }
            }
        }
        state.clone()
    }

    fn publish_fresh(&self, appended: &Appended) {
        if let (Appended::Fresh(committed), Some(hub)) = (appended, &self.hub) {
            hub.publish(committed);
        }
    }

    /// Runs a load-bearing `MailStore.tla` `Reconciled` sweep between `journal.sqlite3`
    /// and the active mirror + drop directory, keeping disk scans, room projections,
    /// and mirror exports outside `self.state.lock()`.
    pub async fn reconcile(&self) -> Result<MailReconcileReport, ApiError> {
        let known_shas: std::collections::HashSet<Sha256Hex> = {
            let st = self.state.lock().await;
            st.mail.messages.keys().cloned().collect()
        };

        let mirror = self.active_mirror()?;
        let presence = self.replay_presence();
        let aliases = AliasMap::from_presence(&presence);
        let export_enabled = self.should_export();
        let now = rex_wave_runtime::now();

        let inputs = {
            let mut cache = self
                .scan_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            let mirror_scan = mirror.clone();
            let aliases_scan = aliases.clone();
            let quiet_ms = self.drop_quiet_ms;
            let (collected, next_cache) = tokio::task::spawn_blocking(move || {
                let res = DiskReconcileInputs::collect(
                    &mirror_scan,
                    &aliases_scan,
                    &known_shas,
                    export_enabled,
                    quiet_ms,
                    now,
                    &mut cache,
                )?;
                Ok::<_, ApiError>((res, cache))
            })
            .await
            .map_err(|e| ApiError::Internal(format!("reconcile scan task panicked: {e}")))??;
            *self.scan_cache.lock().unwrap_or_else(|e| e.into_inner()) = next_cache;
            collected
        };

        let mut work = {
            let hub_owner_seat = self.config_watch.as_ref().map_or_else(
                || config::MailConfig::default().hub_owner_seat,
                |rx| rx.borrow().mail.hub_owner_seat.clone(),
            );
            let mut st = self.state.lock().await;
            let MailWriterState { writer, mail } = &mut *st;
            reconcile_commit_phase_with_owner(
                mail,
                writer,
                inputs,
                &aliases,
                export_enabled,
                now,
                self.hub.as_ref(),
                &hub_owner_seat,
            )?
        };

        if let Some(ref rsvc) = self.room_svc {
            for (msg, auth_by) in &work.missing_room_msgs {
                if let Some(ref room) = msg.room {
                    let parent_seq = {
                        let st = self.state.lock().await;
                        msg.in_reply_to
                            .as_deref()
                            .and_then(|p| st.mail.resolve_parent_room_seq(room, p))
                    };
                    let caller_ctx = auth_by
                        .as_ref()
                        .map(|p| DecideCtx::for_internal_replay(p.clone(), msg.created_at));
                    match crate::dissolved::project_message_to_room_service_checked(
                        rsvc.as_ref(),
                        msg,
                        parent_seq,
                        caller_ctx.as_ref(),
                    )
                    .await
                    {
                        crate::dissolved::RoomProjectionOutcome::Posted(seq) => {
                            self.state
                                .lock()
                                .await
                                .mail
                                .room_post_seqs
                                .insert((room.clone(), msg.sha256.clone()), seq);
                        }
                        crate::dissolved::RoomProjectionOutcome::PermanentCollision => {
                            self.state
                                .lock()
                                .await
                                .mail
                                .failed_room_projections
                                .insert((room.clone(), msg.sha256.clone()));
                        }
                        crate::dissolved::RoomProjectionOutcome::TransientFailure => {}
                    }
                }
            }
        }

        if export_enabled {
            let mirror_exp = mirror.clone();
            work = tokio::task::spawn_blocking(move || {
                execute_reconcile_exports(&mirror_exp, &mut work)?;
                Ok::<_, ApiError>(work)
            })
            .await
            .map_err(|e| ApiError::Internal(format!("reconcile export task panicked: {e}")))??;
        }

        Ok(work.report)
    }

    async fn send(&self, req: MailSend, ctx: DecideCtx) -> Result<MailSent, ApiError> {
        let from_seat = match ctx.by() {
            Principal::Worker { .. } => {
                return Err(ApiError::Denied {
                    principal: ctx.by().to_string(),
                    action: "send mail as worker".into(),
                });
            }
            Principal::Seat { seat } => {
                if let Some(ref explicit) = req.from
                    && explicit != seat
                {
                    return Err(ApiError::Denied {
                        principal: ctx.by().to_string(),
                        action: format!("send mail as @{explicit}"),
                    });
                }
                seat.as_str().to_owned()
            }
            Principal::Operator { seat } => req.from.as_ref().unwrap_or(seat).as_str().to_owned(),
            Principal::System {
                part: SystemPart::CourierHub,
            } => req.from.as_ref().map_or_else(
                || couriers::COURIER_HUB_SENDER_ADDRESS.to_owned(),
                |s| s.as_str().to_owned(),
            ),
            Principal::System { .. } => req
                .from
                .as_ref()
                .ok_or_else(|| {
                    ApiError::Invalid(InvalidId {
                        what: "from".into(),
                        reason: "system principals must supply explicit --from seat".into(),
                    })
                })?
                .as_str()
                .to_owned(),
        };

        let presence = self.replay_presence();
        let aliases = AliasMap::from_presence(&presence);
        let canon_from = aliases.canonicalize(&from_seat);
        let canon_to: Vec<SeatName> = req
            .to
            .into_iter()
            .map(|s| aliases.canonical_seat_name(s.as_str()).unwrap_or(s))
            .collect();
        let canon_cc: Vec<SeatName> = req
            .cc
            .into_iter()
            .map(|s| aliases.canonical_seat_name(s.as_str()).unwrap_or(s))
            .collect();

        let scoped_idem = match &req.idem {
            Some(raw) => Some(scoped_send_idem_key(ctx.by(), raw)?),
            None => None,
        };

        let msg = synthesize_mail_message(
            &canon_from,
            canon_to,
            canon_cc,
            &req.subject,
            &req.body,
            req.priority,
            req.topic.as_deref(),
            req.in_reply_to.as_deref(),
            &req.refs,
            ctx.at(),
        )?;

        let mut st = self.state.lock().await;

        // 1. Check principal-scoped caller idempotency key FIRST, enforcing payload equivalence.
        let (committed_msg, replayed, skip_system_operator_projection) = if let Some(ref sidem) =
            scoped_idem
            && let Some(existing_envs) = st
                .writer
                .lookup(sidem)
                .map_err(|e| ApiError::Internal(e.to_string()))?
        {
            let existing_msg = existing_envs
                .iter()
                .find_map(|env| match &env.event {
                    Event::Mail(MailEvent::MessageCommitted { message, .. }) => {
                        Some((**message).clone())
                    }
                    _ => None,
                })
                .ok_or_else(|| {
                    ApiError::Internal(
                        "corrupt send idempotency record: missing MessageCommitted".into(),
                    )
                })?;
            if !send_request_matches_committed(&msg, &existing_msg) {
                return Err(ApiError::conflict(format!(
                    "idempotency key {} was already used for a different mail payload",
                    req.idem.as_ref().map(IdemKey::as_str).unwrap_or("")
                )));
            }
            (existing_msg, true, false)
        } else {
            let mut replayed = false;
            let committed_msg = if scoped_idem.is_none()
                && let Some(existing) = st.mail.messages.get(&msg.sha256)
            {
                replayed = true;
                existing.message.clone()
            } else {
                // Single commit point = SQLite transaction FIRST!
                let effective_idem = match &scoped_idem {
                    Some(k) => k.clone(),
                    None => IdemKey::parse(format!("mail_msg:{}", msg.sha256))?,
                };
                let appended = st
                    .writer
                    .append(
                        ctx.by(),
                        ctx.at(),
                        Some(&effective_idem),
                        vec![Event::Mail(MailEvent::MessageCommitted {
                            message: Box::new(msg.clone()),
                            mutated_after_ack: false,
                            prior_ack_sha: None,
                            send_idem: scoped_idem.clone(),
                        })],
                    )
                    .map_err(|e| ApiError::Internal(e.to_string()))?;
                match &appended {
                    Appended::Fresh(envs) => {
                        for env in envs {
                            st.mail.apply(env);
                        }
                        self.publish_fresh(&appended);
                        msg
                    }
                    Appended::Replayed(envs) => {
                        replayed = true;
                        let found = envs
                            .iter()
                            .find_map(|env| match &env.event {
                                Event::Mail(MailEvent::MessageCommitted { message, .. }) => {
                                    Some((**message).clone())
                                }
                                _ => None,
                            })
                            .ok_or_else(|| {
                                ApiError::Internal(
                                    "corrupt send idempotency record: missing MessageCommitted"
                                        .into(),
                                )
                            })?;
                        if scoped_idem.is_some() && !send_request_matches_committed(&msg, &found) {
                            return Err(ApiError::conflict(
                                "idempotency key was already used for a different mail payload",
                            ));
                        }
                        found
                    }
                }
            };
            let skip_op_proj = *ctx.by()
                == (Principal::System {
                    part: SystemPart::CourierHub,
                })
                && committed_msg.from == couriers::COURIER_HUB_SENDER_ADDRESS
                && committed_msg
                    .to
                    .iter()
                    .chain(committed_msg.cc.iter())
                    .any(|s| self.house.is_operator_seat(s.as_str()));
            (committed_msg, replayed, skip_op_proj)
        };

        let parent_seq = committed_msg.room.as_ref().and_then(|room| {
            committed_msg
                .in_reply_to
                .as_deref()
                .and_then(|p| st.mail.resolve_parent_room_seq(room, p))
        });
        let existing_room_seq = committed_msg.room.as_ref().and_then(|room| {
            st.mail
                .room_post_seqs
                .get(&(room.clone(), committed_msg.sha256.clone()))
                .copied()
        });
        let idx_recs = st
            .mail
            .messages
            .get(&committed_msg.sha256)
            .map(CommittedMailEntry::mirror_index_records)
            .unwrap_or_else(|| {
                if replayed {
                    Vec::new()
                } else {
                    vec![MirrorIndexRecord {
                        schema: 1,
                        sha256: committed_msg.sha256.clone(),
                        path: normalize_letter_path(&committed_msg.path.to_string_lossy())
                            .map(|n| n.canonical)
                            .unwrap_or_else(|| committed_msg.path.to_string_lossy().into_owned()),
                        to: committed_msg.to.clone(),
                        cc: committed_msg.cc.clone(),
                        created_at_ms: committed_msg.created_at.0,
                        mutated_after_ack: false,
                        prior_ack_sha: None,
                        origin: committed_msg.origin,
                        send_idem: scoped_idem,
                        send_by: Some(ctx.by().clone()),
                    }]
                }
            });
        drop(st);

        // 2. Project into DM / multi-seat mail thread room (skipping system
        // courier failure notices targeting an operator seat).
        let room_seq = if existing_room_seq.is_some() {
            existing_room_seq
        } else if !skip_system_operator_projection
            && let Some(ref rsvc) = self.room_svc
            && let Some(ref room) = committed_msg.room
        {
            let seq = project_message_to_room_service(
                rsvc.as_ref(),
                &committed_msg,
                parent_seq,
                Some(&ctx),
            )
            .await;
            if let Some(s) = seq {
                self.state
                    .lock()
                    .await
                    .mail
                    .room_post_seqs
                    .insert((room.clone(), committed_msg.sha256.clone()), s);
            }
            seq
        } else {
            None
        };

        // 3. Export to mirror AFTER durable SQLite commit.
        let mut exported = false;
        if self.should_export() {
            let mirror = self.active_mirror()?;
            let raw = message_raw_bytes(&committed_msg)?;
            let exp_sha = committed_msg.sha256.clone();
            let exp_path = committed_msg.path.clone();
            let exp_res = tokio::task::spawn_blocking(move || {
                mirror.export_blob_if_absent(&exp_sha, &raw)?;
                mirror.export_working_tree_if_absent(&exp_path, &raw)?;
                if !idx_recs.is_empty() {
                    mirror.append_index_batch_if_absent(&idx_recs)?;
                }
                Ok::<_, ApiError>(())
            })
            .await
            .map_err(|e| ApiError::Internal(format!("send export task panicked: {e}")))?;
            match exp_res {
                Ok(()) => exported = true,
                Err(e) if req.wait_export => return Err(e),
                Err(_) => {}
            }
        }

        let delivery_notices = delivery_notices_for_seats(
            committed_msg.to.iter().chain(committed_msg.cc.iter()),
            &presence,
            ctx.at(),
        );

        Ok(MailSent {
            sha256: committed_msg.sha256,
            id: committed_msg.id,
            path: committed_msg.path,
            from: committed_msg.from,
            to: committed_msg.to,
            cc: committed_msg.cc,
            subject: committed_msg.subject,
            created_at: committed_msg.created_at,
            room: committed_msg.room,
            room_seq,
            exported,
            replayed,
            delivery_notices,
        })
    }

    async fn check(&self, req: MailCheck, ctx: DecideCtx) -> Result<MailCheckView, ApiError> {
        let target_seat = match ctx.by() {
            Principal::Worker { .. } => {
                return Err(ApiError::Denied {
                    principal: ctx.by().to_string(),
                    action: "check mail as worker".into(),
                });
            }
            Principal::Seat { seat } => {
                if let Some(ref requested) = req.seat
                    && requested != seat
                {
                    return Err(ApiError::Denied {
                        principal: ctx.by().to_string(),
                        action: format!("check mail for @{requested}"),
                    });
                }
                seat.clone()
            }
            Principal::Operator { seat } => req.seat.unwrap_or_else(|| seat.clone()),
            Principal::System { .. } => req.seat.ok_or_else(|| {
                ApiError::Invalid(InvalidId {
                    what: "seat".into(),
                    reason: "system principal must supply explicit --seat".into(),
                })
            })?,
        };
        let presence = self.replay_presence();
        let st = self.state.lock().await;
        Ok(st.mail.check_for_seat(
            &target_seat,
            req.include_all,
            req.limit,
            &presence,
            ctx.at(),
        ))
    }

    async fn read(&self, req: MailRead, ctx: DecideCtx) -> Result<MailReadPage, ApiError> {
        const PAGE_BYTES: usize = 4096;
        let denied = || ApiError::Denied {
            principal: ctx.by().to_string(),
            action: format!("read mail {} outside addressed mailbox", req.sha256),
        };
        let seat = match ctx.by() {
            Principal::Seat { seat } | Principal::Operator { seat } => seat,
            Principal::Worker { .. } | Principal::System { .. } => return Err(denied()),
        };
        // Do not disclose existence, length, or offset validity to other seats.
        let st = self.state.lock().await;
        let entry = st
            .mail
            .messages
            .get(&req.sha256)
            .filter(|e| e.message.to.contains(seat) || e.message.cc.contains(seat))
            .ok_or_else(denied)?;
        let msg = &entry.message;
        let base64 = msg.raw_bytes_b64.is_some();
        let text = msg.raw_bytes_b64.as_deref().unwrap_or(&msg.raw_markdown);
        let start = req.offset as usize;
        if !text.is_char_boundary(start) || (base64 && !start.is_multiple_of(4)) {
            return Err(ApiError::Invalid(InvalidId {
                what: "offset".into(),
                reason: "offset must be in range and on a UTF-8 or base64 boundary".into(),
            }));
        }
        let chunk = truncate_utf8_prefix(&text[start..], PAGE_BYTES);
        let end = start + chunk.len();
        Ok(MailReadPage {
            sha256: req.sha256,
            seat: seat.clone(),
            offset: req.offset,
            total_bytes: text.len() as u32,
            next_offset: (end < text.len()).then_some(end as u32),
            base64,
            chunk: chunk.to_owned(),
            mutated_after_ack: entry.mutated_after_ack,
            receipt_only: msg.receipt_only,
        })
    }

    async fn search(&self, req: MailSearch, ctx: DecideCtx) -> Result<MailSearchView, ApiError> {
        let trimmed = req.query.trim();
        if trimmed.is_empty() {
            return Err(ApiError::Invalid(InvalidId {
                what: "query".into(),
                reason: "search query must not be empty".into(),
            }));
        }
        let effective_seat = match ctx.by() {
            Principal::Worker { .. } => {
                return Err(ApiError::Denied {
                    principal: ctx.by().to_string(),
                    action: "search mail as worker".into(),
                });
            }
            Principal::Seat { seat } => {
                if let Some(ref requested) = req.seat
                    && requested != seat
                {
                    return Err(ApiError::Denied {
                        principal: ctx.by().to_string(),
                        action: format!("search mail for @{requested}"),
                    });
                }
                Some(seat.clone())
            }
            Principal::Operator { .. } | Principal::System { .. } => req.seat,
        };
        let limit = req.limit.unwrap_or(50).clamp(1, 500) as usize;
        let matches = self
            .reader
            .search_mail(
                trimmed,
                effective_seat.as_ref().map(SeatName::as_str),
                limit,
            )
            .map_err(|e| ApiError::Internal(format!("mail search: {e}")))?;

        let st = self.state.lock().await;
        let mut hits = Vec::with_capacity(matches.len());
        for m in matches {
            if let Ok(sha) = Sha256Hex::parse(m.sha256)
                && let Some(entry) = st.mail.messages.get(&sha)
            {
                let summary = st.mail.summarize_for(entry, effective_seat.as_ref());
                let snippet = if m.snippet.trim().is_empty() {
                    summary.snippet
                } else {
                    m.snippet
                };
                hits.push(MailSearchHit {
                    sha256: summary.sha256,
                    sha16: summary.sha16,
                    id: summary.id,
                    from: summary.from,
                    to: summary.to,
                    cc: summary.cc,
                    subject: summary.subject,
                    path: summary.path,
                    created_at: summary.created_at,
                    acked: summary.acked,
                    mutated_after_ack: summary.mutated_after_ack,
                    room: summary.room,
                    snippet,
                });
            }
        }
        Ok(MailSearchView {
            query: trimmed.to_owned(),
            seat: effective_seat,
            hits,
        })
    }

    async fn reconcile_cmd(
        &self,
        _req: MailReconcile,
        ctx: DecideCtx,
    ) -> Result<MailReconcileReport, ApiError> {
        if !ctx.by().is_operator_or_system() {
            return Err(ApiError::Denied {
                principal: ctx.by().to_string(),
                action: "reconcile mail store".into(),
            });
        }
        self.reconcile().await
    }

    async fn record_ring(
        &self,
        req: MailRecordRing,
        ctx: DecideCtx,
    ) -> Result<MailRingRecorded, ApiError> {
        if !matches!(
            ctx.by(),
            Principal::System {
                part: SystemPart::CourierHub,
            }
        ) {
            return Err(ApiError::Denied {
                principal: ctx.by().to_string(),
                action: "record courier ring (restricted to system/courier_hub)".into(),
            });
        }
        fn validate_printable_field(
            what: &str,
            raw: &str,
            max_len: usize,
        ) -> Result<String, ApiError> {
            let trimmed = raw.trim();
            if trimmed.is_empty()
                || trimmed.len() > max_len
                || trimmed.chars().any(char::is_control)
            {
                return Err(ApiError::Invalid(InvalidId {
                    what: what.into(),
                    reason: format!("must be 1..={max_len} printable characters"),
                }));
            }
            Ok(trimmed.to_owned())
        }

        match req {
            MailRecordRing::Reconciled {
                courier,
                failure_seq,
            } => {
                let courier = validate_printable_field("courier", &courier, 64)?;
                let mut st = self.state.lock().await;
                if !st.mail.unreconciled_failures.contains_key(&failure_seq) {
                    let cur = st
                        .mail
                        .courier_stats
                        .get(&courier)
                        .cloned()
                        .unwrap_or_default();
                    return Ok(MailRingRecorded {
                        consecutive_unknown: cur.consecutive_unknown,
                        degraded: cur.degraded,
                        degraded_newly_triggered: false,
                        eligible_sha256s: Vec::new(),
                        committed_failures: Vec::new(),
                    });
                }
                let events = vec![Event::Mail(MailEvent::DeliveryFailureReconciled {
                    failure_seq,
                })];
                let appended = st
                    .writer
                    .append(ctx.by(), ctx.at(), None, events)
                    .map_err(|e| ApiError::Internal(e.to_string()))?;
                if let Appended::Fresh(envs) = &appended {
                    for env in envs {
                        st.mail.apply(env);
                    }
                }
                let cur = st
                    .mail
                    .courier_stats
                    .get(&courier)
                    .cloned()
                    .unwrap_or_default();
                drop(st);
                self.publish_fresh(&appended);
                Ok(MailRingRecorded {
                    consecutive_unknown: cur.consecutive_unknown,
                    degraded: cur.degraded,
                    degraded_newly_triggered: false,
                    eligible_sha256s: Vec::new(),
                    committed_failures: Vec::new(),
                })
            }
            MailRecordRing::Begin {
                dispatch_id,
                courier,
                seat,
                machine_id,
                incarnation_id,
                expected_epoch,
                sha256s,
                is_canary,
            } => {
                let courier = validate_printable_field("courier", &courier, 64)?;
                let machine_id = validate_printable_field("machine_id", &machine_id, 64)?;
                let did = validate_printable_field("dispatch_id", &dispatch_id, 128)?;
                let mut st = self.state.lock().await;
                let eligible_sha256s = if is_canary {
                    Vec::new()
                } else {
                    let ringable = st.mail.ringable_for_seat(&seat);
                    let mut seen = BTreeSet::new();
                    let mut out = Vec::new();
                    for sha in &sha256s {
                        if !seen.insert(sha.clone()) {
                            continue;
                        }
                        let is_system_notice = st
                            .mail
                            .messages
                            .get(sha)
                            .is_some_and(couriers::is_courier_system_notice);
                        if ringable.contains(sha)
                            && !is_system_notice
                            && !st.mail.rung_keys.contains(&(seat.clone(), sha.clone()))
                            && !st.mail.is_failed_for_binding(
                                &seat,
                                incarnation_id.as_ref(),
                                expected_epoch,
                                sha,
                            )
                            && !st.mail.has_inflight_for(&seat, sha)
                        {
                            out.push(sha.clone());
                        }
                    }
                    if out.is_empty() {
                        let cur = st
                            .mail
                            .courier_stats
                            .get(&courier)
                            .cloned()
                            .unwrap_or_default();
                        return Ok(MailRingRecorded {
                            consecutive_unknown: cur.consecutive_unknown,
                            degraded: cur.degraded,
                            degraded_newly_triggered: false,
                            eligible_sha256s: Vec::new(),
                            committed_failures: Vec::new(),
                        });
                    }
                    out
                };

                let events = vec![Event::Mail(MailEvent::RingDispatched {
                    dispatch_id: did,
                    courier: courier.clone(),
                    seat,
                    machine_id,
                    incarnation_id,
                    expected_epoch,
                    sha256s: eligible_sha256s.clone(),
                    is_canary,
                })];
                let appended = st
                    .writer
                    .append(ctx.by(), ctx.at(), None, events)
                    .map_err(|e| ApiError::Internal(e.to_string()))?;
                if let Appended::Fresh(envs) = &appended {
                    for env in envs {
                        st.mail.apply(env);
                    }
                }
                let cur = st
                    .mail
                    .courier_stats
                    .get(&courier)
                    .cloned()
                    .unwrap_or_default();
                drop(st);
                self.publish_fresh(&appended);
                Ok(MailRingRecorded {
                    consecutive_unknown: cur.consecutive_unknown,
                    degraded: cur.degraded,
                    degraded_newly_triggered: false,
                    eligible_sha256s,
                    committed_failures: Vec::new(),
                })
            }
            MailRecordRing::Complete {
                dispatch_id,
                courier,
                seat,
                machine_id,
                incarnation_id,
                expected_epoch,
                sha256s,
                kind: ring_kind,
                pre_spawn,
                outcome,
                reason,
                detail,
                sender_seat,
                hub_owner_seat,
                failure_kind,
                failure_groups,
                degraded_threshold,
            } => {
                let courier = validate_printable_field("courier", &courier, 64)?;
                let machine_id = validate_printable_field("machine_id", &machine_id, 64)?;
                let dispatch_id = match dispatch_id.as_deref() {
                    Some(raw) => Some(validate_printable_field("dispatch_id", raw, 128)?),
                    None => None,
                };
                let clean_reason = reason.as_deref().and_then(|s| {
                    let cleaned: String = s
                        .trim()
                        .chars()
                        .map(|c| if c.is_control() { ' ' } else { c })
                        .take(128)
                        .collect();
                    let t = cleaned.trim();
                    (!t.is_empty()).then(|| t.to_owned())
                });
                let clean_detail = detail.as_deref().and_then(|s| {
                    let cleaned: String = s
                        .trim()
                        .chars()
                        .map(|c| if c.is_control() { ' ' } else { c })
                        .take(512)
                        .collect();
                    let t = cleaned.trim();
                    (!t.is_empty()).then(|| t.to_owned())
                });
                let threshold = degraded_threshold
                    .unwrap_or(DEFAULT_COURIER_DEGRADED_THRESHOLD)
                    .max(1);

                let mut st = self.state.lock().await;
                let degraded_newly_triggered = if ring_kind.is_no_route() {
                    false
                } else {
                    let mut probe = st
                        .mail
                        .courier_stats
                        .get(&courier)
                        .cloned()
                        .unwrap_or_default();
                    probe
                        .record_outcome(&seat, outcome, threshold)
                        .newly_triggered
                };

                let mut events = vec![Event::Mail(MailEvent::RingAttempted {
                    dispatch_id,
                    courier: courier.clone(),
                    seat: seat.clone(),
                    machine_id,
                    incarnation_id: incarnation_id.clone(),
                    sha256s: sha256s.clone(),
                    kind: ring_kind,
                    pre_spawn,
                    outcome,
                    reason: clean_reason.clone(),
                    detail: clean_detail.clone(),
                    degraded_threshold: Some(threshold),
                })];

                let is_canary = ring_kind.is_canary();
                if let Some(kind) = failure_kind {
                    let fail_reason = clean_reason
                        .clone()
                        .unwrap_or_else(|| kind.as_str().to_owned());
                    if !failure_groups.is_empty() {
                        for grp in &failure_groups {
                            events.push(Event::Mail(MailEvent::DeliveryFailed {
                                kind,
                                courier: courier.clone(),
                                seat: seat.clone(),
                                incarnation_id: incarnation_id.clone(),
                                expected_epoch,
                                is_canary,
                                sha256s: grp.sha256s.clone(),
                                sender_seat: grp.sender_seat.clone(),
                                hub_owner_seat: hub_owner_seat.clone(),
                                reason: fail_reason.clone(),
                                detail: clean_detail.clone(),
                            }));
                        }
                    } else {
                        events.push(Event::Mail(MailEvent::DeliveryFailed {
                            kind,
                            courier: courier.clone(),
                            seat: seat.clone(),
                            incarnation_id: incarnation_id.clone(),
                            expected_epoch,
                            is_canary,
                            sha256s: sha256s.clone(),
                            sender_seat: sender_seat.clone(),
                            hub_owner_seat: hub_owner_seat.clone(),
                            reason: fail_reason,
                            detail: clean_detail.clone(),
                        }));
                    }
                }
                if degraded_newly_triggered
                    && failure_kind != Some(DeliveryFailureKind::AdapterDegraded)
                {
                    events.push(Event::Mail(MailEvent::DeliveryFailed {
                        kind: DeliveryFailureKind::AdapterDegraded,
                        courier: courier.clone(),
                        seat: seat.clone(),
                        incarnation_id: incarnation_id.clone(),
                        expected_epoch,
                        is_canary: false,
                        sha256s: sha256s.clone(),
                        sender_seat: None,
                        hub_owner_seat: hub_owner_seat.clone(),
                        reason: clean_reason.unwrap_or_else(|| "consecutive-unknown".to_owned()),
                        detail: clean_detail,
                    }));
                }

                let appended = st
                    .writer
                    .append(ctx.by(), ctx.at(), None, events)
                    .map_err(|e| ApiError::Internal(e.to_string()))?;
                let mut committed_failures = Vec::new();
                if let Appended::Fresh(envs) = &appended {
                    for env in envs {
                        st.mail.apply(env);
                        if let Event::Mail(MailEvent::DeliveryFailed {
                            kind,
                            courier,
                            seat,
                            incarnation_id,
                            expected_epoch,
                            is_canary,
                            sha256s,
                            sender_seat,
                            hub_owner_seat,
                            reason,
                            detail,
                        }) = &env.event
                        {
                            committed_failures.push(mail::MailDeliveryFailure {
                                seq: env.seq,
                                at: env.at,
                                kind: *kind,
                                courier: courier.clone(),
                                seat: seat.clone(),
                                incarnation_id: incarnation_id.clone(),
                                expected_epoch: *expected_epoch,
                                is_canary: *is_canary,
                                sha256s: sha256s.clone(),
                                sender_seat: sender_seat.clone(),
                                hub_owner_seat: hub_owner_seat.clone(),
                                reason: reason.clone(),
                                detail: detail.clone(),
                            });
                        }
                    }
                }
                let after = st
                    .mail
                    .courier_stats
                    .get(&courier)
                    .cloned()
                    .unwrap_or_default();
                drop(st);
                self.publish_fresh(&appended);

                Ok(MailRingRecorded {
                    consecutive_unknown: after.consecutive_unknown,
                    degraded: after.degraded,
                    degraded_newly_triggered,
                    eligible_sha256s: sha256s,
                    committed_failures,
                })
            }
        }
    }

    async fn promote(&self, req: MailPromote, ctx: DecideCtx) -> Result<LetterRef, ApiError> {
        if req.to.is_empty() {
            return Err(ApiError::Invalid(InvalidId {
                what: "to".into(),
                reason: "at least one recipient seat is required".into(),
            }));
        }
        let trimmed_subject = req.subject.trim();
        if trimmed_subject.is_empty() || req.subject.chars().any(char::is_control) {
            return Err(ApiError::Invalid(InvalidId {
                what: "subject".into(),
                reason: "must be non-empty without control characters".into(),
            }));
        }
        if !is_valid_token(req.topic.trim())
            || req.topic.trim().starts_with('.')
            || req.topic.trim().starts_with('-')
        {
            return Err(ApiError::Invalid(InvalidId {
                what: "topic".into(),
                reason: "must be a safe token ([A-Za-z0-9._-], 1..=64 chars)".into(),
            }));
        }

        let span_u64 = req.range.last().0 - req.range.first().0 + 1;
        if span_u64 > MAX_PROMOTE_SPAN {
            return Err(ApiError::Invalid(InvalidId {
                what: "range".into(),
                reason: format!("promotion range may span at most {MAX_PROMOTE_SPAN} seqs"),
            }));
        }

        let room_stream = StreamId::Room {
            room: req.room.clone(),
        };
        can_read_in(ctx.by(), &room_stream, &self.reader, None)?;

        let entries: Vec<Envelope> = self
            .reader
            .read(
                &room_stream,
                Seq(req.range.first().0 - 1),
                span_u64 as usize,
            )
            .map_err(|e| ApiError::Internal(e.to_string()))?
            .into_iter()
            .filter(|e| e.seq <= req.range.last())
            .collect();

        let has_posts = entries
            .iter()
            .any(|e| matches!(e.event, Event::Room(room::RoomEvent::Posted { .. })));
        if entries.is_empty() || !has_posts {
            return Err(ApiError::NotFound {
                what: format!(
                    "posted messages in range {}..={}",
                    req.range.first().0,
                    req.range.last().0
                ),
            });
        }

        let (file_name, bytes) = render_letter(&req, ctx.by(), &entries);
        if bytes.len() as u64 > MAX_LETTER_BYTES {
            return Err(ApiError::Invalid(InvalidId {
                what: "range".into(),
                reason: format!(
                    "promoted letter is {} bytes, exceeding max {MAX_LETTER_BYTES} bytes",
                    bytes.len()
                ),
            }));
        }
        let sha256 = sha256_bytes(&bytes);

        let mut seen_seats = BTreeSet::new();
        let mut unique_seats = Vec::new();
        for seat in &req.to {
            if seen_seats.insert(seat.clone()) {
                unique_seats.push(seat.clone());
            }
        }

        let mut banked_letters = Vec::with_capacity(unique_seats.len());
        for seat in &unique_seats {
            let box_name = format!("to-{seat}");
            let box_dir = self.root.ensure_dir(&[&box_name])?;
            let dest = atomic_write_if_absent(&box_dir, &file_name, &bytes)?;
            let item = project(&self.root, &dest, &bytes)
                .map_err(|e| ApiError::Internal(format!("project banked letter: {e}")))?;
            let wid = wake_id(seat, &box_name, &file_name, &sha256);
            banked_letters.push(LetterRef {
                path: item.reference.path.clone(),
                sha256: sha256.clone(),
                wake_id: wid,
                item,
            });
        }

        let seats_key: Vec<&str> = unique_seats.iter().map(SeatName::as_str).collect();
        let idem_hash = sha256_short16(&format!(
            "promote/1\n{:?}\n{}:{}\n{}\n{sha256}",
            req.room,
            req.range.first().0,
            req.range.last().0,
            seats_key.join(",")
        ));
        let idem = IdemKey::parse(format!("promote:{idem_hash}"))?;

        let events: Vec<Event> = banked_letters
            .iter()
            .map(|letter| {
                Event::Mail(MailEvent::Banked {
                    from_room: req.room.clone(),
                    range: (req.range.first(), req.range.last()),
                    letter: letter.clone(),
                })
            })
            .collect();

        let mut st = self.state.lock().await;
        let appended = st
            .writer
            .append(ctx.by(), ctx.at(), Some(&idem), events)
            .map_err(|e| ApiError::Internal(e.to_string()))?;
        for letter in &banked_letters {
            st.mail.seen_wakes.insert(letter.wake_id.clone());
        }
        drop(st);
        self.publish_fresh(&appended);

        Ok(banked_letters
            .into_iter()
            .next()
            .expect("non-empty recipients"))
    }

    async fn ack(&self, req: MailAck, ctx: DecideCtx) -> Result<MailAcked, ApiError> {
        if matches!(ctx.by(), Principal::Worker { .. }) {
            return Err(ApiError::Denied {
                principal: ctx.by().to_string(),
                action: "ack mail as worker".into(),
            });
        }
        if let Principal::Seat { seat } = ctx.by()
            && let Some(ref explicit) = req.seat
            && explicit != seat
        {
            return Err(ApiError::Denied {
                principal: ctx.by().to_string(),
                action: format!("ack mail on behalf of @{explicit}"),
            });
        }
        if req.sha256.is_none() && req.path.is_none() {
            return Err(ApiError::Invalid(InvalidId {
                what: "target".into(),
                reason: "specify sha256 or path to acknowledge".into(),
            }));
        }

        let mut st = self.state.lock().await;

        let resolved = match st
            .mail
            .resolve_ack_target(req.path.as_deref(), req.sha256.as_ref())
        {
            AckTargetResolution::AmbiguousPath {
                raw_path,
                candidates,
            } => {
                // Filter strictly to candidates visible/authorized for this caller so
                // unrelated seats' letters neither cause false ambiguity nor leak counts.
                let mut visible: Vec<CommittedMailEntry> = candidates
                    .into_iter()
                    .filter(|c| authorize_dissolved_ack(&ctx, req.seat.as_ref(), c).is_ok())
                    .collect();
                match visible.len() {
                    0 => {
                        return Err(ApiError::Denied {
                            principal: ctx.by().to_string(),
                            action: format!("ack mail {}", raw_path.display()),
                        });
                    }
                    1 => {
                        let entry = visible.remove(0);
                        let expected_sha_mismatch = req
                            .sha256
                            .as_ref()
                            .filter(|&w| w != &entry.message.sha256)
                            .cloned();
                        AckTargetResolution::Found {
                            entry,
                            expected_sha_mismatch,
                            path_mismatch: None,
                        }
                    }
                    n => {
                        return Err(ApiError::conflict(format!(
                            "ambiguous mail path {} matches {} letters; specify full path or exact --sha256",
                            raw_path.display(),
                            n
                        )));
                    }
                }
            }
            other => other,
        };

        match resolved {
            AckTargetResolution::AmbiguousPath { .. } => unreachable!("filtered above"),
            AckTargetResolution::Found {
                entry,
                expected_sha_mismatch,
                path_mismatch,
            } => {
                // Recipient authorization MUST run BEFORE any conflict/flag check!
                let acker_seat = authorize_dissolved_ack(&ctx, req.seat.as_ref(), &entry)?;
                if let Some(bad_path) = path_mismatch {
                    return Err(ApiError::conflict(format!(
                        "path {} does not match message sha256 {}",
                        bad_path.display(),
                        entry.message.sha256
                    )));
                }
                if let Some(want_sha) = expected_sha_mismatch {
                    return Err(ApiError::conflict(format!(
                        "sha256 mismatch for {}: expected {}, stored {}",
                        entry.message.path.display(),
                        want_sha,
                        entry.message.sha256
                    )));
                }
                if entry.mutated_after_ack {
                    return Err(ApiError::conflict(format!(
                        "refusing to ack mutated_after_ack letter {} (sha256={})",
                        entry.message.path.display(),
                        entry.message.sha256
                    )));
                }

                let sha = entry.message.sha256.clone();
                let rel_path = entry.message.path.clone();
                let already_acked = st.mail.acked.contains(&(acker_seat.clone(), sha.clone()));

                // Single commit point = SQLite FIRST!
                let idem_hash = sha256_short16(&format!("ack/2\n{acker_seat}\n{sha}"));
                let idem = IdemKey::parse(format!("ack:{idem_hash}"))?;
                let appended = st
                    .writer
                    .append(
                        ctx.by(),
                        ctx.at(),
                        Some(&idem),
                        vec![Event::Mail(MailEvent::Acked {
                            path: rel_path.clone(),
                            sha256: sha.clone(),
                            seat: Some(acker_seat.clone()),
                            note: req.note.clone(),
                        })],
                    )
                    .map_err(|e| ApiError::Internal(e.to_string()))?;
                if let Appended::Fresh(envs) = &appended {
                    for env in envs {
                        st.mail.apply(env);
                    }
                }
                // Export the COMMITTED receipt (preserving original `at` and `note` on retries!).
                let committed_ack = st
                    .mail
                    .ack_records
                    .get(&(acker_seat.clone(), sha.clone()))
                    .cloned()
                    .unwrap_or(CommittedAckRecord {
                        seq: Seq::ORIGIN,
                        seat: acker_seat.clone(),
                        sha256: sha.clone(),
                        path: rel_path.clone(),
                        note: req.note.clone(),
                        at: ctx.at(),
                    });
                drop(st);
                self.publish_fresh(&appended);

                let mut exported = false;
                if self.should_export() {
                    match self.active_mirror() {
                        Ok(mirror) => {
                            let exp_res = tokio::task::spawn_blocking(move || {
                                mirror.append_acks_batch_if_absent(&[committed_ack])
                            })
                            .await
                            .map_err(|e| {
                                ApiError::Internal(format!("ack export task panicked: {e}"))
                            })?;
                            match exp_res {
                                Ok(_) => exported = true,
                                Err(e) => {
                                    eprintln!(
                                        "rex-wave mail: ack committed to journal; deferring mirror export to reconcile: {e}"
                                    );
                                }
                            }
                        }
                        Err(e) => {
                            eprintln!(
                                "rex-wave mail: ack committed to journal; deferring mirror export to reconcile: {e}"
                            );
                        }
                    }
                }

                return Ok(MailAcked {
                    sha256: sha,
                    path: Some(rel_path),
                    seat: acker_seat,
                    already_acked,
                    exported,
                });
            }
            AckTargetResolution::NotDissolved => {}
        }
        drop(st);

        // Fallback: legacy sandbox letter ack ONLY for recognized `to-<seat>/` box paths
        // (such as letters banked by `MailPromote`). Paths outside `to-<seat>/` never
        // record receipts without dissolved audience checks.
        let Some(ref raw_path) = req.path else {
            return Err(ApiError::NotFound {
                what: format!(
                    "mail {}",
                    req.sha256
                        .as_ref()
                        .map(Sha256Hex::as_str)
                        .unwrap_or("unknown")
                ),
            });
        };
        let (abs_path, rel_path, exists) = self.root.confine(raw_path).map_err(|e| match e {
            SandboxError::Production(_) => ApiError::Denied {
                principal: ctx.by().to_string(),
                action: format!("ack path outside sandbox ({})", raw_path.display()),
            },
            other => ApiError::Invalid(InvalidId {
                what: "path".into(),
                reason: other.to_string(),
            }),
        })?;
        let Some(target) = rel_path
            .split_once('/')
            .and_then(|(first, _)| first.strip_prefix("to-"))
            .filter(|s| *s != "desktop")
        else {
            return Err(ApiError::NotFound { what: rel_path });
        };

        let acker_seat_str = match ctx.by() {
            Principal::Seat { seat } if seat.as_str() == target => seat.as_str().to_owned(),
            Principal::Seat { .. } | Principal::Worker { .. } => {
                return Err(ApiError::Denied {
                    principal: ctx.by().to_string(),
                    action: format!("ack letter in to-{target}"),
                });
            }
            Principal::Operator { seat }
                if seat.as_str() == target
                    || target == "owner"
                    || req.seat.as_ref().is_some_and(|s| s.as_str() == target) =>
            {
                target.to_owned()
            }
            Principal::Operator { .. } => {
                return Err(ApiError::Denied {
                    principal: ctx.by().to_string(),
                    action: format!("ack letter in to-{target}"),
                });
            }
            Principal::System { .. } => target.to_owned(),
        };

        if !exists {
            return Err(ApiError::NotFound { what: rel_path });
        }

        let bytes = read_letter(&abs_path)?;
        let on_disk_sha = sha256_bytes(&bytes);
        if let Some(ref want_sha) = req.sha256
            && &on_disk_sha != want_sha
        {
            return Err(ApiError::conflict(format!(
                "sha256 mismatch for {rel_path}: expected {want_sha}, on-disk {on_disk_sha}"
            )));
        }

        let parsed_seat = SeatName::parse(&acker_seat_str).map_err(|e| {
            ApiError::Invalid(InvalidId {
                what: "seat".into(),
                reason: e.to_string(),
            })
        })?;
        let idem_hash = sha256_short16(&format!(
            "ack/1\n{acker_seat_str}\n{rel_path}\n{on_disk_sha}"
        ));
        let idem = IdemKey::parse(format!("ack:{idem_hash}"))?;

        let mut st = self.state.lock().await;
        let matched =
            scan_sandbox_acks(&self.root, &acker_seat_str, &rel_path, &on_disk_sha, true)?;
        let already_acked = matched
            || st
                .mail
                .acked
                .contains(&(parsed_seat.clone(), on_disk_sha.clone()));
        let appended = st
            .writer
            .append(
                ctx.by(),
                ctx.at(),
                Some(&idem),
                vec![Event::Mail(MailEvent::Acked {
                    path: PathBuf::from(&rel_path),
                    sha256: on_disk_sha.clone(),
                    seat: Some(parsed_seat.clone()),
                    note: req.note.clone(),
                })],
            )
            .map_err(|e| ApiError::Internal(e.to_string()))?;
        if let Appended::Fresh(envs) = &appended {
            for env in envs {
                st.mail.apply(env);
            }
        }
        let committed_ack = st
            .mail
            .ack_records
            .get(&(parsed_seat.clone(), on_disk_sha.clone()))
            .cloned()
            .unwrap_or(CommittedAckRecord {
                seq: Seq::ORIGIN,
                seat: parsed_seat.clone(),
                sha256: on_disk_sha.clone(),
                path: PathBuf::from(&rel_path),
                note: req.note,
                at: ctx.at(),
            });
        drop(st);
        self.publish_fresh(&appended);

        // Always write legacy `to-<seat>/` receipt to the sandbox `state/acks.jsonl`
        // regardless of `mail.export_enabled` so `project()` and sandbox readers see it.
        let sandbox_mirror = MirrorTarget::from_sandbox(&self.root, None);
        let exported = match tokio::task::spawn_blocking(move || {
            sandbox_mirror.append_acks_batch_if_absent(&[committed_ack])
        })
        .await
        {
            Ok(Ok(_)) => true,
            Ok(Err(e)) => {
                eprintln!(
                    "rex-wave mail: legacy ack committed to journal; sandbox acks.jsonl write deferred: {e}"
                );
                false
            }
            Err(e) => {
                return Err(ApiError::Internal(format!(
                    "legacy ack export task panicked: {e}"
                )));
            }
        };
        Ok(MailAcked {
            sha256: on_disk_sha,
            path: Some(PathBuf::from(rel_path)),
            seat: parsed_seat,
            already_acked,
            exported,
        })
    }

    async fn wake_bell(&self, req: MailWakeBell, ctx: DecideCtx) -> Result<Ack, ApiError> {
        let sched = req.bell_id.trim();
        if sched.is_empty() || sched.chars().any(char::is_control) {
            return Err(ApiError::Invalid(InvalidId {
                what: "bell_id".into(),
                reason: "must be non-empty without control characters".into(),
            }));
        }
        if req.fired_at.chars().any(char::is_control) {
            return Err(ApiError::Invalid(InvalidId {
                what: "fired_at".into(),
                reason: "must not contain control characters".into(),
            }));
        }
        let body = room::Body::parse(&req.prompt)?;
        let canonical = canonical_bell_key(sched, &req.fired_at);
        let digest16 = bell_digest16(&req.seat, &canonical);
        let idem = IdemKey::parse(format!("bell:{digest16}"))?;

        let bell_doc = serde_json::json!({
            "bell_id": canonical,
            "schedule_id": sched,
            "mark": req.fired_at.trim(),
            "seat": req.seat.as_str(),
            "prompt": body.as_str(),
        });
        let mut bell_bytes =
            serde_json::to_vec_pretty(&bell_doc).map_err(|e| ApiError::Internal(e.to_string()))?;
        bell_bytes.push(b'\n');

        let mut st = self.state.lock().await;
        if st
            .writer
            .lookup(&idem)
            .map_err(|e| ApiError::Internal(e.to_string()))?
            .is_some()
        {
            return Ok(Ack);
        }

        let bells_dir = self.root.ensure_dir(&["state", "bells"])?;
        let bell_file = format!("{digest16}.json");
        if !bells_dir.join(&bell_file).exists() {
            atomic_write_if_absent(&bells_dir, &bell_file, &bell_bytes)?;
        }

        let appended = st
            .writer
            .append(
                ctx.by(),
                ctx.at(),
                Some(&idem),
                vec![Event::Mail(MailEvent::BellRang {
                    bell_id: canonical,
                    seat: req.seat,
                })],
            )
            .map_err(|e| ApiError::Internal(e.to_string()))?;
        drop(st);
        self.publish_fresh(&appended);
        Ok(Ack)
    }
}

impl Service<MailCommand> for MailBridge {
    fn dispatch(
        &self,
        cmd: MailCommand,
        ctx: DecideCtx,
    ) -> BoxFut<'_, Result<WireReply, ApiError>> {
        Box::pin(async move {
            match cmd {
                MailCommand::MailPromote(req) => {
                    Ok(WireReply::MailPromote(self.promote(req, ctx).await?))
                }
                MailCommand::MailAck(a) => Ok(WireReply::MailAck(self.ack(a, ctx).await?)),
                MailCommand::MailWakeBell(b) => {
                    Ok(WireReply::MailWakeBell(self.wake_bell(b, ctx).await?))
                }
                MailCommand::MailSend(req) => Ok(WireReply::MailSend(self.send(req, ctx).await?)),
                MailCommand::MailCheck(req) => {
                    Ok(WireReply::MailCheck(self.check(req, ctx).await?))
                }
                MailCommand::MailRead(req) => Ok(WireReply::MailRead(self.read(req, ctx).await?)),
                MailCommand::MailSearch(req) => {
                    Ok(WireReply::MailSearch(self.search(req, ctx).await?))
                }
                MailCommand::MailReconcile(req) => Ok(WireReply::MailReconcile(
                    self.reconcile_cmd(req, ctx).await?,
                )),
                MailCommand::MailRecordRing(req) => {
                    Ok(WireReply::MailRecordRing(self.record_ring(req, ctx).await?))
                }
            }
        })
    }
}
