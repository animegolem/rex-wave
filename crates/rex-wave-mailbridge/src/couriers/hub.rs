//! Daemon `CourierHub` reactor driving canary confirmation, mail batching,
//! exponential backoff, refusal fencing, and loud failure reconciliation.

use super::exec::*;
use super::protocol::*;
use crate::acks::normalize_seat_token;
use crate::mail::{CommittedMailEntry, MailState};
use crate::presence::{
    DeliveryRouteDecision, IncarnationAffinity, Presence, PresenceState,
    route_binding_for_delivery_on_machine, select_winning_binding_from_slice,
};
use crate::sha256_short16;
use rex_wave_api::config::RexConfig;
use rex_wave_api::mail::*;
use rex_wave_api::notify::{InboxRaise, NotificationDraft, NotifyKind};
use rex_wave_api::presence::{
    BindingStatus, HouseProfile, PresenceEvent, PresenceExpire, PresenceList, PresenceResolve,
    SeatBinding,
};
use rex_wave_api::*;
use rex_wave_fs::{EntryKind, ProtectedRootsGuard, Protection, load_protected_roots};
use rex_wave_runtime::{Decider, EntryMeta, LocalClient, Reactor};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex, Weak};
use std::time::Duration;
use tokio::sync::{Mutex, Notify, watch};

fn expand_home_prefix(path: &Path) -> PathBuf {
    let Some(raw) = path.to_str() else {
        return path.to_path_buf();
    };
    let trimmed = raw.trim();
    if trimmed == "~" {
        if let Some(home) = std::env::var_os("HOME") {
            return PathBuf::from(home);
        }
    } else if let Some(rest) = trimmed.strip_prefix("~/")
        && let Some(home) = std::env::var_os("HOME")
    {
        return PathBuf::from(home).join(rest);
    }
    PathBuf::from(trimmed)
}

/// Resolves the effective `couriers.d/` directory for `cfg`, expanding `~/...`
/// identically across `⚙ Settings`, `ConfigHook`, and [`CourierHub`].
pub fn effective_couriers_dir_for(
    cfg: &RexConfig,
    config_path: Option<&Path>,
    fallback_dir: Option<&Path>,
) -> Option<PathBuf> {
    if let Some(ref custom) = cfg.mail.couriers_dir {
        return Some(expand_home_prefix(custom));
    }
    if let Some(cfg_path) = config_path
        && let Some(parent) = cfg_path.parent()
    {
        return Some(parent.join("couriers.d"));
    }
    fallback_dir.map(expand_home_prefix)
}

/// Configuration for the daemon [`CourierHub`] reactor.
#[derive(Clone, Debug)]
pub struct CourierHubConfig {
    pub local_machine_id: String,
    pub config_path: Option<PathBuf>,
    pub default_couriers_dir: Option<PathBuf>,
    pub house: HouseProfile,
    pub operator_seat: SeatName,
    pub timeout: Duration,
    pub defer_backoff: Duration,
    defer_backoff_overridden: bool,
    pub degraded_threshold: u32,
    pub max_defer_tries: u32,
    max_defer_tries_overridden: bool,
    pub max_referents_per_ring: usize,
    pub protection: Option<Protection>,
}

impl CourierHubConfig {
    pub fn new(
        local_machine_id: impl Into<String>,
        house: HouseProfile,
        operator_seat: SeatName,
    ) -> Self {
        Self {
            local_machine_id: local_machine_id.into(),
            config_path: None,
            default_couriers_dir: None,
            house,
            operator_seat,
            timeout: Duration::from_millis(DEFAULT_COURIER_TIMEOUT_MS),
            defer_backoff: Duration::from_millis(DEFAULT_DEFER_BACKOFF_MS),
            defer_backoff_overridden: false,
            degraded_threshold: DEFAULT_DEGRADED_THRESHOLD,
            max_defer_tries: DEFAULT_MAX_DEFER_TRIES,
            max_defer_tries_overridden: false,
            max_referents_per_ring: DEFAULT_MAX_REFERENTS_PER_RING,
            protection: None,
        }
    }

    pub fn with_config_path(mut self, path: Option<PathBuf>) -> Self {
        self.config_path = path;
        self
    }

    pub fn with_default_couriers_dir(mut self, dir: Option<PathBuf>) -> Self {
        self.default_couriers_dir = dir;
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn with_defer_backoff(mut self, backoff: Duration) -> Self {
        self.defer_backoff = backoff.max(Duration::from_millis(1));
        self.defer_backoff_overridden = true;
        self
    }

    pub fn with_degraded_threshold(mut self, k: u32) -> Self {
        self.degraded_threshold = k.max(1);
        self
    }

    pub fn with_max_defer_tries(mut self, max_tries: u32) -> Self {
        self.max_defer_tries = max_tries.max(1);
        self.max_defer_tries_overridden = true;
        self
    }

    pub fn with_max_referents_per_ring(mut self, max_refs: usize) -> Self {
        self.max_referents_per_ring = max_refs.max(1);
        self
    }

    pub fn with_protection(mut self, protection: Protection) -> Self {
        self.protection = Some(protection);
        self
    }

    fn is_operator_target(&self, seat: &SeatName) -> bool {
        seat == &self.operator_seat || self.house.is_operator_seat(seat.as_str())
    }

    fn effective_defer_backoff_ms(&self, runtime_cfg: &RexConfig) -> u64 {
        if self.defer_backoff_overridden {
            u64::try_from(self.defer_backoff.as_millis())
                .unwrap_or(u64::MAX)
                .max(1)
        } else {
            runtime_cfg.mail.defer_backoff_ms.max(1)
        }
    }

    fn effective_max_defer_tries(&self, runtime_cfg: &RexConfig) -> u32 {
        if self.max_defer_tries_overridden {
            self.max_defer_tries.max(1)
        } else {
            runtime_cfg.mail.max_defer_tries.max(1)
        }
    }

    fn backoff_due_at(&self, runtime_cfg: &RexConfig, last_at: UnixMs, tries: u32) -> UnixMs {
        let base_ms = self.effective_defer_backoff_ms(runtime_cfg);
        let cap_ms = MAX_DEFER_STEP_DELAY_MS.max(base_ms);
        let shift = tries.saturating_sub(1).min(5);
        let delay = base_ms.saturating_mul(1u64 << shift).min(cap_ms);
        UnixMs(last_at.0.saturating_add(delay))
    }
}

/// Returns `true` when `entry` is a loud delivery-failure notice authored by
/// `SystemPart::CourierHub` (never re-rung to prevent feedback loops).
pub fn is_courier_system_notice(entry: &CommittedMailEntry) -> bool {
    entry.committed_by
        == (Principal::System {
            part: SystemPart::CourierHub,
        })
        && entry.message.from == COURIER_HUB_SENDER_ADDRESS
}

/// Typed optimistic overlay for a `(seat, sha256)` entry before the committed
/// `MailEvent::RingAttempted` / `DeliveryFailed` frame cycles back through the
/// reactor stream, replacing raw `UnixMs(u64::MAX)` sentinels.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OptimisticDue {
    DeferredUntil(UnixMs),
    Terminal,
}

/// Typed optimistic overlay for a `(seat, incarnation_id, epoch)` canary route,
/// unifying `fenced_refused_epochs`, `optimistic_canary_rung`, and
/// `optimistic_canary_due` into one mutually-exclusive per-epoch state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OptimisticCanaryState {
    DeferredUntil(UnixMs),
    Rung,
    FencedRefused,
}

struct WakeTimerState {
    next_due: Option<(UnixMs, LocalClient)>,
    task: Option<tokio::task::JoinHandle<()>>,
}

struct CourierHubState {
    mail: MailState,
    presence: PresenceState,
    caught_up: bool,
    optimistic_canary: BTreeMap<(SeatName, IncarnationId, u64), OptimisticCanaryState>,
    optimistic_mail: BTreeMap<(SeatName, Sha256Hex), OptimisticDue>,
    optimistic_no_route: BTreeMap<(SeatName, Sha256Hex), OptimisticDue>,
    reconciled_failure_seqs: BTreeSet<Seq>,
}

impl CourierHubState {
    fn is_epoch_fenced(&self, seat: &SeatName, inc: &IncarnationId, epoch: u64) -> bool {
        self.optimistic_canary
            .get(&(seat.clone(), inc.clone(), epoch))
            == Some(&OptimisticCanaryState::FencedRefused)
    }

    fn clear_incarnation_canary_state(&mut self, seat: &SeatName, inc: &IncarnationId) {
        self.optimistic_canary
            .retain(|(s, i, _), _| !(s == seat && i == inc));
        self.mail
            .canary_defer_state
            .remove(&(seat.clone(), inc.clone()));
        self.mail
            .canary_rung_incarnations
            .remove(&(seat.clone(), inc.clone()));
    }
}

struct CourierHubInner {
    cfg: CourierHubConfig,
    config_rx: watch::Receiver<RexConfig>,
    state: Mutex<CourierHubState>,
    sweep_lock: Mutex<()>,
    wake_timer: StdMutex<WakeTimerState>,
    wake_notify: Arc<Notify>,
}

impl Drop for CourierHubInner {
    fn drop(&mut self) {
        if let Some(handle) = self
            .wake_timer
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .task
            .take()
        {
            handle.abort();
        }
    }
}

/// Handle allowing the daemon periodic timer or tests to trigger a [`CourierHub`]
/// sweep (for deferred retries or newly added `couriers.d/` scripts).
#[derive(Clone)]
pub struct CourierHubHandle {
    inner: Arc<CourierHubInner>,
}

impl CourierHubHandle {
    pub async fn sweep(&self, client: &LocalClient) {
        self.inner.sweep(client).await;
    }
}

/// Daemon reactor dispatching body-blind [`DeliveryClaim`]s to executable
/// `couriers.d/` scripts for canary confirmation and mail delivery.
pub struct CourierHub {
    inner: Arc<CourierHubInner>,
}

impl CourierHub {
    pub fn new(cfg: CourierHubConfig, config_rx: watch::Receiver<RexConfig>) -> Self {
        let presence = PresenceState::with_house_profile(cfg.house.clone())
            .with_machine_id(cfg.local_machine_id.clone());
        let inner = Arc::new(CourierHubInner {
            cfg,
            config_rx,
            state: Mutex::new(CourierHubState {
                mail: MailState::default(),
                presence,
                caught_up: false,
                optimistic_canary: BTreeMap::new(),
                optimistic_mail: BTreeMap::new(),
                optimistic_no_route: BTreeMap::new(),
                reconciled_failure_seqs: BTreeSet::new(),
            }),
            sweep_lock: Mutex::new(()),
            wake_timer: StdMutex::new(WakeTimerState {
                next_due: None,
                task: None,
            }),
            wake_notify: Arc::new(Notify::new()),
        });
        Self { inner }
    }

    pub fn handle(&self) -> CourierHubHandle {
        CourierHubHandle {
            inner: self.inner.clone(),
        }
    }
}

impl Reactor for CourierHub {
    const NAME: &'static str = "courier-hub";

    fn interest(&self) -> Interest {
        Interest::Streams {
            streams: vec![StreamId::Mail, StreamId::Presence, StreamId::Config],
        }
    }

    fn react(
        &mut self,
        frame: Frame,
        client: &LocalClient,
    ) -> impl Future<Output = Result<(), ApiError>> + Send {
        let inner = self.inner.clone();
        let client = client.clone();
        async move {
            match frame {
                Frame::CaughtUp { .. } => {
                    inner.state.lock().await.caught_up = true;
                    inner.recover_and_sweep_startup(&client).await;
                }
                Frame::Committed(env) => {
                    let (should_sweep, should_reconcile_failures) = {
                        let mut st = inner.state.lock().await;
                        let mut trigger_sweep = false;
                        let mut trigger_reconcile = false;
                        match &env.event {
                            Event::Mail(me) => {
                                st.mail.apply(&env);
                                match me {
                                    MailEvent::MessageCommitted { .. }
                                    | MailEvent::RecipientsAdded { .. }
                                    | MailEvent::Banked { .. }
                                    | MailEvent::Projected { .. } => {
                                        trigger_sweep = true;
                                    }
                                    MailEvent::DeliveryFailed { .. } => {
                                        trigger_reconcile = true;
                                    }
                                    // Self-authored RingDispatched/RingAttempted and Acked frames
                                    // never trigger immediate feedback sweeps (preventing tight
                                    // retry loops and redundant 1,653-letter scans).
                                    MailEvent::RingAttempted {
                                        seat,
                                        incarnation_id,
                                        sha256s,
                                        kind,
                                        ..
                                    } => match kind {
                                        RingKind::Canary => {
                                            if let Some(inc) = incarnation_id {
                                                st.optimistic_canary.retain(|(s, i, _), state| {
                                                    !(s == seat
                                                        && i == inc
                                                        && matches!(
                                                            state,
                                                            OptimisticCanaryState::DeferredUntil(_)
                                                        ))
                                                });
                                            }
                                        }
                                        RingKind::NoRoute => {
                                            for sha in sha256s {
                                                st.optimistic_no_route
                                                    .remove(&(seat.clone(), sha.clone()));
                                            }
                                        }
                                        RingKind::Mail => {
                                            for sha in sha256s {
                                                let k = (seat.clone(), sha.clone());
                                                st.optimistic_mail.remove(&k);
                                                st.optimistic_no_route.remove(&k);
                                            }
                                        }
                                    },
                                    MailEvent::Acked {
                                        seat: Some(seat),
                                        sha256,
                                        ..
                                    } => {
                                        let k = (seat.clone(), sha256.clone());
                                        st.optimistic_mail.remove(&k);
                                        st.optimistic_no_route.remove(&k);
                                    }
                                    MailEvent::RingDispatched { .. }
                                    | MailEvent::DeliveryFailureReconciled { .. }
                                    | MailEvent::Acked { seat: None, .. }
                                    | MailEvent::PathHeadUpdated { .. }
                                    | MailEvent::BellRang { .. } => {}
                                }
                            }
                            Event::Presence(pe) => {
                                let meta = EntryMeta {
                                    seq: env.seq,
                                    at: env.at,
                                    by: env.by.clone(),
                                };
                                Presence::evolve(&mut st.presence, pe, &meta);
                                fold_presence_into_hub_state(&mut st, pe);
                                trigger_sweep = true;
                            }
                            Event::Config(_) => {
                                trigger_sweep = true;
                            }
                            _ => {}
                        }
                        (
                            st.caught_up && trigger_sweep,
                            st.caught_up && trigger_reconcile,
                        )
                    };
                    if should_sweep {
                        inner.sweep(&client).await;
                    } else if should_reconcile_failures {
                        inner.reconcile_pending_failures_locked(&client).await;
                    }
                }
                _ => {}
            }
            Ok(())
        }
    }
}

fn fold_presence_into_hub_state(st: &mut CourierHubState, pe: &PresenceEvent) {
    match pe {
        PresenceEvent::Bound {
            binding,
            superseded,
        } => {
            for old_inc in superseded {
                st.clear_incarnation_canary_state(&binding.seat, old_inc);
            }
            if binding.status == BindingStatus::Live {
                st.optimistic_canary.retain(|(s, inc, ep), state| {
                    !(s == &binding.seat
                        && inc == &binding.incarnation_id
                        && *ep <= binding.epoch
                        && *state == OptimisticCanaryState::FencedRefused)
                });
                st.optimistic_no_route
                    .retain(|(s, _), _| s != &binding.seat);
            }
        }
        PresenceEvent::CanaryConfirmed {
            seat,
            incarnation_id,
            ..
        } => {
            st.clear_incarnation_canary_state(seat, incarnation_id);
            st.optimistic_no_route.retain(|(s, _), _| s != seat);
        }
        PresenceEvent::Unbound {
            seat,
            incarnation_id,
            ..
        } => {
            st.clear_incarnation_canary_state(seat, incarnation_id);
        }
        _ => {}
    }
}

impl CourierHubInner {
    fn resolve_guard(&self) -> Result<ProtectedRootsGuard, String> {
        match &self.cfg.protection {
            Some(p) => ProtectedRootsGuard::resolve(p).map_err(|e| e.to_string()),
            None => load_protected_roots()
                .map_err(|e| e.to_string())
                .and_then(|p| ProtectedRootsGuard::resolve(&p).map_err(|e| e.to_string())),
        }
    }

    fn schedule_wake_at(self: &Arc<Self>, due_at: UnixMs, client: &LocalClient) {
        let mut timer = self.wake_timer.lock().unwrap_or_else(|e| e.into_inner());
        if timer
            .next_due
            .as_ref()
            .is_some_and(|(cur, _)| *cur <= due_at)
        {
            return;
        }
        timer.next_due = Some((due_at, client.clone()));
        let needs_spawn = timer
            .task
            .as_ref()
            .is_none_or(tokio::task::JoinHandle::is_finished);
        if needs_spawn {
            let weak: Weak<CourierHubInner> = Arc::downgrade(self);
            let notify = self.wake_notify.clone();
            timer.task = Some(tokio::spawn(async move {
                loop {
                    let next = {
                        let Some(me) = weak.upgrade() else { break };
                        let guard = me.wake_timer.lock().unwrap_or_else(|e| e.into_inner());
                        guard.next_due.clone()
                    };
                    let Some((due, client)) = next else {
                        notify.notified().await;
                        continue;
                    };
                    let wait_ms = due.0.saturating_sub(rex_wave_runtime::now().0);
                    let elapsed = if wait_ms == 0 {
                        true
                    } else {
                        tokio::select! {
                            _ = tokio::time::sleep(Duration::from_millis(wait_ms.max(5))) => true,
                            _ = notify.notified() => false,
                        }
                    };
                    if elapsed {
                        let Some(me) = weak.upgrade() else { break };
                        let fire = {
                            let mut guard = me.wake_timer.lock().unwrap_or_else(|e| e.into_inner());
                            if guard.next_due.as_ref().is_some_and(|(d, _)| *d == due) {
                                guard.next_due = None;
                                true
                            } else {
                                false
                            }
                        };
                        if fire {
                            me.sweep(&client).await;
                        }
                    }
                }
            }));
        }
        drop(timer);
        self.wake_notify.notify_one();
    }

    async fn recover_and_sweep_startup(self: &Arc<Self>, client: &LocalClient) {
        {
            let _sweep_guard = self.sweep_lock.lock().await;
            let current_cfg = self.config_rx.borrow().clone();
            let hub_owner_seat = current_cfg.mail.hub_owner_seat.clone();
            let inflight: Vec<_> = {
                let st = self.state.lock().await;
                st.mail
                    .inflight_dispatches
                    .values()
                    .filter(|d| d.machine_id == self.cfg.local_machine_id)
                    .cloned()
                    .collect()
            };
            for disp in inflight {
                let _ = client
                    .call(MailRecordRing::Complete {
                        dispatch_id: Some(disp.dispatch_id),
                        courier: disp.courier,
                        seat: disp.seat,
                        machine_id: disp.machine_id,
                        incarnation_id: disp.incarnation_id,
                        expected_epoch: disp.expected_epoch,
                        sha256s: disp.sha256s,
                        kind: if disp.is_canary {
                            RingKind::Canary
                        } else {
                            RingKind::Mail
                        },
                        pre_spawn: false,
                        outcome: CourierOutcome::Unknown,
                        reason: Some("interrupted-on-restart".into()),
                        detail: Some(
                            "pre-dispatch claim recovered on CourierHub startup without re-ringing"
                                .into(),
                        ),
                        sender_seat: None,
                        hub_owner_seat: hub_owner_seat.clone(),
                        failure_kind: None,
                        failure_groups: Vec::new(),
                        degraded_threshold: Some(self.cfg.degraded_threshold),
                    })
                    .await;
            }
            self.reconcile_pending_failures(client).await;
        }
        self.sweep(client).await;
    }

    async fn reconcile_committed_failures(
        &self,
        failures: &[MailDeliveryFailure],
        client: &LocalClient,
    ) {
        for f in failures {
            if self.reconcile_one_failure(f, client).await {
                self.mark_failure_reconciled(f, client).await;
            }
        }
    }

    async fn unfence_if_promoted_live(&self, binding: &SeatBinding, client: &LocalClient) {
        if self
            .authoritative_seat_bindings(client, &binding.seat)
            .await
            .is_some_and(|bs| {
                bs.iter().any(|b| {
                    b.incarnation_id == binding.incarnation_id
                        && b.epoch == binding.epoch
                        && b.status == BindingStatus::Live
                })
            })
        {
            let ep_key = (
                binding.seat.clone(),
                binding.incarnation_id.clone(),
                binding.epoch,
            );
            let mut st = self.state.lock().await;
            if st.optimistic_canary.get(&ep_key) == Some(&OptimisticCanaryState::FencedRefused) {
                st.optimistic_canary.remove(&ep_key);
            }
        }
    }

    async fn reconcile_pending_failures_locked(&self, client: &LocalClient) {
        let _sweep_guard = self.sweep_lock.lock().await;
        self.reconcile_pending_failures(client).await;
    }

    async fn mark_failure_reconciled(&self, failure: &MailDeliveryFailure, client: &LocalClient) {
        self.state
            .lock()
            .await
            .reconciled_failure_seqs
            .insert(failure.seq);
        let _ = client
            .call(MailRecordRing::Reconciled {
                courier: failure.courier.clone(),
                failure_seq: failure.seq,
            })
            .await;
    }

    async fn reconcile_pending_failures(&self, client: &LocalClient) {
        let pending: Vec<MailDeliveryFailure> = {
            let st = self.state.lock().await;
            st.mail
                .unreconciled_failures
                .values()
                .filter(|f| !st.reconciled_failure_seqs.contains(&f.seq))
                .cloned()
                .collect()
        };
        for failure in &pending {
            if self.reconcile_one_failure(failure, client).await {
                self.mark_failure_reconciled(failure, client).await;
            }
        }
    }

    async fn reconcile_one_failure(
        &self,
        failure: &MailDeliveryFailure,
        client: &LocalClient,
    ) -> bool {
        let mut all_ok = true;

        // 1. Expire dead binding on Refused or canary GiveUp if still active.
        //    Canary failures pass `only_if_pending_canary: true` so a late canary reply
        //    can NEVER expire a route that was already confirmed Live (`Astra B2`).
        let expire_binding = failure.kind == DeliveryFailureKind::Refused
            || (failure.kind == DeliveryFailureKind::GiveUp
                && (failure.is_canary || failure.sha256s.is_empty()));
        let only_if_pending_canary = failure.is_canary
            || (failure.kind == DeliveryFailureKind::GiveUp && failure.sha256s.is_empty());
        if expire_binding && let Some(ref inc) = failure.incarnation_id {
            let needs_expire = match client
                .call(PresenceList {
                    project: None,
                    live_only: false,
                    include_retired: true,
                })
                .await
            {
                Ok(snap) => snap
                    .seats
                    .iter()
                    .find(|s| s.record.seat == failure.seat)
                    .and_then(|s| s.bindings.iter().find(|b| &b.incarnation_id == inc))
                    .is_some_and(|b| {
                        let status_ok = if only_if_pending_canary {
                            b.status == BindingStatus::PendingCanary
                        } else {
                            b.status.is_active()
                        };
                        status_ok && failure.expected_epoch.is_none_or(|ep| b.epoch == ep)
                    }),
                Err(_) => true,
            };
            if needs_expire
                && client
                    .call(PresenceExpire {
                        seat: failure.seat.clone(),
                        incarnation_id: inc.clone(),
                        expected_epoch: failure.expected_epoch,
                        lease_expires_at: None,
                        only_if_pending_canary,
                        reason: format!(
                            "courier {} {}: {}",
                            failure.courier,
                            failure.kind.as_str(),
                            failure.reason
                        ),
                    })
                    .await
                    .is_err()
            {
                all_ok = false;
            }
        }

        // 2. Determine non-Operator escalation recipients (`hub_owner_seat` + `sender_seat`).
        let mut recipients: Vec<SeatName> = Vec::new();
        if !self.cfg.is_operator_target(&failure.hub_owner_seat) {
            recipients.push(failure.hub_owner_seat.clone());
        }
        if matches!(
            failure.kind,
            DeliveryFailureKind::Refused
                | DeliveryFailureKind::GiveUp
                | DeliveryFailureKind::UnseatedRecipient
        ) && let Some(ref sender) = failure.sender_seat
            && !self.cfg.is_operator_target(sender)
            && !recipients.contains(sender)
        {
            recipients.push(sender.clone());
        }
        if recipients.is_empty() {
            return all_ok;
        }

        let full_refs: Vec<String> = failure
            .sha256s
            .iter()
            .map(|s| s.as_str().to_owned())
            .collect();
        let short_list = if failure.sha256s.is_empty() {
            "none".to_owned()
        } else {
            failure
                .sha256s
                .iter()
                .map(|s| s.as_str()[..16].to_owned())
                .collect::<Vec<_>>()
                .join(",")
        };
        let detail_line = failure
            .detail
            .as_deref()
            .map(str::trim)
            .filter(|d| !d.is_empty())
            .map(|d| format!("\nDetail: {d}"))
            .unwrap_or_default();

        let (subject, title, body) = match failure.kind {
            DeliveryFailureKind::UnseatedRecipient => (
                "Mail delivery failed for an unseated recipient".to_owned(),
                "Unseated mail recipient".to_owned(),
                format!(
                    "The letter was banked, but an address could not be seated.{detail_line}\nCheck the to and cc headers and resend to the corrected address."
                ),
            ),
            DeliveryFailureKind::Refused => (
                format!(
                    "Delivery refused for @{} ({})",
                    failure.seat, failure.reason
                ),
                format!(
                    "Mail delivery refused for @{} ({})",
                    failure.seat, failure.reason
                ),
                format!(
                    "Courier `{}` refused delivery to `@{}` on machine `{}`.\n\
                     Reason: `{}`{detail_line}\n\
                     The dead session binding was immediately expired without retry.\n\
                     Letters: {short_list}",
                    failure.courier, failure.seat, self.cfg.local_machine_id, failure.reason
                ),
            ),
            DeliveryFailureKind::GiveUp => (
                format!(
                    "Delivery gave up for @{} ({})",
                    failure.seat, failure.reason
                ),
                format!(
                    "Mail delivery gave up for @{} ({})",
                    failure.seat, failure.reason
                ),
                format!(
                    "Courier `{}` exhausted retries for `@{}` on machine `{}`.\n\
                     Reason: `{}`{detail_line}\n\
                     Letters: {short_list}",
                    failure.courier, failure.seat, self.cfg.local_machine_id, failure.reason
                ),
            ),
            DeliveryFailureKind::AdapterDegraded => (
                format!(
                    "AdapterDegraded: courier `{}` on {}",
                    failure.courier, self.cfg.local_machine_id
                ),
                format!(
                    "AdapterDegraded: `{}` ({})",
                    failure.courier, failure.reason
                ),
                format!(
                    "Courier `{}` reached consecutive unknown threshold ({}) while ringing `@{}` on machine `{}`.\n\
                     Last reason: `{}`{detail_line}\n\
                     Previous unknown rings were counted as rung and not retried. Inspect `couriers.d/{}`.",
                    failure.courier,
                    self.cfg.degraded_threshold,
                    failure.seat,
                    self.cfg.local_machine_id,
                    failure.reason,
                    failure.courier
                ),
            ),
        };

        for recip in recipients {
            // Keyed deterministically by `(failure.seq, recip)` so distinct episodes (even with
            // empty `sha256s`) never collide while crash-recovery replays are 100% idempotent.
            let idem_sig = sha256_short16(&format!("courier_fail/2\n{}\n{}", failure.seq.0, recip));
            let Ok(idem) = IdemKey::parse(format!("cfail:{idem_sig}")) else {
                all_ok = false;
                continue;
            };
            let already_sent = self
                .state
                .lock()
                .await
                .mail
                .by_send_idem
                .contains_key(&idem);
            if !already_sent
                && client
                    .call(MailSend {
                        to: vec![recip.clone()],
                        cc: Vec::new(),
                        subject: subject.clone(),
                        body: body.clone(),
                        from: None,
                        priority: LetterPriority::High,
                        topic: Some("delivery-failure".into()),
                        in_reply_to: None,
                        refs: full_refs.clone(),
                        wait_export: false,
                        idem: Some(idem),
                    })
                    .await
                    .is_err()
            {
                all_ok = false;
            }

            let dedupe = format!(
                "courier_fail:{}:{}:{}:{}",
                failure.seq.0,
                failure.kind.as_str(),
                failure.courier,
                recip
            );
            let recip_principal = Principal::Seat {
                seat: recip.clone(),
            };
            if client
                .call(InboxRaise {
                    to: recip_principal,
                    draft: NotificationDraft {
                        kind: NotifyKind::MailDeliveryFailed {
                            failure_kind: failure.kind,
                            courier: failure.courier.clone(),
                            seat: failure.seat.clone(),
                            reason: failure.reason.clone(),
                        },
                        title: title.clone(),
                        preview: body.clone(),
                        actions: Vec::new(),
                        dedupe,
                    },
                })
                .await
                .is_err()
            {
                all_ok = false;
            }
        }

        all_ok
    }

    async fn authoritative_seat_bindings(
        &self,
        client: &LocalClient,
        seat: &SeatName,
    ) -> Option<Vec<SeatBinding>> {
        let snap = client
            .call(PresenceList {
                project: None,
                live_only: false,
                include_retired: false,
            })
            .await
            .ok()?;
        Some(
            snap.seats
                .into_iter()
                .find(|s| &s.record.seat == seat)
                .map(|s| s.bindings)
                .unwrap_or_default(),
        )
    }

    async fn is_binding_still_authoritative(
        &self,
        client: &LocalClient,
        expected: &SeatBinding,
        want_status: BindingStatus,
        now: UnixMs,
    ) -> bool {
        {
            let st = self.state.lock().await;
            if st.is_epoch_fenced(&expected.seat, &expected.incarnation_id, expected.epoch) {
                return false;
            }
        }
        if want_status == BindingStatus::Live {
            // Query only the target seat via `PresenceResolve` (avoiding full-cluster
            // `PresenceList` scans and throwaway `PresenceState` event replay).
            let Ok(res) = client
                .call(PresenceResolve {
                    query: expected.seat.as_str().to_owned(),
                    lane: None,
                })
                .await
            else {
                return false;
            };
            let live_at_now: Vec<SeatBinding> = res
                .live_bindings
                .into_iter()
                .filter(|b| {
                    b.status == BindingStatus::Live && b.expires_at.is_none_or(|exp| exp > now)
                })
                .collect();
            let Some(winner) =
                select_winning_binding_from_slice(&live_at_now, &self.cfg.local_machine_id)
            else {
                return false;
            };
            let winner_machine = winner
                .machine_id
                .as_deref()
                .unwrap_or(&self.cfg.local_machine_id);
            return winner_machine == self.cfg.local_machine_id
                && winner.incarnation_id == expected.incarnation_id
                && winner.epoch == expected.epoch;
        }
        let Some(bindings) = self
            .authoritative_seat_bindings(client, &expected.seat)
            .await
        else {
            return false;
        };
        let Some(live_b) = bindings
            .iter()
            .find(|b| b.incarnation_id == expected.incarnation_id)
        else {
            return false;
        };
        live_b.epoch == expected.epoch
            && live_b.status == want_status
            && live_b.expires_at.is_none_or(|exp| exp > now)
    }

    async fn sweep(self: &Arc<Self>, client: &LocalClient) {
        let _sweep_guard = self.sweep_lock.lock().await;
        self.reconcile_pending_failures(client).await;

        let current_cfg = self.config_rx.borrow().clone();
        let Some(couriers_dir) = effective_couriers_dir_for(
            &current_cfg,
            self.cfg.config_path.as_deref(),
            self.cfg.default_couriers_dir.as_deref(),
        ) else {
            return;
        };
        // Fail closed when protected-roots cannot be loaded or resolved!
        let guard = match self.resolve_guard() {
            Ok(g) => g,
            Err(err) => {
                eprintln!(
                    "rex-wave courier-hub: refusing adapter execution because protected-roots failed: {err}"
                );
                return;
            }
        };
        let now = rex_wave_runtime::now();
        let hub_owner_seat = current_cfg.mail.hub_owner_seat.clone();
        let mut earliest_next_due: Option<UnixMs> = None;

        // Phase A: Canary rings for PendingCanary bindings owned by local_machine_id.
        let canary_candidates: Vec<SeatBinding> = {
            let st = self.state.lock().await;
            st.presence
                .pending_canary_bindings_for_machine(&self.cfg.local_machine_id, now)
                .into_iter()
                .cloned()
                .collect()
        };

        for binding in canary_candidates {
            let ckey = (binding.seat.clone(), binding.incarnation_id.clone());
            let ep_key = (
                binding.seat.clone(),
                binding.incarnation_id.clone(),
                binding.epoch,
            );
            let skip_or_due = {
                let st = self.state.lock().await;
                if st.mail.canary_rung_incarnations.contains(&ckey) {
                    Some(None)
                } else if let Some(&opt) = st.optimistic_canary.get(&ep_key) {
                    match opt {
                        OptimisticCanaryState::FencedRefused | OptimisticCanaryState::Rung => {
                            Some(None)
                        }
                        OptimisticCanaryState::DeferredUntil(due) => {
                            (now < due).then_some(Some(due))
                        }
                    }
                } else if let Some(rec) = st.mail.canary_defer_state.get(&ckey) {
                    let due = self
                        .cfg
                        .backoff_due_at(&current_cfg, rec.last_at, rec.tries);
                    if now < due { Some(Some(due)) } else { None }
                } else {
                    None
                }
            };
            if let Some(maybe_due) = skip_or_due {
                if let Some(due) = maybe_due {
                    earliest_next_due = Some(earliest_next_due.map_or(due, |cur| cur.min(due)));
                }
                continue;
            }

            let Some(adapter) = resolve_adapter_name(&binding.endpoint) else {
                continue;
            };
            let now_step = rex_wave_runtime::now();
            if !self
                .is_binding_still_authoritative(
                    client,
                    &binding,
                    BindingStatus::PendingCanary,
                    now_step,
                )
                .await
            {
                continue;
            }
            let script = match resolve_courier_executable(&couriers_dir, adapter, Some(&guard)) {
                Ok(Some(s)) => s,
                Ok(None) => {
                    let exists_on_disk = rex_wave_fs::entry_exists(&couriers_dir.join(adapter));
                    let (outcome, reason, detail) = if exists_on_disk {
                        (
                            CourierOutcome::Unknown,
                            "not-executable",
                            format!(
                                "courier adapter {} is not executable",
                                couriers_dir.join(adapter).display()
                            ),
                        )
                    } else {
                        (
                            CourierOutcome::Deferred,
                            "adapter-missing",
                            format!(
                                "courier adapter '{}' not found in {}",
                                adapter,
                                couriers_dir.display()
                            ),
                        )
                    };
                    if let Some(due) = self
                        .record_canary_pre_spawn_attempt(
                            &binding,
                            adapter,
                            outcome,
                            reason,
                            detail,
                            &current_cfg,
                            &hub_owner_seat,
                            client,
                        )
                        .await
                    {
                        earliest_next_due = Some(earliest_next_due.map_or(due, |cur| cur.min(due)));
                    }
                    continue;
                }
                Err(err) => {
                    if let Some(due) = self
                        .record_canary_pre_spawn_attempt(
                            &binding,
                            adapter,
                            CourierOutcome::Unknown,
                            "invalid-adapter",
                            err,
                            &current_cfg,
                            &hub_owner_seat,
                            client,
                        )
                        .await
                    {
                        earliest_next_due = Some(earliest_next_due.map_or(due, |cur| cur.min(due)));
                    }
                    continue;
                }
            };
            if let Some(due) = self
                .execute_canary_job(
                    binding,
                    adapter,
                    script,
                    &current_cfg,
                    &hub_owner_seat,
                    &guard,
                    client,
                )
                .await
            {
                earliest_next_due = Some(earliest_next_due.map_or(due, |cur| cur.min(due)));
            }
        }

        // Phase B: Normal mail delivery rings for Live bindings owned by local_machine_id.
        let couriers_dir_exists =
            rex_wave_fs::entry_kind(&couriers_dir).ok() == Some(EntryKind::Dir);
        let seats_with_mail: Vec<SeatName> = {
            let st = self.state.lock().await;
            let mut set = BTreeSet::new();
            for entry in st.mail.messages.values() {
                if entry.mutated_after_ack
                    || entry.message.receipt_only
                    || is_courier_system_notice(entry)
                {
                    continue;
                }
                for recip in entry.message.to.iter().chain(entry.message.cc.iter()) {
                    if self.cfg.is_operator_target(recip)
                        || rex_wave_api::presence::is_non_seat_target(recip.as_str())
                    {
                        continue;
                    }
                    set.insert(recip.clone());
                }
            }
            set.into_iter().collect()
        };

        let empty_affinity = IncarnationAffinity::default();
        for seat in seats_with_mail {
            let mut skipped_shas_in_sweep: BTreeSet<Sha256Hex> = BTreeSet::new();
            loop {
                let now_step = rex_wave_runtime::now();
                enum SeatSweepStep {
                    None,
                    NoRouteEntries(Vec<CommittedMailEntry>),
                    ReadyBatch {
                        binding: SeatBinding,
                        entries: Vec<CommittedMailEntry>,
                        has_more_batches: bool,
                    },
                }

                let step = {
                    let st = self.state.lock().await;
                    match route_binding_for_delivery_on_machine(
                        &st.presence,
                        &seat,
                        None,
                        None,
                        &empty_affinity,
                        Some(&self.cfg.local_machine_id),
                        now_step,
                    ) {
                        DeliveryRouteDecision::Remote(_) => SeatSweepStep::None,
                        DeliveryRouteDecision::NoRoute => {
                            if !couriers_dir_exists {
                                SeatSweepStep::None
                            } else if let Some(horizon) =
                                st.presence.no_route_retry_horizon_on_machine(
                                    &seat,
                                    &self.cfg.local_machine_id,
                                )
                            {
                                let current_seat_epoch = st.presence.current_epoch(&seat);
                                let no_route_ready = self.collect_ready_entries(
                                    &st,
                                    &seat,
                                    None,
                                    current_seat_epoch,
                                    Some(horizon),
                                    &skipped_shas_in_sweep,
                                    &current_cfg,
                                    now_step,
                                    &mut earliest_next_due,
                                );
                                if no_route_ready.is_empty() {
                                    SeatSweepStep::None
                                } else {
                                    SeatSweepStep::NoRouteEntries(no_route_ready)
                                }
                            } else {
                                SeatSweepStep::None
                            }
                        }
                        DeliveryRouteDecision::Local(binding) => {
                            let binding = binding.clone();
                            if st.is_epoch_fenced(&seat, &binding.incarnation_id, binding.epoch) {
                                SeatSweepStep::None
                            } else {
                                let horizon =
                                    st.presence.seat(&seat).and_then(|r| r.mail_horizon_at);
                                let mut ready_entries = self.collect_ready_entries(
                                    &st,
                                    &seat,
                                    Some(&binding),
                                    binding.epoch,
                                    horizon,
                                    &skipped_shas_in_sweep,
                                    &current_cfg,
                                    now_step,
                                    &mut earliest_next_due,
                                );
                                if ready_entries.is_empty() {
                                    SeatSweepStep::None
                                } else {
                                    let has_more_batches =
                                        ready_entries.len() > self.cfg.max_referents_per_ring;
                                    ready_entries.truncate(self.cfg.max_referents_per_ring);
                                    SeatSweepStep::ReadyBatch {
                                        binding,
                                        entries: ready_entries,
                                        has_more_batches,
                                    }
                                }
                            }
                        }
                    }
                };

                let (binding, entries, has_more_batches) = match step {
                    SeatSweepStep::None => break,
                    SeatSweepStep::NoRouteEntries(no_route_entries) => {
                        if let Some(due) = self
                            .record_no_route_defer_or_give_up(
                                &seat,
                                &no_route_entries,
                                &current_cfg,
                                &hub_owner_seat,
                                client,
                            )
                            .await
                        {
                            earliest_next_due =
                                Some(earliest_next_due.map_or(due, |cur| cur.min(due)));
                        }
                        break;
                    }
                    SeatSweepStep::ReadyBatch {
                        binding,
                        entries,
                        has_more_batches,
                    } => (binding, entries, has_more_batches),
                };

                let Some(adapter) = resolve_adapter_name(&binding.endpoint) else {
                    break;
                };
                let script = match resolve_courier_executable(&couriers_dir, adapter, Some(&guard))
                {
                    Ok(Some(s)) => s,
                    Ok(None) => {
                        if rex_wave_fs::entry_exists(&couriers_dir.join(adapter))
                            && let Some(due) = self
                                .record_mail_pre_spawn_attempt(
                                    &binding,
                                    adapter,
                                    &entries,
                                    CourierOutcome::Unknown,
                                    "not-executable",
                                    format!(
                                        "courier adapter {} is not executable",
                                        couriers_dir.join(adapter).display()
                                    ),
                                    &current_cfg,
                                    &hub_owner_seat,
                                    client,
                                )
                                .await
                        {
                            earliest_next_due =
                                Some(earliest_next_due.map_or(due, |cur| cur.min(due)));
                        }
                        break;
                    }
                    Err(err) => {
                        if let Some(due) = self
                            .record_mail_pre_spawn_attempt(
                                &binding,
                                adapter,
                                &entries,
                                CourierOutcome::Unknown,
                                "invalid-adapter",
                                err,
                                &current_cfg,
                                &hub_owner_seat,
                                client,
                            )
                            .await
                        {
                            earliest_next_due =
                                Some(earliest_next_due.map_or(due, |cur| cur.min(due)));
                        }
                        break;
                    }
                };

                if !self
                    .is_binding_still_authoritative(client, &binding, BindingStatus::Live, now_step)
                    .await
                {
                    break;
                }

                let (keep_going, maybe_due) = self
                    .execute_mail_batch(
                        binding,
                        adapter,
                        script,
                        entries,
                        &mut skipped_shas_in_sweep,
                        &current_cfg,
                        &hub_owner_seat,
                        &guard,
                        client,
                    )
                    .await;
                if let Some(due) = maybe_due {
                    earliest_next_due = Some(earliest_next_due.map_or(due, |cur| cur.min(due)));
                }
                if !keep_going || !has_more_batches {
                    break;
                }
            }
        }

        if let Some(due) = earliest_next_due {
            self.schedule_wake_at(due, client);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn collect_ready_entries(
        &self,
        st: &CourierHubState,
        seat: &SeatName,
        binding: Option<&SeatBinding>,
        seat_epoch: u64,
        horizon: Option<UnixMs>,
        skipped_shas_in_sweep: &BTreeSet<Sha256Hex>,
        current_cfg: &RexConfig,
        now_step: UnixMs,
        earliest_next_due: &mut Option<UnixMs>,
    ) -> Vec<CommittedMailEntry> {
        let ringable_shas = st.mail.ringable_for_seat(seat);
        let mut ready = Vec::new();
        for sha in ringable_shas {
            if skipped_shas_in_sweep.contains(&sha) {
                continue;
            }
            let k = (seat.clone(), sha.clone());
            let already_failed = match binding {
                Some(b) => st.mail.is_failed_for_binding(
                    seat,
                    Some(&b.incarnation_id),
                    Some(b.epoch),
                    &sha,
                ),
                None => st.mail.is_failed_for_no_route(seat, seat_epoch, &sha),
            };
            if st.mail.rung_keys.contains(&k)
                || already_failed
                || st.mail.has_inflight_for(seat, &sha)
            {
                continue;
            }
            let opt_map = if binding.is_some() {
                &st.optimistic_mail
            } else {
                &st.optimistic_no_route
            };
            if let Some(&opt) = opt_map.get(&k) {
                match opt {
                    OptimisticDue::Terminal => continue,
                    OptimisticDue::DeferredUntil(opt_due) if now_step < opt_due => {
                        *earliest_next_due =
                            Some(earliest_next_due.map_or(opt_due, |cur| cur.min(opt_due)));
                        continue;
                    }
                    OptimisticDue::DeferredUntil(_) => {}
                }
            }
            let defer_map = if binding.is_some() {
                &st.mail.defer_state
            } else {
                &st.mail.no_route_defer_state
            };
            if let Some(rec) = defer_map.get(&k) {
                let due = self.cfg.backoff_due_at(current_cfg, rec.last_at, rec.tries);
                if now_step < due {
                    *earliest_next_due = Some(earliest_next_due.map_or(due, |cur| cur.min(due)));
                    continue;
                }
            }
            let Some(entry) = st.mail.messages.get(&sha).cloned() else {
                continue;
            };
            if is_courier_system_notice(&entry)
                || horizon.is_some_and(|h| entry.message.created_at < h)
            {
                continue;
            }
            ready.push(entry);
        }
        ready.sort_by_key(|e| (e.message.created_at, e.seq));
        ready
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_mail_defer_or_give_up(
        &self,
        st: &mut CourierHubState,
        seat: &SeatName,
        binding: Option<&SeatBinding>,
        no_route_epoch: u64,
        entries: &[CommittedMailEntry],
        current_cfg: &RexConfig,
        now_done: UnixMs,
        max_tries: u32,
    ) -> (Vec<CommittedMailEntry>, Option<UnixMs>) {
        let mut given_up_entries = Vec::new();
        let mut earliest_due: Option<UnixMs> = None;
        for entry in entries {
            let k = (seat.clone(), entry.message.sha256.clone());
            let prior_tries = if binding.is_some() {
                st.mail.defer_state.get(&k).map_or(0, |r| r.tries)
            } else {
                st.mail.no_route_defer_state.get(&k).map_or(0, |r| r.tries)
            };
            let next_tries = prior_tries.saturating_add(1);
            if next_tries >= max_tries {
                if let Some(b) = binding {
                    st.optimistic_mail.insert(k, OptimisticDue::Terminal);
                    st.mail.failed_incarnation_keys.insert((
                        seat.clone(),
                        b.incarnation_id.clone(),
                        Some(b.epoch),
                        entry.message.sha256.clone(),
                    ));
                } else {
                    st.optimistic_no_route
                        .insert(k.clone(), OptimisticDue::Terminal);
                    st.mail.failed_keys.insert(k, Some(no_route_epoch));
                }
                given_up_entries.push(entry.clone());
            } else {
                let due = self.cfg.backoff_due_at(current_cfg, now_done, next_tries);
                if binding.is_some() {
                    st.optimistic_mail
                        .insert(k, OptimisticDue::DeferredUntil(due));
                } else {
                    st.optimistic_no_route
                        .insert(k, OptimisticDue::DeferredUntil(due));
                }
                earliest_due = Some(earliest_due.map_or(due, |cur| cur.min(due)));
            }
        }
        (given_up_entries, earliest_due)
    }

    #[allow(clippy::too_many_arguments)]
    async fn record_canary_pre_spawn_attempt(
        &self,
        binding: &SeatBinding,
        adapter: &str,
        outcome: CourierOutcome,
        reason: &str,
        detail: String,
        current_cfg: &RexConfig,
        hub_owner_seat: &SeatName,
        client: &LocalClient,
    ) -> Option<UnixMs> {
        let max_tries = self.cfg.effective_max_defer_tries(current_cfg);
        let prior_tries = self
            .state
            .lock()
            .await
            .mail
            .canary_defer_state
            .get(&(binding.seat.clone(), binding.incarnation_id.clone()))
            .map_or(0, |r| r.tries);
        let next_tries = prior_tries.saturating_add(1);
        let failure_kind = (next_tries >= max_tries).then_some(DeliveryFailureKind::GiveUp);
        let ep_key = (
            binding.seat.clone(),
            binding.incarnation_id.clone(),
            binding.epoch,
        );
        let now_done = rex_wave_runtime::now();
        let mut scheduled_due = None;
        {
            let mut st = self.state.lock().await;
            if failure_kind.is_some() {
                st.optimistic_canary
                    .insert(ep_key, OptimisticCanaryState::FencedRefused);
            } else {
                let due = self.cfg.backoff_due_at(current_cfg, now_done, next_tries);
                st.optimistic_canary
                    .insert(ep_key, OptimisticCanaryState::DeferredUntil(due));
                scheduled_due = Some(due);
            }
        }

        if let Ok(rec) = client
            .call(MailRecordRing::Complete {
                dispatch_id: None,
                courier: adapter.to_owned(),
                seat: binding.seat.clone(),
                machine_id: self.cfg.local_machine_id.clone(),
                incarnation_id: Some(binding.incarnation_id.clone()),
                expected_epoch: Some(binding.epoch),
                sha256s: Vec::new(),
                kind: RingKind::Canary,
                pre_spawn: true,
                outcome,
                reason: Some(reason.to_owned()),
                detail: Some(detail),
                sender_seat: None,
                hub_owner_seat: hub_owner_seat.clone(),
                failure_kind,
                failure_groups: Vec::new(),
                degraded_threshold: Some(self.cfg.degraded_threshold),
            })
            .await
        {
            self.reconcile_committed_failures(&rec.committed_failures, client)
                .await;
        }
        if failure_kind.is_some() {
            self.unfence_if_promoted_live(binding, client).await;
        }
        scheduled_due
    }

    #[allow(clippy::too_many_arguments)]
    async fn record_mail_pre_spawn_attempt(
        &self,
        binding: &SeatBinding,
        adapter: &str,
        entries: &[CommittedMailEntry],
        outcome: CourierOutcome,
        reason: &str,
        detail: String,
        current_cfg: &RexConfig,
        hub_owner_seat: &SeatName,
        client: &LocalClient,
    ) -> Option<UnixMs> {
        let max_tries = self.cfg.effective_max_defer_tries(current_cfg);
        let seat = binding.seat.clone();
        let all_shas: Vec<Sha256Hex> = entries.iter().map(|e| e.message.sha256.clone()).collect();
        let sender_groups = group_entries_by_sender(entries);
        let primary_sender = sender_groups.first().and_then(|(s, _)| s.clone());

        let now_done = rex_wave_runtime::now();
        let (given_up_entries, earliest_due) = {
            let mut st = self.state.lock().await;
            self.apply_mail_defer_or_give_up(
                &mut st,
                &seat,
                Some(binding),
                0,
                entries,
                current_cfg,
                now_done,
                max_tries,
            )
        };

        let (failure_kind, failure_groups) = give_up_failure_groups(&given_up_entries);

        if let Ok(rec) = client
            .call(MailRecordRing::Complete {
                dispatch_id: None,
                courier: adapter.to_owned(),
                seat,
                machine_id: self.cfg.local_machine_id.clone(),
                incarnation_id: Some(binding.incarnation_id.clone()),
                expected_epoch: Some(binding.epoch),
                sha256s: all_shas,
                kind: RingKind::Mail,
                pre_spawn: true,
                outcome,
                reason: Some(reason.to_owned()),
                detail: Some(detail),
                sender_seat: primary_sender,
                hub_owner_seat: hub_owner_seat.clone(),
                failure_kind,
                failure_groups,
                degraded_threshold: Some(self.cfg.degraded_threshold),
            })
            .await
        {
            self.reconcile_committed_failures(&rec.committed_failures, client)
                .await;
        }
        earliest_due
    }

    async fn record_no_route_defer_or_give_up(
        &self,
        seat: &SeatName,
        entries: &[CommittedMailEntry],
        current_cfg: &RexConfig,
        hub_owner_seat: &SeatName,
        client: &LocalClient,
    ) -> Option<UnixMs> {
        let now_done = rex_wave_runtime::now();
        let auth_bindings = self.authoritative_seat_bindings(client, seat).await?;
        if auth_bindings.iter().any(|b| {
            b.status == BindingStatus::Live && b.expires_at.is_none_or(|exp| exp > now_done)
        }) {
            return None;
        }
        let seat_epoch = auth_bindings.iter().map(|b| b.epoch).max().unwrap_or(0);

        let max_tries = self.cfg.effective_max_defer_tries(current_cfg);
        let all_shas: Vec<Sha256Hex> = entries.iter().map(|e| e.message.sha256.clone()).collect();
        let sender_groups = group_entries_by_sender(entries);
        let primary_sender = sender_groups.first().and_then(|(s, _)| s.clone());

        let (given_up_entries, earliest_due) = {
            let mut st = self.state.lock().await;
            self.apply_mail_defer_or_give_up(
                &mut st,
                seat,
                None,
                seat_epoch,
                entries,
                current_cfg,
                now_done,
                max_tries,
            )
        };

        let (failure_kind, failure_groups) = give_up_failure_groups(&given_up_entries);

        if let Ok(rec) = client
            .call(MailRecordRing::Complete {
                dispatch_id: None,
                courier: "route-pending".to_owned(),
                seat: seat.clone(),
                machine_id: self.cfg.local_machine_id.clone(),
                incarnation_id: None,
                expected_epoch: Some(seat_epoch),
                sha256s: all_shas,
                kind: RingKind::NoRoute,
                pre_spawn: true,
                outcome: CourierOutcome::Deferred,
                reason: Some("no-confirmed-route".into()),
                detail: Some(format!("no confirmed live route for @{seat}")),
                sender_seat: primary_sender,
                hub_owner_seat: hub_owner_seat.clone(),
                failure_kind,
                failure_groups,
                degraded_threshold: Some(self.cfg.degraded_threshold),
            })
            .await
        {
            self.reconcile_committed_failures(&rec.committed_failures, client)
                .await;
        }
        earliest_due
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_canary_job(
        &self,
        binding: SeatBinding,
        adapter: &'static str,
        script: PathBuf,
        current_cfg: &RexConfig,
        hub_owner_seat: &SeatName,
        guard: &ProtectedRootsGuard,
        client: &LocalClient,
    ) -> Option<UnixMs> {
        let dispatch_id = next_dispatch_id(&self.cfg.local_machine_id);
        if client
            .call(MailRecordRing::Begin {
                dispatch_id: dispatch_id.clone(),
                courier: adapter.to_owned(),
                seat: binding.seat.clone(),
                machine_id: self.cfg.local_machine_id.clone(),
                incarnation_id: Some(binding.incarnation_id.clone()),
                expected_epoch: Some(binding.epoch),
                sha256s: Vec::new(),
                is_canary: true,
            })
            .await
            .is_err()
        {
            return None;
        }

        let claim = DeliveryClaim::for_canary(&binding, &self.cfg.local_machine_id);
        let reply = invoke_courier_script_guarded(&script, &claim, self.cfg.timeout, guard).await;

        let now_done = rex_wave_runtime::now();
        // Re-check whether the binding is STILL PendingCanary at `binding.epoch` (`Astra B2`):
        // if the session confirmed its canary (promoting to Live) while the adapter was running,
        // a late canary failure MUST NOT fence or expire the confirmed Live route!
        let still_pending_canary = self
            .is_binding_still_authoritative(
                client,
                &binding,
                BindingStatus::PendingCanary,
                now_done,
            )
            .await;

        let max_tries = self.cfg.effective_max_defer_tries(current_cfg);
        let prior_tries = self
            .state
            .lock()
            .await
            .mail
            .canary_defer_state
            .get(&(binding.seat.clone(), binding.incarnation_id.clone()))
            .map_or(0, |r| r.tries);
        let next_tries = prior_tries.saturating_add(1);

        let failure_kind = if !still_pending_canary {
            None
        } else {
            match reply.outcome {
                CourierOutcome::Refused => Some(DeliveryFailureKind::Refused),
                CourierOutcome::Deferred | CourierOutcome::Unknown if next_tries >= max_tries => {
                    Some(DeliveryFailureKind::GiveUp)
                }
                _ => None,
            }
        };

        let ep_key = (
            binding.seat.clone(),
            binding.incarnation_id.clone(),
            binding.epoch,
        );
        let mut scheduled_due: Option<UnixMs> = None;
        if still_pending_canary {
            let mut st = self.state.lock().await;
            if failure_kind.is_some() {
                st.optimistic_canary
                    .insert(ep_key, OptimisticCanaryState::FencedRefused);
            } else {
                match reply.outcome {
                    CourierOutcome::Rung => {
                        st.optimistic_canary
                            .insert(ep_key, OptimisticCanaryState::Rung);
                    }
                    CourierOutcome::Deferred | CourierOutcome::Unknown => {
                        let due = self.cfg.backoff_due_at(current_cfg, now_done, next_tries);
                        st.optimistic_canary
                            .insert(ep_key, OptimisticCanaryState::DeferredUntil(due));
                        scheduled_due = Some(due);
                    }
                    CourierOutcome::Refused => {}
                }
            }
        }

        let effective_outcome = if !still_pending_canary && reply.outcome == CourierOutcome::Refused
        {
            CourierOutcome::Deferred
        } else {
            reply.outcome
        };

        let recorded = client
            .call(MailRecordRing::Complete {
                dispatch_id: Some(dispatch_id),
                courier: adapter.to_owned(),
                seat: binding.seat.clone(),
                machine_id: self.cfg.local_machine_id.clone(),
                incarnation_id: Some(binding.incarnation_id.clone()),
                expected_epoch: Some(binding.epoch),
                sha256s: Vec::new(),
                kind: RingKind::Canary,
                pre_spawn: reply.pre_spawn,
                outcome: effective_outcome,
                reason: reply.reason.clone(),
                detail: reply.detail.clone(),
                sender_seat: None,
                hub_owner_seat: hub_owner_seat.clone(),
                failure_kind,
                failure_groups: Vec::new(),
                degraded_threshold: Some(self.cfg.degraded_threshold),
            })
            .await;

        if let Ok(rec) = recorded {
            self.reconcile_committed_failures(&rec.committed_failures, client)
                .await;
        }
        if failure_kind.is_some() {
            self.unfence_if_promoted_live(&binding, client).await;
        }

        scheduled_due
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_mail_batch(
        &self,
        binding: SeatBinding,
        adapter: &'static str,
        script: PathBuf,
        candidate_entries: Vec<CommittedMailEntry>,
        skipped_shas_in_sweep: &mut BTreeSet<Sha256Hex>,
        current_cfg: &RexConfig,
        hub_owner_seat: &SeatName,
        guard: &ProtectedRootsGuard,
        client: &LocalClient,
    ) -> (bool, Option<UnixMs>) {
        let candidate_shas: Vec<Sha256Hex> = candidate_entries
            .iter()
            .map(|e| e.message.sha256.clone())
            .collect();
        let dispatch_id = next_dispatch_id(&self.cfg.local_machine_id);

        // Atomically re-validate unacked/unrung/unfailed status in MailBridge and persist
        // `MailEvent::RingDispatched` BEFORE invoking the external script!
        let begun = match client
            .call(MailRecordRing::Begin {
                dispatch_id: dispatch_id.clone(),
                courier: adapter.to_owned(),
                seat: binding.seat.clone(),
                machine_id: self.cfg.local_machine_id.clone(),
                incarnation_id: Some(binding.incarnation_id.clone()),
                expected_epoch: Some(binding.epoch),
                sha256s: candidate_shas.clone(),
                is_canary: false,
            })
            .await
        {
            Ok(b) => b,
            Err(_) => return (false, None),
        };

        let eligible_set: BTreeSet<&Sha256Hex> = begun.eligible_sha256s.iter().collect();
        for sha in &candidate_shas {
            if !eligible_set.contains(sha) {
                // Record candidates rejected by authoritative MailBridge (e.g. concurrent ACK)
                // so subsequent batch iterations in this sweep advance past them (`Astra B1`).
                skipped_shas_in_sweep.insert(sha.clone());
            }
        }
        if begun.eligible_sha256s.is_empty() {
            return (true, None);
        }

        let entries: Vec<CommittedMailEntry> = candidate_entries
            .into_iter()
            .filter(|e| eligible_set.contains(&e.message.sha256))
            .collect();
        let entry_refs: Vec<&CommittedMailEntry> = entries.iter().collect();
        let claim = DeliveryClaim::for_mail(
            &binding,
            &self.cfg.local_machine_id,
            &entry_refs,
            self.cfg.max_referents_per_ring,
        );
        let reply = invoke_courier_script_guarded(&script, &claim, self.cfg.timeout, guard).await;

        let max_tries = self.cfg.effective_max_defer_tries(current_cfg);
        let seat = binding.seat.clone();
        let all_shas: Vec<Sha256Hex> = entries.iter().map(|e| e.message.sha256.clone()).collect();
        let sender_groups = group_entries_by_sender(&entries);
        let primary_sender = sender_groups.first().and_then(|(s, _)| s.clone());

        let mut given_up_entries: Vec<CommittedMailEntry> = Vec::new();
        let mut earliest_due: Option<UnixMs> = None;
        let now_done = rex_wave_runtime::now();

        {
            let mut st = self.state.lock().await;
            st.mail.inflight_dispatches.remove(&dispatch_id);
            match (reply.outcome, reply.pre_spawn) {
                (CourierOutcome::Rung, _) | (CourierOutcome::Unknown, false) => {
                    for sha in &all_shas {
                        st.optimistic_mail
                            .insert((seat.clone(), sha.clone()), OptimisticDue::Terminal);
                    }
                }
                (CourierOutcome::Deferred, _) | (CourierOutcome::Unknown, true) => {
                    let (given_up, due) = self.apply_mail_defer_or_give_up(
                        &mut st,
                        &seat,
                        Some(&binding),
                        0,
                        &entries,
                        current_cfg,
                        now_done,
                        max_tries,
                    );
                    given_up_entries = given_up;
                    earliest_due = due;
                }
                (CourierOutcome::Refused, _) => {
                    st.optimistic_canary.insert(
                        (seat.clone(), binding.incarnation_id.clone(), binding.epoch),
                        OptimisticCanaryState::FencedRefused,
                    );
                    for sha in &all_shas {
                        st.optimistic_mail
                            .insert((seat.clone(), sha.clone()), OptimisticDue::Terminal);
                        st.mail.failed_incarnation_keys.insert((
                            seat.clone(),
                            binding.incarnation_id.clone(),
                            Some(binding.epoch),
                            sha.clone(),
                        ));
                    }
                }
            }
        }

        let (failure_kind, failure_groups, effective_reason) = match reply.outcome {
            CourierOutcome::Refused => {
                let r = reply.reason.clone().unwrap_or_else(|| "refused".to_owned());
                let groups = sender_groups
                    .iter()
                    .map(|(s, shas)| MailFailureGroup {
                        sender_seat: s.clone(),
                        sha256s: shas.clone(),
                    })
                    .collect();
                (Some(DeliveryFailureKind::Refused), groups, Some(r))
            }
            CourierOutcome::Deferred | CourierOutcome::Unknown if !given_up_entries.is_empty() => {
                let r = reply
                    .reason
                    .clone()
                    .unwrap_or_else(|| format!("max-tries-{max_tries}"));
                let (_, groups) = give_up_failure_groups(&given_up_entries);
                (Some(DeliveryFailureKind::GiveUp), groups, Some(r))
            }
            _ => (None, Vec::new(), reply.reason.clone()),
        };

        let recorded = client
            .call(MailRecordRing::Complete {
                dispatch_id: Some(dispatch_id),
                courier: adapter.to_owned(),
                seat: seat.clone(),
                machine_id: self.cfg.local_machine_id.clone(),
                incarnation_id: Some(binding.incarnation_id.clone()),
                expected_epoch: Some(binding.epoch),
                sha256s: all_shas,
                kind: RingKind::Mail,
                pre_spawn: reply.pre_spawn,
                outcome: reply.outcome,
                reason: effective_reason,
                detail: reply.detail,
                sender_seat: primary_sender,
                hub_owner_seat: hub_owner_seat.clone(),
                failure_kind,
                failure_groups,
                degraded_threshold: Some(self.cfg.degraded_threshold),
            })
            .await;

        if let Ok(rec) = recorded {
            self.reconcile_committed_failures(&rec.committed_failures, client)
                .await;
        }

        let can_continue_batches = reply.outcome == CourierOutcome::Rung
            || (reply.outcome == CourierOutcome::Unknown && !reply.pre_spawn);
        (can_continue_batches, earliest_due)
    }
}

fn give_up_failure_groups(
    given_up_entries: &[CommittedMailEntry],
) -> (Option<DeliveryFailureKind>, Vec<MailFailureGroup>) {
    if given_up_entries.is_empty() {
        return (None, Vec::new());
    }
    let groups = group_entries_by_sender(given_up_entries)
        .into_iter()
        .map(|(s, shas)| MailFailureGroup {
            sender_seat: s,
            sha256s: shas,
        })
        .collect();
    (Some(DeliveryFailureKind::GiveUp), groups)
}

fn group_entries_by_sender(
    entries: &[CommittedMailEntry],
) -> Vec<(Option<SeatName>, Vec<Sha256Hex>)> {
    let mut map: BTreeMap<Option<SeatName>, Vec<Sha256Hex>> = BTreeMap::new();
    for entry in entries {
        let parsed = SeatName::parse(normalize_seat_token(&entry.message.from)).ok();
        map.entry(parsed)
            .or_default()
            .push(entry.message.sha256.clone());
    }
    map.into_iter().collect()
}
