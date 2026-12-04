//! Pure `StreamId::Presence` state machine (`Presence`, `PresenceState`) and
//! async `PresenceService` boundary that runs OS process liveness probes off-thread
//! via `spawn_blocking` so `Decider::decide` stays 100% pure and deterministic.

use super::proc_probe::{is_process_alive, proc_start_matches, validate_claude_kind_and_fork};
use super::{
    DEFAULT_LEASE_TTL_MS, DEFAULT_MACHINE_ID, invalid, mint_canary_token, sanitize_machine_id,
    validate_machine_id,
};
use rex_wave_api::http_guard::constant_time_eq;
use rex_wave_api::presence::*;
use rex_wave_api::*;
use rex_wave_runtime::{BoxFut, DecideCtx, Decider, EntryMeta, Registry, Service};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// Records when a seat lost its last live binding and whether that drop came
/// from a reconnectable transport (`SocketLifetime`, UDS, BB, or T3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DropRecord {
    pub at: UnixMs,
    pub reconnectable: bool,
}

/// Matched existing binding on the same `(seat, lane)` when a bind refreshes
/// the same process or incarnation rather than taking over.
struct RefreshTarget {
    incarnation_id: IncarnationId,
    epoch: u64,
    same_endpoint: bool,
    was_confirmed: bool,
}

fn process_identity(endpoint: &TransportEndpoint) -> Option<(u32, &str)> {
    match endpoint {
        TransportEndpoint::ClaudeSession {
            pid, proc_start, ..
        } => Some((*pid, proc_start.as_str())),
        TransportEndpoint::SelfWatcher {
            pid: Some(pid),
            proc_start: Some(proc_start),
            ..
        } => Some((*pid, proc_start.as_str())),
        _ => None,
    }
}

fn same_process_identity(a: &TransportEndpoint, b: &TransportEndpoint) -> bool {
    match (process_identity(a), process_identity(b)) {
        (Some((pa, sa)), Some((pb, sb))) => pa == pb && proc_start_matches(sa, sb),
        _ => false,
    }
}

fn is_reconnectable_binding(binding: &SeatBinding) -> bool {
    matches!(binding.liveness, LivenessMode::SocketLifetime)
        || matches!(
            binding.endpoint,
            TransportEndpoint::UdsSession { .. }
                | TransportEndpoint::BbThread { .. }
                | TransportEndpoint::T3Thread { .. }
        )
}

fn default_verification(by: &Principal, target_seat: &SeatName) -> VerificationKind {
    match by {
        Principal::System { .. } => VerificationKind::MachineChecked,
        Principal::Seat { seat } | Principal::Operator { seat } if seat == target_seat => {
            VerificationKind::SelfWord
        }
        Principal::Seat { seat } | Principal::Operator { seat } => {
            VerificationKind::WitnessedBy { seat: seat.clone() }
        }
        Principal::Worker { .. } => VerificationKind::SelfWord,
    }
}

fn make_provenance(
    by: &Principal,
    target_seat: &SeatName,
    explicit: Option<VerificationKind>,
    at: UnixMs,
) -> Provenance {
    Provenance {
        asserted_by: by.clone(),
        verified_how: explicit.unwrap_or_else(|| default_verification(by, target_seat)),
        at,
    }
}

fn can_manage_seat(by: &Principal, seat: &SeatName, _existing: Option<&SeatRecord>) -> bool {
    match by {
        Principal::Operator { .. } | Principal::System { .. } => true,
        Principal::Seat { seat: caller } => caller == seat,
        Principal::Worker { .. } => false,
    }
}

fn validate_endpoint(endpoint: &TransportEndpoint, allow_fork: bool) -> Result<(), ApiError> {
    match endpoint {
        TransportEndpoint::ClaudeSession {
            pid,
            proc_start,
            session_id,
            messaging_socket,
            kind,
            display_name,
            ..
        } => {
            if *pid == 0 {
                return Err(invalid("claude_session.pid", "pid must be positive"));
            }
            if proc_start.trim().is_empty() {
                return Err(invalid(
                    "claude_session.proc_start",
                    "proc_start must not be empty",
                ));
            }
            if session_id.trim().is_empty() {
                return Err(invalid(
                    "claude_session.session_id",
                    "session_id must not be empty",
                ));
            }
            if messaging_socket.as_os_str().is_empty() {
                return Err(invalid(
                    "claude_session.messaging_socket",
                    "messaging_socket must not be empty",
                ));
            }
            validate_claude_kind_and_fork(kind, display_name.as_deref(), allow_fork)
        }
        TransportEndpoint::UdsSession { client, .. } => {
            if client.trim().is_empty() {
                return Err(invalid(
                    "uds_session.client",
                    "client name must not be empty",
                ));
            }
            Ok(())
        }
        TransportEndpoint::SelfWatcher { harness, .. } => {
            if harness.trim().is_empty() {
                return Err(invalid(
                    "self_watcher.harness",
                    "harness name must not be empty",
                ));
            }
            Ok(())
        }
        TransportEndpoint::OperatorToast { command } => {
            if command.trim().is_empty() {
                return Err(invalid(
                    "operator_toast.command",
                    "command must not be empty",
                ));
            }
            Ok(())
        }
        TransportEndpoint::BbThread { .. } | TransportEndpoint::T3Thread { .. } => Ok(()),
    }
}

fn normalize_lane(lane: &Option<String>) -> Result<Option<String>, ApiError> {
    let Some(raw) = lane else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.len() > 64 || trimmed.chars().any(char::is_control) {
        return Err(invalid("lane", "must be 1..=64 printable characters"));
    }
    Ok(Some(trimmed.to_owned()))
}

fn validate_resident_field(what: &str, raw: &Option<String>) -> Result<Option<String>, ApiError> {
    let Some(val) = raw else {
        return Ok(None);
    };
    let trimmed = val.trim();
    if trimmed.is_empty() || trimmed.len() > 1024 || trimmed.chars().any(char::is_control) {
        return Err(invalid(what, "must be 1..=1024 printable characters"));
    }
    Ok(Some(trimmed.to_owned()))
}

fn merge_resident_field(
    what: &str,
    incoming: &Option<String>,
    existing: Option<&Option<String>>,
    replacing_self: bool,
) -> Result<Option<String>, ApiError> {
    Ok(match validate_resident_field(what, incoming)? {
        Some(v) => Some(v),
        None if replacing_self => None,
        None => existing.and_then(|v| v.clone()),
    })
}

fn push_unbind_active_bindings(
    state: &PresenceState,
    seat: &SeatName,
    reason: String,
    events: &mut Vec<PresenceEvent>,
) {
    if let Some(bindings) = state.bindings.get(seat) {
        for b in bindings.values() {
            if b.status.is_active() {
                events.push(PresenceEvent::Unbound {
                    seat: seat.clone(),
                    incarnation_id: b.incarnation_id.clone(),
                    status: BindingStatus::Unbound,
                    reason: Some(reason.clone()),
                });
            }
        }
    }
}

/// Materialized projection of `StreamId::Presence`.
#[derive(Clone, Debug)]
pub struct PresenceState {
    /// Read-only deployment config consulted by the decider; `evolve` never
    /// touches it and it is not derived from the journal.
    house: HouseProfile,
    /// Local machine identifier stamped on bindings that omit `machine_id`.
    local_machine_id: String,
    /// Live operator policy (`mail.require_canary`) consulted at `PresenceBind` decision time.
    require_canary_policy: Arc<AtomicBool>,
    head: Seq,
    latest_at: UnixMs,
    seats: BTreeMap<SeatName, SeatRecord>,
    bindings: BTreeMap<SeatName, BTreeMap<IncarnationId, SeatBinding>>,
    max_epoch: BTreeMap<SeatName, u64>,
    last_live_at: BTreeMap<SeatName, UnixMs>,
    last_drop: BTreeMap<SeatName, DropRecord>,
    ever_bound: BTreeSet<SeatName>,
    down_transports: BTreeSet<TransportKind>,
    down_transport_details: BTreeMap<TransportKind, Option<String>>,
}

impl Default for PresenceState {
    fn default() -> Self {
        Self {
            house: HouseProfile::default(),
            local_machine_id: DEFAULT_MACHINE_ID.to_owned(),
            require_canary_policy: Arc::new(AtomicBool::new(false)),
            head: Seq::ORIGIN,
            latest_at: UnixMs(0),
            seats: BTreeMap::new(),
            bindings: BTreeMap::new(),
            max_epoch: BTreeMap::new(),
            last_live_at: BTreeMap::new(),
            last_drop: BTreeMap::new(),
            ever_bound: BTreeSet::new(),
            down_transports: BTreeSet::new(),
            down_transport_details: BTreeMap::new(),
        }
    }
}

impl PresenceState {
    /// Empty state carrying an explicit [`HouseProfile`] (the decider's only
    /// source of operator-surface identity).
    pub fn with_house_profile(house: HouseProfile) -> Self {
        Self {
            house,
            ..Self::default()
        }
    }

    pub fn with_machine_id(mut self, machine_id: impl Into<String>) -> Self {
        let raw = machine_id.into();
        if let Some(clean) = sanitize_machine_id(&raw) {
            self.local_machine_id = clean;
        }
        self
    }

    pub fn with_require_canary_flag(mut self, flag: Arc<AtomicBool>) -> Self {
        self.require_canary_policy = flag;
        self
    }

    pub fn require_canary_policy(&self) -> bool {
        self.require_canary_policy.load(Ordering::Acquire)
    }

    pub fn local_machine_id(&self) -> &str {
        &self.local_machine_id
    }

    pub fn house(&self) -> &HouseProfile {
        &self.house
    }

    pub fn head(&self) -> Seq {
        self.head
    }

    pub fn latest_at(&self) -> UnixMs {
        self.latest_at
    }

    pub fn seat(&self, seat: &SeatName) -> Option<&SeatRecord> {
        self.seats.get(seat)
    }

    pub fn seats(&self) -> &BTreeMap<SeatName, SeatRecord> {
        &self.seats
    }

    pub fn bindings_for(&self, seat: &SeatName) -> Vec<&SeatBinding> {
        self.bindings
            .get(seat)
            .map(|m| m.values().collect())
            .unwrap_or_default()
    }

    pub fn live_bindings_for(
        &self,
        seat: &SeatName,
        lane: Option<&str>,
        now: UnixMs,
    ) -> Vec<&SeatBinding> {
        self.live_bindings_for_machine(seat, lane, None, now)
    }

    /// Returns all currently [`BindingStatus::Live`] bindings for `seat` (never
    /// [`BindingStatus::PendingCanary`]), optionally filtered by `lane` and `machine_id`.
    pub fn live_bindings_for_machine(
        &self,
        seat: &SeatName,
        lane: Option<&str>,
        machine_id: Option<&str>,
        now: UnixMs,
    ) -> Vec<&SeatBinding> {
        let Some(map) = self.bindings.get(seat) else {
            return Vec::new();
        };
        let mut out: Vec<&SeatBinding> = map
            .values()
            .filter(|b| {
                b.is_live_at(now, &self.down_transports)
                    && lane.is_none_or(|want| b.lane.as_deref() == Some(want))
                    && machine_id.is_none_or(|want| {
                        b.machine_id.as_deref().unwrap_or(&self.local_machine_id) == want
                    })
            })
            .collect();
        out.sort_by_key(|b| (std::cmp::Reverse(b.epoch), b.incarnation_id.clone()));
        out
    }

    /// Returns unexpired [`BindingStatus::PendingCanary`] bindings owned by `machine_id`
    /// so `CourierHub` can dispatch canary confirmation rings locally.
    pub fn pending_canary_bindings_for_machine(
        &self,
        machine_id: &str,
        now: UnixMs,
    ) -> Vec<&SeatBinding> {
        let mut out = Vec::new();
        for map in self.bindings.values() {
            for b in map.values() {
                if b.status == BindingStatus::PendingCanary
                    && b.expires_at.is_none_or(|exp| exp > now)
                    && !self.down_transports.contains(&b.endpoint.kind())
                    && b.machine_id.as_deref().unwrap_or(&self.local_machine_id) == machine_id
                {
                    out.push(b);
                }
            }
        }
        out.sort_by_key(|b| (b.seat.clone(), b.epoch, b.incarnation_id.clone()));
        out
    }

    pub fn last_live_at(&self, seat: &SeatName) -> Option<UnixMs> {
        self.last_live_at.get(seat).copied()
    }

    pub fn last_drop_info(&self, seat: &SeatName) -> Option<(UnixMs, bool)> {
        self.last_drop.get(seat).map(|d| (d.at, d.reconnectable))
    }

    pub fn last_drop(&self, seat: &SeatName) -> Option<DropRecord> {
        self.last_drop.get(seat).copied()
    }

    pub fn was_ever_bound(&self, seat: &SeatName) -> bool {
        self.ever_bound.contains(seat)
    }

    pub fn current_epoch(&self, seat: &SeatName) -> u64 {
        self.max_epoch.get(seat).copied().unwrap_or(0)
    }

    pub fn no_route_retry_horizon_on_machine(
        &self,
        seat: &SeatName,
        machine_id: &str,
    ) -> Option<UnixMs> {
        let rec = self.seats.get(seat)?;
        if rec.status != SeatStatus::Active {
            return None;
        }
        let horizon = rec.mail_horizon_at?;
        let has_local_courier_route = self.bindings.get(seat).is_some_and(|m| {
            m.values().any(|b| {
                b.machine_id.as_deref().unwrap_or(&self.local_machine_id) == machine_id
                    && crate::couriers::resolve_adapter_name(&b.endpoint).is_some()
            })
        });
        has_local_courier_route.then_some(horizon)
    }

    pub fn is_transport_down(&self, kind: TransportKind) -> bool {
        self.down_transports.contains(&kind)
    }

    pub fn down_transports(&self) -> Vec<TransportKind> {
        self.down_transports.iter().copied().collect()
    }

    /// Resolves a canonical seat name or registered alias (case-insensitive) to
    /// its unique canonical [`SeatName`].
    pub fn canonical_seat_for_alias(&self, raw: &str) -> Option<SeatName> {
        let needle = raw.trim().trim_start_matches('@').to_ascii_lowercase();
        if needle.is_empty() {
            return None;
        }
        if let Ok(exact) = SeatName::parse(&needle)
            && self.seats.contains_key(&exact)
        {
            return Some(exact);
        }
        let mut matches = Vec::new();
        for (seat, rec) in &self.seats {
            if rec
                .aliases
                .iter()
                .any(|a| a.value.as_str().eq_ignore_ascii_case(&needle))
            {
                matches.push(seat.clone());
            }
        }
        if matches.len() == 1 {
            matches.into_iter().next()
        } else {
            None
        }
    }

    /// Scans individual bindings for lease expiry or dead process identity without
    /// touching healthy sibling bindings of the same transport kind.
    pub fn expired_bindings<F>(&self, now: UnixMs, is_proc_alive: F) -> Vec<PresenceExpire>
    where
        F: Fn(u32, &str) -> bool,
    {
        let mut out = Vec::new();
        for (seat, map) in &self.bindings {
            for b in map.values() {
                if !matches!(b.status, BindingStatus::Live | BindingStatus::PendingCanary) {
                    continue;
                }
                if let Some(exp) = b.expires_at
                    && exp <= now
                {
                    out.push(PresenceExpire {
                        seat: seat.clone(),
                        incarnation_id: b.incarnation_id.clone(),
                        expected_epoch: Some(b.epoch),
                        lease_expires_at: Some(exp),
                        only_if_pending_canary: false,
                        reason: format!("lease expired at {}", exp.0),
                    });
                    continue;
                }
                if let Some((pid, proc_start)) = process_identity(&b.endpoint)
                    && !is_proc_alive(pid, proc_start)
                {
                    out.push(PresenceExpire {
                        seat: seat.clone(),
                        incarnation_id: b.incarnation_id.clone(),
                        expected_epoch: Some(b.epoch),
                        lease_expires_at: None,
                        only_if_pending_canary: false,
                        reason: format!("process pid={pid} no longer matches proc_start"),
                    });
                }
            }
        }
        out
    }

    fn effective_binding_view(&self, binding: &SeatBinding, now: UnixMs) -> SeatBinding {
        let mut out = binding.redacted();
        if out.status == BindingStatus::Live {
            if self.down_transports.contains(&out.endpoint.kind()) {
                out.status = BindingStatus::TransportDown;
            } else if out.expires_at.is_some_and(|exp| exp <= now) {
                out.status = BindingStatus::Expired;
            }
        } else if out.status == BindingStatus::PendingCanary
            && out.expires_at.is_some_and(|exp| exp <= now)
        {
            out.status = BindingStatus::Expired;
        }
        out
    }

    pub fn snapshot_at(&self, query: &PresenceList, now: UnixMs) -> PresenceSnapshot {
        let project_needle = query
            .project
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        let mut seats = Vec::new();
        for (seat, record) in &self.seats {
            if !query.include_retired && record.status == SeatStatus::Retired {
                continue;
            }
            if let Some(proj) = project_needle
                && !record
                    .projects
                    .iter()
                    .any(|p| p.value.eq_ignore_ascii_case(proj))
            {
                continue;
            }
            let bindings: Vec<SeatBinding> = self
                .bindings
                .get(seat)
                .map(|m| {
                    m.values()
                        .map(|b| self.effective_binding_view(b, now))
                        .filter(|b| !query.live_only || b.status == BindingStatus::Live)
                        .collect()
                })
                .unwrap_or_default();
            if query.live_only && bindings.is_empty() {
                continue;
            }
            seats.push(SeatPresenceView {
                record: record.clone(),
                bindings,
            });
        }

        PresenceSnapshot {
            head: self.head,
            seats,
            down_transports: self.down_transports(),
        }
    }

    /// Resolves a seat name, alias, project, or role to a durable [`SeatRecord`]
    /// and its live bindings. Ambiguous role/project/alias matches return
    /// `ApiError::Conflict` listing every matching candidate.
    pub fn resolve_at(
        &self,
        query: &PresenceResolve,
        now: UnixMs,
    ) -> Result<PresenceResolution, ApiError> {
        let q = query.query.trim().trim_start_matches('@');
        if q.is_empty() {
            return Err(invalid("query", "presence resolve query must not be empty"));
        }
        let lane = normalize_lane(&query.lane)?;

        // An exact canonical seat name resolves even when all bindings are offline.
        if let Ok(seat_name) = SeatName::parse(q.to_ascii_lowercase())
            && let Some(record) = self.seats.get(&seat_name)
        {
            return Ok(self.build_resolution(record, lane.as_deref(), now));
        }

        let alias_matches: Vec<&SeatRecord> = self
            .seats
            .values()
            .filter(|rec| {
                rec.aliases
                    .iter()
                    .any(|a| a.value.as_str().eq_ignore_ascii_case(q))
            })
            .collect();
        if alias_matches.len() == 1 {
            return Ok(self.build_resolution(alias_matches[0], lane.as_deref(), now));
        }
        if alias_matches.len() > 1 {
            let names: Vec<&str> = alias_matches.iter().map(|r| r.seat.as_str()).collect();
            return Err(ApiError::conflict(format!(
                "ambiguous alias '{q}' matches multiple seats: {}",
                names.join(", ")
            )));
        }

        // Project or role owners: non-retired first, then retired as a fallback.
        let matches_project_or_role = |rec: &SeatRecord| {
            rec.projects.iter().any(|p| p.value.eq_ignore_ascii_case(q))
                || rec
                    .role
                    .as_ref()
                    .is_some_and(|r| r.value.eq_ignore_ascii_case(q))
        };

        let active_or_dormant: Vec<&SeatRecord> = self
            .seats
            .values()
            .filter(|rec| rec.status != SeatStatus::Retired && matches_project_or_role(rec))
            .collect();
        if active_or_dormant.len() == 1 {
            return Ok(self.build_resolution(active_or_dormant[0], lane.as_deref(), now));
        }
        if active_or_dormant.len() > 1 {
            let names: Vec<&str> = active_or_dormant.iter().map(|r| r.seat.as_str()).collect();
            return Err(ApiError::conflict(format!(
                "ambiguous project/role query '{q}' matches multiple seats: {}",
                names.join(", ")
            )));
        }

        let retired_matches: Vec<&SeatRecord> = self
            .seats
            .values()
            .filter(|rec| rec.status == SeatStatus::Retired && matches_project_or_role(rec))
            .collect();
        if retired_matches.len() == 1 {
            return Ok(self.build_resolution(retired_matches[0], lane.as_deref(), now));
        }
        if retired_matches.len() > 1 {
            let names: Vec<&str> = retired_matches.iter().map(|r| r.seat.as_str()).collect();
            return Err(ApiError::conflict(format!(
                "ambiguous project/role query '{q}' matches multiple retired seats: {}",
                names.join(", ")
            )));
        }

        Err(ApiError::NotFound {
            what: format!("presence seat, alias, project, or role '{q}'"),
        })
    }

    fn build_resolution(
        &self,
        record: &SeatRecord,
        lane: Option<&str>,
        now: UnixMs,
    ) -> PresenceResolution {
        let live_bindings = self
            .live_bindings_for(&record.seat, lane, now)
            .into_iter()
            .map(SeatBinding::redacted)
            .collect();
        PresenceResolution {
            record: record.clone(),
            live_bindings,
            last_live_at: self.last_live_at(&record.seat),
        }
    }

    fn alias_owner(&self, candidate: &SeatName, exclude_seat: &SeatName) -> Option<SeatName> {
        for (seat, rec) in &self.seats {
            if seat == exclude_seat {
                continue;
            }
            if seat == candidate || rec.aliases.iter().any(|a| &a.value == candidate) {
                return Some(seat.clone());
            }
        }
        None
    }

    fn next_epoch(&self, seat: &SeatName) -> u64 {
        self.max_epoch.get(seat).copied().unwrap_or(0) + 1
    }
}

/// Async `Service<PresenceCommand>` boundary around [`Registry<Presence>`] that
/// performs OS process liveness probes off-thread via `spawn_blocking` before
/// forwarding `PresenceBind` into the pure [`Presence`] decider.
pub struct PresenceService {
    inner: Arc<Registry<Presence>>,
    house: HouseProfile,
}

impl PresenceService {
    async fn expire_dead_conflicting_processes(
        &self,
        cmd: &PresenceBind,
        ctx: &DecideCtx,
    ) -> Result<(), ApiError> {
        if cmd.takeover || self.house.is_operator_seat(cmd.seat.as_str()) {
            return Ok(());
        }
        let Ok(lane) = normalize_lane(&cmd.lane) else {
            return Ok(());
        };
        let WireReply::PresenceList(snap) = self
            .inner
            .dispatch(
                PresenceCommand::PresenceList(PresenceList {
                    project: None,
                    live_only: false,
                    include_retired: true,
                }),
                ctx.clone(),
            )
            .await?
        else {
            return Ok(());
        };
        let Some(seat_view) = snap.seats.into_iter().find(|s| s.record.seat == cmd.seat) else {
            return Ok(());
        };
        if !can_manage_seat(ctx.by(), &cmd.seat, Some(&seat_view.record))
            || seat_view.record.status == SeatStatus::Retired
        {
            return Ok(());
        }
        let mut to_probe: Vec<(IncarnationId, u64, u32, String)> = Vec::new();
        for b in seat_view.bindings {
            if !b.status.is_active() || b.status == BindingStatus::PendingCanary {
                continue;
            }
            if b.lane != lane || b.expires_at.is_some_and(|exp| exp <= ctx.at()) {
                continue;
            }
            if same_process_identity(&b.endpoint, &cmd.endpoint)
                || cmd
                    .incarnation_id
                    .as_ref()
                    .is_some_and(|id| id == &b.incarnation_id)
            {
                continue;
            }
            if let Some((old_pid, old_proc_start)) = process_identity(&b.endpoint) {
                to_probe.push((
                    b.incarnation_id,
                    b.epoch,
                    old_pid,
                    old_proc_start.to_owned(),
                ));
            }
        }
        for (incarnation_id, epoch, old_pid, old_proc_start) in to_probe {
            let alive =
                tokio::task::spawn_blocking(move || is_process_alive(old_pid, &old_proc_start))
                    .await
                    .unwrap_or(true);
            if !alive {
                let _ = self
                    .inner
                    .dispatch(
                        PresenceCommand::PresenceExpire(PresenceExpire {
                            seat: cmd.seat.clone(),
                            incarnation_id,
                            expected_epoch: Some(epoch),
                            lease_expires_at: None,
                            only_if_pending_canary: false,
                            reason: format!("process pid={old_pid} no longer matches proc_start"),
                        }),
                        ctx.clone(),
                    )
                    .await?;
            }
        }
        Ok(())
    }
}

impl Service<PresenceCommand> for PresenceService {
    fn dispatch(
        &self,
        cmd: PresenceCommand,
        ctx: DecideCtx,
    ) -> BoxFut<'_, Result<WireReply, ApiError>> {
        Box::pin(async move {
            if let PresenceCommand::PresenceBind(ref bind) = cmd {
                self.expire_dead_conflicting_processes(bind, &ctx).await?;
            }
            self.inner.dispatch(cmd, ctx).await
        })
    }
}

/// Pure `StreamId::Presence` decider wired into `rex_wave_runtime::Registry<Presence>`.
///
/// `Decider` is static, so the [`HouseProfile`] held here reaches `decide`
/// through the seeded [`PresenceState`] ([`Presence::registry`]); `decide`
/// itself never reads disk or spawns subprocesses.
#[derive(Clone, Debug)]
pub struct Presence {
    house: HouseProfile,
    local_machine_id: String,
    require_canary_policy: Arc<AtomicBool>,
}

impl Default for Presence {
    fn default() -> Self {
        Self::with_house_profile(HouseProfile::default())
    }
}

impl Presence {
    /// A decider configured with [`HouseProfile::default`].
    pub fn new() -> Self {
        Self::default()
    }

    /// A decider configured with an explicit, already-loaded [`HouseProfile`].
    pub fn with_house_profile(house: HouseProfile) -> Self {
        Self {
            house,
            local_machine_id: DEFAULT_MACHINE_ID.to_owned(),
            require_canary_policy: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn with_machine_id(mut self, machine_id: impl Into<String>) -> Self {
        let raw = machine_id.into();
        if let Some(clean) = sanitize_machine_id(&raw) {
            self.local_machine_id = clean;
        }
        self
    }

    pub fn set_require_canary_policy(&self, required: bool) {
        self.require_canary_policy
            .store(required, Ordering::Release);
    }

    /// Keeps `require_canary_policy` synchronized with live `RexConfig.mail.require_canary`.
    pub fn spawn_config_sync(
        &self,
        mut rx: tokio::sync::watch::Receiver<rex_wave_api::config::RexConfig>,
    ) -> tokio::task::JoinHandle<()> {
        let flag = self.require_canary_policy.clone();
        flag.store(
            rx.borrow_and_update().mail.require_canary,
            Ordering::Release,
        );
        tokio::spawn(async move {
            while rx.changed().await.is_ok() {
                let req = rx.borrow_and_update().mail.require_canary;
                flag.store(req, Ordering::Release);
            }
        })
    }

    pub fn house(&self) -> &HouseProfile {
        &self.house
    }

    pub fn local_machine_id(&self) -> &str {
        &self.local_machine_id
    }

    /// The empty state every Presence stream actor folds its journal into.
    pub fn initial_state(&self) -> PresenceState {
        PresenceState::with_house_profile(self.house.clone())
            .with_machine_id(self.local_machine_id.clone())
            .with_require_canary_flag(self.require_canary_policy.clone())
    }

    /// A Presence service whose actors (including rehydrated ones) are seeded
    /// with this decider's [`HouseProfile`] and whose async edge handles OS
    /// process liveness probes off-thread.
    pub fn registry(
        &self,
        journal: rex_wave_store::Journal,
        hub: rex_wave_runtime::Hub,
    ) -> Arc<PresenceService> {
        Arc::new(PresenceService {
            inner: Registry::<Presence>::with_initial_state(journal, hub, self.initial_state()),
            house: self.house.clone(),
        })
    }

    /// Policy evaluation with an injectable process liveness probe for
    /// deterministic unit tests as well as real `ps`-backed checks.
    pub fn decide_with_probe<F>(
        state: &PresenceState,
        cmd: &PresenceCommand,
        ctx: &DecideCtx,
        is_proc_alive: F,
    ) -> Result<Vec<PresenceEvent>, ApiError>
    where
        F: Fn(u32, &str) -> bool,
    {
        match cmd {
            PresenceCommand::PresenceClaim(c) => Self::decide_claim(state, c, ctx),
            PresenceCommand::PresenceSetStatus(c) => Self::decide_set_status(state, c, ctx),
            PresenceCommand::PresenceBind(c) => Self::decide_bind(state, c, ctx, is_proc_alive),
            PresenceCommand::PresenceConfirmCanary(c) => Self::decide_confirm_canary(state, c, ctx),
            PresenceCommand::PresenceHeartbeat(c) => Self::decide_heartbeat(state, c, ctx),
            PresenceCommand::PresenceUnbind(c) => Self::decide_unbind(state, c, ctx),
            PresenceCommand::PresenceExpire(c) => Self::decide_expire(state, c, ctx),
            PresenceCommand::PresenceTransportHealth(c) => Self::decide_transport_health(state, c),
            PresenceCommand::PresenceList(_) => Ok(vec![]),
            PresenceCommand::PresenceResolve(q) => {
                state.resolve_at(q, ctx.at())?;
                Ok(vec![])
            }
        }
    }

    fn decide_claim(
        state: &PresenceState,
        c: &PresenceClaim,
        ctx: &DecideCtx,
    ) -> Result<Vec<PresenceEvent>, ApiError> {
        let existing = state.seats.get(&c.seat);
        let replacing_self = c.replace.as_ref() == Some(&c.seat);
        let replacing_other = c.replace.as_ref().filter(|old| *old != &c.seat);

        let status = c
            .status
            .or_else(|| existing.map(|r| r.status))
            .unwrap_or(SeatStatus::Active);

        // Structural Q3 guard: the house's operator surface seat is the human
        // operator and may never become an `Active` seat or be claimed as
        // another seat's alias.
        let house = &state.house;
        if house.is_operator_seat(c.seat.as_str()) && status == SeatStatus::Active {
            return Err(ApiError::Denied {
                principal: ctx.by().to_string(),
                action: format!(
                    "claim operator surface seat '{}' as active (the operator surface cannot become an active seat)",
                    c.seat
                ),
            });
        }
        if c.aliases
            .iter()
            .any(|alias| house.is_operator_seat(alias.as_str()))
        {
            return Err(ApiError::Denied {
                principal: ctx.by().to_string(),
                action: format!(
                    "claim reserved operator surface '{}' as an alias of '{}'",
                    house.operator_seat, c.seat
                ),
            });
        }

        // `start_cmd` and `resume_cmd` are operator-only command fields: no
        // seat, worker, or system principal may set or mutate them.
        if !ctx.by().is_operator() && (c.start_cmd.is_some() || c.resume_cmd.is_some()) {
            return Err(ApiError::Denied {
                principal: ctx.by().to_string(),
                action: format!(
                    "set start_cmd/resume_cmd on seat '{}' (operator-only)",
                    c.seat
                ),
            });
        }

        if let Some(old_seat) = replacing_other {
            let Some(old_rec) = state.seats.get(old_seat) else {
                return Err(ApiError::NotFound {
                    what: format!("seat '{old_seat}' to replace"),
                });
            };
            if !can_manage_seat(ctx.by(), old_seat, Some(old_rec)) {
                return Err(ApiError::Denied {
                    principal: ctx.by().to_string(),
                    action: format!("replace seat '{old_seat}'"),
                });
            }
        }

        if let Some(rec) = existing {
            if !can_manage_seat(ctx.by(), &c.seat, Some(rec)) {
                if replacing_self {
                    return Err(ApiError::Denied {
                        principal: ctx.by().to_string(),
                        action: format!("replace seat '{}'", c.seat),
                    });
                }
                return Err(ApiError::conflict(format!(
                    "seat '{}' is already claimed by {}; pass replace='{}' as an authorized operator to replace explicitly",
                    c.seat, rec.claimed_by, c.seat
                )));
            }
            if replacing_self
                && !ctx.by().is_operator()
                && (rec.start_cmd.is_some() || rec.resume_cmd.is_some())
            {
                return Err(ApiError::Denied {
                    principal: ctx.by().to_string(),
                    action: format!(
                        "clear start_cmd/resume_cmd on seat '{}' via replace (operator-only)",
                        c.seat
                    ),
                });
            }
        } else {
            if !can_manage_seat(ctx.by(), &c.seat, None) {
                return Err(ApiError::Denied {
                    principal: ctx.by().to_string(),
                    action: format!("claim seat '{}'", c.seat),
                });
            }
            if let Some(owner) = state.alias_owner(&c.seat, &c.seat)
                && c.replace.as_ref() != Some(&owner)
            {
                return Err(ApiError::conflict(format!(
                    "seat name '{}' is already an alias of '{}'; pass replace='{owner}' to replace explicitly",
                    c.seat, owner
                )));
            }
        }

        for alias in &c.aliases {
            if alias == &c.seat {
                continue;
            }
            if let Some(owner) = state.alias_owner(alias, &c.seat)
                && c.replace.as_ref() != Some(&owner)
            {
                return Err(ApiError::conflict(format!(
                    "alias '{alias}' already belongs to seat '{owner}'"
                )));
            }
        }

        let prov = make_provenance(ctx.by(), &c.seat, c.verified_how.clone(), ctx.at());
        let mut events = Vec::new();

        if let Some(old_seat) = replacing_other
            && let Some(old_rec) = state.seats.get(old_seat)
            && old_rec.status != SeatStatus::Retired
        {
            events.push(PresenceEvent::SeatStatusSet {
                seat: old_seat.clone(),
                status: SeatStatus::Retired,
                provenance: prov.clone(),
                reason: Some(format!("replaced by {}", c.seat)),
            });
            push_unbind_active_bindings(
                state,
                old_seat,
                format!("seat replaced by {}", c.seat),
                &mut events,
            );
        }

        let status_provenance = if c.status.is_some() || existing.is_none() || replacing_self {
            Some(prov.clone())
        } else {
            existing.and_then(|r| r.status_provenance.clone())
        };

        let aliases = if !c.aliases.is_empty() || existing.is_none() || replacing_self {
            let mut dedup = BTreeSet::new();
            for a in &c.aliases {
                if a != &c.seat {
                    dedup.insert(a.clone());
                }
            }
            dedup
                .into_iter()
                .map(|value| Attested {
                    value,
                    provenance: prov.clone(),
                })
                .collect()
        } else {
            existing.map(|r| r.aliases.clone()).unwrap_or_default()
        };

        let role = match &c.role {
            Some(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    return Err(invalid("role", "role must not be blank"));
                }
                Some(Attested {
                    value: trimmed.to_owned(),
                    provenance: prov.clone(),
                })
            }
            None if replacing_self => None,
            None => existing.and_then(|r| r.role.clone()),
        };

        let projects = if !c.projects.is_empty() || existing.is_none() || replacing_self {
            let mut dedup = BTreeSet::new();
            for p in &c.projects {
                let trimmed = p.trim();
                if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
                    return Err(invalid(
                        "projects",
                        "project names must be non-empty printable text",
                    ));
                }
                dedup.insert(trimmed.to_owned());
            }
            dedup
                .into_iter()
                .map(|value| Attested {
                    value,
                    provenance: prov.clone(),
                })
                .collect()
        } else {
            existing.map(|r| r.projects.clone()).unwrap_or_default()
        };

        let home_room = match &c.home_room {
            Some(room) => Some(Attested {
                value: room.clone(),
                provenance: prov.clone(),
            }),
            None if replacing_self => None,
            None => existing.and_then(|r| r.home_room.clone()),
        };

        let retired_at = if status == SeatStatus::Retired {
            existing.and_then(|r| r.retired_at).or(Some(ctx.at()))
        } else {
            None
        };

        let mail_horizon_at = match c.mail_horizon_at {
            Some(h) => Some(h),
            None if replacing_self => None,
            None => existing.and_then(|r| r.mail_horizon_at),
        };
        let work_class = match c.work_class {
            Some(wc) => Some(wc),
            None if replacing_self => None,
            None => existing.and_then(|r| r.work_class),
        };
        let avatar = merge_resident_field(
            "avatar",
            &c.avatar,
            existing.map(|r| &r.avatar),
            replacing_self,
        )?;
        let home_dir = merge_resident_field(
            "home_dir",
            &c.home_dir,
            existing.map(|r| &r.home_dir),
            replacing_self,
        )?;
        let start_cmd = merge_resident_field(
            "start_cmd",
            &c.start_cmd,
            existing.map(|r| &r.start_cmd),
            replacing_self,
        )?;
        let resume_cmd = merge_resident_field(
            "resume_cmd",
            &c.resume_cmd,
            existing.map(|r| &r.resume_cmd),
            replacing_self,
        )?;
        let rex_target = merge_resident_field(
            "rex_target",
            &c.rex_target,
            existing.map(|r| &r.rex_target),
            replacing_self,
        )?;

        let can_reassign_owner = ctx.by().is_operator_or_system();
        let (claimed_by, claimed_at) = match existing {
            Some(rec) if !(replacing_self && can_reassign_owner) => {
                (rec.claimed_by.clone(), rec.claimed_at)
            }
            _ => (ctx.by().clone(), ctx.at()),
        };

        let record = SeatRecord {
            seat: c.seat.clone(),
            status,
            status_provenance,
            aliases,
            role,
            projects,
            home_room,
            retired_at,
            mail_horizon_at,
            work_class,
            avatar,
            home_dir,
            start_cmd,
            resume_cmd,
            rex_target,
            claimed_by,
            claimed_at,
        };
        events.push(PresenceEvent::SeatClaimed { record });
        Ok(events)
    }

    fn decide_set_status(
        state: &PresenceState,
        c: &PresenceSetStatus,
        ctx: &DecideCtx,
    ) -> Result<Vec<PresenceEvent>, ApiError> {
        if state.house.is_operator_seat(c.seat.as_str()) && c.status == SeatStatus::Active {
            return Err(ApiError::Denied {
                principal: ctx.by().to_string(),
                action: format!(
                    "set operator surface seat '{}' to active (the operator surface cannot become an active seat)",
                    c.seat
                ),
            });
        }
        let Some(rec) = state.seats.get(&c.seat) else {
            return Err(ApiError::NotFound {
                what: format!("seat '{}'", c.seat),
            });
        };
        if !can_manage_seat(ctx.by(), &c.seat, Some(rec)) {
            return Err(ApiError::Denied {
                principal: ctx.by().to_string(),
                action: format!("set status for seat '{}'", c.seat),
            });
        }
        let provenance = make_provenance(ctx.by(), &c.seat, c.verified_how.clone(), ctx.at());
        let mut events = vec![PresenceEvent::SeatStatusSet {
            seat: c.seat.clone(),
            status: c.status,
            provenance,
            reason: c.reason.clone(),
        }];
        if c.status == SeatStatus::Retired {
            push_unbind_active_bindings(state, &c.seat, "seat retired".into(), &mut events);
        }
        Ok(events)
    }

    fn decide_bind<F>(
        state: &PresenceState,
        c: &PresenceBind,
        ctx: &DecideCtx,
        is_proc_alive: F,
    ) -> Result<Vec<PresenceEvent>, ApiError>
    where
        F: Fn(u32, &str) -> bool,
    {
        // Structural Q3 guard: the house's operator surface seat may never be
        // bound as an active seat by any hook or principal.
        if state.house.is_operator_seat(c.seat.as_str()) {
            return Err(ApiError::Denied {
                principal: ctx.by().to_string(),
                action: format!(
                    "bind operator surface seat '{}' (the operator surface cannot be bound as an active seat)",
                    c.seat
                ),
            });
        }
        validate_endpoint(&c.endpoint, c.allow_fork)?;
        let lane = normalize_lane(&c.lane)?;
        let machine_id = match &c.machine_id {
            Some(m) => Some(validate_machine_id(m)?),
            None => Some(state.local_machine_id.clone()),
        };
        if c.ttl_ms == Some(0) {
            return Err(invalid("ttl_ms", "ttl_ms must be positive"));
        }

        let existing_seat = state.seats.get(&c.seat);
        if let Some(rec) = existing_seat {
            if !can_manage_seat(ctx.by(), &c.seat, Some(rec)) {
                return Err(ApiError::Denied {
                    principal: ctx.by().to_string(),
                    action: format!("bind seat '{}'", c.seat),
                });
            }
            if rec.status == SeatStatus::Retired {
                return Err(ApiError::conflict(format!(
                    "seat '{}' is retired; transition status to active or replace explicitly before binding",
                    c.seat
                )));
            }
        } else {
            if !can_manage_seat(ctx.by(), &c.seat, None) {
                return Err(ApiError::Denied {
                    principal: ctx.by().to_string(),
                    action: format!("bind seat '{}'", c.seat),
                });
            }
            if let Some(owner) = state.alias_owner(&c.seat, &c.seat) {
                return Err(ApiError::conflict(format!(
                    "seat name '{}' is already an alias of '{}'; replace explicitly before binding",
                    c.seat, owner
                )));
            }
        }

        let expires_at = match c.liveness {
            LivenessMode::SocketLifetime => {
                c.ttl_ms.map(|ttl| UnixMs(ctx.at().0.saturating_add(ttl)))
            }
            LivenessMode::ProcessAndLease | LivenessMode::LeaseOnly => {
                let ttl = c.ttl_ms.unwrap_or(DEFAULT_LEASE_TTL_MS);
                Some(UnixMs(ctx.at().0.saturating_add(ttl)))
            }
        };

        let mut superseded: Vec<IncarnationId> = Vec::new();
        let mut refresh_target: Option<RefreshTarget> = None;

        if let Some(existing_bindings) = state.bindings.get(&c.seat) {
            for b in existing_bindings.values() {
                if !b.status.is_active() || b.lane != lane {
                    continue;
                }

                // Unconfirmed canary bindings on the same (seat, lane) are freely superseded
                // when a new bind arrives so retries never deadlock.
                if b.status == BindingStatus::PendingCanary {
                    superseded.push(b.incarnation_id.clone());
                    continue;
                }

                // Lease already elapsed -> dead, auto-superseded.
                if b.expires_at.is_some_and(|exp| exp <= ctx.at()) {
                    superseded.push(b.incarnation_id.clone());
                    continue;
                }

                // Same live process (e.g. `/clear` rotating `sessionId` under same `(pid, procStart)`)
                // or explicit refresh of the same incarnation_id -> refresh freely without takeover.
                let same_proc = same_process_identity(&b.endpoint, &c.endpoint);
                let same_incarnation = c
                    .incarnation_id
                    .as_ref()
                    .is_some_and(|id| id == &b.incarnation_id);
                if same_proc || same_incarnation {
                    if c.incarnation_id.is_none() || same_incarnation {
                        let b_machine = b.machine_id.as_deref().unwrap_or(&state.local_machine_id);
                        let c_machine = machine_id.as_deref().unwrap_or(&state.local_machine_id);
                        let same_endpoint = b.endpoint == c.endpoint && b_machine == c_machine;
                        let was_confirmed = b.canary_verified
                            && matches!(
                                b.status,
                                BindingStatus::Live | BindingStatus::TransportDown
                            );
                        refresh_target = Some(RefreshTarget {
                            incarnation_id: b.incarnation_id.clone(),
                            epoch: b.epoch,
                            same_endpoint,
                            was_confirmed,
                        });
                    } else {
                        superseded.push(b.incarnation_id.clone());
                    }
                    continue;
                }

                // Different process: if the old `(pid, proc_start)` is dead (e.g. `--resume`),
                // automatically supersede it without requiring takeover.
                if let Some((old_pid, old_proc_start)) = process_identity(&b.endpoint)
                    && !is_proc_alive(old_pid, old_proc_start)
                {
                    superseded.push(b.incarnation_id.clone());
                    continue;
                }

                // Different live process / active socket on the same (seat, lane).
                if c.takeover {
                    superseded.push(b.incarnation_id.clone());
                } else {
                    return Err(ApiError::conflict_with(
                        format!(
                            "seat '{}' already has live binding '{}' on lane {}; pass takeover=true or bind a distinct lane",
                            c.seat,
                            b.incarnation_id,
                            lane.as_deref().unwrap_or("default")
                        ),
                        ConflictData::DuplicateLiveSession {
                            seat: c.seat.clone(),
                            active: b.incarnation_id.clone(),
                        },
                    ));
                }
            }
        }

        let policy_requires_canary = state.require_canary_policy()
            && crate::couriers::resolve_adapter_name(&c.endpoint).is_some()
            && !matches!(c.endpoint, TransportEndpoint::OperatorToast { .. });
        let effective_require_canary = c.require_canary || policy_requires_canary;

        let (incarnation_id, epoch, preserve_confirmed) = if let Some(target) = refresh_target {
            if target.same_endpoint && target.was_confirmed {
                // Refreshing an already-confirmed identical endpoint keeps it Live without
                // demoting a working route back to PendingCanary.
                (target.incarnation_id, target.epoch, true)
            } else {
                let epoch = if target.same_endpoint && !effective_require_canary {
                    target.epoch
                } else {
                    state.next_epoch(&c.seat)
                };
                (target.incarnation_id, epoch, false)
            }
        } else {
            let next_epoch = state.next_epoch(&c.seat);
            let id = match &c.incarnation_id {
                Some(explicit) => explicit.clone(),
                None => IncarnationId::parse(format!("inc-{}-{next_epoch}", c.seat))?,
            };
            (id, next_epoch, false)
        };

        let (status, canary_token, canary_verified) =
            if effective_require_canary && !preserve_confirmed {
                (
                    BindingStatus::PendingCanary,
                    Some(mint_canary_token()?),
                    false,
                )
            } else if state.down_transports.contains(&c.endpoint.kind()) {
                (BindingStatus::TransportDown, None, preserve_confirmed)
            } else {
                (BindingStatus::Live, None, preserve_confirmed)
            };

        let effective_horizon = c
            .mail_horizon_at
            .or_else(|| existing_seat.and_then(|r| r.mail_horizon_at))
            .or(Some(ctx.at()));

        let mut events = Vec::new();
        if let Some(rec) = existing_seat {
            if rec.mail_horizon_at != effective_horizon {
                let mut updated = rec.clone();
                updated.mail_horizon_at = effective_horizon;
                events.push(PresenceEvent::SeatClaimed { record: updated });
            }
        } else {
            let prov = make_provenance(ctx.by(), &c.seat, None, ctx.at());
            events.push(PresenceEvent::SeatClaimed {
                record: SeatRecord {
                    seat: c.seat.clone(),
                    status: SeatStatus::Active,
                    status_provenance: Some(prov),
                    aliases: Vec::new(),
                    role: None,
                    projects: Vec::new(),
                    home_room: None,
                    retired_at: None,
                    mail_horizon_at: effective_horizon,
                    work_class: None,
                    avatar: None,
                    home_dir: None,
                    start_cmd: None,
                    resume_cmd: None,
                    rex_target: None,
                    claimed_by: ctx.by().clone(),
                    claimed_at: ctx.at(),
                },
            });
        }

        let binding = SeatBinding {
            seat: c.seat.clone(),
            incarnation_id,
            epoch,
            machine_id,
            lane,
            endpoint: c.endpoint.clone(),
            liveness: c.liveness,
            bound_at: ctx.at(),
            expires_at,
            canary_token,
            canary_verified,
            status,
        };
        events.push(PresenceEvent::Bound {
            binding,
            superseded,
        });
        Ok(events)
    }

    fn decide_confirm_canary(
        state: &PresenceState,
        c: &PresenceConfirmCanary,
        ctx: &DecideCtx,
    ) -> Result<Vec<PresenceEvent>, ApiError> {
        let existing_seat = state.seats.get(&c.seat);
        if !can_manage_seat(ctx.by(), &c.seat, existing_seat) {
            return Err(ApiError::Denied {
                principal: ctx.by().to_string(),
                action: format!("confirm canary for seat '{}'", c.seat),
            });
        }
        let Some(binding) = state
            .bindings
            .get(&c.seat)
            .and_then(|m| m.get(&c.incarnation_id))
        else {
            return Err(ApiError::NotFound {
                what: format!("binding '{}/{}'", c.seat, c.incarnation_id),
            });
        };
        if binding.status != BindingStatus::PendingCanary {
            return Err(ApiError::conflict(format!(
                "binding '{}/{}' is {:?}, not pending_canary",
                c.seat, c.incarnation_id, binding.status
            )));
        }
        if binding.expires_at.is_some_and(|exp| exp <= ctx.at()) {
            return Err(ApiError::conflict(format!(
                "binding '{}/{}' canary lease already expired; rebind",
                c.seat, c.incarnation_id
            )));
        }
        let provided = c.token.trim();
        let Some(expected) = binding.canary_token.as_deref() else {
            return Err(ApiError::conflict(format!(
                "binding '{}/{}' has no pending canary token",
                c.seat, c.incarnation_id
            )));
        };
        if provided.is_empty() || !constant_time_eq(provided.as_bytes(), expected.as_bytes()) {
            return Err(ApiError::Denied {
                principal: ctx.by().to_string(),
                action: format!(
                    "confirm canary for '{}/{}' (token mismatch)",
                    c.seat, c.incarnation_id
                ),
            });
        }
        Ok(vec![PresenceEvent::CanaryConfirmed {
            seat: c.seat.clone(),
            incarnation_id: c.incarnation_id.clone(),
            epoch: binding.epoch,
        }])
    }

    fn decide_heartbeat(
        state: &PresenceState,
        c: &PresenceHeartbeat,
        ctx: &DecideCtx,
    ) -> Result<Vec<PresenceEvent>, ApiError> {
        if c.ttl_ms == Some(0) {
            return Err(invalid("ttl_ms", "ttl_ms must be positive"));
        }
        let existing_seat = state.seats.get(&c.seat);
        if !can_manage_seat(ctx.by(), &c.seat, existing_seat) {
            return Err(ApiError::Denied {
                principal: ctx.by().to_string(),
                action: format!("heartbeat seat '{}'", c.seat),
            });
        }
        let Some(binding) = state
            .bindings
            .get(&c.seat)
            .and_then(|m| m.get(&c.incarnation_id))
        else {
            return Err(ApiError::NotFound {
                what: format!("binding '{}/{}'", c.seat, c.incarnation_id),
            });
        };
        if !binding.status.is_active() {
            return Err(ApiError::conflict(format!(
                "binding '{}/{}' is {:?} and cannot be heartbeated",
                c.seat, c.incarnation_id, binding.status
            )));
        }
        if binding.expires_at.is_some_and(|exp| exp <= ctx.at()) {
            return Err(ApiError::conflict(format!(
                "binding '{}/{}' lease already expired; rebind",
                c.seat, c.incarnation_id
            )));
        }
        let expires_at = match binding.liveness {
            LivenessMode::SocketLifetime => c
                .ttl_ms
                .map(|ttl| UnixMs(ctx.at().0.saturating_add(ttl)))
                .or(binding.expires_at),
            LivenessMode::ProcessAndLease | LivenessMode::LeaseOnly => {
                let ttl = c.ttl_ms.unwrap_or(DEFAULT_LEASE_TTL_MS);
                Some(UnixMs(ctx.at().0.saturating_add(ttl)))
            }
        };
        Ok(vec![PresenceEvent::Heartbeated {
            seat: c.seat.clone(),
            incarnation_id: c.incarnation_id.clone(),
            expires_at,
        }])
    }

    fn decide_unbind(
        state: &PresenceState,
        c: &PresenceUnbind,
        ctx: &DecideCtx,
    ) -> Result<Vec<PresenceEvent>, ApiError> {
        let existing_seat = state.seats.get(&c.seat);
        if !can_manage_seat(ctx.by(), &c.seat, existing_seat) {
            return Err(ApiError::Denied {
                principal: ctx.by().to_string(),
                action: format!("unbind seat '{}'", c.seat),
            });
        }
        let Some(binding) = state
            .bindings
            .get(&c.seat)
            .and_then(|m| m.get(&c.incarnation_id))
        else {
            return Ok(vec![]);
        };
        if !binding.status.is_active() {
            return Ok(vec![]);
        }
        if let Some(expected) = c.expected_epoch
            && binding.epoch != expected
        {
            return Ok(vec![]);
        }
        Ok(vec![PresenceEvent::Unbound {
            seat: c.seat.clone(),
            incarnation_id: c.incarnation_id.clone(),
            status: BindingStatus::Unbound,
            reason: c.reason.clone(),
        }])
    }

    fn decide_expire(
        state: &PresenceState,
        c: &PresenceExpire,
        ctx: &DecideCtx,
    ) -> Result<Vec<PresenceEvent>, ApiError> {
        let Some(binding) = state
            .bindings
            .get(&c.seat)
            .and_then(|m| m.get(&c.incarnation_id))
        else {
            return Ok(vec![]);
        };
        if !binding.status.is_active() {
            return Ok(vec![]);
        }
        if c.only_if_pending_canary && binding.status != BindingStatus::PendingCanary {
            return Ok(vec![]);
        }
        if let Some(expected) = c.expected_epoch
            && binding.epoch != expected
        {
            return Ok(vec![]);
        }
        if let Some(expected_exp) = c.lease_expires_at
            && (binding.expires_at != Some(expected_exp) || expected_exp > ctx.at())
        {
            return Ok(vec![]);
        }
        Ok(vec![PresenceEvent::Unbound {
            seat: c.seat.clone(),
            incarnation_id: c.incarnation_id.clone(),
            status: BindingStatus::Expired,
            reason: Some(c.reason.clone()),
        }])
    }

    fn decide_transport_health(
        state: &PresenceState,
        c: &PresenceTransportHealth,
    ) -> Result<Vec<PresenceEvent>, ApiError> {
        let was_down = state.down_transports.contains(&c.transport);
        let prev_detail = state
            .down_transport_details
            .get(&c.transport)
            .and_then(|d| d.as_deref());
        if was_down == c.down && (!c.down || prev_detail == c.detail.as_deref()) {
            return Ok(vec![]);
        }
        Ok(vec![PresenceEvent::TransportHealthChanged {
            transport: c.transport,
            down: c.down,
            detail: c.detail.clone(),
        }])
    }
}

impl Decider for Presence {
    type State = PresenceState;
    type Cmd = PresenceCommand;
    type Event = PresenceEvent;

    fn address(_cmd: &PresenceCommand, _ctx: &DecideCtx) -> Result<StreamId, ApiError> {
        Ok(StreamId::Presence)
    }

    fn idem(cmd: &PresenceCommand) -> Option<IdemKey> {
        match cmd {
            PresenceCommand::PresenceClaim(c) => c.idem.clone(),
            PresenceCommand::PresenceBind(c) => c.idem.clone(),
            _ => None,
        }
    }

    fn decide(
        state: &PresenceState,
        cmd: &PresenceCommand,
        ctx: &DecideCtx,
    ) -> Result<Vec<PresenceEvent>, ApiError> {
        // Pure decision function: live OS process probes happen off-thread in
        // `PresenceService` before dispatching `PresenceBind`.
        Self::decide_with_probe(state, cmd, ctx, |_, _| true)
    }

    fn evolve(state: &mut PresenceState, event: &PresenceEvent, meta: &EntryMeta) {
        state.head = meta.seq;
        if meta.at > state.latest_at {
            state.latest_at = meta.at;
        }
        match event {
            PresenceEvent::SeatClaimed { record } => {
                state.seats.insert(record.seat.clone(), record.clone());
            }
            PresenceEvent::SeatStatusSet {
                seat,
                status,
                provenance,
                ..
            } => {
                if let Some(rec) = state.seats.get_mut(seat) {
                    rec.status = *status;
                    rec.status_provenance = Some(provenance.clone());
                    rec.retired_at = if *status == SeatStatus::Retired {
                        Some(meta.at)
                    } else {
                        None
                    };
                }
            }
            PresenceEvent::Bound {
                binding,
                superseded,
            } => {
                let seat = binding.seat.clone();
                let entry = state.bindings.entry(seat.clone()).or_default();
                for old_id in superseded {
                    if let Some(old) = entry.get_mut(old_id) {
                        old.status = BindingStatus::Unbound;
                    }
                }
                let prev_max = state.max_epoch.get(&seat).copied().unwrap_or(0);
                state
                    .max_epoch
                    .insert(seat.clone(), prev_max.max(binding.epoch));
                entry.insert(binding.incarnation_id.clone(), binding.clone());
                state.ever_bound.insert(seat.clone());
                if binding.status == BindingStatus::Live {
                    state.last_live_at.insert(seat.clone(), meta.at);
                    state.last_drop.remove(&seat);
                }
            }
            PresenceEvent::CanaryConfirmed {
                seat,
                incarnation_id,
                epoch,
            } => {
                if let Some(binding) = state
                    .bindings
                    .get_mut(seat)
                    .and_then(|m| m.get_mut(incarnation_id))
                    && binding.epoch == *epoch
                    && binding.status == BindingStatus::PendingCanary
                {
                    binding.canary_token = None;
                    binding.canary_verified = true;
                    binding.status = if state.down_transports.contains(&binding.endpoint.kind()) {
                        BindingStatus::TransportDown
                    } else {
                        BindingStatus::Live
                    };
                    if binding.status == BindingStatus::Live {
                        state.last_live_at.insert(seat.clone(), meta.at);
                        state.last_drop.remove(seat);
                    }
                }
            }
            PresenceEvent::Heartbeated {
                seat,
                incarnation_id,
                expires_at,
            } => {
                if let Some(binding) = state
                    .bindings
                    .get_mut(seat)
                    .and_then(|m| m.get_mut(incarnation_id))
                {
                    binding.expires_at = *expires_at;
                    if binding.status == BindingStatus::Live {
                        state.last_live_at.insert(seat.clone(), meta.at);
                    }
                }
            }
            PresenceEvent::Unbound {
                seat,
                incarnation_id,
                status,
                ..
            } => {
                let mut dropped_reconnectable = false;
                if let Some(binding) = state
                    .bindings
                    .get_mut(seat)
                    .and_then(|m| m.get_mut(incarnation_id))
                {
                    dropped_reconnectable =
                        *status == BindingStatus::Unbound && is_reconnectable_binding(binding);
                    binding.status = *status;
                }
                let still_live = state.bindings.get(seat).is_some_and(|m| {
                    m.values()
                        .any(|b| b.is_live_at(meta.at, &state.down_transports))
                });
                if !still_live {
                    state.last_live_at.entry(seat.clone()).or_insert(meta.at);
                    state.last_drop.insert(
                        seat.clone(),
                        DropRecord {
                            at: meta.at,
                            reconnectable: dropped_reconnectable,
                        },
                    );
                }
            }
            PresenceEvent::TransportHealthChanged {
                transport,
                down,
                detail,
            } => {
                if *down {
                    state.down_transports.insert(*transport);
                    state
                        .down_transport_details
                        .insert(*transport, detail.clone());
                    for map in state.bindings.values_mut() {
                        for b in map.values_mut() {
                            if b.endpoint.kind() == *transport && b.status == BindingStatus::Live {
                                b.status = BindingStatus::TransportDown;
                            }
                        }
                    }
                } else {
                    state.down_transports.remove(transport);
                    state.down_transport_details.remove(transport);
                    for map in state.bindings.values_mut() {
                        for b in map.values_mut() {
                            if b.endpoint.kind() == *transport
                                && b.status == BindingStatus::TransportDown
                            {
                                b.status = BindingStatus::Live;
                            }
                        }
                    }
                }
            }
        }
    }

    fn reply(
        state: &PresenceState,
        cmd: PresenceCommand,
        committed: &[Envelope],
        ctx: &DecideCtx,
    ) -> WireReply {
        match cmd {
            PresenceCommand::PresenceClaim(c) => {
                let record = committed
                    .iter()
                    .rev()
                    .find_map(|e| match &e.event {
                        Event::Presence(PresenceEvent::SeatClaimed { record }) => {
                            Some(record.clone())
                        }
                        _ => None,
                    })
                    .or_else(|| state.seats.get(&c.seat).cloned())
                    .expect("claimed seat exists in presence state");
                WireReply::PresenceClaim(record)
            }
            PresenceCommand::PresenceSetStatus(c) => {
                let record = state
                    .seats
                    .get(&c.seat)
                    .cloned()
                    .expect("seat exists after set_status");
                WireReply::PresenceSetStatus(record)
            }
            PresenceCommand::PresenceBind(c) => {
                let binding = committed
                    .iter()
                    .rev()
                    .find_map(|e| match &e.event {
                        Event::Presence(PresenceEvent::Bound { binding, .. }) => {
                            Some(binding.clone())
                        }
                        _ => None,
                    })
                    .or_else(|| {
                        c.incarnation_id
                            .as_ref()
                            .and_then(|id| state.bindings.get(&c.seat).and_then(|m| m.get(id)))
                            .cloned()
                    })
                    .expect("bound seat binding exists");
                WireReply::PresenceBind(binding.into_redacted())
            }
            PresenceCommand::PresenceConfirmCanary(c) => {
                let binding = state
                    .bindings
                    .get(&c.seat)
                    .and_then(|m| m.get(&c.incarnation_id))
                    .expect("confirmed canary binding exists");
                WireReply::PresenceConfirmCanary(binding.redacted())
            }
            PresenceCommand::PresenceHeartbeat(c) => {
                let binding = state
                    .bindings
                    .get(&c.seat)
                    .and_then(|m| m.get(&c.incarnation_id))
                    .expect("heartbeated binding exists");
                WireReply::PresenceHeartbeat(binding.redacted())
            }
            PresenceCommand::PresenceUnbind(_) => WireReply::PresenceUnbind(Ack),
            PresenceCommand::PresenceExpire(_) => WireReply::PresenceExpire(Ack),
            PresenceCommand::PresenceTransportHealth(_) => WireReply::PresenceTransportHealth(Ack),
            PresenceCommand::PresenceList(q) => {
                let now = state.latest_at.max(ctx.at());
                WireReply::PresenceList(state.snapshot_at(&q, now))
            }
            PresenceCommand::PresenceResolve(q) => {
                let now = state.latest_at.max(ctx.at());
                let res = state
                    .resolve_at(&q, now)
                    .expect("PresenceResolve validated in decide");
                WireReply::PresenceResolve(res)
            }
        }
    }

    fn wrap(event: PresenceEvent) -> Event {
        Event::Presence(event)
    }

    fn unwrap(event: &Event) -> Option<&PresenceEvent> {
        match event {
            Event::Presence(e) => Some(e),
            _ => None,
        }
    }
}
