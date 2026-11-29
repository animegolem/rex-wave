//! Observed-Remove join-semilattice route table (`RouteSyncTable`) and
//! multi-machine mail convergence state (`MachineMailSyncState`, `MailMachines.tla`).

use rex_wave_api::presence::{BindingStatus, SeatBinding, TransportEndpoint};
use rex_wave_api::*;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// One seat's machine-owned route claim synchronized across machines as a
/// commutative join-semilattice (`MailMachines.tla`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteClaim {
    pub seat: SeatName,
    pub machine_id: String,
    pub incarnation_id: IncarnationId,
    #[serde(default)]
    pub epoch: u64,
    pub endpoint: TransportEndpoint,
    pub claimed_at: UnixMs,
    pub confirmed: bool,
}

impl RouteClaim {
    /// Builds a [`RouteClaim`] from a [`SeatBinding`], falling back to `fallback_machine_id`
    /// when `binding.machine_id` is absent.
    pub fn from_binding(binding: &SeatBinding, fallback_machine_id: &str) -> Self {
        Self {
            seat: binding.seat.clone(),
            machine_id: binding
                .machine_id
                .clone()
                .unwrap_or_else(|| fallback_machine_id.to_owned()),
            incarnation_id: binding.incarnation_id.clone(),
            epoch: binding.epoch,
            endpoint: binding.endpoint.clone(),
            claimed_at: binding.bound_at,
            confirmed: binding.status == BindingStatus::Live,
        }
    }

    fn total_version_key(&self) -> (UnixMs, u64, &str, &IncarnationId, bool, &TransportEndpoint) {
        (
            self.claimed_at,
            self.epoch,
            self.machine_id.as_str(),
            &self.incarnation_id,
            self.confirmed,
            &self.endpoint,
        )
    }
}

/// Per-incarnation versioned withdrawal tombstone recorded when a session disconnects or
/// expires so stale peer merges cannot resurrect that dropped incarnation while preserving
/// newer claims on other machines or incarnations.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteWithdrawal {
    pub withdrawn_at: UnixMs,
    #[serde(default)]
    pub epoch: u64,
    pub machine_id: String,
    pub incarnation_id: IncarnationId,
}

impl RouteWithdrawal {
    fn version(&self) -> (UnixMs, u64) {
        (self.withdrawn_at, self.epoch)
    }

    fn dominates(&self, claim: &RouteClaim) -> bool {
        self.machine_id == claim.machine_id
            && self.incarnation_id == claim.incarnation_id
            && (claim.claimed_at, claim.epoch) <= self.version()
    }
}

/// Commutative, associative, idempotent Observed-Remove join-semilattice route table across
/// machines with total `(claimed_at, epoch, machine_id, incarnation_id, confirmed)` version
/// ordering and per-`(seat, machine_id, incarnation_id)` withdrawal tombstones.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteSyncTable {
    candidates: BTreeMap<SeatName, BTreeMap<(String, IncarnationId), RouteClaim>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    withdrawn: BTreeMap<(SeatName, String, IncarnationId), RouteWithdrawal>,
}

impl RouteSyncTable {
    pub fn new() -> Self {
        Self::default()
    }

    fn apply_withdrawal(&mut self, seat: SeatName, w: RouteWithdrawal) -> bool {
        let w_key = (seat.clone(), w.machine_id.clone(), w.incarnation_id.clone());
        let replace_w = match self.withdrawn.get(&w_key) {
            None => true,
            Some(existing) => w.version() > existing.version(),
        };
        let mut changed = false;
        if replace_w {
            self.withdrawn.insert(w_key.clone(), w);
            changed = true;
        }
        if let Some(active_w) = self.withdrawn.get(&w_key) {
            let sub_key = (active_w.machine_id.clone(), active_w.incarnation_id.clone());
            let mut remove_seat_map = false;
            if let Some(seat_map) = self.candidates.get_mut(&seat) {
                if seat_map
                    .get(&sub_key)
                    .is_some_and(|c| active_w.dominates(c))
                {
                    seat_map.remove(&sub_key);
                    changed = true;
                }
                remove_seat_map = seat_map.is_empty();
            }
            if remove_seat_map {
                self.candidates.remove(&seat);
            }
        }
        changed
    }

    /// Inserts or replaces a `(seat, machine_id, incarnation_id)` route claim when it is not
    /// dominated by a withdrawal tombstone for that incarnation and strictly beats any stored
    /// version of that incarnation.
    pub fn apply_claim(&mut self, claim: RouteClaim) -> bool {
        let w_key = (
            claim.seat.clone(),
            claim.machine_id.clone(),
            claim.incarnation_id.clone(),
        );
        if self
            .withdrawn
            .get(&w_key)
            .is_some_and(|w| w.dominates(&claim))
        {
            return false;
        }
        let sub_key = (claim.machine_id.clone(), claim.incarnation_id.clone());
        let seat_map = self.candidates.entry(claim.seat.clone()).or_default();
        match seat_map.get(&sub_key) {
            None => {
                seat_map.insert(sub_key, claim);
                true
            }
            Some(existing) => {
                if claim.total_version_key() > existing.total_version_key() {
                    seat_map.insert(sub_key, claim);
                    true
                } else {
                    false
                }
            }
        }
    }

    /// Withdraws all active local claims for `seat` owned by `local_machine_id` immediately
    /// when a local session disconnects (`UdsSession` / `presence hold` exit), recording
    /// per-incarnation withdrawal tombstones while leaving newer claims on other machines intact.
    pub fn drop_local(&mut self, seat: &SeatName, local_machine_id: &str) -> bool {
        let local_claims: Vec<RouteClaim> = self
            .candidates
            .get(seat)
            .map(|m| {
                m.values()
                    .filter(|c| c.machine_id == local_machine_id)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        let mut changed = false;
        for c in local_claims {
            changed |= self.apply_withdrawal(
                seat.clone(),
                RouteWithdrawal {
                    withdrawn_at: c.claimed_at,
                    epoch: c.epoch,
                    machine_id: c.machine_id,
                    incarnation_id: c.incarnation_id,
                },
            );
        }
        changed
    }

    /// Withdraws a specific `(seat, machine_id, incarnation_id)` through `withdrawn_at`
    /// without affecting claims from other machines or newer incarnations.
    pub fn drop_local_at(
        &mut self,
        seat: &SeatName,
        local_machine_id: &str,
        incarnation_id: IncarnationId,
        withdrawn_at: UnixMs,
    ) -> bool {
        self.apply_withdrawal(
            seat.clone(),
            RouteWithdrawal {
                withdrawn_at,
                epoch: u64::MAX,
                machine_id: local_machine_id.to_owned(),
                incarnation_id,
            },
        )
    }

    /// Commutative, associative, idempotent semilattice merge from `peer`.
    pub fn merge_from(&mut self, peer: &RouteSyncTable) {
        for ((seat, _, _), w) in &peer.withdrawn {
            self.apply_withdrawal(seat.clone(), w.clone());
        }
        for seat_map in peer.candidates.values() {
            for claim in seat_map.values() {
                self.apply_claim(claim.clone());
            }
        }
    }

    pub fn get(&self, seat: &SeatName) -> Option<&RouteClaim> {
        self.candidates
            .get(seat)?
            .values()
            .max_by_key(|c| c.total_version_key())
    }

    pub fn owner_machine(&self, seat: &SeatName) -> Option<&str> {
        self.get(seat).map(|c| c.machine_id.as_str())
    }

    pub fn is_owned_by_machine(&self, seat: &SeatName, machine_id: &str) -> bool {
        self.get(seat)
            .is_some_and(|c| c.machine_id == machine_id && c.confirmed)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&SeatName, &RouteClaim)> {
        self.candidates.iter().filter_map(|(seat, m)| {
            m.values()
                .max_by_key(|c| c.total_version_key())
                .map(|c| (seat, c))
        })
    }
}

/// Per-machine content-addressed mail, ack, and route-claim replica state supporting
/// commutative, associative, idempotent union sync (`MailMachines.tla`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MachineMailSyncState {
    pub machine_id: String,
    pub messages: BTreeSet<Sha256Hex>,
    pub acks: BTreeSet<(SeatName, Sha256Hex)>,
    pub routes: RouteSyncTable,
}

impl MachineMailSyncState {
    pub fn new(machine_id: impl Into<String>) -> Self {
        Self {
            machine_id: machine_id.into(),
            messages: BTreeSet::new(),
            acks: BTreeSet::new(),
            routes: RouteSyncTable::new(),
        }
    }

    /// Union-syncs `messages` and `acks` from `peer` and LWW-merges `routes`.
    pub fn sync_from(&mut self, peer: &MachineMailSyncState) {
        self.messages.extend(peer.messages.iter().cloned());
        self.acks.extend(peer.acks.iter().cloned());
        self.routes.merge_from(&peer.routes);
    }

    /// Returns `true` when this machine owns `seat`'s confirmed route AND has
    /// `sha256` unacked locally (`MailMachines.tla` `MayRing`).
    pub fn may_ring_locally(&self, seat: &SeatName, sha256: &Sha256Hex) -> bool {
        self.messages.contains(sha256)
            && !self.acks.contains(&(seat.clone(), sha256.clone()))
            && self.routes.is_owned_by_machine(seat, &self.machine_id)
    }
}
