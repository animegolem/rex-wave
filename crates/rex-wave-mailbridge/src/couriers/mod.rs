//! Plug-in `couriers.d/` delivery protocol, guarded subprocess execution,
//! multi-machine route CRDT (`RouteSyncTable`), and the `CourierHub` daemon reactor.

mod exec;
mod hub;
mod protocol;
mod route_crdt;

pub use exec::{
    DiscoveredCourier, discover_couriers_dir, invoke_courier_script, resolve_courier_executable,
};
pub use hub::{
    CourierHub, CourierHubConfig, CourierHubHandle, effective_couriers_dir_for,
    is_courier_system_notice,
};
pub use protocol::{
    COURIER_CLAIM_SCHEMA, COURIER_HUB_SENDER_ADDRESS, CourierReply, DEFAULT_COURIER_TIMEOUT_MS,
    DEFAULT_DEFER_BACKOFF_MS, DEFAULT_DEGRADED_THRESHOLD, DEFAULT_MAX_DEFER_TRIES,
    DEFAULT_MAX_REFERENTS_PER_RING, DeliveryClaim, DeliveryReferent, MAX_COURIER_STDOUT_BYTES,
    parse_courier_stdout, resolve_adapter_name,
};
pub use route_crdt::{MachineMailSyncState, RouteClaim, RouteSyncTable, RouteWithdrawal};
