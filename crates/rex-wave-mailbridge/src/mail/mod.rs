//! Dissolved content-addressed (`sha256`) mail storage, atomic Markdown mirror
//! export, drop-folder ingest, crash-recovery startup `reconcile`, lossless
//! `rebuild` from mirror, and read-only `migrate-verify`.

mod codec;
mod mirror;
mod rebuild;
mod reconcile;
mod room_proj;
mod scan;
mod state;

pub use codec::*;
pub use mirror::*;
pub use rebuild::*;
pub use reconcile::*;
pub use room_proj::*;
pub use scan::*;
pub use state::*;

pub use rex_wave_api::mail::{
    CourierCounterState, DEFAULT_COURIER_DEGRADED_THRESHOLD, MailMigrateVerifyReport,
};
