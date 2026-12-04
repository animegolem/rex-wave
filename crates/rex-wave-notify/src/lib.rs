//! # rex-wave-notify
//!
//! Per-principal [`Inbox`] decider, pure [`classify`] and [`rank`] notification
//! policy, and the [`Herald`] reactor.

mod drafts;
mod herald;
mod inbox;
mod view;

pub use drafts::{
    RECONNECT_GRACE_MS, is_reconnectable_binding, mail_unrung_draft, mail_unrung_resolved_draft,
    org_conflict_draft, org_conflict_resolved_draft, rank, transport_down_draft,
    transport_kind_slug, transport_recovered_draft,
};
pub use herald::Herald;
pub use inbox::{Inbox, InboxState};
pub use view::{HeraldView, MailUnrungEval, classify};
