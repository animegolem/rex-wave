//! # rex-wave-rooms
//!
//! Public surface: [`Rooms`], [`RoomState`], [`resolve_mentions`], [`RoomMessage`],
//! and [`room_history`]. State fields remain private so rooms are mutated
//! exclusively through commands.

mod decider;
mod mentions;
mod state;
mod tasks;

pub use decider::Rooms;
pub use mentions::resolve_mentions;
pub use state::{RoomMessage, RoomState, room_history};
