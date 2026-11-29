//! BB bridge (`BbBridge` and `BbHost`): `AgentHost`, `AgentFeed`, and worker
//! tool execution over the private `/bridge` WebSocket.

mod bridge;
mod mirror;
mod normalize;
mod owner;
mod protocol;
mod suppression;
mod ws;

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests;

pub use bridge::{BbBridge, BbHost, BridgeConfig, CodeRunner, WorkerToolClient};
pub use mirror::load_bb_projects_from_dir;
pub use normalize::{
    bb_tool_catalog, normalize_agent_event, parse_context_usage, parse_pending_interaction,
    resolution_json, send_mode, spawn_args,
};
pub use rex_wave_runtime::BridgeBackend;
