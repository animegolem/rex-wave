//! BB `/bridge` WebSocket protocol frame types.

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub type ReqId = u64;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
pub enum Up {
    Hello {
        plugin_version: String,
        sdk_version: String,
    },
    Thread {
        signal: ThreadSignal,
        thread_id: String,
        project_id: String,
        meta: Option<WaveMeta>,
        error: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        stop_reason: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        account: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sequence: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        input_accepted: Option<bool>,
    },
    Interaction {
        thread_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        meta: Option<WaveMeta>,
        interaction: Value,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sequence: Option<u64>,
    },
    ThreadEvents {
        thread_id: String,
        sequence: u64,
    },
    ToolCall {
        call_id: String,
        thread_id: String,
        project_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        meta: Option<WaveMeta>,
        tool: String,
        args: Value,
    },
    Result {
        req_id: ReqId,
        ok: bool,
        value: Value,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThreadSignal {
    Created,
    Active,
    Idle,
    Failed,
    Archived,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WaveMeta {
    pub wave_id: String,
    pub role: String,
    pub attempt: u32,
    pub room_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_stamp: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub writes: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventsOrder {
    Asc,
    Desc,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
pub enum Down {
    Spawn {
        req_id: ReqId,
        args: Value,
    },
    FindByMeta {
        req_id: ReqId,
        meta: WaveMeta,
    },
    Send {
        req_id: ReqId,
        thread_id: String,
        mode: String,
        text: String,
    },
    Resolve {
        req_id: ReqId,
        thread_id: String,
        interaction_id: String,
        resolution: Value,
    },
    Retire {
        req_id: ReqId,
        thread_id: String,
    },
    EventsPage {
        req_id: ReqId,
        thread_id: String,
        after_seq: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        before_seq: Option<u64>,
        limit: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        order: Option<EventsOrder>,
    },
    ThreadContext {
        req_id: ReqId,
        thread_id: String,
    },
    WatchThread {
        thread_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        after_seq: Option<u64>,
    },
    UnwatchThread {
        thread_id: String,
    },
    ToolResult {
        call_id: String,
        ok: bool,
        text: String,
    },
    Push {
        title: String,
        body: String,
    },
}

impl Down {
    pub fn with_req_id(self, id: ReqId) -> Self {
        match self {
            Down::Spawn { args, .. } => Down::Spawn { req_id: id, args },
            Down::FindByMeta { meta, .. } => Down::FindByMeta { req_id: id, meta },
            Down::Send {
                thread_id,
                mode,
                text,
                ..
            } => Down::Send {
                req_id: id,
                thread_id,
                mode,
                text,
            },
            Down::Resolve {
                thread_id,
                interaction_id,
                resolution,
                ..
            } => Down::Resolve {
                req_id: id,
                thread_id,
                interaction_id,
                resolution,
            },
            Down::Retire { thread_id, .. } => Down::Retire {
                req_id: id,
                thread_id,
            },
            Down::EventsPage {
                thread_id,
                after_seq,
                before_seq,
                limit,
                order,
                ..
            } => Down::EventsPage {
                req_id: id,
                thread_id,
                after_seq,
                before_seq,
                limit,
                order,
            },
            Down::ThreadContext { thread_id, .. } => Down::ThreadContext {
                req_id: id,
                thread_id,
            },
            other => other,
        }
    }
}
