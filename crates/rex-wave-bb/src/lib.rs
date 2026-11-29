//! BB bridge (`BbBridge` and `BbHost`): `AgentHost`, `AgentFeed`, and worker
//! tool execution over the private `/bridge` WebSocket.

mod ws;

use rex_wave_api::read::{
    AgentEvent, AgentEventKind, ContextCategory, ContextCategoryKind, Read, ThreadContextUsage,
    ThreadPageView,
};
use rex_wave_api::room::{
    Body, RoomEnsure, RoomEvent, RoomId, RoomJoin, RoomOrigin, RoomPost, RoomRef,
};
use rex_wave_api::wave::{
    Activity, BaseBranch, InteractionKind, InteractionResolution, Observation, PendingInteraction,
    PermissionMode, Question, SteerDeliveryMode, WaveEvent, WaveObserve, WaveView, WorkerPhase,
    Workspace,
};
use rex_wave_api::*;
use rex_wave_runtime::{
    AgentFeed, BoxFut, LocalClient, Reactor, Router, frame_channel, spawn_reactor,
};
use rex_wave_waves::{AgentHost, HostError, SpawnRequest};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};

const CONNECT_WAIT_TIMEOUT: Duration = Duration::from_secs(3);
const RPC_TIMEOUT: Duration = Duration::from_secs(30);

mod protocol {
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
}

pub fn spawn_args(req: &SpawnRequest) -> serde_json::Value {
    let environment = match &req.agent.workspace {
        Workspace::ManagedWorktree { base } => {
            let base_branch = match base {
                BaseBranch::Default => serde_json::json!({ "kind": "default" }),
                BaseBranch::Named { name } => serde_json::json!({ "kind": "named", "name": name }),
            };
            serde_json::json!({
                "type": "host",
                "workspace": {
                    "type": "managed-worktree",
                    "baseBranch": base_branch,
                },
            })
        }
        Workspace::ExistingPath { path } => serde_json::json!({
            "type": "host",
            "workspace": {
                "type": "unmanaged",
                "path": path.to_string_lossy(),
            },
        }),
        Workspace::ProjectDefault => serde_json::json!({
            "type": "project-default",
        }),
    };

    let permission = match req.agent.permission {
        PermissionMode::AcceptEdits => "accept-edits",
        PermissionMode::Auto => "auto",
        PermissionMode::Full => "full",
    };

    let meta = protocol::WaveMeta {
        wave_id: req.wave.to_string(),
        role: req.role.to_string(),
        attempt: req.attempt,
        room_id: serde_json::to_string(&req.room).unwrap_or_default(),
        run_stamp: (!req.run_stamp.is_empty()).then(|| req.run_stamp.clone()),
        output_dir: req.output_dir.as_ref().map(|p| p.display().to_string()),
        writes: req.writes.iter().map(|p| p.display().to_string()).collect(),
        account: req.agent.account.clone(),
    };

    let mut obj = serde_json::Map::new();
    obj.insert(
        "projectId".into(),
        serde_json::Value::String(req.project.to_string()),
    );
    obj.insert("environment".into(), environment);
    obj.insert(
        "providerId".into(),
        serde_json::Value::String(req.agent.provider.to_string()),
    );
    if let Some(model) = &req.agent.model {
        obj.insert("model".into(), serde_json::Value::String(model.to_string()));
    }
    if let Some(reasoning) = &req.agent.reasoning {
        obj.insert(
            "reasoningLevel".into(),
            serde_json::Value::String(reasoning.clone()),
        );
    }
    if let Some(tier) = &req.agent.service_tier {
        obj.insert(
            "serviceTier".into(),
            serde_json::Value::String(tier.clone()),
        );
    }
    obj.insert(
        "permissionMode".into(),
        serde_json::Value::String(permission.into()),
    );
    obj.insert(
        "visibility".into(),
        serde_json::Value::String("hidden".into()),
    );
    obj.insert("title".into(), serde_json::Value::String(req.title.clone()));
    obj.insert(
        "prompt".into(),
        serde_json::Value::String(req.prompt.as_str().to_owned()),
    );
    obj.insert(
        "pluginMetadata".into(),
        serde_json::json!({
            "rexWave": serde_json::to_value(meta).expect("WaveMeta serializes"),
        }),
    );
    serde_json::Value::Object(obj)
}

pub fn resolution_json(r: &InteractionResolution) -> serde_json::Value {
    let grants_json = |grants: &Option<rex_wave_api::wave::GrantedPermissions>| match grants {
        None => serde_json::Value::Null,
        Some(g) => {
            let fs = match &g.file_system {
                None => serde_json::Value::Null,
                Some(f) => serde_json::json!({ "read": f.read, "write": f.write }),
            };
            let net = match &g.network {
                None => serde_json::Value::Null,
                Some(n) => serde_json::json!({ "enabled": n.enabled }),
            };
            serde_json::json!({ "fileSystem": fs, "network": net })
        }
    };

    match r {
        InteractionResolution::AllowOnce {
            granted_permissions,
        } => serde_json::json!({
            "decision": "allow_once",
            "grantedPermissions": grants_json(granted_permissions),
        }),
        InteractionResolution::AllowForSession {
            granted_permissions,
        } => serde_json::json!({
            "decision": "allow_for_session",
            "grantedPermissions": grants_json(granted_permissions),
        }),
        InteractionResolution::Deny => serde_json::json!({ "decision": "deny" }),
        InteractionResolution::UserAnswer { answers } => {
            let mut map = serde_json::Map::new();
            for (qid, ans) in answers {
                let mut entry = serde_json::Map::new();
                entry.insert("selected".into(), serde_json::json!(ans.selected));
                if let Some(ft) = &ans.free_text {
                    entry.insert("freeText".into(), serde_json::Value::String(ft.clone()));
                }
                map.insert(qid.clone(), serde_json::Value::Object(entry));
            }
            serde_json::json!({
                "kind": "user_answer",
                "answers": serde_json::Value::Object(map),
            })
        }
        InteractionResolution::PluginSubmitted {
            title,
            detail,
            payload,
        } => {
            let mut desc = serde_json::Map::new();
            if let Some(t) = title {
                desc.insert("title".into(), serde_json::Value::String(t.clone()));
            }
            if let Some(d) = detail {
                desc.insert("detail".into(), serde_json::Value::String(d.clone()));
            }
            if let Some(p) = payload {
                desc.insert("payload".into(), p.clone());
            }
            if desc.is_empty() {
                serde_json::json!({ "kind": "plugin_submitted" })
            } else {
                serde_json::json!({
                    "kind": "plugin_submitted",
                    "description": serde_json::Value::Object(desc),
                })
            }
        }
        InteractionResolution::RequestAnswer { value } => serde_json::json!({
            "kind": "request_answer",
            "value": value,
        }),
    }
}

pub fn send_mode(mode: SteerDeliveryMode) -> &'static str {
    match mode {
        SteerDeliveryMode::Auto => "auto",
        SteerDeliveryMode::Start => "start",
        SteerDeliveryMode::Steer => "steer",
        SteerDeliveryMode::SteerIfActive => "steer-if-active",
        SteerDeliveryMode::QueueIfActive => "queue-if-active",
    }
}

pub fn bb_tool_catalog() -> serde_json::Value {
    let mut entries: Vec<serde_json::Value> = TOOLS
        .iter()
        .filter(|t| t.audience == Audience::Member)
        .map(|t| serde_json::json!({ "name": t.name, "description": t.doc, "inputSchema": (t.input_schema)() }))
        .collect();
    entries.push(serde_json::json!({
        "name": "run_code",
        "description": "Code Mode: run JS in a fresh capped QuickJS sandbox with a frozen `rex` global exposing every tool.",
        "inputSchema": { "type": "object", "required": ["code"], "properties": { "code": { "type": "string" } } }
    }));
    serde_json::Value::Array(entries)
}

pub fn parse_pending_interaction(raw: &serde_json::Value) -> Option<PendingInteraction> {
    let id = BbInteractionId::parse(raw.get("id")?.as_str()?).ok()?;
    let payload = raw.get("payload");
    let kind_str = payload
        .and_then(|p| p.get("kind"))
        .and_then(|k| k.as_str())
        .unwrap_or("extension");

    let (kind, summary) = match kind_str {
        "approval" => {
            let reason = payload
                .and_then(|p| p.get("reason"))
                .and_then(|r| r.as_str());
            let cmd = payload
                .and_then(|p| p.get("subject"))
                .and_then(|s| {
                    s.get("command")
                        .or_else(|| s.get("tool"))
                        .or_else(|| s.get("title"))
                })
                .and_then(|v| v.as_str());
            let summary = reason
                .or(cmd)
                .unwrap_or("Permission approval requested")
                .to_owned();
            (InteractionKind::Permission, summary)
        }
        "user_question" => {
            let mut questions = Vec::new();
            if let Some(arr) = payload
                .and_then(|p| p.get("questions"))
                .and_then(|q| q.as_array())
            {
                for q in arr {
                    let Some(qid) = q.get("id").and_then(|v| v.as_str()) else {
                        continue;
                    };
                    let prompt = q
                        .get("prompt")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_owned();
                    let multi = q
                        .get("multiSelect")
                        .or_else(|| q.get("multi"))
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);
                    let mut options = Vec::new();
                    if let Some(opts) = q.get("options").and_then(|v| v.as_array()) {
                        for o in opts {
                            if let Some(s) = o.as_str() {
                                options.push(s.to_owned());
                            } else if let Some(lbl) = o
                                .get("label")
                                .or_else(|| o.get("value"))
                                .and_then(|v| v.as_str())
                            {
                                options.push(lbl.to_owned());
                            }
                        }
                    }
                    questions.push(Question {
                        id: qid.to_owned(),
                        prompt,
                        options,
                        multi,
                    });
                }
            }
            let summary = questions
                .first()
                .map(|q| q.prompt.clone())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "Question from worker".into());
            (InteractionKind::Question { questions }, summary)
        }
        _ => {
            let summary = payload
                .and_then(|p| p.get("title"))
                .and_then(|v| v.as_str())
                .unwrap_or(kind_str)
                .to_owned();
            (InteractionKind::Extension, summary)
        }
    };

    Some(PendingInteraction { id, kind, summary })
}

pub fn parse_context_usage(raw: &serde_json::Value) -> Option<ThreadContextUsage> {
    if raw.is_null() {
        return None;
    }
    if let Some(used_tokens) = raw.get("used_tokens").and_then(|v| v.as_u64()) {
        let model_context_window = raw
            .get("model_context_window")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let estimated = raw
            .get("estimated")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let auto_compact_at_tokens = raw.get("auto_compact_at_tokens").and_then(|v| v.as_u64());
        let cost_usd = raw.get("cost_usd").and_then(|v| v.as_f64());
        let categories = parse_categories(raw.get("categories"));
        return Some(ThreadContextUsage {
            used_tokens,
            model_context_window,
            estimated,
            auto_compact_at_tokens,
            cost_usd,
            categories,
        });
    }
    let usage = raw.get("usage").unwrap_or(raw);
    if usage.is_null() {
        return None;
    }
    let used_tokens = usage.get("usedTokens")?.as_u64()?;
    let model_context_window = usage
        .get("modelContextWindow")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let estimated = usage
        .get("estimated")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let snapshot = usage.get("snapshot");
    let auto_compact_at_tokens = snapshot
        .and_then(|s| s.get("autoCompactAtTokens"))
        .and_then(|v| v.as_u64());
    let cost_usd = usage.get("cost").and_then(|c| {
        let currency = c.get("currency")?.as_str()?;
        if currency.eq_ignore_ascii_case("USD") {
            c.get("amount")?.as_f64()
        } else {
            None
        }
    });
    let categories = parse_categories(snapshot.and_then(|s| s.get("categories")));
    Some(ThreadContextUsage {
        used_tokens,
        model_context_window,
        estimated,
        auto_compact_at_tokens,
        cost_usd,
        categories,
    })
}

fn parse_categories(val: Option<&serde_json::Value>) -> Vec<ContextCategory> {
    let Some(arr) = val.and_then(|v| v.as_array()) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in arr {
        let Some(id) = item.get("id").and_then(|v| v.as_str()) else {
            continue;
        };
        let label = item.get("label").and_then(|v| v.as_str()).unwrap_or(id);
        let tokens = item.get("tokens").and_then(|v| v.as_u64()).unwrap_or(0);
        let kind = match item.get("kind").and_then(|v| v.as_str()) {
            Some("reserved") => ContextCategoryKind::Reserved,
            Some("deferred") => ContextCategoryKind::Deferred,
            Some("free") => ContextCategoryKind::Free,
            _ => ContextCategoryKind::Used,
        };
        out.push(ContextCategory {
            id: id.to_owned(),
            label: label.to_owned(),
            kind,
            tokens,
        });
    }
    out
}

pub fn normalize_agent_event(row: &serde_json::Value) -> Option<AgentEvent> {
    let seq = BbSeq(row.get("seq")?.as_u64()?);
    let at = UnixMs(row.get("createdAt").and_then(|v| v.as_u64()).unwrap_or(0));
    let ty = row
        .get("type")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown");
    let data = row.get("data").unwrap_or(&serde_json::Value::Null);

    let kind = match ty {
        "turn/started" | "client/turn/start" => AgentEventKind::TurnStarted,
        "turn/completed" => AgentEventKind::TurnEnded,
        "system/manager/user_message" => {
            let text = data
                .get("text")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_owned();
            AgentEventKind::UserMessage { text }
        }
        "item/agentMessage/delta" => {
            let text = data
                .get("delta")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_owned();
            AgentEventKind::AssistantText { text }
        }
        "item/started" | "item/completed" => {
            let completed = ty == "item/completed";
            let item = data.get("item").unwrap_or(&serde_json::Value::Null);
            let item_type = item
                .get("type")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown");
            match item_type {
                "userMessage" => {
                    let text = extract_user_content(item.get("content"));
                    AgentEventKind::UserMessage { text }
                }
                "agentMessage" => {
                    let text = item
                        .get("text")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_owned();
                    AgentEventKind::AssistantText { text }
                }
                "commandExecution" | "toolCall" | "fileChange" | "fileRead" | "search"
                | "webSearch" | "webFetch" => {
                    let name = item
                        .get("tool")
                        .or_else(|| item.get("name"))
                        .and_then(|v| v.as_str())
                        .unwrap_or(item_type)
                        .to_owned();
                    let summary = item
                        .get("command")
                        .or_else(|| item.get("path"))
                        .or_else(|| item.get("url"))
                        .or_else(|| item.get("presentation").and_then(|p| p.get("title")))
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_owned();
                    if completed {
                        let status = item
                            .get("status")
                            .and_then(|v| v.as_str())
                            .unwrap_or("completed");
                        AgentEventKind::ToolResult {
                            name,
                            ok: status == "completed",
                            summary,
                        }
                    } else {
                        AgentEventKind::ToolCall { name, summary }
                    }
                }
                _ => AgentEventKind::Other {
                    bb_type: format!("{ty}:{item_type}"),
                },
            }
        }
        "thread/contextWindowUsage/updated" => match parse_context_usage(data) {
            Some(usage) => AgentEventKind::Usage { usage },
            None => AgentEventKind::Other {
                bb_type: ty.to_owned(),
            },
        },
        _ => AgentEventKind::Other {
            bb_type: ty.to_owned(),
        },
    };

    Some(AgentEvent { seq, at, kind })
}

fn extract_user_content(content: Option<&serde_json::Value>) -> String {
    let Some(arr) = content.and_then(|v| v.as_array()) else {
        return String::new();
    };
    let mut parts = Vec::new();
    for block in arr {
        if let Some(t) = block.get("text").and_then(|v| v.as_str()) {
            parts.push(t);
        }
    }
    parts.join("\n")
}

fn extract_row_error_message(data: &serde_json::Value) -> Option<&str> {
    data.get("message")
        .and_then(|v| v.as_str())
        .or_else(|| {
            data.get("error").and_then(|e| {
                e.as_str()
                    .or_else(|| e.get("message").and_then(|m| m.as_str()))
            })
        })
        .or_else(|| data.get("reason").and_then(|v| v.as_str()))
        .or_else(|| data.get("detail").and_then(|v| v.as_str()))
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn is_retrying_provider_error(row: &serde_json::Value) -> bool {
    row.get("type").and_then(|v| v.as_str()) == Some("provider/error")
        && row
            .get("data")
            .and_then(|d| d.get("willRetry"))
            .and_then(|v| v.as_bool())
            == Some(true)
}

fn extract_refusal_from_row(row: &serde_json::Value) -> Option<String> {
    if is_retrying_provider_error(row) {
        return None;
    }
    let ty = row.get("type").and_then(|v| v.as_str()).unwrap_or("");
    let data = row.get("data").unwrap_or(&serde_json::Value::Null);
    let stop_candidates = [
        data.get("stopReason").and_then(|v| v.as_str()),
        data.get("stop_reason").and_then(|v| v.as_str()),
        data.get("finishReason").and_then(|v| v.as_str()),
        data.get("finish_reason").and_then(|v| v.as_str()),
        data.get("status").and_then(|v| v.as_str()),
        data.get("errorInfo")
            .and_then(|e| e.get("providerCode"))
            .and_then(|v| v.as_str()),
        data.get("errorInfo")
            .and_then(|e| e.get("category"))
            .and_then(|v| v.as_str()),
        data.get("code").and_then(|v| v.as_str()),
    ];
    let msg = extract_row_error_message(data);

    match ty {
        "turn/completed" | "system/error" | "provider/error" => {
            for sr in stop_candidates.into_iter().flatten() {
                if rex_wave_api::wave::is_refusal_stop_reason(sr) {
                    return Some(match msg {
                        Some(m) if !m.to_ascii_lowercase().contains(&sr.to_ascii_lowercase()) => {
                            format!("{sr}: {m}")
                        }
                        Some(m) => m.to_owned(),
                        None => sr.to_owned(),
                    });
                }
            }
            if let Some(m) = msg
                && rex_wave_api::wave::is_refusal_error_text(m)
            {
                return Some(m.to_owned());
            }
            None
        }
        _ => None,
    }
}

/// Extract runtime-reported `(actual_model, actual_account)` from a BB event row.
/// Ignores outbound request echoes (`client/turn/start`, `turn/request`, `execution`, `sessionOptions`).
fn extract_runtime_meta_from_row(row: &serde_json::Value) -> (Option<ModelId>, Option<String>) {
    let ty = row.get("type").and_then(|v| v.as_str()).unwrap_or("");
    if matches!(ty, "client/turn/start" | "turn/request") {
        return (None, None);
    }
    let data = row.get("data").unwrap_or(&serde_json::Value::Null);
    let model_raw = data
        .get("fallbackModel")
        .or_else(|| {
            data.get("contextWindowUsage")
                .and_then(|c| c.get("snapshot"))
                .and_then(|s| s.get("model"))
        })
        .or_else(|| data.get("snapshot").and_then(|s| s.get("model")))
        .or_else(|| data.get("actualModel"))
        .or_else(|| data.get("actual_model"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let model = model_raw.and_then(|m| ModelId::parse(m).ok());

    let account = data
        .get("actualAccount")
        .or_else(|| data.get("actual_account"))
        .or_else(|| data.get("accountEmail"))
        .or_else(|| data.get("accountName"))
        .or_else(|| data.get("account_name"))
        .or_else(|| data.get("account"))
        .or_else(|| data.get("profile"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    (model, account)
}

fn extract_runtime_meta_from_rows(rows: &[serde_json::Value]) -> (Option<ModelId>, Option<String>) {
    let mut ordered: Vec<&serde_json::Value> = rows.iter().collect();
    ordered.sort_by_key(|r| r.get("seq").and_then(|v| v.as_u64()).unwrap_or(0));
    let mut latest_model = None;
    let mut latest_account = None;
    for row in ordered {
        let (m, a) = extract_runtime_meta_from_row(row);
        if m.is_some() {
            latest_model = m;
        }
        if a.is_some() {
            latest_account = a;
        }
    }
    (latest_model, latest_account)
}

fn activity_from_row(row: &serde_json::Value) -> Option<Activity> {
    if is_retrying_provider_error(row) {
        return None;
    }
    if let Some(reason) = extract_refusal_from_row(row) {
        return Some(Activity::Refused { reason });
    }
    let data = row.get("data").unwrap_or(&serde_json::Value::Null);
    match row.get("type").and_then(|v| v.as_str()) {
        Some("turn/started" | "client/turn/start") => Some(Activity::Working),
        Some("turn/completed") => {
            if data.get("status").and_then(|v| v.as_str()) == Some("failed") {
                let err = extract_row_error_message(data)
                    .unwrap_or("BB turn failed")
                    .to_owned();
                Some(Activity::Errored { error: err })
            } else {
                Some(Activity::Idle)
            }
        }
        Some("system/error" | "provider/error") => {
            let msg = extract_row_error_message(data)
                .unwrap_or("BB error")
                .to_owned();
            Some(Activity::Errored { error: msg })
        }
        _ => None,
    }
}

/// Derive the latest turn's activity from a set of BB thread event rows.
/// Uses the terminal `turn/completed` row's status (plus any non-retrying `provider/error`
/// in the same failed turn) so BB-shaped `turn/completed { status: "failed", error: { message } }`
/// never downgrades a refusal or failure to `Idle`, and transient `willRetry: true` errors
/// in a turn that completed normally never poison it as `Refused`.
fn derive_latest_turn_activity(rows: &[serde_json::Value]) -> Option<Activity> {
    if rows.is_empty() {
        return None;
    }
    let mut ordered: Vec<&serde_json::Value> = rows.iter().collect();
    ordered.sort_by_key(|r| r.get("seq").and_then(|v| v.as_u64()).unwrap_or(0));
    let start_idx = ordered
        .iter()
        .rposition(|r| {
            matches!(
                r.get("type").and_then(|v| v.as_str()),
                Some("turn/started" | "client/turn/start")
            )
        })
        .unwrap_or(0);
    let slice = &ordered[start_idx..];

    if let Some(tc_idx) = slice
        .iter()
        .rposition(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"))
    {
        let tc = slice[tc_idx];
        if let Some(reason) = extract_refusal_from_row(tc) {
            return Some(Activity::Refused { reason });
        }
        for row in slice.iter().rev() {
            if !is_retrying_provider_error(row)
                && let Some(reason) = extract_refusal_from_row(row)
            {
                return Some(Activity::Refused { reason });
            }
        }
        let data = tc.get("data").unwrap_or(&serde_json::Value::Null);
        if data.get("status").and_then(|v| v.as_str()) == Some("failed") {
            let err = extract_row_error_message(data)
                .or_else(|| {
                    slice[..tc_idx].iter().rev().find_map(|r| {
                        if is_retrying_provider_error(r) {
                            return None;
                        }
                        if matches!(
                            r.get("type").and_then(|v| v.as_str()),
                            Some("provider/error" | "system/error")
                        ) {
                            extract_row_error_message(
                                r.get("data").unwrap_or(&serde_json::Value::Null),
                            )
                        } else {
                            None
                        }
                    })
                })
                .unwrap_or("BB turn failed")
                .to_owned();
            return Some(Activity::Errored { error: err });
        }
        return Some(Activity::Idle);
    }

    for row in slice.iter().rev() {
        if let Some(act) = activity_from_row(row) {
            return Some(act);
        }
    }
    None
}

fn refusal_from_latest_turn(rows: &[serde_json::Value]) -> Option<String> {
    match derive_latest_turn_activity(rows) {
        Some(Activity::Refused { reason }) => Some(reason),
        _ => None,
    }
}

fn classify_missing_or_archived_thread(msg: &str) -> Option<Observation> {
    let lower = msg.to_ascii_lowercase();
    if lower.contains("not found")
        || lower.contains("unknown thread")
        || lower.contains("no such thread")
        || lower.contains("does not exist")
        || lower.contains("thread deleted")
        || lower.contains("thread_not_found")
        || lower.contains("404")
    {
        Some(Observation::activity(Activity::Errored {
            error: format!("host thread missing after restart ({msg})"),
        }))
    } else if lower.contains("archived") {
        Some(Observation::archived())
    } else {
        None
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CompletedTurn {
    anchor: String,
    turn_start_seq: Option<u64>,
    turn_start_seqs: Vec<u64>,
    turn_end_seq: u64,
    turn_start_at: u64,
    turn_end_at: u64,
    text: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum TurnMirrorCheck {
    Ignore,
    PostedViaTool {
        turn_start_at: u64,
        turn_end_at: u64,
        turn_end_seq: u64,
    },
    Unposted(CompletedTurn),
}

const MAX_TURN_BACKSCAN_PAGES: usize = 16_384;

fn sort_and_dedup_thread_rows(rows: &[serde_json::Value]) -> Vec<&serde_json::Value> {
    let mut ordered: Vec<&serde_json::Value> = rows.iter().collect();
    ordered.sort_by_key(|r| r.get("seq").and_then(|v| v.as_u64()).unwrap_or(0));
    ordered.dedup_by(|a, b| {
        let sa = a.get("seq").and_then(|v| v.as_u64());
        let sb = b.get("seq").and_then(|v| v.as_u64());
        sa.is_some() && sa == sb
    });
    ordered
}

fn is_failed_completion_status(status: Option<&str>) -> bool {
    matches!(
        status,
        Some("failed" | "cancelled" | "canceled" | "interrupted" | "aborted")
    )
}

fn is_nonmirrorable_completion_row(row: &serde_json::Value) -> bool {
    let status = row
        .get("data")
        .and_then(|d| d.get("status"))
        .and_then(|v| v.as_str());
    is_failed_completion_status(status) || extract_refusal_from_row(row).is_some()
}

fn is_bb_non_turn_metadata_row(row: &serde_json::Value) -> bool {
    matches!(
        row.get("type").and_then(|v| v.as_str()),
        Some(
            "thread/contextWindowUsage/updated"
                | "model/updated"
                | "account/updated"
                | "rateLimits/updated"
        )
    )
}

fn turn_tail_end_exclusive(ordered: &[&serde_json::Value], end_idx: usize) -> usize {
    ordered[end_idx + 1..]
        .iter()
        .position(|r| {
            matches!(
                r.get("type").and_then(|v| v.as_str()),
                Some("turn/started" | "client/turn/start" | "turn/completed")
            )
        })
        .map_or(ordered.len(), |rel| end_idx + 1 + rel)
}

fn partition_bb_turn_windows(ordered: &[&serde_json::Value]) -> Vec<(usize, usize)> {
    if ordered.is_empty() {
        return Vec::new();
    }
    let mut windows = Vec::new();
    let mut win_start = 0usize;
    let mut saw_client_start = false;
    let mut saw_turn_started = false;
    let mut saw_body = false;

    let mut idx = 0usize;
    while idx < ordered.len() {
        let ty = ordered[idx].get("type").and_then(|v| v.as_str());
        match ty {
            Some("client/turn/start") => {
                if idx > win_start && (saw_body || saw_client_start || saw_turn_started) {
                    windows.push((win_start, idx));
                    win_start = idx;
                    saw_turn_started = false;
                    saw_body = false;
                }
                saw_client_start = true;
                idx += 1;
            }
            Some("turn/started") => {
                if idx > win_start && (saw_body || saw_turn_started) {
                    windows.push((win_start, idx));
                    win_start = idx;
                    saw_client_start = false;
                    saw_body = false;
                }
                saw_turn_started = true;
                idx += 1;
            }
            Some("turn/completed") => {
                let tail_excl = turn_tail_end_exclusive(ordered, idx);
                windows.push((win_start, tail_excl));
                win_start = tail_excl;
                saw_client_start = false;
                saw_turn_started = false;
                saw_body = false;
                idx = tail_excl;
            }
            _ => {
                if !is_bb_non_turn_metadata_row(ordered[idx]) {
                    saw_body = true;
                }
                idx += 1;
            }
        }
    }
    if win_start < ordered.len() {
        windows.push((win_start, ordered.len()));
    }
    windows
}

fn is_nonmirrorable_turn_window(turn_window: &[&serde_json::Value]) -> bool {
    let Some(end_idx) = turn_window
        .iter()
        .rposition(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"))
    else {
        return true;
    };
    if is_nonmirrorable_completion_row(turn_window[end_idx]) {
        return true;
    }
    let start_idx = turn_window[..=end_idx]
        .iter()
        .position(|r| {
            matches!(
                r.get("type").and_then(|v| v.as_str()),
                Some("turn/started" | "client/turn/start")
            )
        })
        .unwrap_or(0);
    turn_window[start_idx..]
        .iter()
        .any(|r| !is_retrying_provider_error(r) && extract_refusal_from_row(r).is_some())
}

fn is_turn_window_suppressed(
    turn_window: &[&serde_json::Value],
    suppressed_starts: &BTreeSet<u64>,
    suppressed_ends: &BTreeSet<u64>,
) -> bool {
    if is_nonmirrorable_turn_window(turn_window) {
        return true;
    }
    let Some(end_idx) = turn_window
        .iter()
        .rposition(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"))
    else {
        return true;
    };
    if let Some(end_seq) = turn_window[end_idx].get("seq").and_then(|v| v.as_u64())
        && suppressed_ends.contains(&end_seq)
    {
        return true;
    }
    if turn_window[..=end_idx].iter().any(|r| {
        matches!(
            r.get("type").and_then(|v| v.as_str()),
            Some("turn/started" | "client/turn/start")
        ) && r
            .get("seq")
            .and_then(|v| v.as_u64())
            .is_some_and(|s| suppressed_starts.contains(&s))
    }) {
        return true;
    }
    false
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct BbTurnSegment {
    first_seq: u64,
    start_seqs: Vec<u64>,
    end_seq: Option<u64>,
    max_seq: u64,
}

fn extract_bb_turn_segments(rows: &[serde_json::Value]) -> Vec<BbTurnSegment> {
    let ordered = sort_and_dedup_thread_rows(rows);
    let windows = partition_bb_turn_windows(&ordered);
    let mut out = Vec::new();
    for (ws, we) in windows {
        let slice = &ordered[ws..we];
        let end_idx = slice
            .iter()
            .rposition(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"));
        let end_seq = end_idx
            .and_then(|ei| slice[ei].get("seq").and_then(|v| v.as_u64()))
            .filter(|&s| s > 0);
        let search_slice = match end_idx {
            Some(ei) => &slice[..=ei],
            None => slice,
        };
        let mut start_seqs: Vec<u64> = search_slice
            .iter()
            .filter(|r| {
                matches!(
                    r.get("type").and_then(|v| v.as_str()),
                    Some("turn/started" | "client/turn/start")
                )
            })
            .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()).filter(|&s| s > 0))
            .collect();
        start_seqs.sort_unstable();
        start_seqs.dedup();
        let max_seq = slice
            .iter()
            .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
            .max()
            .unwrap_or(0);
        if let Some(first_seq) = start_seqs.first().copied().or(end_seq)
            && max_seq > 0
        {
            out.push(BbTurnSegment {
                first_seq,
                start_seqs,
                end_seq,
                max_seq,
            });
        }
    }
    out
}

fn inspect_partial_tail_window(
    rows: &[serde_json::Value],
) -> (Option<BbTurnSegment>, Option<u64>, u64) {
    let non_meta_max = rows
        .iter()
        .filter(|r| !is_bb_non_turn_metadata_row(r))
        .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
        .max()
        .unwrap_or(0);
    let ordered = sort_and_dedup_thread_rows(rows);
    let windows = partition_bb_turn_windows(&ordered);
    let Some(&(ws, we)) = windows.last() else {
        return (None, None, non_meta_max);
    };
    let slice = &ordered[ws..we];
    let end_idx = slice
        .iter()
        .rposition(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"));
    let end_seq = end_idx
        .and_then(|ei| slice[ei].get("seq").and_then(|v| v.as_u64()))
        .filter(|&s| s > 0);
    let search_slice = match end_idx {
        Some(ei) => &slice[..=ei],
        None => slice,
    };
    let mut start_seqs: Vec<u64> = search_slice
        .iter()
        .filter(|r| {
            matches!(
                r.get("type").and_then(|v| v.as_str()),
                Some("turn/started" | "client/turn/start")
            )
        })
        .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()).filter(|&s| s > 0))
        .collect();
    start_seqs.sort_unstable();
    start_seqs.dedup();
    let max_seq = slice
        .iter()
        .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
        .max()
        .unwrap_or(0);
    let has_body = slice.iter().any(|r| !is_bb_non_turn_metadata_row(r));
    let body_max = (has_body && max_seq > 0).then_some(max_seq);
    let seg = start_seqs
        .first()
        .copied()
        .or(end_seq)
        .filter(|_| max_seq > 0)
        .map(|first_seq| BbTurnSegment {
            first_seq,
            start_seqs,
            end_seq,
            max_seq,
        });
    (seg, body_max, non_meta_max)
}

fn is_segment_already_suppressed(
    seg: &BbTurnSegment,
    suppressed_starts: &BTreeSet<u64>,
    suppressed_ends: &BTreeSet<u64>,
) -> bool {
    seg.end_seq.is_some_and(|e| suppressed_ends.contains(&e))
        || seg.start_seqs.iter().any(|s| suppressed_starts.contains(s))
}

fn has_unsuppressed_turn_after(
    rows: &[serde_json::Value],
    suppressed_starts: &BTreeSet<u64>,
    suppressed_ends: &BTreeSet<u64>,
    floor: Option<u64>,
) -> bool {
    let Some(fseq) = floor else {
        return false;
    };
    extract_bb_turn_segments(rows).iter().any(|seg| {
        !is_segment_already_suppressed(seg, suppressed_starts, suppressed_ends)
            && seg.first_seq > fseq
    })
}

fn rows_before_terminal_turn(rows: &[serde_json::Value]) -> Vec<serde_json::Value> {
    let ordered = sort_and_dedup_thread_rows(rows);
    let windows = partition_bb_turn_windows(&ordered);
    let Some(&(last_ws, _)) = windows.last() else {
        return Vec::new();
    };
    let end_exclusive = if last_ws < ordered.len()
        && matches!(
            ordered[last_ws].get("type").and_then(|v| v.as_str()),
            Some("turn/started" | "client/turn/start")
        ) {
        last_ws + 1
    } else {
        last_ws
    };
    ordered[..end_exclusive]
        .iter()
        .map(|r| (*r).clone())
        .collect()
}

fn strict_rows_before_terminal_turn(rows: &[serde_json::Value]) -> Vec<serde_json::Value> {
    let ordered = sort_and_dedup_thread_rows(rows);
    let windows = partition_bb_turn_windows(&ordered);
    let Some(&(last_ws, _)) = windows.last() else {
        return Vec::new();
    };
    ordered[..last_ws].iter().map(|r| (*r).clone()).collect()
}

fn latest_completed_turn_end_seq(rows: &[serde_json::Value]) -> Option<u64> {
    let ordered = sort_and_dedup_thread_rows(rows);
    let end_idx = ordered
        .iter()
        .rposition(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"))?;
    ordered[end_idx]
        .get("seq")
        .and_then(|v| v.as_u64())
        .filter(|&s| s > 0)
}

fn latest_nonfailed_turn_end_seq(rows: &[serde_json::Value]) -> Option<u64> {
    if rows.is_empty() {
        return None;
    }
    let ordered = sort_and_dedup_thread_rows(rows);
    let windows = partition_bb_turn_windows(&ordered);
    let &(ws, we) = windows.iter().rev().find(|&&(ws, we)| {
        ordered[ws..we]
            .iter()
            .any(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"))
    })?;
    let slice = &ordered[ws..we];
    if is_nonmirrorable_turn_window(slice) {
        return None;
    }
    let end_rel = slice
        .iter()
        .rposition(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"))?;
    Some(
        slice[end_rel]
            .get("seq")
            .and_then(|v| v.as_u64())
            .unwrap_or(0),
    )
}

fn mirrorable_turn_completions_in_order(
    rows: &[serde_json::Value],
    suppressed_starts: &BTreeSet<u64>,
    suppressed_ends: &BTreeSet<u64>,
) -> Vec<(u64, Option<u64>)> {
    if rows.is_empty() {
        return Vec::new();
    }
    let ordered = sort_and_dedup_thread_rows(rows);
    let windows = partition_bb_turn_windows(&ordered);
    let mut out = Vec::new();
    for (win_idx, &(ws, we)) in windows.iter().enumerate() {
        let slice = &ordered[ws..we];
        let Some(end_rel) = slice
            .iter()
            .rposition(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"))
        else {
            continue;
        };
        if is_turn_window_suppressed(slice, suppressed_starts, suppressed_ends) {
            continue;
        }
        let end_seq = slice[end_rel]
            .get("seq")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let next_start_at = windows[win_idx + 1..].iter().find_map(|&(nws, nwe)| {
            let nslice = &ordered[nws..nwe];
            let from = nslice
                .iter()
                .position(|r| {
                    matches!(
                        r.get("type").and_then(|v| v.as_str()),
                        Some("turn/started" | "client/turn/start")
                    )
                })
                .unwrap_or(0);
            nslice[from..]
                .iter()
                .filter_map(|r| r.get("createdAt").and_then(|v| v.as_u64()))
                .find(|&at| at > 0)
        });
        out.push((end_seq, next_start_at));
    }
    out
}

fn latest_completed_turn_missing_start_boundary(rows: &[serde_json::Value]) -> Option<u64> {
    if rows.is_empty() {
        return None;
    }
    let ordered = sort_and_dedup_thread_rows(rows);
    let windows = partition_bb_turn_windows(&ordered);
    let &(ws, we) = windows.iter().rev().find(|&&(ws, we)| {
        ordered[ws..we]
            .iter()
            .any(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"))
    })?;
    if ws > 0 {
        return None;
    }
    let slice = &ordered[ws..we];
    if is_nonmirrorable_turn_window(slice) {
        return None;
    }
    let end_rel = slice
        .iter()
        .rposition(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"))?;
    let has_start = slice[..=end_rel].iter().any(|r| {
        matches!(
            r.get("type").and_then(|v| v.as_str()),
            Some("turn/started" | "client/turn/start")
        )
    });
    if has_start {
        return None;
    }
    ordered
        .first()
        .and_then(|r| r.get("seq").and_then(|v| v.as_u64()))
        .filter(|&s| s > 1)
}

fn inspect_turn_window(turn_window: &[&serde_json::Value]) -> TurnMirrorCheck {
    let Some(end_idx) = turn_window
        .iter()
        .rposition(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"))
    else {
        return TurnMirrorCheck::Ignore;
    };
    if is_nonmirrorable_turn_window(turn_window) {
        return TurnMirrorCheck::Ignore;
    }
    let end_row = turn_window[end_idx];
    let body_window = &turn_window[..=end_idx];
    let turn_end_seq = end_row.get("seq").and_then(|v| v.as_u64()).unwrap_or(0);

    let mut turn_start_seqs = Vec::new();
    for r in body_window {
        if matches!(
            r.get("type").and_then(|v| v.as_str()),
            Some("turn/started" | "client/turn/start")
        ) && let Some(s) = r.get("seq").and_then(|v| v.as_u64()).filter(|&s| s > 0)
            && !turn_start_seqs.contains(&s)
        {
            turn_start_seqs.push(s);
        }
    }
    let start_idx = body_window.iter().position(|r| {
        matches!(
            r.get("type").and_then(|v| v.as_str()),
            Some("turn/started" | "client/turn/start")
        )
    });
    let (first_start_seq, turn_start_at, slice) = match start_idx {
        Some(idx) => {
            let seq = body_window[idx]
                .get("seq")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let at = body_window[idx]
                .get("createdAt")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            (Some(seq), at, &body_window[idx..])
        }
        None => (None, 0, body_window),
    };
    let turn_start_seq = turn_start_seqs.last().copied().or(first_start_seq);

    let turn_end_at = end_row
        .get("createdAt")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);

    for row in slice {
        if row.get("type").and_then(|v| v.as_str()) != Some("item/completed") {
            continue;
        }
        let item = row.get("data").and_then(|d| d.get("item"));
        let Some(item) = item else { continue };
        if item.get("type").and_then(|v| v.as_str()) != Some("toolCall") {
            continue;
        }
        let status = item
            .get("status")
            .and_then(|v| v.as_str())
            .unwrap_or("completed");
        if matches!(status, "failed" | "error" | "cancelled" | "canceled") {
            continue;
        }
        let tool = item
            .get("tool")
            .or_else(|| item.get("name"))
            .and_then(|v| v.as_str())
            .unwrap_or("");
        if matches!(tool, "rex_room_post" | "room_post") {
            let is_dm = item
                .get("arguments")
                .and_then(|a| a.get("room"))
                .and_then(|rm| rm.get("ref"))
                .and_then(|v| v.as_str())
                == Some("dm");
            if !is_dm {
                return TurnMirrorCheck::PostedViaTool {
                    turn_start_at,
                    turn_end_at,
                    turn_end_seq,
                };
            }
        }
    }

    let mut last_completed: Option<(u64, String)> = None;
    let mut trailing_deltas = String::new();
    let mut last_delta_seq = 0u64;
    for row in slice {
        let seq = row.get("seq").and_then(|v| v.as_u64()).unwrap_or(0);
        let ty = row.get("type").and_then(|v| v.as_str()).unwrap_or("");
        let data = row.get("data").unwrap_or(&serde_json::Value::Null);
        match ty {
            "item/agentMessage/delta" => {
                if let Some(d) = data.get("delta").and_then(|v| v.as_str())
                    && !d.is_empty()
                {
                    trailing_deltas.push_str(d);
                    last_delta_seq = seq;
                }
            }
            "item/completed" => {
                let item = data.get("item").unwrap_or(&serde_json::Value::Null);
                if item.get("type").and_then(|v| v.as_str()) == Some("agentMessage") {
                    trailing_deltas.clear();
                    if let Some(t) = item.get("text").and_then(|v| v.as_str())
                        && !t.trim().is_empty()
                    {
                        last_completed = Some((seq, t.to_owned()));
                    }
                }
            }
            _ => {}
        }
    }

    let text = if !trailing_deltas.trim().is_empty() {
        let _ = last_delta_seq;
        trailing_deltas
    } else if let Some((_, t)) = last_completed {
        t
    } else {
        return TurnMirrorCheck::Ignore;
    };

    let anchor = if turn_end_seq > 0 {
        format!("e{turn_end_seq}")
    } else if let Some(s) = turn_start_seq {
        format!("s{s}")
    } else {
        "e0".to_owned()
    };

    TurnMirrorCheck::Unposted(CompletedTurn {
        anchor,
        turn_start_seq,
        turn_start_seqs,
        turn_end_seq,
        turn_start_at,
        turn_end_at,
        text,
    })
}

fn classify_turn_legacy_mirror_idem(
    existing_idem: &IdemKey,
    wave: &WaveSlug,
    role: &RoleName,
    thread: &BbThreadId,
    turn: &CompletedTurn,
) -> Option<bool> {
    let mut candidates: Vec<Option<u64>> = turn.turn_start_seqs.iter().map(|&s| Some(s)).collect();
    if !candidates.contains(&turn.turn_start_seq) {
        candidates.push(turn.turn_start_seq);
    }
    if candidates.is_empty() {
        candidates.push(None);
    }
    let mut saw_ambiguous = false;
    for cand in candidates {
        match rex_wave_waves::classify_legacy_bb_mirror_idem(
            existing_idem,
            wave,
            role,
            thread,
            cand,
            turn.turn_end_seq,
        ) {
            Some(true) => return Some(true),
            Some(false) => saw_ambiguous = true,
            None => {}
        }
    }
    saw_ambiguous.then_some(false)
}

fn inspect_latest_completed_turn(rows: &[serde_json::Value]) -> TurnMirrorCheck {
    if rows.is_empty() {
        return TurnMirrorCheck::Ignore;
    }
    let ordered = sort_and_dedup_thread_rows(rows);
    let windows = partition_bb_turn_windows(&ordered);
    let Some(&(ws, we)) = windows.iter().rev().find(|&&(ws, we)| {
        ordered[ws..we]
            .iter()
            .any(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"))
    }) else {
        return TurnMirrorCheck::Ignore;
    };
    inspect_turn_window(&ordered[ws..we])
}

fn inspect_all_unposted_completed_turns(
    rows: &[serde_json::Value],
    through_end_seq: u64,
) -> Vec<(CompletedTurn, Option<u64>)> {
    let ordered = sort_and_dedup_thread_rows(rows);
    let windows = partition_bb_turn_windows(&ordered);
    let mut out = Vec::new();
    for (win_idx, &(ws, we)) in windows.iter().enumerate() {
        let slice = &ordered[ws..we];
        let Some(end_rel) = slice
            .iter()
            .rposition(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"))
        else {
            continue;
        };
        let seq = slice[end_rel]
            .get("seq")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        if through_end_seq > 0 && seq > through_end_seq {
            break;
        }
        if let TurnMirrorCheck::Unposted(turn) = inspect_turn_window(slice) {
            let next_seg_start_at = windows[win_idx + 1..].iter().find_map(|&(nws, nwe)| {
                ordered[nws..nwe]
                    .iter()
                    .filter_map(|r| r.get("createdAt").and_then(|v| v.as_u64()))
                    .find(|&at| at > 0)
            });
            out.push((turn, next_seg_start_at));
        }
    }
    out
}

struct WorkerRoomPost {
    at: UnixMs,
    body: String,
    idem: Option<IdemKey>,
    is_mirrored: bool,
}

fn reconcile_shared_legacy_mirror(
    wave: &WaveSlug,
    role: &RoleName,
    thread: &BbThreadId,
    turns: &[(CompletedTurn, Option<u64>)],
    posts: &[WorkerRoomPost],
    target_end_seq: u64,
) -> bool {
    let Some(target_idx) = turns
        .iter()
        .rposition(|(t, _)| t.turn_end_seq == target_end_seq)
    else {
        return false;
    };
    let mut turn_matched = vec![false; turns.len()];
    let mut post_used = vec![false; posts.len()];

    for (ti, (turn, next_start_at)) in turns.iter().enumerate() {
        let exact_end = rex_wave_waves::mirror_idem_key(wave, role, thread, &turn.anchor).ok();
        let mut exact_starts: Vec<IdemKey> = turn
            .turn_start_seqs
            .iter()
            .filter_map(|s| {
                rex_wave_waves::mirror_idem_key(wave, role, thread, &format!("s{s}")).ok()
            })
            .collect();
        if let Some(s) = turn.turn_start_seq
            && let Ok(k) = rex_wave_waves::mirror_idem_key(wave, role, thread, &format!("s{s}"))
            && !exact_starts.contains(&k)
        {
            exact_starts.push(k);
        }
        for (pi, post) in posts.iter().enumerate() {
            if post_used[pi] {
                continue;
            }
            let exact_idem_hit = post
                .idem
                .as_ref()
                .is_some_and(|id| Some(id) == exact_end.as_ref() || exact_starts.contains(id));
            let direct_hit = !post.is_mirrored
                && (turn.turn_start_at == 0 || post.at.0 >= turn.turn_start_at)
                && (turn.turn_end_at == 0 || post.at.0 <= turn.turn_end_at)
                && next_start_at.is_none_or(|ns| post.at.0 < ns);
            if exact_idem_hit || direct_hit {
                turn_matched[ti] = true;
                post_used[pi] = true;
                break;
            }
        }
    }
    if turn_matched[target_idx] {
        return true;
    }

    for (ti, (turn, _)) in turns.iter().enumerate() {
        if turn_matched[ti] {
            continue;
        }
        let trimmed = truncate_with_notice(&turn.text, 64 * 1024);
        let min_at = if turn.turn_start_at > 0 {
            turn.turn_start_at
        } else {
            turn.turn_end_at
        };
        for (pi, post) in posts.iter().enumerate() {
            if post_used[pi] || !post.is_mirrored {
                continue;
            }
            let Some(ref existing_idem) = post.idem else {
                continue;
            };
            if classify_turn_legacy_mirror_idem(existing_idem, wave, role, thread, turn)
                == Some(false)
                && post.body == trimmed
                && (min_at == 0 || post.at.0 >= min_at)
            {
                turn_matched[ti] = true;
                post_used[pi] = true;
                break;
            }
        }
    }
    turn_matched[target_idx]
}

#[cfg(test)]
fn extract_unposted_final_turn(rows: &[serde_json::Value]) -> Option<CompletedTurn> {
    match inspect_latest_completed_turn(rows) {
        TurnMirrorCheck::Unposted(turn) => Some(turn),
        TurnMirrorCheck::Ignore | TurnMirrorCheck::PostedViaTool { .. } => None,
    }
}

use rex_wave_waves::default_bb_data_dir;

fn is_bb_thread_id(thread: &BbThreadId) -> bool {
    thread.runner_kind() == RunnerKind::Bb
}

fn parse_project_rows(val: &serde_json::Value, out: &mut BTreeMap<BbProjectId, String>) {
    let arr = val
        .as_array()
        .or_else(|| val.get("projects").and_then(|v| v.as_array()));
    let Some(rows) = arr else { return };
    for row in rows {
        if let (Some(id_raw), Some(name_raw)) = (
            row.get("id").and_then(|v| v.as_str()),
            row.get("name").and_then(|v| v.as_str()),
        ) {
            let name = name_raw.trim();
            if !name.is_empty()
                && let Ok(id) = BbProjectId::parse(id_raw)
            {
                out.insert(id, name.to_owned());
            }
        }
    }
}

/// The largest BB `projects.json` cache read.
const MAX_PROJECT_CACHE_BYTES: u64 = 16 * 1024 * 1024;

pub fn load_bb_projects_from_dir(dir: &Path) -> BTreeMap<BbProjectId, String> {
    let mut map = BTreeMap::new();
    let json_cache = dir.join("projects.json");
    if let Ok(raw) = rex_wave_fs::read_regular_bounded(&json_cache, MAX_PROJECT_CACHE_BYTES)
        && let Ok(val) = serde_json::from_slice::<serde_json::Value>(&raw)
    {
        parse_project_rows(&val, &mut map);
    }

    let db_path = dir.join("bb.db");
    if db_path.is_file()
        && let Ok(output) = std::process::Command::new("sqlite3")
            .args([
                "-readonly",
                "-json",
                &format!("file:{}?mode=ro", db_path.display()),
                "SELECT id, name FROM projects",
            ])
            .output()
        && output.status.success()
        && let Ok(val) = serde_json::from_slice::<serde_json::Value>(&output.stdout)
    {
        parse_project_rows(&val, &mut map);
    }
    map
}

pub use rex_wave_runtime::BridgeBackend;

trait ErasedBackend: Send + Sync {
    fn call_as(&self, me: Principal, cmd: WireCommand) -> BoxFut<'_, Result<WireReply, ApiError>>;
    fn call_worker(
        &self,
        me: Principal,
        thread: Option<BbThreadId>,
        cmd: WireCommand,
    ) -> BoxFut<'_, Result<WireReply, ApiError>>;
    fn handles_worker_wait_parking(&self) -> bool;
    fn parked_scope(
        &self,
        worker: &Principal,
        wait: &rex_wave_api::read::Wait,
    ) -> Option<(Option<RoomId>, Seq)>;
}

impl<B: BridgeBackend> ErasedBackend for B {
    fn call_as(&self, me: Principal, cmd: WireCommand) -> BoxFut<'_, Result<WireReply, ApiError>> {
        let client = self.client(me);
        Box::pin(async move { client.call_wire(cmd).await })
    }
    fn call_worker(
        &self,
        me: Principal,
        thread: Option<BbThreadId>,
        cmd: WireCommand,
    ) -> BoxFut<'_, Result<WireReply, ApiError>> {
        let client = self.worker_client(me, thread);
        Box::pin(async move { client.call_wire(cmd).await })
    }
    fn handles_worker_wait_parking(&self) -> bool {
        BridgeBackend::handles_worker_wait_parking(self)
    }
    fn parked_scope(
        &self,
        worker: &Principal,
        wait: &rex_wave_api::read::Wait,
    ) -> Option<(Option<RoomId>, Seq)> {
        self.parked_room_and_since(worker, wait)
    }
}

#[derive(Clone, Debug)]
pub struct BridgeConfig {
    pub url: String,
    pub token: String,
}

#[derive(Clone, Debug)]
struct BbFailureTicket {
    id: u64,
    baseline_seq: u64,
    min_match_seq: u64,
    max_first_seq: Option<u64>,
    turns_started_after: usize,
    saved_in_journal: bool,
    saved_outcome_key: Option<String>,
    activity: Option<Activity>,
    host_seq: Option<u64>,
    needs_activity_commit: bool,
}

type PendingFailure = (Activity, Option<u64>, Option<u64>);
type PendingArchiveKey = (WaveSlug, RoleName, u32, BbThreadId);

fn format_bb_ticket_key(
    id: u64,
    baseline_seq: u64,
    min_match_seq: u64,
    max_first_seq: Option<u64>,
) -> String {
    if let Some(mf) = max_first_seq.filter(|&n| n > 0) {
        format!("ft:{id}:{baseline_seq}:{min_match_seq}:{mf}")
    } else if min_match_seq > 0 {
        format!("ft:{id}:{baseline_seq}:{min_match_seq}")
    } else {
        format!("ft:{id}:{baseline_seq}")
    }
}

fn parse_bb_ticket_key(key: &str) -> Option<(u64, u64, u64, Option<u64>)> {
    let rest = key.strip_prefix("ft:")?;
    let mut parts = rest.split(':');
    let id = parts.next()?.parse::<u64>().ok().filter(|&n| n > 0)?;
    let base_str = parts.next()?;
    let min_match = match parts.next() {
        Some(m) => m.parse::<u64>().ok()?,
        None => 0,
    };
    let max_first = match parts.next() {
        Some(mf) => Some(mf.parse::<u64>().ok().filter(|&n| n > 0)?),
        None => None,
    };
    if parts.next().is_some() {
        return None;
    }
    if base_str == "any" {
        Some((id, 0, min_match, max_first))
    } else {
        let base = base_str.parse::<u64>().ok()?;
        Some((id, base, min_match, max_first))
    }
}

fn parse_bb_ticket_resolved_key(key: &str) -> Option<(u64, u64)> {
    let rest = key.strip_prefix("fr:")?;
    let (id_str, seq_str) = rest.split_once(':')?;
    let id = id_str.parse::<u64>().ok().filter(|&n| n > 0)?;
    let seq = seq_str.parse::<u64>().ok()?;
    Some((id, seq))
}

fn format_bb_failure_outcome_key(tag: &str, act: &Activity) -> Option<String> {
    match act {
        Activity::Refused { reason } => {
            let clean: String = reason.chars().take(512).collect();
            Some(format!("fp:{tag}:{clean}"))
        }
        Activity::Errored { error } => {
            let clean: String = error.chars().take(512).collect();
            Some(format!("fe:{tag}:{clean}"))
        }
        _ => None,
    }
}

fn parse_bb_failure_outcome_key(key: &str) -> Option<(&str, Activity)> {
    if let Some(rest) = key.strip_prefix("fp:") {
        let (tag, reason) = rest.split_once(':')?;
        return Some((
            tag,
            Activity::Refused {
                reason: reason.to_owned(),
            },
        ));
    }
    if let Some(rest) = key.strip_prefix("fe:") {
        let (tag, error) = rest.split_once(':')?;
        return Some((
            tag,
            Activity::Errored {
                error: error.to_owned(),
            },
        ));
    }
    None
}

fn format_bb_segment_keys(
    start_seqs: &[u64],
    end_seq: Option<u64>,
    floor_seq: Option<u64>,
    failure: Option<&Activity>,
    consume_turn_started: bool,
) -> Vec<String> {
    let mut keys = Vec::new();
    for &s in start_seqs {
        if s > 0 {
            keys.push(format!("s{s}"));
        }
    }
    if let Some(e) = end_seq.filter(|&e| e > 0) {
        keys.push(format!("e{e}"));
    }
    if let Some(f) = floor_seq {
        keys.push(format!("f{f}"));
    }
    let tag_seq = floor_seq.or(end_seq).unwrap_or(0);
    if consume_turn_started {
        keys.push(format!("fa:s:{tag_seq}"));
    }
    if let Some(act) = failure
        && let Some(fk) = format_bb_failure_outcome_key(&format!("s{tag_seq}"), act)
    {
        keys.push(fk);
    }
    keys
}

#[derive(Clone, Debug, Default)]
struct HydratedSuppressionData {
    starts: BTreeSet<u64>,
    ends: BTreeSet<u64>,
    anchored_floor: Option<u64>,
    max_mirrored_end: u64,
    max_settled_seq: u64,
    last_activity_host_seq: u64,
    last_idle_host_seq: u64,
    hydrated_activity: Option<Activity>,
    turn_started_since_anchor: bool,
    idle_seen_since_anchor: bool,
    consumed_anchor_seqs: BTreeSet<u64>,
    last_consumed_anchor_seq: u64,
    max_idle_boundary_ticket_id: u64,
    unsaved_failure: Option<PendingFailure>,
    max_ticket_id: u64,
    resolved_ticket_ids: BTreeSet<u64>,
    open_tickets: Vec<BbFailureTicket>,
}

#[derive(Clone, Debug)]
struct FlushedSuppressionState {
    starts: BTreeSet<u64>,
    ends: BTreeSet<u64>,
    unsaved_failure: Option<PendingFailure>,
    anchored_failure_floor: Option<u64>,
    turn_started_since_anchor: bool,
    open_tickets: Vec<BbFailureTicket>,
}

fn merge_ticket_bounds(
    existing_min_match: u64,
    existing_max_first: Option<u64>,
    incoming_min_match: u64,
    incoming_max_first: Option<u64>,
) -> (u64, Option<u64>) {
    let merged_min = existing_min_match.max(incoming_min_match);
    if merged_min > 0 {
        (merged_min, None)
    } else {
        let merged_max_first = match (existing_max_first, incoming_max_first) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        (0, merged_max_first)
    }
}

#[derive(Clone, Debug)]
struct TrackedWorker {
    attempt: u32,
    thread: Option<BbThreadId>,
    pre_spawn_workers: BTreeMap<BbThreadId, Box<TrackedWorker>>,
    foreign_bound: bool,
    retiring_or_terminal: bool,
    live: bool,
    activity: Activity,
    pending_interaction: Option<PendingInteraction>,
    last_seq: Option<u64>,
    feed_seq: Option<u64>,
    pending_mirror_since: Option<u64>,
    mirror_room_watermark: Seq,
    last_mirrored_end_seq: u64,
    last_settled_turn_seq: u64,
    last_mirrored_anchor: Option<String>,
    claimed_direct_posts: BTreeSet<Seq>,
    suppressed_start_seqs: BTreeSet<u64>,
    suppressed_end_seqs: BTreeSet<u64>,
    unsaved_suppressed_starts: BTreeSet<u64>,
    unsaved_suppressed_ends: BTreeSet<u64>,
    unsaved_floor: Option<u64>,
    unsaved_consumed_anchors: BTreeSet<u64>,
    unsaved_idle_anchor: Option<u64>,
    unsaved_idle_ticket_id: Option<u64>,
    unsaved_failure: Option<PendingFailure>,
    last_activity_host_seq: u64,
    last_idle_host_seq: u64,
    anchored_failure_floor: Option<u64>,
    turn_started_since_anchor: bool,
    idle_seen_since_anchor: bool,
    consumed_anchor_seqs: BTreeSet<u64>,
    last_consumed_anchor_seq: u64,
    max_idle_boundary_ticket_id: u64,
    next_ticket_id: u64,
    resolved_ticket_ids: BTreeSet<u64>,
    open_tickets: Vec<BbFailureTicket>,
    hydrated_suppressions: bool,
}

impl TrackedWorker {
    fn new_empty(attempt: u32, thread: Option<BbThreadId>, live: bool, activity: Activity) -> Self {
        let pending_interaction = match &activity {
            Activity::Blocked { interaction } => Some(interaction.clone()),
            _ => None,
        };
        TrackedWorker {
            attempt,
            thread,
            pre_spawn_workers: BTreeMap::new(),
            foreign_bound: false,
            retiring_or_terminal: false,
            live,
            activity,
            pending_interaction,
            last_seq: None,
            feed_seq: None,
            pending_mirror_since: None,
            mirror_room_watermark: Seq::ORIGIN,
            last_mirrored_end_seq: 0,
            last_settled_turn_seq: 0,
            last_mirrored_anchor: None,
            claimed_direct_posts: BTreeSet::new(),
            suppressed_start_seqs: BTreeSet::new(),
            suppressed_end_seqs: BTreeSet::new(),
            unsaved_suppressed_starts: BTreeSet::new(),
            unsaved_suppressed_ends: BTreeSet::new(),
            unsaved_floor: None,
            unsaved_consumed_anchors: BTreeSet::new(),
            unsaved_idle_anchor: None,
            unsaved_idle_ticket_id: None,
            unsaved_failure: None,
            last_activity_host_seq: 0,
            last_idle_host_seq: 0,
            anchored_failure_floor: None,
            turn_started_since_anchor: false,
            idle_seen_since_anchor: false,
            consumed_anchor_seqs: BTreeSet::new(),
            last_consumed_anchor_seq: 0,
            max_idle_boundary_ticket_id: 0,
            next_ticket_id: 1,
            resolved_ticket_ids: BTreeSet::new(),
            open_tickets: Vec::new(),
            hydrated_suppressions: false,
        }
    }

    fn get_for_thread(&self, thread: &BbThreadId) -> Option<&TrackedWorker> {
        if self.foreign_bound {
            return None;
        }
        if let Some(ref cur_th) = self.thread {
            (cur_th == thread).then_some(self)
        } else {
            self.pre_spawn_workers.get(thread).map(Box::as_ref)
        }
    }

    fn mut_for_thread_or_pre_spawn(&mut self, thread: &BbThreadId) -> Option<&mut TrackedWorker> {
        if self.foreign_bound {
            return None;
        }
        if self.thread.is_some() {
            if self.thread.as_ref() == Some(thread) {
                Some(self)
            } else {
                None
            }
        } else if is_bb_thread_id(thread) {
            let attempt = self.attempt;
            Some(
                self.pre_spawn_workers
                    .entry(thread.clone())
                    .or_insert_with(|| {
                        Box::new(TrackedWorker::new_empty(
                            attempt,
                            Some(thread.clone()),
                            false,
                            Activity::Working,
                        ))
                    })
                    .as_mut(),
            )
        } else {
            None
        }
    }

    fn promote_or_bind_thread(&mut self, attempt: u32, thread: BbThreadId, live: bool) {
        if self.thread.as_ref() == Some(&thread) {
            self.pre_spawn_workers.clear();
            self.attempt = attempt;
            self.foreign_bound = false;
            self.live = live;
            return;
        }
        if self.thread.is_none()
            && let Some(mut pre) = self.pre_spawn_workers.remove(&thread)
        {
            pre.attempt = attempt;
            pre.thread = Some(thread);
            pre.pre_spawn_workers.clear();
            pre.foreign_bound = false;
            pre.retiring_or_terminal = !live;
            pre.live = live;
            *self = *pre;
            return;
        }
        self.reset_for_new_thread();
        self.attempt = attempt;
        self.thread = Some(thread);
        self.foreign_bound = false;
        self.retiring_or_terminal = !live;
        self.live = live;
    }

    fn reset_for_new_thread(&mut self) {
        self.pre_spawn_workers.clear();
        self.last_seq = None;
        self.feed_seq = None;
        self.pending_mirror_since = None;
        self.mirror_room_watermark = Seq::ORIGIN;
        self.last_mirrored_end_seq = 0;
        self.last_settled_turn_seq = 0;
        self.last_mirrored_anchor = None;
        self.claimed_direct_posts.clear();
        self.suppressed_start_seqs.clear();
        self.suppressed_end_seqs.clear();
        self.unsaved_suppressed_starts.clear();
        self.unsaved_suppressed_ends.clear();
        self.unsaved_floor = None;
        self.unsaved_consumed_anchors.clear();
        self.unsaved_idle_anchor = None;
        self.unsaved_idle_ticket_id = None;
        self.unsaved_failure = None;
        self.last_activity_host_seq = 0;
        self.last_idle_host_seq = 0;
        self.anchored_failure_floor = None;
        self.turn_started_since_anchor = false;
        self.idle_seen_since_anchor = false;
        self.consumed_anchor_seqs.clear();
        self.last_consumed_anchor_seq = 0;
        self.max_idle_boundary_ticket_id = 0;
        self.next_ticket_id = 1;
        self.resolved_ticket_ids.clear();
        self.open_tickets.clear();
        self.hydrated_suppressions = false;
    }

    fn settled_seq_floor(&self) -> Option<u64> {
        let max_settled = [
            self.last_mirrored_end_seq,
            self.last_settled_turn_seq,
            self.anchored_failure_floor.unwrap_or(0),
            self.unsaved_floor.unwrap_or(0),
            self.suppressed_end_seqs.last().copied().unwrap_or(0),
            self.unsaved_suppressed_ends.last().copied().unwrap_or(0),
            self.suppressed_start_seqs.last().copied().unwrap_or(0),
            self.unsaved_suppressed_starts.last().copied().unwrap_or(0),
        ]
        .into_iter()
        .max()
        .unwrap_or(0);
        (max_settled > 0).then_some(max_settled)
    }

    fn fold_suppression_keys_with_seq(&mut self, keys: &[String], host_seq: Option<u64>) {
        for k in keys {
            self.fold_suppression_key_with_seq(k, host_seq);
        }
    }

    #[cfg(test)]
    fn fold_suppression_key(&mut self, k: &str) {
        self.fold_suppression_key_with_seq(k, None);
    }

    fn fold_suppression_key_with_seq(&mut self, k: &str, host_seq: Option<u64>) {
        let clean_hseq = host_seq.filter(|&s| s > 0);
        let stale_hseq = clean_hseq
            .is_some_and(|s| s <= self.last_activity_host_seq || s <= self.last_idle_host_seq);
        if let Some((id, base, min_match, max_first)) = parse_bb_ticket_key(k) {
            if id >= self.next_ticket_id {
                self.next_ticket_id = id + 1;
            }
            if !self.resolved_ticket_ids.contains(&id) {
                let boundary_crossed = id <= self.max_idle_boundary_ticket_id;
                if let Some(existing) = self.open_tickets.iter_mut().find(|t| t.id == id) {
                    let prev_shape = (
                        existing.baseline_seq,
                        existing.min_match_seq,
                        existing.max_first_seq,
                    );
                    let merged_base = existing.baseline_seq.max(base);
                    let (merged_min, merged_max_first) = merge_ticket_bounds(
                        existing.min_match_seq,
                        existing.max_first_seq,
                        min_match,
                        max_first,
                    );
                    let merged_shape = (merged_base, merged_min, merged_max_first);
                    let incoming_shape = (base, min_match, max_first);
                    existing.saved_in_journal = (existing.saved_in_journal
                        && prev_shape == merged_shape)
                        || incoming_shape == merged_shape;
                    existing.baseline_seq = merged_base;
                    existing.min_match_seq = merged_min;
                    existing.max_first_seq = merged_max_first;
                    if let Some(hs) = clean_hseq {
                        existing.host_seq = Some(existing.host_seq.map_or(hs, |p| p.max(hs)));
                    }
                    if boundary_crossed {
                        existing.turns_started_after = existing.turns_started_after.max(1);
                    }
                } else {
                    if !boundary_crossed && !stale_hseq {
                        self.turn_started_since_anchor = false;
                        self.idle_seen_since_anchor = false;
                        self.unsaved_idle_anchor = None;
                        self.unsaved_idle_ticket_id = None;
                    }
                    self.open_tickets.push(BbFailureTicket {
                        id,
                        baseline_seq: base,
                        min_match_seq: min_match,
                        max_first_seq: max_first,
                        turns_started_after: usize::from(boundary_crossed),
                        saved_in_journal: true,
                        saved_outcome_key: None,
                        activity: None,
                        host_seq: clean_hseq,
                        needs_activity_commit: false,
                    });
                    self.open_tickets.sort_by_key(|t| t.id);
                }
            }
        } else if let Some((id, res_seq)) = parse_bb_ticket_resolved_key(k) {
            if id >= self.next_ticket_id {
                self.next_ticket_id = id + 1;
            }
            for t in &self.open_tickets {
                if t.id == id
                    && t.needs_activity_commit
                    && let Some(ref act) = t.activity
                {
                    let preserve_refusal =
                        matches!(self.unsaved_failure, Some((Activity::Refused { .. }, _, _)))
                            && matches!(act, Activity::Errored { .. });
                    if !preserve_refusal {
                        let merged_seq = Some(
                            self.unsaved_failure
                                .as_ref()
                                .and_then(|(_, s, _)| *s)
                                .map_or(res_seq, |a| a.max(res_seq)),
                        );
                        let merged_hseq = t
                            .host_seq
                            .or_else(|| self.unsaved_failure.as_ref().and_then(|(_, _, hs)| *hs));
                        self.unsaved_failure = Some((act.clone(), merged_seq, merged_hseq));
                    }
                }
            }
            self.resolved_ticket_ids.insert(id);
            self.open_tickets.retain(|t| t.id != id);
            if self.unsaved_idle_ticket_id == Some(id) && self.open_tickets.is_empty() {
                self.unsaved_idle_ticket_id = None;
            }
            self.anchored_failure_floor = Some(
                self.anchored_failure_floor
                    .map_or(res_seq, |a| a.max(res_seq)),
            );
            for rem in &mut self.open_tickets {
                if rem.id > id {
                    rem.baseline_seq = rem.baseline_seq.max(res_seq);
                }
            }
        } else if let Some(seq) = k.strip_prefix("fa:s:").and_then(|n| n.parse::<u64>().ok()) {
            self.unsaved_consumed_anchors.remove(&seq);
            if self.consumed_anchor_seqs.insert(seq) {
                self.last_consumed_anchor_seq = self.last_consumed_anchor_seq.max(seq);
                self.turn_started_since_anchor = false;
                self.idle_seen_since_anchor = false;
                self.unsaved_idle_anchor = None;
            }
        } else if let Some(tid) = k
            .strip_prefix("fi:t")
            .and_then(|n| n.parse::<u64>().ok())
            .filter(|&n| n > 0)
        {
            self.max_idle_boundary_ticket_id = self.max_idle_boundary_ticket_id.max(tid);
            for u in &mut self.open_tickets {
                if u.id <= tid {
                    u.turns_started_after = u.turns_started_after.max(1);
                }
            }
            if self.unsaved_idle_ticket_id.is_some_and(|u| u <= tid) {
                self.unsaved_idle_ticket_id = None;
            }
        } else if let Some(seq) = k.strip_prefix("fi:").and_then(|n| n.parse::<u64>().ok()) {
            if seq >= self.last_consumed_anchor_seq {
                self.idle_seen_since_anchor = true;
            }
            if self.unsaved_idle_anchor.is_some_and(|u| u <= seq) {
                self.unsaved_idle_anchor = None;
            }
        } else if let Some((tag, act)) = parse_bb_failure_outcome_key(k) {
            if let Some(tid) = tag
                .strip_prefix('t')
                .and_then(|n| n.parse::<u64>().ok())
                .filter(|&n| n > 0)
            {
                if let Some(existing) = self.open_tickets.iter_mut().find(|t| t.id == tid) {
                    let preserve_refusal =
                        matches!(existing.activity, Some(Activity::Refused { .. }))
                            && matches!(act, Activity::Errored { .. });
                    if !preserve_refusal {
                        existing.activity = Some(act);
                        existing.saved_outcome_key = Some(k.to_owned());
                        if let Some(hs) = clean_hseq {
                            existing.host_seq = Some(existing.host_seq.map_or(hs, |p| p.max(hs)));
                        }
                    } else if existing.host_seq.is_none() {
                        existing.host_seq = clean_hseq;
                    }
                    if !stale_hseq {
                        existing.needs_activity_commit = true;
                    }
                }
            } else if !stale_hseq {
                let fseq = tag
                    .strip_prefix('s')
                    .and_then(|n| n.parse::<u64>().ok())
                    .or(self.anchored_failure_floor);
                let preserve_refusal =
                    matches!(self.unsaved_failure, Some((Activity::Refused { .. }, _, _)))
                        && matches!(act, Activity::Errored { .. });
                if !preserve_refusal {
                    let prev_hs = self.unsaved_failure.as_ref().and_then(|(_, _, hs)| *hs);
                    self.unsaved_failure = Some((act, fseq, clean_hseq.or(prev_hs)));
                }
            }
        } else if let Some(f) = k.strip_prefix('f').and_then(|n| n.parse::<u64>().ok()) {
            if self.unsaved_floor.is_some_and(|uf| uf <= f) {
                self.unsaved_floor = None;
            }
            self.anchored_failure_floor = Some(self.anchored_failure_floor.map_or(f, |a| a.max(f)));
        } else if let Some(s) = k
            .strip_prefix('s')
            .and_then(|n| n.parse::<u64>().ok())
            .filter(|&n| n > 0)
        {
            self.unsaved_suppressed_starts.remove(&s);
            self.suppressed_start_seqs.insert(s);
        } else if let Some(e) = k
            .strip_prefix('e')
            .and_then(|n| n.parse::<u64>().ok())
            .filter(|&n| n > 0)
        {
            self.unsaved_suppressed_ends.remove(&e);
            self.suppressed_end_seqs.insert(e);
        }
    }

    fn allocate_or_merge_ticket(
        &mut self,
        bounds: (Option<u64>, u64, Option<u64>),
        activity: Activity,
        host_seq: Option<u64>,
        needs_activity_commit: bool,
    ) -> ((u64, u64, u64, Option<u64>), bool, bool) {
        let (baseline_override, min_match_seq, max_first_seq) = bounds;
        self.turn_started_since_anchor = false;
        self.idle_seen_since_anchor = false;
        self.unsaved_idle_anchor = None;
        self.unsaved_idle_ticket_id = None;
        let computed_base =
            baseline_override.unwrap_or_else(|| self.settled_seq_floor().unwrap_or(0));
        if let Some(last) = self.open_tickets.last_mut()
            && last.turns_started_after == 0
        {
            let prev_shape = (last.min_match_seq, last.max_first_seq);
            last.baseline_seq = last.baseline_seq.max(computed_base);
            let (merged_min, merged_max_first) = merge_ticket_bounds(
                last.min_match_seq,
                last.max_first_seq,
                min_match_seq,
                max_first_seq,
            );
            last.min_match_seq = merged_min;
            last.max_first_seq = merged_max_first;
            let preserve_refusal = matches!(last.activity, Some(Activity::Refused { .. }))
                && matches!(activity, Activity::Errored { .. });
            if !preserve_refusal {
                last.activity = Some(activity);
                if host_seq.is_some() {
                    last.host_seq = host_seq;
                }
            } else if last.host_seq.is_none() {
                last.host_seq = host_seq;
            }
            last.needs_activity_commit |= needs_activity_commit;
            let desired_outcome = last
                .activity
                .as_ref()
                .and_then(|a| format_bb_failure_outcome_key(&format!("t{}", last.id), a));
            let outcome_saved =
                desired_outcome.is_none() || last.saved_outcome_key == desired_outcome;
            let ticket_saved =
                last.saved_in_journal && (last.min_match_seq, last.max_first_seq) == prev_shape;
            if !ticket_saved {
                last.saved_in_journal = false;
            }
            let fallback = self.last_mirrored_end_seq.saturating_add(1);
            self.pending_mirror_since = Some(
                self.pending_mirror_since
                    .map_or(fallback, |prev| prev.min(fallback)),
            );
            return (
                (
                    last.id,
                    last.baseline_seq,
                    last.min_match_seq,
                    last.max_first_seq,
                ),
                ticket_saved,
                outcome_saved,
            );
        }
        let id = self.next_ticket_id;
        self.next_ticket_id = self.next_ticket_id.saturating_add(1);
        self.open_tickets.push(BbFailureTicket {
            id,
            baseline_seq: computed_base,
            min_match_seq,
            max_first_seq,
            turns_started_after: 0,
            saved_in_journal: false,
            saved_outcome_key: None,
            activity: Some(activity),
            host_seq,
            needs_activity_commit,
        });
        let fallback = self.last_mirrored_end_seq.saturating_add(1);
        self.pending_mirror_since = Some(
            self.pending_mirror_since
                .map_or(fallback, |prev| prev.min(fallback)),
        );
        (
            (id, computed_base, min_match_seq, max_first_seq),
            false,
            false,
        )
    }
}

type MirrorStateReply = (Seq, bool, bool, BTreeSet<Seq>);
type FailureBaselineReply = (Option<u64>, Option<u64>, bool, bool, bool);

#[derive(Clone, Debug, Default)]
struct PendingUnsavedReply {
    starts: BTreeSet<u64>,
    ends: BTreeSet<u64>,
    floor: Option<u64>,
    consumed_anchors: BTreeSet<u64>,
    idle_anchor: Option<u64>,
    idle_ticket_id: Option<u64>,
    failure: Option<PendingFailure>,
    anchored_failure_floor: Option<u64>,
    turn_started_since_anchor: bool,
    open_tickets: Vec<BbFailureTicket>,
    hydrated: bool,
}

type LiveWorkerSnapshot = (
    WaveSlug,
    RoleName,
    u32,
    BbThreadId,
    Activity,
    Option<u64>,
    Option<u64>,
    u64,
    BTreeSet<u64>,
    BTreeSet<u64>,
);

type MirrorCursorSnapshot = (
    Option<u64>,
    Option<u64>,
    u64,
    bool,
    BTreeSet<u64>,
    BTreeSet<u64>,
);

type TicketShape = (u64, u64, u64, Option<u64>);

enum OwnerMsg {
    Connected {
        tx: mpsc::UnboundedSender<protocol::Down>,
        reply: oneshot::Sender<u64>,
    },
    Disconnected {
        conn_id: u64,
    },
    WaitConnected {
        reply: oneshot::Sender<()>,
    },
    Rpc {
        down: protocol::Down,
        started: oneshot::Sender<
            Result<(u64, oneshot::Receiver<Result<serde_json::Value, HostError>>), HostError>,
        >,
    },
    CancelRpc {
        req_id: u64,
    },
    Fire {
        down: protocol::Down,
        reply: oneshot::Sender<Result<(), HostError>>,
    },
    Result {
        req_id: u64,
        ok: bool,
        value: serde_json::Value,
    },
    BindThread {
        wave: WaveSlug,
        role: RoleName,
        attempt: u32,
        thread: BbThreadId,
    },
    FoldWave {
        wave: WaveSlug,
        event: WaveEvent,
    },
    LookupByThread {
        thread: BbThreadId,
        reply: oneshot::Sender<Option<(WaveSlug, RoleName, u32)>>,
    },
    LookupByRole {
        wave: WaveSlug,
        role: RoleName,
        reply: oneshot::Sender<Option<TrackedWorker>>,
    },
    ListLiveWorkers {
        reply: oneshot::Sender<Vec<LiveWorkerSnapshot>>,
    },
    WorkerMirrorCursor {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        reply: oneshot::Sender<MirrorCursorSnapshot>,
    },
    SuppressTurn {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        start_seqs: Vec<u64>,
        end_seq: Option<u64>,
        floor_seq: Option<u64>,
        consume_turn_started: bool,
    },
    QueueUnsavedSuppressions {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        start_seqs: Vec<u64>,
        end_seq: Option<u64>,
        floor_seq: Option<u64>,
        failure: Option<PendingFailure>,
        consume_turn_started: bool,
    },
    PendingUnsavedSuppressions {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        reply: oneshot::Sender<PendingUnsavedReply>,
    },
    AllocateOrMergeTicket {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        bounds: (Option<u64>, u64, Option<u64>),
        activity: Activity,
        host_seq: Option<u64>,
        needs_activity_commit: bool,
        reply: oneshot::Sender<(TicketShape, bool, bool)>,
    },
    MarkTicketSaved {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        ids: Vec<u64>,
        outcome_keys: Vec<(u64, String)>,
    },
    ResolveTicket {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        id: u64,
        start_seqs: Vec<u64>,
        end_seq: Option<u64>,
        resolved_max_seq: u64,
        promote_unsaved_activity: Option<(Activity, Option<u64>)>,
    },
    MarkTicketActivityCommitted {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
    },
    NoteTurnStartedAfterFailure {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
    },
    NoteIdleWhileAnchored {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        floor_seq: Option<u64>,
        ticket_id: Option<u64>,
        saved: bool,
        reply: Option<oneshot::Sender<Option<String>>>,
    },
    LookupFailureBaseline {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        reply: oneshot::Sender<FailureBaselineReply>,
    },
    ClearUnsavedFailure {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        settled_seq: Option<u64>,
    },
    HydrationStatus {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        reply: oneshot::Sender<Option<(BTreeSet<u64>, BTreeSet<u64>)>>,
    },
    ApplyHydratedSuppressions {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        hydrated: HydratedSuppressionData,
        reply: oneshot::Sender<(BTreeSet<u64>, BTreeSet<u64>)>,
    },
    AdvanceSeq {
        thread: BbThreadId,
        seq: u64,
    },
    AdvanceFeedSeq {
        thread: BbThreadId,
        seq: u64,
    },
    SetPendingMirror {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        since_end_seq: Option<u64>,
        mark_unknown_dirty: bool,
    },
    ThreadEvents {
        thread: BbThreadId,
        sequence: u64,
    },
    WatchOpen {
        thread: BbThreadId,
        after_seq: Option<u64>,
        reply: oneshot::Sender<(u64, mpsc::UnboundedReceiver<u64>)>,
    },
    WatchClose {
        thread: BbThreadId,
        lease_id: u64,
    },
    MirrorState {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        end_seq: u64,
        anchor: String,
        reply: oneshot::Sender<MirrorStateReply>,
    },
    AdvanceMirrorWatermark {
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        seq: Seq,
        end_seq: Option<u64>,
        anchor: Option<String>,
        claimed_seqs: Vec<Seq>,
        clear_pending: bool,
    },
}

struct BridgeOwner {
    conn_id: u64,
    tx_down: Option<mpsc::UnboundedSender<protocol::Down>>,
    conn_waiters: Vec<oneshot::Sender<()>>,
    next_req_id: u64,
    next_lease_id: u64,
    pending: HashMap<u64, oneshot::Sender<Result<serde_json::Value, HostError>>>,
    workers_by_role: HashMap<(WaveSlug, RoleName), TrackedWorker>,
    role_by_thread: HashMap<BbThreadId, (WaveSlug, RoleName)>,
    watchers: HashMap<BbThreadId, Vec<(u64, mpsc::UnboundedSender<u64>)>>,
}

impl BridgeOwner {
    fn spawn() -> mpsc::UnboundedSender<OwnerMsg> {
        let (tx, rx) = mpsc::unbounded_channel();
        let owner = BridgeOwner {
            conn_id: 0,
            tx_down: None,
            conn_waiters: Vec::new(),
            next_req_id: 0,
            next_lease_id: 0,
            pending: HashMap::new(),
            workers_by_role: HashMap::new(),
            role_by_thread: HashMap::new(),
            watchers: HashMap::new(),
        };
        tokio::spawn(owner.run(rx));
        tx
    }

    async fn run(mut self, mut rx: mpsc::UnboundedReceiver<OwnerMsg>) {
        while let Some(msg) = rx.recv().await {
            match msg {
                OwnerMsg::Connected { tx, reply } => {
                    self.conn_id += 1;
                    let id = self.conn_id;
                    for (thread, subs) in &mut self.watchers {
                        subs.retain(|(_, s)| !s.is_closed());
                        if !subs.is_empty() {
                            let after_seq = self
                                .role_by_thread
                                .get(thread)
                                .and_then(|k| self.workers_by_role.get(k))
                                .and_then(|w| w.feed_seq.or(w.last_seq));
                            let _ = tx.send(protocol::Down::WatchThread {
                                thread_id: thread.to_string(),
                                after_seq,
                            });
                        }
                    }
                    self.watchers.retain(|_, subs| !subs.is_empty());
                    self.tx_down = Some(tx);
                    let _ = reply.send(id);
                    for w in self.conn_waiters.drain(..) {
                        let _ = w.send(());
                    }
                }
                OwnerMsg::Disconnected { conn_id } => {
                    if self.conn_id == conn_id {
                        self.tx_down = None;
                        for (_, waiter) in self.pending.drain() {
                            let _ = waiter
                                .send(Err(HostError::Unreachable("BB bridge disconnected".into())));
                        }
                    }
                }
                OwnerMsg::WaitConnected { reply } => {
                    if self.tx_down.is_some() {
                        let _ = reply.send(());
                    } else {
                        self.conn_waiters.push(reply);
                    }
                }
                OwnerMsg::Rpc { down, started } => {
                    let Some(tx) = &self.tx_down else {
                        let _ = started.send(Err(HostError::Unreachable(
                            "BB bridge is not connected".into(),
                        )));
                        continue;
                    };
                    self.next_req_id += 1;
                    let id = self.next_req_id;
                    let tagged = down.with_req_id(id);
                    if tx.send(tagged).is_err() {
                        self.tx_down = None;
                        let _ = started.send(Err(HostError::Unreachable(
                            "BB bridge write channel closed".into(),
                        )));
                    } else {
                        let (res_tx, res_rx) = oneshot::channel();
                        self.pending.insert(id, res_tx);
                        let _ = started.send(Ok((id, res_rx)));
                    }
                }
                OwnerMsg::CancelRpc { req_id } => {
                    self.pending.remove(&req_id);
                }
                OwnerMsg::Fire { down, reply } => {
                    let res = match &self.tx_down {
                        Some(tx) => tx.send(down).map_err(|_| {
                            HostError::Unreachable("BB bridge write channel closed".into())
                        }),
                        None => Err(HostError::Unreachable("BB bridge is not connected".into())),
                    };
                    let _ = reply.send(res);
                }
                OwnerMsg::Result { req_id, ok, value } => {
                    if let Some(waiter) = self.pending.remove(&req_id) {
                        if ok {
                            let _ = waiter.send(Ok(value));
                        } else {
                            let msg = value
                                .as_str()
                                .map(str::to_owned)
                                .unwrap_or_else(|| value.to_string());
                            let _ = waiter.send(Err(HostError::Rejected(msg)));
                        }
                    }
                }
                OwnerMsg::BindThread {
                    wave,
                    role,
                    attempt,
                    thread,
                } => {
                    if !is_bb_thread_id(&thread) {
                        continue;
                    }
                    if let Some(prev) = self.workers_by_role.get(&(wave.clone(), role.clone())) {
                        if attempt < prev.attempt {
                            continue;
                        }
                        if attempt == prev.attempt && (prev.foreign_bound || prev.thread.is_some())
                        {
                            continue;
                        }
                        if let Some(ref prev_th) = prev.thread
                            && prev_th != &thread
                        {
                            self.role_by_thread.remove(prev_th);
                        }
                    }
                    self.role_by_thread
                        .insert(thread.clone(), (wave.clone(), role.clone()));
                    let entry = self.workers_by_role.entry((wave, role)).or_insert_with(|| {
                        TrackedWorker::new_empty(
                            attempt,
                            Some(thread.clone()),
                            true,
                            Activity::Working,
                        )
                    });
                    let was_retiring = entry.retiring_or_terminal && entry.attempt == attempt;
                    entry.promote_or_bind_thread(attempt, thread, !was_retiring);
                }
                OwnerMsg::FoldWave { wave, event } => {
                    self.fold_wave(wave, event);
                }
                OwnerMsg::LookupByThread { thread, reply } => {
                    let out = self.role_by_thread.get(&thread).and_then(|(w, r)| {
                        let rec = self.workers_by_role.get(&(w.clone(), r.clone()))?;
                        (rec.live && !rec.foreign_bound && rec.thread.as_ref() == Some(&thread))
                            .then(|| (w.clone(), r.clone(), rec.attempt))
                    });
                    let _ = reply.send(out);
                }
                OwnerMsg::LookupByRole { wave, role, reply } => {
                    let _ = reply.send(self.workers_by_role.get(&(wave, role)).cloned());
                }
                OwnerMsg::ListLiveWorkers { reply } => {
                    let mut list = Vec::new();
                    for ((w, r), rec) in &self.workers_by_role {
                        if rec.live
                            && let Some(th) = &rec.thread
                            && is_bb_thread_id(th)
                        {
                            list.push((
                                w.clone(),
                                r.clone(),
                                rec.attempt,
                                th.clone(),
                                rec.activity.clone(),
                                rec.last_seq,
                                rec.pending_mirror_since,
                                rec.last_mirrored_end_seq,
                                rec.suppressed_start_seqs.clone(),
                                rec.suppressed_end_seqs.clone(),
                            ));
                        }
                    }
                    let _ = reply.send(list);
                }
                OwnerMsg::WorkerMirrorCursor {
                    wave,
                    role,
                    thread,
                    reply,
                } => {
                    let ever_connected = self.conn_id > 0;
                    let cur = match self
                        .workers_by_role
                        .get(&(wave, role))
                        .and_then(|r| r.get_for_thread(&thread))
                    {
                        Some(rec) => (
                            rec.last_seq,
                            rec.pending_mirror_since,
                            rec.last_mirrored_end_seq,
                            ever_connected,
                            rec.suppressed_start_seqs.clone(),
                            rec.suppressed_end_seqs.clone(),
                        ),
                        None => (
                            None,
                            None,
                            0,
                            ever_connected,
                            BTreeSet::new(),
                            BTreeSet::new(),
                        ),
                    };
                    let _ = reply.send(cur);
                }
                OwnerMsg::SuppressTurn {
                    wave,
                    role,
                    thread,
                    start_seqs,
                    end_seq,
                    floor_seq,
                    consume_turn_started,
                } => {
                    if let Some(root) = self.workers_by_role.get_mut(&(wave, role))
                        && let Some(rec) = root.mut_for_thread_or_pre_spawn(&thread)
                    {
                        for s in start_seqs {
                            if s > 0 {
                                rec.unsaved_suppressed_starts.remove(&s);
                                rec.suppressed_start_seqs.insert(s);
                            }
                        }
                        if let Some(e) = end_seq.filter(|&e| e > 0) {
                            rec.unsaved_suppressed_ends.remove(&e);
                            rec.suppressed_end_seqs.insert(e);
                        }
                        if let Some(f) = floor_seq {
                            if rec.unsaved_floor.is_some_and(|uf| uf <= f) {
                                rec.unsaved_floor = None;
                            }
                            rec.anchored_failure_floor =
                                Some(rec.anchored_failure_floor.map_or(f, |a| a.max(f)));
                        }
                        if consume_turn_started {
                            let tag_seq = floor_seq.or(end_seq).unwrap_or(0);
                            rec.unsaved_consumed_anchors.remove(&tag_seq);
                            rec.consumed_anchor_seqs.insert(tag_seq);
                            rec.last_consumed_anchor_seq =
                                rec.last_consumed_anchor_seq.max(tag_seq);
                            rec.turn_started_since_anchor = false;
                            rec.idle_seen_since_anchor = false;
                            rec.unsaved_idle_anchor = None;
                        }
                    }
                }
                OwnerMsg::QueueUnsavedSuppressions {
                    wave,
                    role,
                    thread,
                    start_seqs,
                    end_seq,
                    floor_seq,
                    failure,
                    consume_turn_started,
                } => {
                    if is_bb_thread_id(&thread)
                        && !self
                            .workers_by_role
                            .contains_key(&(wave.clone(), role.clone()))
                    {
                        let empty = TrackedWorker::new_empty(1, None, false, Activity::Working);
                        self.workers_by_role
                            .insert((wave.clone(), role.clone()), empty);
                    }
                    if let Some(root) = self.workers_by_role.get_mut(&(wave, role))
                        && let Some(rec) = root.mut_for_thread_or_pre_spawn(&thread)
                    {
                        for s in start_seqs {
                            if s > 0 && !rec.suppressed_start_seqs.contains(&s) {
                                rec.unsaved_suppressed_starts.insert(s);
                            }
                        }
                        if let Some(e) = end_seq.filter(|&e| e > 0)
                            && !rec.suppressed_end_seqs.contains(&e)
                        {
                            rec.unsaved_suppressed_ends.insert(e);
                        }
                        if let Some(f) = floor_seq {
                            rec.unsaved_floor =
                                Some(rec.unsaved_floor.map_or(f, |prev| prev.max(f)));
                            rec.anchored_failure_floor =
                                Some(rec.anchored_failure_floor.map_or(f, |a| a.max(f)));
                        }
                        if let Some((act, fseq, hseq)) = failure {
                            if let Some(b) = fseq {
                                rec.anchored_failure_floor =
                                    Some(rec.anchored_failure_floor.map_or(b, |a| a.max(b)));
                            }
                            let preserve_refusal = matches!(
                                rec.unsaved_failure,
                                Some((Activity::Refused { .. }, _, _))
                            ) && matches!(act, Activity::Errored { .. });
                            if !preserve_refusal {
                                let merged_seq = match (
                                    rec.unsaved_failure.as_ref().and_then(|(_, s, _)| *s),
                                    fseq,
                                ) {
                                    (Some(a), Some(b)) => Some(a.max(b)),
                                    (None, b) => b,
                                    (a, None) => a,
                                };
                                let merged_hseq = hseq.or_else(|| {
                                    rec.unsaved_failure.as_ref().and_then(|(_, _, hs)| *hs)
                                });
                                rec.unsaved_failure = Some((act, merged_seq, merged_hseq));
                            } else if let Some((_, ref mut prev_seq, ref mut prev_hs)) =
                                rec.unsaved_failure
                            {
                                if let Some(b) = fseq {
                                    *prev_seq = Some(prev_seq.map_or(b, |a| a.max(b)));
                                }
                                if prev_hs.is_none() {
                                    *prev_hs = hseq;
                                }
                            }
                        }
                        if consume_turn_started {
                            let tag_seq = floor_seq.or(end_seq).unwrap_or(0);
                            if !rec.consumed_anchor_seqs.contains(&tag_seq) {
                                rec.unsaved_consumed_anchors.insert(tag_seq);
                            }
                            rec.consumed_anchor_seqs.insert(tag_seq);
                            rec.last_consumed_anchor_seq =
                                rec.last_consumed_anchor_seq.max(tag_seq);
                            rec.turn_started_since_anchor = false;
                            rec.idle_seen_since_anchor = false;
                            rec.unsaved_idle_anchor = None;
                        }
                        let fallback = rec.last_mirrored_end_seq.saturating_add(1);
                        rec.pending_mirror_since = Some(
                            rec.pending_mirror_since
                                .map_or(fallback, |prev| prev.min(fallback)),
                        );
                    }
                }
                OwnerMsg::PendingUnsavedSuppressions {
                    wave,
                    role,
                    thread,
                    reply,
                } => {
                    let out = match self
                        .workers_by_role
                        .get(&(wave, role))
                        .and_then(|r| r.get_for_thread(&thread))
                    {
                        Some(rec) => PendingUnsavedReply {
                            starts: rec.unsaved_suppressed_starts.clone(),
                            ends: rec.unsaved_suppressed_ends.clone(),
                            floor: rec.unsaved_floor,
                            consumed_anchors: rec.unsaved_consumed_anchors.clone(),
                            idle_anchor: rec.unsaved_idle_anchor,
                            idle_ticket_id: rec.unsaved_idle_ticket_id,
                            failure: rec.unsaved_failure.clone(),
                            anchored_failure_floor: rec.anchored_failure_floor,
                            turn_started_since_anchor: rec.turn_started_since_anchor
                                || rec.idle_seen_since_anchor,
                            open_tickets: rec.open_tickets.clone(),
                            hydrated: rec.hydrated_suppressions,
                        },
                        None => PendingUnsavedReply::default(),
                    };
                    let _ = reply.send(out);
                }
                OwnerMsg::AllocateOrMergeTicket {
                    wave,
                    role,
                    thread,
                    bounds,
                    activity,
                    host_seq,
                    needs_activity_commit,
                    reply,
                } => {
                    if is_bb_thread_id(&thread)
                        && !self
                            .workers_by_role
                            .contains_key(&(wave.clone(), role.clone()))
                    {
                        let empty = TrackedWorker::new_empty(1, None, false, Activity::Working);
                        self.workers_by_role
                            .insert((wave.clone(), role.clone()), empty);
                    }
                    let out = if let Some(root) = self.workers_by_role.get_mut(&(wave, role))
                        && let Some(rec) = root.mut_for_thread_or_pre_spawn(&thread)
                    {
                        rec.allocate_or_merge_ticket(
                            bounds,
                            activity,
                            host_seq,
                            needs_activity_commit,
                        )
                    } else {
                        ((1, bounds.0.unwrap_or(0), bounds.1, bounds.2), false, false)
                    };
                    let _ = reply.send(out);
                }
                OwnerMsg::MarkTicketSaved {
                    wave,
                    role,
                    thread,
                    ids,
                    outcome_keys,
                } => {
                    if let Some(root) = self.workers_by_role.get_mut(&(wave, role))
                        && let Some(rec) = root.mut_for_thread_or_pre_spawn(&thread)
                    {
                        for t in &mut rec.open_tickets {
                            if ids.contains(&t.id) {
                                t.saved_in_journal = true;
                            }
                            for (oid, ok) in &outcome_keys {
                                if *oid == t.id {
                                    t.saved_outcome_key = Some(ok.clone());
                                }
                            }
                        }
                    }
                }
                OwnerMsg::ResolveTicket {
                    wave,
                    role,
                    thread,
                    id,
                    start_seqs,
                    end_seq,
                    resolved_max_seq,
                    promote_unsaved_activity,
                } => {
                    if let Some(root) = self.workers_by_role.get_mut(&(wave, role))
                        && let Some(rec) = root.mut_for_thread_or_pre_spawn(&thread)
                    {
                        for s in start_seqs {
                            if s > 0 {
                                rec.unsaved_suppressed_starts.remove(&s);
                                rec.suppressed_start_seqs.insert(s);
                            }
                        }
                        if let Some(e) = end_seq.filter(|&e| e > 0) {
                            rec.unsaved_suppressed_ends.remove(&e);
                            rec.suppressed_end_seqs.insert(e);
                        }
                        rec.resolved_ticket_ids.insert(id);
                        rec.open_tickets.retain(|t| t.id != id);
                        rec.anchored_failure_floor = Some(
                            rec.anchored_failure_floor
                                .map_or(resolved_max_seq, |a| a.max(resolved_max_seq)),
                        );
                        for rem in &mut rec.open_tickets {
                            if rem.id > id {
                                rem.baseline_seq = rem.baseline_seq.max(resolved_max_seq);
                            }
                        }
                        if let Some((act, hseq)) = promote_unsaved_activity {
                            let preserve_refusal = matches!(
                                rec.unsaved_failure,
                                Some((Activity::Refused { .. }, _, _))
                            ) && matches!(act, Activity::Errored { .. });
                            if !preserve_refusal {
                                let merged_seq = Some(
                                    rec.unsaved_failure
                                        .as_ref()
                                        .and_then(|(_, s, _)| *s)
                                        .map_or(resolved_max_seq, |a| a.max(resolved_max_seq)),
                                );
                                let merged_hseq = hseq.or_else(|| {
                                    rec.unsaved_failure.as_ref().and_then(|(_, _, hs)| *hs)
                                });
                                rec.unsaved_failure = Some((act, merged_seq, merged_hseq));
                            } else if let Some((_, ref mut prev_seq, ref mut prev_hs)) =
                                rec.unsaved_failure
                            {
                                *prev_seq = Some(
                                    prev_seq.map_or(resolved_max_seq, |a| a.max(resolved_max_seq)),
                                );
                                if prev_hs.is_none() {
                                    *prev_hs = hseq;
                                }
                            }
                        }
                    }
                }
                OwnerMsg::MarkTicketActivityCommitted { wave, role, thread } => {
                    if let Some(root) = self.workers_by_role.get_mut(&(wave, role))
                        && let Some(rec) = root.mut_for_thread_or_pre_spawn(&thread)
                    {
                        for u in &mut rec.open_tickets {
                            u.needs_activity_commit = false;
                        }
                    }
                }
                OwnerMsg::NoteTurnStartedAfterFailure { wave, role, thread } => {
                    if let Some(root) = self.workers_by_role.get_mut(&(wave, role))
                        && let Some(rec) = root.mut_for_thread_or_pre_spawn(&thread)
                    {
                        rec.turn_started_since_anchor = true;
                        rec.idle_seen_since_anchor = false;
                        rec.unsaved_idle_anchor = None;
                        rec.unsaved_idle_ticket_id = None;
                        for u in &mut rec.open_tickets {
                            u.turns_started_after = u.turns_started_after.saturating_add(1);
                        }
                    }
                }
                OwnerMsg::NoteIdleWhileAnchored {
                    wave,
                    role,
                    thread,
                    floor_seq,
                    ticket_id,
                    saved,
                    reply,
                } => {
                    let mut persist_key: Option<String> = None;
                    if let Some(root) = self.workers_by_role.get_mut(&(wave, role))
                        && let Some(rec) = root.mut_for_thread_or_pre_spawn(&thread)
                    {
                        let target_tid =
                            ticket_id.or_else(|| rec.open_tickets.last().map(|t| t.id));
                        if let Some(tid) = target_tid {
                            rec.max_idle_boundary_ticket_id =
                                rec.max_idle_boundary_ticket_id.max(tid);
                            for u in &mut rec.open_tickets {
                                if u.id <= tid {
                                    u.turns_started_after = u.turns_started_after.max(1);
                                }
                            }
                            if saved {
                                if rec.unsaved_idle_ticket_id.is_some_and(|u| u <= tid) {
                                    rec.unsaved_idle_ticket_id = None;
                                }
                            } else {
                                rec.unsaved_idle_ticket_id =
                                    Some(rec.unsaved_idle_ticket_id.map_or(tid, |u| u.max(tid)));
                                persist_key = Some(format!("fi:t{tid}"));
                            }
                        } else if floor_seq.is_some()
                            || rec.anchored_failure_floor.is_some()
                            || rec.unsaved_failure.is_some()
                            || matches!(
                                rec.activity,
                                Activity::Refused { .. } | Activity::Errored { .. }
                            )
                        {
                            let fseq = floor_seq
                                .or(rec.anchored_failure_floor)
                                .or_else(|| rec.settled_seq_floor())
                                .unwrap_or(0);
                            rec.idle_seen_since_anchor = true;
                            if saved {
                                if rec.unsaved_idle_anchor.is_some_and(|u| u <= fseq) {
                                    rec.unsaved_idle_anchor = None;
                                }
                            } else {
                                rec.unsaved_idle_anchor =
                                    Some(rec.unsaved_idle_anchor.map_or(fseq, |u| u.max(fseq)));
                                persist_key = Some(format!("fi:{fseq}"));
                            }
                        }
                    }
                    if let Some(tx) = reply {
                        let _ = tx.send(persist_key);
                    }
                }
                OwnerMsg::LookupFailureBaseline {
                    wave,
                    role,
                    thread,
                    reply,
                } => {
                    let out = match self
                        .workers_by_role
                        .get(&(wave, role))
                        .and_then(|r| r.get_for_thread(&thread))
                    {
                        Some(rec) => {
                            let effective_anchored = rec
                                .anchored_failure_floor
                                .into_iter()
                                .chain(rec.unsaved_floor)
                                .max();
                            let can_merge = rec
                                .open_tickets
                                .last()
                                .is_some_and(|t| t.turns_started_after == 0);
                            (
                                rec.settled_seq_floor(),
                                effective_anchored,
                                rec.open_tickets.is_empty(),
                                can_merge,
                                rec.turn_started_since_anchor || rec.idle_seen_since_anchor,
                            )
                        }
                        None => (None, None, true, false, false),
                    };
                    let _ = reply.send(out);
                }
                OwnerMsg::ClearUnsavedFailure {
                    wave,
                    role,
                    thread,
                    settled_seq,
                } => {
                    if let Some(root) = self.workers_by_role.get_mut(&(wave, role))
                        && let Some(rec) = root.mut_for_thread_or_pre_spawn(&thread)
                    {
                        rec.unsaved_failure = None;
                        rec.unsaved_floor = None;
                        rec.anchored_failure_floor = None;
                        rec.turn_started_since_anchor = false;
                        rec.idle_seen_since_anchor = false;
                        if let Some(seq) = settled_seq {
                            rec.last_settled_turn_seq = rec.last_settled_turn_seq.max(seq);
                        }
                    }
                }
                OwnerMsg::HydrationStatus {
                    wave,
                    role,
                    thread,
                    reply,
                } => {
                    let hydrated = self
                        .workers_by_role
                        .get(&(wave, role))
                        .and_then(|r| r.get_for_thread(&thread))
                        .and_then(|rec| {
                            rec.hydrated_suppressions.then(|| {
                                (
                                    rec.suppressed_start_seqs.clone(),
                                    rec.suppressed_end_seqs.clone(),
                                )
                            })
                        });
                    let _ = reply.send(hydrated);
                }
                OwnerMsg::ApplyHydratedSuppressions {
                    wave,
                    role,
                    thread,
                    hydrated,
                    reply,
                } => {
                    if is_bb_thread_id(&thread)
                        && !self
                            .workers_by_role
                            .contains_key(&(wave.clone(), role.clone()))
                    {
                        let empty = TrackedWorker::new_empty(1, None, false, Activity::Working);
                        self.workers_by_role
                            .insert((wave.clone(), role.clone()), empty);
                    }
                    let out = if let Some(root) = self.workers_by_role.get_mut(&(wave, role))
                        && let Some(rec) = root.mut_for_thread_or_pre_spawn(&thread)
                    {
                        for s in &hydrated.starts {
                            rec.unsaved_suppressed_starts.remove(s);
                        }
                        for e in &hydrated.ends {
                            rec.unsaved_suppressed_ends.remove(e);
                        }
                        for ca in &hydrated.consumed_anchor_seqs {
                            rec.unsaved_consumed_anchors.remove(ca);
                        }
                        rec.suppressed_start_seqs.extend(hydrated.starts);
                        rec.suppressed_end_seqs.extend(hydrated.ends);
                        if hydrated.max_mirrored_end > 0 {
                            rec.last_mirrored_end_seq =
                                rec.last_mirrored_end_seq.max(hydrated.max_mirrored_end);
                            rec.last_settled_turn_seq =
                                rec.last_settled_turn_seq.max(hydrated.max_mirrored_end);
                        }
                        if hydrated.max_settled_seq > 0 {
                            rec.last_settled_turn_seq =
                                rec.last_settled_turn_seq.max(hydrated.max_settled_seq);
                        }
                        if let Some(f) = hydrated.anchored_floor {
                            if rec.unsaved_floor.is_some_and(|uf| uf <= f) {
                                rec.unsaved_floor = None;
                            }
                            rec.anchored_failure_floor =
                                Some(rec.anchored_failure_floor.map_or(f, |a| a.max(f)));
                        }
                        rec.consumed_anchor_seqs
                            .extend(hydrated.consumed_anchor_seqs);
                        rec.last_consumed_anchor_seq = rec
                            .last_consumed_anchor_seq
                            .max(hydrated.last_consumed_anchor_seq);
                        rec.max_idle_boundary_ticket_id = rec
                            .max_idle_boundary_ticket_id
                            .max(hydrated.max_idle_boundary_ticket_id);
                        rec.turn_started_since_anchor |= hydrated.turn_started_since_anchor;
                        rec.idle_seen_since_anchor |= hydrated.idle_seen_since_anchor;
                        if hydrated.last_activity_host_seq > rec.last_activity_host_seq {
                            rec.last_activity_host_seq = hydrated.last_activity_host_seq;
                            if let Some(h_act) = hydrated.hydrated_activity {
                                let next_act = match (&rec.activity, h_act) {
                                    (Activity::Refused { reason }, Activity::Errored { .. }) => {
                                        Activity::Refused {
                                            reason: reason.clone(),
                                        }
                                    }
                                    (_, act) => act,
                                };
                                rec.pending_interaction = match &next_act {
                                    Activity::Blocked { interaction } => Some(interaction.clone()),
                                    _ => None,
                                };
                                rec.activity = next_act;
                            }
                        }
                        rec.last_idle_host_seq =
                            rec.last_idle_host_seq.max(hydrated.last_idle_host_seq);
                        if let Some((h_act, h_seq, h_hseq)) = hydrated.unsaved_failure
                            && rec.unsaved_failure.is_none()
                            && !h_hseq.filter(|&s| s > 0).is_some_and(|s| {
                                s <= rec.last_activity_host_seq || s <= rec.last_idle_host_seq
                            })
                        {
                            rec.unsaved_failure = Some((h_act, h_seq, h_hseq));
                        }
                        if hydrated.max_ticket_id >= rec.next_ticket_id {
                            rec.next_ticket_id = hydrated.max_ticket_id + 1;
                        }
                        for rid in hydrated.resolved_ticket_ids {
                            rec.resolved_ticket_ids.insert(rid);
                            rec.open_tickets.retain(|t| t.id != rid);
                        }
                        for ht in hydrated.open_tickets {
                            if rec.resolved_ticket_ids.contains(&ht.id) {
                                continue;
                            }
                            if let Some(existing) =
                                rec.open_tickets.iter_mut().find(|t| t.id == ht.id)
                            {
                                let prev_shape = (
                                    existing.baseline_seq,
                                    existing.min_match_seq,
                                    existing.max_first_seq,
                                );
                                let merged_base = existing.baseline_seq.max(ht.baseline_seq);
                                let (merged_min, merged_max_first) = merge_ticket_bounds(
                                    existing.min_match_seq,
                                    existing.max_first_seq,
                                    ht.min_match_seq,
                                    ht.max_first_seq,
                                );
                                let merged_shape = (merged_base, merged_min, merged_max_first);
                                let ht_shape =
                                    (ht.baseline_seq, ht.min_match_seq, ht.max_first_seq);
                                existing.saved_in_journal = (existing.saved_in_journal
                                    && prev_shape == merged_shape)
                                    || (ht.saved_in_journal && ht_shape == merged_shape);
                                existing.baseline_seq = merged_base;
                                existing.min_match_seq = merged_min;
                                existing.max_first_seq = merged_max_first;
                                existing.turns_started_after =
                                    existing.turns_started_after.max(ht.turns_started_after);
                                if existing.saved_outcome_key.is_none() {
                                    existing.saved_outcome_key = ht.saved_outcome_key;
                                }
                                if let Some(h_act) = ht.activity {
                                    let preserve_refusal =
                                        matches!(existing.activity, Some(Activity::Refused { .. }))
                                            && matches!(h_act, Activity::Errored { .. });
                                    if !preserve_refusal {
                                        existing.activity = Some(h_act);
                                        if ht.host_seq.is_some() {
                                            existing.host_seq = ht.host_seq;
                                        }
                                    } else if existing.host_seq.is_none() {
                                        existing.host_seq = ht.host_seq;
                                    }
                                    existing.needs_activity_commit |= ht.needs_activity_commit;
                                }
                            } else {
                                if ht.id >= rec.next_ticket_id {
                                    rec.next_ticket_id = ht.id + 1;
                                }
                                rec.open_tickets.push(ht);
                                rec.open_tickets.sort_by_key(|t| t.id);
                            }
                        }
                        for u in &mut rec.open_tickets {
                            if u.id <= rec.max_idle_boundary_ticket_id {
                                u.turns_started_after = u.turns_started_after.max(1);
                            }
                        }
                        rec.hydrated_suppressions = true;
                        (
                            rec.suppressed_start_seqs.clone(),
                            rec.suppressed_end_seqs.clone(),
                        )
                    } else {
                        (hydrated.starts, hydrated.ends)
                    };
                    let _ = reply.send(out);
                }
                OwnerMsg::AdvanceSeq { thread, seq } => {
                    if let Some(key) = self.role_by_thread.get(&thread)
                        && let Some(rec) = self.workers_by_role.get_mut(key)
                        && rec.thread.as_ref() == Some(&thread)
                    {
                        rec.last_seq = Some(rec.last_seq.map_or(seq, |prev| prev.max(seq)));
                    }
                }
                OwnerMsg::AdvanceFeedSeq { thread, seq } => {
                    if let Some(key) = self.role_by_thread.get(&thread)
                        && let Some(rec) = self.workers_by_role.get_mut(key)
                        && rec.thread.as_ref() == Some(&thread)
                    {
                        rec.feed_seq = Some(rec.feed_seq.map_or(seq, |prev| prev.max(seq)));
                    }
                }
                OwnerMsg::SetPendingMirror {
                    wave,
                    role,
                    thread,
                    since_end_seq,
                    mark_unknown_dirty,
                } => {
                    if let Some(rec) = self.workers_by_role.get_mut(&(wave, role))
                        && rec.thread.as_ref() == Some(&thread)
                    {
                        if mark_unknown_dirty {
                            let fallback = rec.last_mirrored_end_seq.saturating_add(1);
                            rec.pending_mirror_since = Some(
                                rec.pending_mirror_since
                                    .map_or(fallback, |prev| prev.min(fallback)),
                            );
                        } else if let Some(new_s) = since_end_seq {
                            rec.pending_mirror_since = Some(
                                rec.pending_mirror_since
                                    .map_or(new_s, |prev| prev.min(new_s)),
                            );
                        } else {
                            rec.pending_mirror_since = None;
                        }
                    }
                }
                OwnerMsg::ThreadEvents { thread, sequence } => {
                    if let Some(subs) = self.watchers.get_mut(&thread) {
                        subs.retain(|(_, tx)| tx.send(sequence).is_ok());
                        if subs.is_empty() {
                            self.watchers.remove(&thread);
                            if let Some(tx) = &self.tx_down {
                                let _ = tx.send(protocol::Down::UnwatchThread {
                                    thread_id: thread.to_string(),
                                });
                            }
                        }
                    }
                }
                OwnerMsg::WatchOpen {
                    thread,
                    after_seq,
                    reply,
                } => {
                    self.next_lease_id += 1;
                    let lease_id = self.next_lease_id;
                    let (seq_tx, seq_rx) = mpsc::unbounded_channel();
                    let entry = self.watchers.entry(thread.clone()).or_default();
                    let was_empty = entry.is_empty();
                    entry.push((lease_id, seq_tx));
                    if was_empty && let Some(tx) = &self.tx_down {
                        let _ = tx.send(protocol::Down::WatchThread {
                            thread_id: thread.to_string(),
                            after_seq,
                        });
                    }
                    let _ = reply.send((lease_id, seq_rx));
                }
                OwnerMsg::WatchClose { thread, lease_id } => {
                    if let Some(entry) = self.watchers.get_mut(&thread) {
                        entry.retain(|(id, _)| *id != lease_id);
                        if entry.is_empty() {
                            self.watchers.remove(&thread);
                            if let Some(tx) = &self.tx_down {
                                let _ = tx.send(protocol::Down::UnwatchThread {
                                    thread_id: thread.to_string(),
                                });
                            }
                        }
                    }
                }
                OwnerMsg::MirrorState {
                    wave,
                    role,
                    thread,
                    end_seq,
                    anchor,
                    reply,
                } => {
                    let ever_connected = self.conn_id > 0;
                    let state = match self.workers_by_role.get(&(wave, role)) {
                        Some(w) if w.thread.as_ref() == Some(&thread) => {
                            let matched = (end_seq > 0 && w.last_mirrored_end_seq >= end_seq)
                                || (!anchor.is_empty()
                                    && w.last_mirrored_anchor.as_deref() == Some(anchor.as_str()));
                            (
                                w.mirror_room_watermark,
                                matched,
                                ever_connected,
                                w.claimed_direct_posts.clone(),
                            )
                        }
                        _ => (Seq::ORIGIN, false, ever_connected, BTreeSet::new()),
                    };
                    let _ = reply.send(state);
                }
                OwnerMsg::AdvanceMirrorWatermark {
                    wave,
                    role,
                    thread,
                    seq,
                    end_seq,
                    anchor,
                    claimed_seqs,
                    clear_pending,
                } => {
                    if let Some(rec) = self.workers_by_role.get_mut(&(wave, role))
                        && rec.thread.as_ref() == Some(&thread)
                    {
                        if rec.mirror_room_watermark < seq {
                            rec.mirror_room_watermark = seq;
                        }
                        for s in claimed_seqs {
                            rec.claimed_direct_posts.insert(s);
                        }
                        if let Some(es) = end_seq {
                            if es > rec.last_mirrored_end_seq {
                                rec.last_mirrored_end_seq = es;
                            }
                            if es > rec.last_settled_turn_seq {
                                rec.last_settled_turn_seq = es;
                            }
                            if let Some(pend) = rec.pending_mirror_since
                                && pend <= es
                            {
                                rec.pending_mirror_since = if clear_pending {
                                    None
                                } else {
                                    Some(es.saturating_add(1))
                                };
                            }
                        }
                        if let Some(a) = anchor {
                            rec.last_mirrored_anchor = Some(a);
                        }
                        if clear_pending {
                            rec.pending_mirror_since = None;
                        }
                    }
                }
            }
        }
    }

    fn fold_wave(&mut self, wave: WaveSlug, event: WaveEvent) {
        match event {
            WaveEvent::Started { .. } => {}
            WaveEvent::WorkerRequested { role, attempt, .. } => {
                if let Some(prev) = self.workers_by_role.get(&(wave.clone(), role.clone())) {
                    if prev.attempt == attempt && (prev.thread.is_some() || prev.foreign_bound) {
                        return;
                    }
                    if let Some(ref prev_th) = prev.thread {
                        self.role_by_thread.remove(prev_th);
                    }
                }
                self.workers_by_role.insert(
                    (wave, role),
                    TrackedWorker::new_empty(attempt, None, false, Activity::Working),
                );
            }
            WaveEvent::WorkerObserved { role, observation } => match observation {
                Observation::Spawned { attempt, thread } => {
                    if !is_bb_thread_id(&thread) {
                        if let Some(prev) = self.workers_by_role.get(&(wave.clone(), role.clone()))
                        {
                            if attempt < prev.attempt {
                                return;
                            }
                            if attempt == prev.attempt
                                && (prev.foreign_bound || prev.thread.is_some())
                            {
                                return;
                            }
                        }
                        let rec = self.workers_by_role.entry((wave, role)).or_insert_with(|| {
                            TrackedWorker::new_empty(attempt, None, false, Activity::Working)
                        });
                        if let Some(ref prev_th) = rec.thread {
                            self.role_by_thread.remove(prev_th);
                        }
                        rec.attempt = attempt;
                        rec.thread = None;
                        rec.foreign_bound = true;
                        rec.retiring_or_terminal = false;
                        rec.live = false;
                        rec.pending_interaction = None;
                        rec.reset_for_new_thread();
                        return;
                    }
                    if let Some(prev) = self.workers_by_role.get(&(wave.clone(), role.clone())) {
                        if attempt < prev.attempt {
                            return;
                        }
                        if attempt == prev.attempt && (prev.foreign_bound || prev.thread.is_some())
                        {
                            return;
                        }
                        if let Some(ref prev_th) = prev.thread
                            && prev_th != &thread
                        {
                            self.role_by_thread.remove(prev_th);
                        }
                    }
                    self.role_by_thread
                        .insert(thread.clone(), (wave.clone(), role.clone()));
                    let rec = self.workers_by_role.entry((wave, role)).or_insert_with(|| {
                        TrackedWorker::new_empty(
                            attempt,
                            Some(thread.clone()),
                            true,
                            Activity::Working,
                        )
                    });
                    let was_retiring = rec.retiring_or_terminal && rec.attempt == attempt;
                    rec.promote_or_bind_thread(attempt, thread, !was_retiring);
                    if !matches!(
                        rec.activity,
                        Activity::Refused { .. } | Activity::Errored { .. }
                    ) {
                        rec.activity = Activity::Working;
                    }
                    rec.pending_interaction = None;
                }
                Observation::Activity {
                    activity,
                    thread,
                    host_seq,
                    settled_seq,
                    suppress_keys,
                } => {
                    if let Some(ref th) = thread
                        && !is_bb_thread_id(th)
                    {
                        return;
                    }
                    if let Some(rec) = self.workers_by_role.get_mut(&(wave, role)) {
                        if rec.foreign_bound {
                            return;
                        }
                        if let Some(ref th) = thread {
                            if rec.thread.as_ref() != Some(th) {
                                return;
                            }
                        } else if rec.thread.is_none() {
                            return;
                        }
                        if let Some(hseq) = host_seq.filter(|&s| s > 0) {
                            if hseq <= rec.last_activity_host_seq {
                                return;
                            }
                            rec.last_activity_host_seq = hseq;
                            if matches!(activity, Activity::Idle) {
                                rec.last_idle_host_seq = rec.last_idle_host_seq.max(hseq);
                            }
                        }
                        if let Some(s) = settled_seq.filter(|&s| s > 0) {
                            rec.last_settled_turn_seq = rec.last_settled_turn_seq.max(s);
                        }
                        if !suppress_keys.is_empty() {
                            rec.fold_suppression_keys_with_seq(&suppress_keys, host_seq);
                        }
                        if matches!(
                            activity,
                            Activity::Refused { .. } | Activity::Errored { .. }
                        ) {
                            rec.unsaved_failure = None;
                            for u in &mut rec.open_tickets {
                                if u.activity.as_ref() == Some(&activity)
                                    || (matches!(activity, Activity::Refused { .. })
                                        && matches!(u.activity, Some(Activity::Errored { .. })))
                                {
                                    u.needs_activity_commit = false;
                                }
                            }
                        } else if matches!(activity, Activity::Idle) {
                            rec.unsaved_failure = None;
                            rec.unsaved_floor = None;
                            rec.anchored_failure_floor = None;
                            rec.turn_started_since_anchor = false;
                            rec.idle_seen_since_anchor = false;
                        } else if matches!(activity, Activity::Working)
                            && !matches!(rec.activity, Activity::Working)
                        {
                            rec.idle_seen_since_anchor = false;
                            if rec.anchored_failure_floor.is_some()
                                || matches!(
                                    rec.activity,
                                    Activity::Refused { .. } | Activity::Errored { .. }
                                )
                            {
                                rec.turn_started_since_anchor = true;
                            }
                            if self.conn_id == 0 {
                                for u in &mut rec.open_tickets {
                                    u.turns_started_after = u.turns_started_after.saturating_add(1);
                                }
                            }
                        }
                        if matches!(rec.activity, Activity::Refused { .. })
                            && matches!(activity, Activity::Errored { .. })
                        {
                            return;
                        }
                        rec.pending_interaction = match &activity {
                            Activity::Blocked { interaction } => Some(interaction.clone()),
                            _ => None,
                        };
                        rec.activity = activity;
                    }
                }
                Observation::Archived {
                    thread: obs_thread,
                    attempt: obs_attempt,
                } => {
                    if let Some(rec) = self.workers_by_role.get_mut(&(wave, role)) {
                        if let Some(ref cur_th) = rec.thread {
                            if obs_thread.as_ref().is_some_and(|t| t != cur_th) {
                                return;
                            }
                        } else if rec.foreign_bound {
                            if obs_thread.as_ref().is_some_and(is_bb_thread_id)
                                || obs_attempt.is_some_and(|a| a != rec.attempt)
                            {
                                return;
                            }
                        } else if obs_attempt.is_some_and(|a| a != rec.attempt)
                            || obs_thread.as_ref().is_some_and(|t| !is_bb_thread_id(t))
                        {
                            return;
                        }
                        rec.live = false;
                        rec.foreign_bound = true;
                        rec.retiring_or_terminal = true;
                        rec.pending_mirror_since = None;
                        rec.pending_interaction = None;
                        rec.unsaved_failure = None;
                        rec.unsaved_floor = None;
                        rec.anchored_failure_floor = None;
                        rec.turn_started_since_anchor = false;
                        rec.open_tickets.clear();
                        if let Some(th) = rec.thread.take() {
                            self.role_by_thread.remove(&th);
                        }
                    }
                }
                Observation::SpawnFailed { .. } => {
                    if let Some(rec) = self.workers_by_role.get_mut(&(wave, role)) {
                        rec.live = false;
                        rec.foreign_bound = true;
                        rec.retiring_or_terminal = true;
                        rec.pending_mirror_since = None;
                        rec.unsaved_failure = None;
                        rec.unsaved_floor = None;
                        rec.anchored_failure_floor = None;
                        rec.turn_started_since_anchor = false;
                        rec.open_tickets.clear();
                    }
                }
                Observation::RuntimeMeta { .. } => {}
                Observation::TurnsSuppressed {
                    thread,
                    host_seq,
                    keys,
                } => {
                    if !is_bb_thread_id(&thread) {
                        return;
                    }
                    if let Some(root) = self.workers_by_role.get_mut(&(wave, role))
                        && let Some(rec) = root.mut_for_thread_or_pre_spawn(&thread)
                    {
                        rec.fold_suppression_keys_with_seq(&keys, host_seq);
                        let clean_hseq = host_seq.filter(|&s| s > 0);
                        let stale_seq = clean_hseq.is_some_and(|s| {
                            s <= rec.last_activity_host_seq || s <= rec.last_idle_host_seq
                        });
                        if !stale_seq
                            && let Some(outcome) =
                                rex_wave_api::wave::failure_activity_from_suppression_keys(&keys)
                        {
                            if let Some(s) = clean_hseq {
                                rec.last_activity_host_seq = rec.last_activity_host_seq.max(s);
                            }
                            if !(matches!(rec.activity, Activity::Refused { .. })
                                && matches!(outcome, Activity::Errored { .. }))
                            {
                                rec.pending_interaction = None;
                                rec.activity = outcome;
                            }
                        }
                    }
                }
            },
            WaveEvent::WorkerRetiring { role, .. } => {
                if let Some(rec) = self.workers_by_role.get_mut(&(wave, role)) {
                    rec.live = false;
                    rec.retiring_or_terminal = true;
                    rec.pending_mirror_since = None;
                }
            }
            WaveEvent::Finished { .. } => {
                for ((w, _), rec) in &mut self.workers_by_role {
                    if w == &wave {
                        rec.live = false;
                        rec.foreign_bound = true;
                        rec.retiring_or_terminal = true;
                        rec.pending_mirror_since = None;
                    }
                }
            }
            WaveEvent::Told { .. } | WaveEvent::InteractionResolved { .. } => {}
        }
    }
}

struct WatchLeaseGuard {
    owner: mpsc::UnboundedSender<OwnerMsg>,
    thread: BbThreadId,
    lease_id: u64,
}

impl Drop for WatchLeaseGuard {
    fn drop(&mut self) {
        let _ = self.owner.send(OwnerMsg::WatchClose {
            thread: self.thread.clone(),
            lease_id: self.lease_id,
        });
    }
}

struct BridgeWaveWatcher {
    bridge: Arc<BbBridge>,
}

impl Reactor for BridgeWaveWatcher {
    const NAME: &'static str = "bb-bridge-wave-index";

    fn interest(&self) -> Interest {
        Interest::Everything
    }

    async fn react(&mut self, frame: Frame, _client: &LocalClient) -> Result<(), ApiError> {
        match frame {
            Frame::Committed(Envelope {
                stream: StreamId::Wave { wave },
                event: Event::Wave(ev),
                ..
            }) => {
                let _ = self
                    .bridge
                    .owner
                    .send(OwnerMsg::FoldWave { wave, event: ev });
            }
            Frame::CaughtUp { .. } => {
                let _ = self.bridge.signal_tx.send(InboundSignal::Reconcile);
            }
            _ => {}
        }
        Ok(())
    }
}

#[derive(Default)]
struct FallbackWaitTable {
    next_epoch: u64,
    entries: HashMap<(WaveSlug, RoleName), FallbackWaitEntry>,
}

struct FallbackWaitEntry {
    active: usize,
    epoch: u64,
    last_thread: Option<BbThreadId>,
    gate: Arc<tokio::sync::Mutex<()>>,
}

struct WaitFlightGuard {
    bridge: Arc<BbBridge>,
    key: (WaveSlug, RoleName),
    aborted: Arc<AtomicBool>,
    decremented: bool,
    spawned_restore: bool,
    completed: bool,
}

impl WaitFlightGuard {
    fn enter(
        bridge: Arc<BbBridge>,
        key: (WaveSlug, RoleName),
        thread: Option<BbThreadId>,
        aborted: Arc<AtomicBool>,
    ) -> (Self, u64, Arc<tokio::sync::Mutex<()>>) {
        let (epoch, gate) = bridge.increment_fallback_wait_for_thread(&key, thread);
        (
            WaitFlightGuard {
                bridge,
                key,
                aborted,
                decremented: false,
                spawned_restore: false,
                completed: false,
            },
            epoch,
            gate,
        )
    }

    async fn finish(mut self) {
        self.decremented = true;
        if self.bridge.decrement_fallback_wait(&self.key) == 0 {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                self.spawned_restore = true;
                let b = self.bridge.clone();
                let key = self.key.clone();
                let _ = handle
                    .spawn(async move {
                        b.restore_fallback_working_if_idle(&key).await;
                    })
                    .await;
            } else {
                self.bridge
                    .restore_fallback_working_if_idle(&self.key)
                    .await;
            }
        }
        self.completed = true;
    }
}

impl Drop for WaitFlightGuard {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        self.aborted.store(true, Ordering::Relaxed);
        let should_restore = if !self.decremented {
            self.decremented = true;
            self.bridge.decrement_fallback_wait(&self.key) == 0
        } else {
            !self.spawned_restore
        };
        if should_restore && let Ok(handle) = tokio::runtime::Handle::try_current() {
            self.spawned_restore = true;
            let b = self.bridge.clone();
            let key = self.key.clone();
            handle.spawn(async move {
                b.restore_fallback_working_if_idle(&key).await;
            });
        }
    }
}

#[derive(Clone)]
pub struct WorkerToolClient {
    bridge: Arc<BbBridge>,
    backend: Arc<dyn ErasedBackend>,
    me: Principal,
    wave: WaveSlug,
    role: RoleName,
    thread: BbThreadId,
    aborted_wait: Arc<AtomicBool>,
}

impl Client for WorkerToolClient {
    fn me(&self) -> &Principal {
        &self.me
    }

    fn call_wire(
        &self,
        cmd: WireCommand,
    ) -> impl Future<Output = Result<WireReply, ApiError>> + Send {
        let bridge = self.bridge.clone();
        let backend = self.backend.clone();
        let me = self.me.clone();
        let wave = self.wave.clone();
        let role = self.role.clone();
        let thread = self.thread.clone();
        let aborted_wait = self.aborted_wait.clone();
        async move {
            let is_blocking_wait = matches!(&cmd, WireCommand::Wait(w) if w.timeout_ms != Some(0));
            let router_handles_park = backend.handles_worker_wait_parking();
            let manual_parked_scope = match &cmd {
                WireCommand::Wait(w) if is_blocking_wait && !router_handles_park => {
                    backend.parked_scope(&me, w)
                }
                _ => None,
            };
            let mut wait_guard = None;
            if let Some((room, since)) = manual_parked_scope {
                let key = (wave.clone(), role.clone());
                let (guard, epoch, gate) = WaitFlightGuard::enter(
                    bridge.clone(),
                    key.clone(),
                    Some(thread.clone()),
                    aborted_wait,
                );
                wait_guard = Some(guard);
                let _guard_lock = gate.lock().await;
                if bridge.fallback_wait_is_live(&key, epoch, &gate) {
                    bridge
                        .call_wave_observe(
                            wave.clone(),
                            role.clone(),
                            Observation::activity_with_bounds(
                                Activity::Parked { room, since },
                                thread.clone(),
                                None,
                                Vec::new(),
                            ),
                        )
                        .await;
                }
            }

            let outcome = backend.call_worker(me, Some(thread), cmd).await;

            if let Some(guard) = wait_guard {
                guard.finish().await;
            }
            outcome
        }
    }

    async fn watch(&self, _interest: Interest, _from: Cursor) -> Result<FrameStream, ApiError> {
        Err(ApiError::Unavailable {
            family: Family::Read,
        })
    }
}

pub type CodeRunner = Arc<
    dyn Fn(WorkerToolClient, serde_json::Value) -> BoxFut<'static, Result<String, String>>
        + Send
        + Sync,
>;

struct QueuedTerminalSignalGuard {
    table: Arc<std::sync::Mutex<HashMap<BbThreadId, usize>>>,
    thread: BbThreadId,
}

impl Drop for QueuedTerminalSignalGuard {
    fn drop(&mut self) {
        let mut map = self.table.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(cnt) = map.get_mut(&self.thread) {
            *cnt = cnt.saturating_sub(1);
            if *cnt == 0 {
                map.remove(&self.thread);
            }
        }
    }
}

enum InboundSignal {
    Reconcile,
    DrainPendingArchives,
    Up(protocol::Up, Option<QueuedTerminalSignalGuard>),
    #[cfg(test)]
    Flush(oneshot::Sender<()>),
}

enum BbIdentityResolution {
    Resolved(WaveSlug, RoleName, u32, bool),
    LateSpawnOnRetired(WaveSlug, RoleName, u32),
    NotWorker,
    TransientError(Option<(WaveSlug, RoleName, u32)>),
}

pub struct BbBridge {
    cfg: BridgeConfig,
    default_runner: std::sync::Mutex<RunnerKind>,
    config_rx: std::sync::Mutex<Option<watch::Receiver<rex_wave_api::config::RexConfig>>>,
    pin_store: std::sync::Mutex<Option<PathBuf>>,
    data_dir: Option<PathBuf>,
    owner: mpsc::UnboundedSender<OwnerMsg>,
    signal_tx: mpsc::UnboundedSender<InboundSignal>,
    queued_terminal_signals: Arc<std::sync::Mutex<HashMap<BbThreadId, usize>>>,
    pending_archives: std::sync::Mutex<HashMap<PendingArchiveKey, u32>>,
    pending_late_spawns: std::sync::Mutex<HashMap<PendingArchiveKey, u32>>,
    archive_retry_armed: Arc<std::sync::atomic::AtomicBool>,
    backend: OnceLock<Arc<dyn ErasedBackend>>,
    code_runner: Option<CodeRunner>,
    fallback_active_waits: std::sync::Mutex<FallbackWaitTable>,
    reconcile_lock: tokio::sync::Mutex<()>,
    mirror_lock: tokio::sync::Mutex<()>,
    connected: std::sync::atomic::AtomicBool,
    connect_wait_timeout_ms: std::sync::atomic::AtomicU64,
    connected_tx: watch::Sender<bool>,
    connected_rx: watch::Receiver<bool>,
    project_names_tx: watch::Sender<Arc<BTreeMap<BbProjectId, String>>>,
    project_names_rx: watch::Receiver<Arc<BTreeMap<BbProjectId, String>>>,
}

impl BbBridge {
    pub fn new(cfg: BridgeConfig) -> Arc<Self> {
        Self::with_options(cfg, default_bb_data_dir(), None)
    }

    #[cfg(test)]
    fn with_data_dir(cfg: BridgeConfig, data_dir: Option<PathBuf>) -> Arc<Self> {
        let offline_stub = cfg.url.ends_with("/disabled") || cfg.url.ends_with("/unused");
        let bridge = Self::with_options(cfg, data_dir, None);
        if offline_stub {
            bridge
                .connect_wait_timeout_ms
                .store(5, std::sync::atomic::Ordering::Relaxed);
        }
        bridge
    }

    pub fn with_code_runner(cfg: BridgeConfig, code_runner: CodeRunner) -> Arc<Self> {
        Self::with_options(cfg, default_bb_data_dir(), Some(code_runner))
    }

    pub fn with_default_runner(self: Arc<Self>, runner: RunnerKind) -> Arc<Self> {
        *self
            .default_runner
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = runner;
        self
    }

    pub fn with_config_watch(
        self: Arc<Self>,
        rx: watch::Receiver<rex_wave_api::config::RexConfig>,
    ) -> Arc<Self> {
        *self.config_rx.lock().unwrap_or_else(|e| e.into_inner()) = Some(rx);
        self
    }

    pub fn with_pin_store(self: Arc<Self>, path: PathBuf) -> Arc<Self> {
        *self.pin_store.lock().unwrap_or_else(|e| e.into_inner()) = Some(path);
        self
    }

    pub fn connected(&self) -> bool {
        self.connected.load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn watch_connected(&self) -> watch::Receiver<bool> {
        self.connected_rx.clone()
    }

    fn default_runner(&self) -> RunnerKind {
        *self
            .default_runner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    fn routes_to_bb(&self, provider: &ProviderId) -> bool {
        let default_runner = self.default_runner();
        let cfg = self
            .config_rx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|rx| rx.borrow().clone());
        rex_wave_waves::route_provider_with_config(provider, default_runner, cfg.as_ref())
            .is_ok_and(|routed| routed.target == RunnerKind::Bb)
    }

    fn routes_to_bb_for_attempt(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        attempt: u32,
        provider: &ProviderId,
    ) -> bool {
        if RunnerKind::strip_provider_prefix(provider.as_str()).is_none()
            && let Some(ref path) = *self.pin_store.lock().unwrap_or_else(|e| e.into_inner())
            && let Some(pinned) = rex_wave_waves::lookup_pinned_runner(path, wave, role, attempt)
        {
            return pinned == RunnerKind::Bb;
        }
        self.routes_to_bb(provider)
    }

    fn acquire_terminal_signal_guard(
        &self,
        up: &protocol::Up,
    ) -> Option<QueuedTerminalSignalGuard> {
        let protocol::Up::Thread {
            signal,
            thread_id,
            error,
            stop_reason,
            ..
        } = up
        else {
            return None;
        };
        let is_terminal_failure = matches!(signal, protocol::ThreadSignal::Failed)
            || (matches!(signal, protocol::ThreadSignal::Idle)
                && (stop_reason
                    .as_deref()
                    .is_some_and(rex_wave_api::wave::is_refusal_stop_reason)
                    || error
                        .as_deref()
                        .is_some_and(rex_wave_api::wave::is_refusal_error_text)));
        if !is_terminal_failure {
            return None;
        }
        let thread = BbThreadId::parse(thread_id.clone()).ok()?;
        let mut map = self
            .queued_terminal_signals
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *map.entry(thread.clone()).or_insert(0) += 1;
        Some(QueuedTerminalSignalGuard {
            table: self.queued_terminal_signals.clone(),
            thread,
        })
    }

    fn has_queued_terminal_signal(&self, thread: &BbThreadId) -> bool {
        self.queued_terminal_signals
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(thread)
            .copied()
            .unwrap_or(0)
            > 0
    }

    fn with_options(
        cfg: BridgeConfig,
        data_dir: Option<PathBuf>,
        code_runner: Option<CodeRunner>,
    ) -> Arc<Self> {
        let (project_names_tx, project_names_rx) = watch::channel(Arc::new(BTreeMap::new()));
        let (connected_tx, connected_rx) = watch::channel(false);
        let (signal_tx, mut signal_rx) = mpsc::unbounded_channel::<InboundSignal>();
        let bridge = Arc::new(BbBridge {
            cfg,
            default_runner: std::sync::Mutex::new(RunnerKind::Bb),
            config_rx: std::sync::Mutex::new(None),
            pin_store: std::sync::Mutex::new(None),
            data_dir,
            owner: BridgeOwner::spawn(),
            signal_tx,
            queued_terminal_signals: Arc::new(std::sync::Mutex::new(HashMap::new())),
            pending_archives: std::sync::Mutex::new(HashMap::new()),
            pending_late_spawns: std::sync::Mutex::new(HashMap::new()),
            archive_retry_armed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            backend: OnceLock::new(),
            code_runner,
            fallback_active_waits: std::sync::Mutex::new(FallbackWaitTable::default()),
            reconcile_lock: tokio::sync::Mutex::new(()),
            mirror_lock: tokio::sync::Mutex::new(()),
            connected: std::sync::atomic::AtomicBool::new(false),
            connect_wait_timeout_ms: std::sync::atomic::AtomicU64::new(
                CONNECT_WAIT_TIMEOUT.as_millis() as u64,
            ),
            connected_tx,
            connected_rx,
            project_names_tx,
            project_names_rx,
        });
        bridge.refresh_local_project_names();
        let weak_bridge = Arc::downgrade(&bridge);
        tokio::spawn(async move {
            while let Some(sig) = signal_rx.recv().await {
                let Some(b) = weak_bridge.upgrade() else {
                    break;
                };
                match sig {
                    InboundSignal::Reconcile => {
                        #[cfg(test)]
                        let mut deferred_flushes: Vec<oneshot::Sender<()>> = Vec::new();
                        loop {
                            let mut drained_ups = Vec::new();
                            while let Ok(next) = signal_rx.try_recv() {
                                match next {
                                    InboundSignal::Reconcile
                                    | InboundSignal::DrainPendingArchives => {}
                                    InboundSignal::Up(up, guard) => {
                                        drained_ups.push((up, guard));
                                    }
                                    #[cfg(test)]
                                    InboundSignal::Flush(done) => {
                                        deferred_flushes.push(done);
                                    }
                                }
                            }
                            if drained_ups.is_empty() {
                                break;
                            }
                            for (up, guard) in drained_ups {
                                b.on_thread_signal_with_guard(up, guard).await;
                            }
                        }
                        b.reconcile_live_workers().await;
                        #[cfg(test)]
                        for done in deferred_flushes {
                            let _ = done.send(());
                        }
                    }
                    InboundSignal::DrainPendingArchives => {
                        let _reconcile_guard = b.reconcile_lock.lock().await;
                        b.drain_pending_archives().await;
                    }
                    InboundSignal::Up(up, guard) => {
                        b.on_thread_signal_with_guard(up, guard).await;
                    }
                    #[cfg(test)]
                    InboundSignal::Flush(done) => {
                        let _ = done.send(());
                    }
                }
            }
        });
        bridge
    }

    #[cfg(test)]
    async fn flush_signal_queue(&self) {
        let (tx, rx) = oneshot::channel();
        if self.signal_tx.send(InboundSignal::Flush(tx)).is_ok() {
            let _ = rx.await;
        }
    }

    #[cfg(test)]
    fn increment_fallback_wait(
        &self,
        key: &(WaveSlug, RoleName),
    ) -> (u64, Arc<tokio::sync::Mutex<()>>) {
        self.increment_fallback_wait_for_thread(key, None)
    }

    fn increment_fallback_wait_for_thread(
        &self,
        key: &(WaveSlug, RoleName),
        thread: Option<BbThreadId>,
    ) -> (u64, Arc<tokio::sync::Mutex<()>>) {
        let mut table = self
            .fallback_active_waits
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        table.next_epoch = table.next_epoch.wrapping_add(1);
        let assigned_epoch = table.next_epoch;
        let entry = table
            .entries
            .entry(key.clone())
            .or_insert_with(|| FallbackWaitEntry {
                active: 0,
                epoch: 0,
                last_thread: None,
                gate: Arc::new(tokio::sync::Mutex::new(())),
            });
        entry.active += 1;
        entry.epoch = assigned_epoch;
        if thread.is_some() {
            entry.last_thread = thread;
        }
        (entry.epoch, entry.gate.clone())
    }

    fn decrement_fallback_wait(&self, key: &(WaveSlug, RoleName)) -> usize {
        let mut table = self
            .fallback_active_waits
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let Some(entry) = table.entries.get_mut(key) else {
            return 0;
        };
        entry.active = entry.active.saturating_sub(1);
        entry.active
    }

    fn fallback_wait_is_live(
        &self,
        key: &(WaveSlug, RoleName),
        expected_epoch: u64,
        gate: &Arc<tokio::sync::Mutex<()>>,
    ) -> bool {
        let table = self
            .fallback_active_waits
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        table.entries.get(key).is_some_and(|e| {
            e.active > 0 && e.epoch >= expected_epoch && Arc::ptr_eq(&e.gate, gate)
        })
    }

    fn snapshot_idle_fallback_wait(
        &self,
        key: &(WaveSlug, RoleName),
    ) -> Option<(u64, Option<BbThreadId>, Arc<tokio::sync::Mutex<()>>)> {
        let table = self
            .fallback_active_waits
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let entry = table.entries.get(key)?;
        if entry.active > 0 {
            return None;
        }
        Some((entry.epoch, entry.last_thread.clone(), entry.gate.clone()))
    }

    fn fallback_idle_matches(
        &self,
        key: &(WaveSlug, RoleName),
        idle_epoch: u64,
        gate: &Arc<tokio::sync::Mutex<()>>,
    ) -> bool {
        let table = self
            .fallback_active_waits
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        table
            .entries
            .get(key)
            .is_some_and(|e| e.active == 0 && e.epoch == idle_epoch && Arc::ptr_eq(&e.gate, gate))
    }

    fn reclaim_idle_fallback_wait(
        &self,
        key: &(WaveSlug, RoleName),
        idle_epoch: u64,
        gate: &Arc<tokio::sync::Mutex<()>>,
    ) {
        let mut table = self
            .fallback_active_waits
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if table
            .entries
            .get(key)
            .is_some_and(|e| e.active == 0 && e.epoch == idle_epoch && Arc::ptr_eq(&e.gate, gate))
        {
            table.entries.remove(key);
        }
    }

    async fn restore_fallback_working_if_idle(&self, key: &(WaveSlug, RoleName)) {
        let Some((epoch, expected_thread, gate)) = self.snapshot_idle_fallback_wait(key) else {
            return;
        };
        let _guard = gate.lock().await;
        if !self.fallback_idle_matches(key, epoch, &gate) {
            return;
        }
        if let Ok(rec) = self.lookup_worker(&key.0, &key.1).await
            && matches!(rec.activity, Activity::Parked { .. })
            && let Some(thread) = rec.thread
            && expected_thread.as_ref().is_none_or(|wt| wt == &thread)
            && self.fallback_idle_matches(key, epoch, &gate)
        {
            self.call_wave_observe(
                key.0.clone(),
                key.1.clone(),
                Observation::activity_with_bounds(Activity::Working, thread, None, Vec::new()),
            )
            .await;
        }
        self.reclaim_idle_fallback_wait(key, epoch, &gate);
    }

    fn refresh_local_project_names(&self) {
        let Some(dir) = self.data_dir.clone() else {
            return;
        };
        let tx = self.project_names_tx.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn_blocking(move || {
                let fresh = load_bb_projects_from_dir(&dir);
                if fresh.is_empty() {
                    return;
                }
                tx.send_if_modified(|cur| {
                    let changed = fresh.iter().any(|(k, v)| cur.get(k) != Some(v));
                    if changed {
                        let mut next = (**cur).clone();
                        next.extend(fresh);
                        *cur = Arc::new(next);
                    }
                    changed
                });
            });
        }
    }

    pub fn observe_wave_event(&self, wave: WaveSlug, event: WaveEvent) {
        let _ = self.owner.send(OwnerMsg::FoldWave { wave, event });
    }

    pub async fn run(self: Arc<Self>, router: Arc<Router>) {
        let sys = LocalClient::new(
            router.clone(),
            Principal::System {
                part: SystemPart::BbBridge,
            },
        );
        let _watcher = spawn_reactor(
            BridgeWaveWatcher {
                bridge: self.clone(),
            },
            sys,
        );
        let (_tx, rx) = watch::channel(false);
        self.run_until(router, rx).await;
    }

    pub async fn run_until<B: BridgeBackend>(
        self: Arc<Self>,
        backend: B,
        mut shutdown: watch::Receiver<bool>,
    ) {
        let _ = self.backend.set(Arc::new(backend));
        let mut backoff = Duration::from_millis(25);
        loop {
            if *shutdown.borrow() {
                break;
            }
            let conn = tokio::select! {
                biased;
                _ = shutdown.changed() => {
                    if *shutdown.borrow() { break; }
                    continue;
                }
                res = ws::WsConn::connect(&self.cfg.url, &self.cfg.token) => res,
            };
            match conn {
                Ok(ws_conn) => {
                    backoff = Duration::from_millis(25);
                    self.serve_connection(ws_conn, &mut shutdown).await;
                }
                Err(_) => {
                    tokio::select! {
                        _ = shutdown.changed() => {
                            if *shutdown.borrow() { break; }
                        }
                        () = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(2));
                }
            }
        }
    }

    async fn serve_connection(
        self: &Arc<Self>,
        ws_conn: ws::WsConn<tokio::net::TcpStream>,
        shutdown: &mut watch::Receiver<bool>,
    ) {
        let (mut ws_reader, mut ws_writer) = ws_conn.into_split();
        let (down_tx, mut down_rx) = mpsc::unbounded_channel::<protocol::Down>();
        let (conn_tx, conn_rx) = oneshot::channel();
        if self
            .owner
            .send(OwnerMsg::Connected {
                tx: down_tx,
                reply: conn_tx,
            })
            .is_err()
        {
            return;
        }
        let Ok(conn_id) = conn_rx.await else { return };
        self.connected
            .store(true, std::sync::atomic::Ordering::Release);
        let _ = self.connected_tx.send(true);

        // Dedicated reader task keeps frame parsing out of `select!` so partial frames are never dropped.
        let (in_tx, mut in_rx) = mpsc::channel::<ws::WsInbound>(64);
        let reader_task = tokio::spawn(async move {
            while let Ok(Some(item)) = ws_reader.recv().await {
                if in_tx.send(item).await.is_err() {
                    break;
                }
            }
        });

        loop {
            tokio::select! {
                biased;
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
                Some(down) = down_rx.recv() => {
                    let Ok(payload) = serde_json::to_string(&down) else { continue };
                    if ws_writer.send_text(&payload).await.is_err() {
                        break;
                    }
                }
                inbound = in_rx.recv() => match inbound {
                    Some(ws::WsInbound::Text(raw)) => {
                        if let Ok(up) = serde_json::from_str::<protocol::Up>(&raw) {
                            self.handle_up(up);
                        }
                    }
                    Some(ws::WsInbound::Ping(payload)) => {
                        if ws_writer.send_pong(&payload).await.is_err() {
                            break;
                        }
                    }
                    Some(ws::WsInbound::Close(reply)) => {
                        let _ = ws_writer.send_close_reply(&reply).await;
                        break;
                    }
                    None => break,
                }
            }
        }

        reader_task.abort();
        self.connected
            .store(false, std::sync::atomic::Ordering::Release);
        let _ = self.connected_tx.send(false);
        let _ = self.owner.send(OwnerMsg::Disconnected { conn_id });
    }

    fn handle_up(self: &Arc<Self>, up: protocol::Up) {
        match up {
            protocol::Up::Hello { .. } => {
                self.refresh_local_project_names();
                let _ = self.signal_tx.send(InboundSignal::Reconcile);
            }
            protocol::Up::Result { req_id, ok, value } => {
                let _ = self.owner.send(OwnerMsg::Result { req_id, ok, value });
            }
            protocol::Up::ThreadEvents {
                thread_id,
                sequence,
            } => {
                if let Ok(thread) = BbThreadId::parse(thread_id) {
                    let _ = self.owner.send(OwnerMsg::ThreadEvents { thread, sequence });
                }
            }
            protocol::Up::ToolCall {
                call_id,
                thread_id,
                meta,
                tool,
                args,
                ..
            } => {
                let bridge = self.clone();
                tokio::spawn(async move {
                    bridge
                        .on_tool_call(call_id, thread_id, meta, tool, args)
                        .await;
                });
            }
            signal @ (protocol::Up::Thread { .. } | protocol::Up::Interaction { .. }) => {
                let guard = self.acquire_terminal_signal_guard(&signal);
                let _ = self.signal_tx.send(InboundSignal::Up(signal, guard));
            }
        }
    }

    async fn ensure_connected(&self) -> Result<(), HostError> {
        let (tx, rx) = oneshot::channel();
        self.owner
            .send(OwnerMsg::WaitConnected { reply: tx })
            .map_err(|_| HostError::Unreachable("bridge stopped".into()))?;
        let wait = Duration::from_millis(
            self.connect_wait_timeout_ms
                .load(std::sync::atomic::Ordering::Relaxed),
        );
        tokio::time::timeout(wait, rx)
            .await
            .map_err(|_| {
                HostError::Unreachable("timed out waiting for BB bridge connection".into())
            })?
            .map_err(|_| HostError::Unreachable("bridge stopped".into()))
    }

    async fn rpc(&self, down: protocol::Down) -> Result<serde_json::Value, HostError> {
        self.ensure_connected().await?;
        self.rpc_if_connected(down).await
    }

    /// Sends an RPC only if the bridge socket is already connected (0ms fail-fast otherwise).
    async fn rpc_if_connected(&self, down: protocol::Down) -> Result<serde_json::Value, HostError> {
        let (tx, rx) = oneshot::channel();
        self.owner
            .send(OwnerMsg::Rpc { down, started: tx })
            .map_err(|_| HostError::Unreachable("bridge stopped".into()))?;
        let (req_id, res_rx) = rx
            .await
            .map_err(|_| HostError::Unreachable("bridge dropped RPC".into()))??;
        match tokio::time::timeout(RPC_TIMEOUT, res_rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(HostError::Unreachable("bridge dropped RPC response".into())),
            Err(_) => {
                let _ = self.owner.send(OwnerMsg::CancelRpc { req_id });
                Err(HostError::Unreachable("BB bridge RPC timed out".into()))
            }
        }
    }

    async fn fire(&self, down: protocol::Down) -> Result<(), HostError> {
        self.ensure_connected().await?;
        let (tx, rx) = oneshot::channel();
        self.owner
            .send(OwnerMsg::Fire { down, reply: tx })
            .map_err(|_| HostError::Unreachable("bridge stopped".into()))?;
        rx.await
            .map_err(|_| HostError::Unreachable("bridge dropped message".into()))?
    }

    fn schedule_pending_archive_retry(&self, retry_attempt: u32) {
        if self
            .archive_retry_armed
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            return;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let tx = self.signal_tx.clone();
            let armed = self.archive_retry_armed.clone();
            let backoff_ms = (20u64.saturating_mul(1u64 << retry_attempt.min(6))).min(1_000);
            handle.spawn(async move {
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                armed.store(false, std::sync::atomic::Ordering::Release);
                let _ = tx.send(InboundSignal::DrainPendingArchives);
            });
        } else {
            self.archive_retry_armed
                .store(false, std::sync::atomic::Ordering::Release);
        }
    }

    fn enqueue_pending_archive(&self, key: PendingArchiveKey) {
        let next_retry = {
            let mut map = self
                .pending_archives
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let cnt = map.entry(key).or_insert(0);
            let cur = *cnt;
            *cnt = cur.saturating_add(1);
            cur
        };
        self.schedule_pending_archive_retry(next_retry);
    }

    fn enqueue_pending_late_spawn(&self, key: PendingArchiveKey) {
        let next_retry = {
            let mut map = self
                .pending_late_spawns
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let cnt = map.entry(key).or_insert(0);
            let cur = *cnt;
            *cnt = cur.saturating_add(1);
            cur
        };
        self.schedule_pending_archive_retry(next_retry);
    }

    async fn drain_pending_archives(&self) {
        let pending_late: Vec<PendingArchiveKey> = self
            .pending_late_spawns
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .cloned()
            .collect();
        for key in pending_late {
            let (wave, role, attempt, thread) = &key;
            let attempt = *attempt;
            let observe_mode = match self.backend.get() {
                None => Some((false, false)),
                Some(backend) => match backend
                    .call_as(
                        Principal::System {
                            part: SystemPart::BbBridge,
                        },
                        rex_wave_api::wave::WaveView { wave: wave.clone() }.into_wire(),
                    )
                    .await
                {
                    Ok(WireReply::WaveView(snap)) => {
                        let stamp_tag = format!(":attempt-{attempt}:");
                        let stamp_matches = snap
                            .worker_meta
                            .get(role)
                            .and_then(|m| m.run_stamp.as_deref())
                            .is_some_and(|s| s.contains(&stamp_tag));
                        let mut bind_live = false;
                        let mut valid = false;
                        if is_bb_thread_id(thread)
                            && let Some((_, spec, phase)) =
                                snap.workers.iter().find(|(r, _, _)| r == role)
                            && self.routes_to_bb(&spec.provider)
                        {
                            match phase {
                                WorkerPhase::Requested { attempt: cur_a } if *cur_a == attempt => {
                                    valid = true;
                                    bind_live = true;
                                }
                                WorkerPhase::Retired { thread: None, .. } if stamp_matches => {
                                    valid = true;
                                }
                                _ => {}
                            }
                        }
                        Some((valid, bind_live))
                    }
                    Ok(_) | Err(ApiError::NotFound { .. }) => Some((false, false)),
                    Err(_) => None,
                },
            };
            match observe_mode {
                Some((true, bind_live)) => {
                    if self
                        .try_wave_observe(
                            wave.clone(),
                            role.clone(),
                            Observation::Spawned {
                                attempt,
                                thread: thread.clone(),
                            },
                        )
                        .await
                    {
                        if bind_live {
                            let _ = self.owner.send(OwnerMsg::BindThread {
                                wave: wave.clone(),
                                role: role.clone(),
                                attempt,
                                thread: thread.clone(),
                            });
                        }
                        self.pending_late_spawns
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .remove(&key);
                    } else {
                        self.enqueue_pending_late_spawn(key);
                    }
                }
                Some((false, _)) => {
                    self.pending_late_spawns
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&key);
                }
                None => {
                    self.enqueue_pending_late_spawn(key);
                }
            }
        }
        let pending_arch: Vec<PendingArchiveKey> = self
            .pending_archives
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .cloned()
            .collect();
        for (wave, role, attempt, thread) in pending_arch {
            self.handle_thread_archived(wave, role, thread, attempt)
                .await;
        }
    }

    async fn resolve_worker_identity(
        &self,
        thread: &BbThreadId,
        meta: Option<&protocol::WaveMeta>,
    ) -> Option<(WaveSlug, RoleName, u32, bool)> {
        match self.resolve_worker_identity_checked(thread, meta).await {
            BbIdentityResolution::Resolved(wave, role, attempt, retiring) => {
                Some((wave, role, attempt, retiring))
            }
            BbIdentityResolution::LateSpawnOnRetired(..)
            | BbIdentityResolution::NotWorker
            | BbIdentityResolution::TransientError(_) => None,
        }
    }

    async fn resolve_worker_identity_checked(
        &self,
        thread: &BbThreadId,
        meta: Option<&protocol::WaveMeta>,
    ) -> BbIdentityResolution {
        if !is_bb_thread_id(thread) {
            return BbIdentityResolution::NotWorker;
        }
        let (tx, rx) = oneshot::channel();
        let _ = self.owner.send(OwnerMsg::LookupByThread {
            thread: thread.clone(),
            reply: tx,
        });
        if let Ok(Some((wave, role, attempt))) = rx.await {
            return BbIdentityResolution::Resolved(wave, role, attempt, false);
        }

        let Some(m) = meta else {
            return BbIdentityResolution::NotWorker;
        };
        let (Ok(wave), Ok(role)) = (WaveSlug::parse(&m.wave_id), RoleName::parse(&m.role)) else {
            return BbIdentityResolution::NotWorker;
        };

        // Cross-check against authoritative WaveView so untrusted metadata cannot spoof a worker.
        let Some(backend) = self.backend.get() else {
            return BbIdentityResolution::NotWorker;
        };
        match backend
            .call_as(
                Principal::System {
                    part: SystemPart::BbBridge,
                },
                WaveView { wave: wave.clone() }.into_wire(),
            )
            .await
        {
            Ok(WireReply::WaveView(snap)) => {
                let stamp_tag = format!(":attempt-{}:", m.attempt);
                let stamp_matches = snap
                    .worker_meta
                    .get(&role)
                    .and_then(|meta| meta.run_stamp.as_deref())
                    .is_some_and(|s| s.contains(&stamp_tag));
                let mut matched_live = false;
                let mut matched_retiring = false;
                let mut matched_late_retired = false;
                for (r, spec, phase) in &snap.workers {
                    if r != &role {
                        continue;
                    }
                    let routes_to_bb =
                        self.routes_to_bb_for_attempt(&wave, &role, m.attempt, &spec.provider);
                    match phase {
                        WorkerPhase::Live { thread: t, .. } if t == thread => {
                            matched_live = true;
                        }
                        WorkerPhase::Requested { attempt }
                            if *attempt == m.attempt && routes_to_bb =>
                        {
                            matched_live = true;
                        }
                        WorkerPhase::Retiring { thread: t, .. } if t == thread => {
                            matched_retiring = true;
                        }
                        WorkerPhase::Retired { thread: None, .. }
                            if routes_to_bb && stamp_matches =>
                        {
                            matched_late_retired = true;
                        }
                        _ => {}
                    }
                }
                if matched_late_retired && !matched_live && !matched_retiring {
                    return BbIdentityResolution::LateSpawnOnRetired(wave, role, m.attempt);
                }
                if !matched_live && !matched_retiring {
                    return BbIdentityResolution::NotWorker;
                }
                if matched_live {
                    let _ = self.owner.send(OwnerMsg::BindThread {
                        wave: wave.clone(),
                        role: role.clone(),
                        attempt: m.attempt,
                        thread: thread.clone(),
                    });
                }
                BbIdentityResolution::Resolved(wave, role, m.attempt, !matched_live)
            }
            Ok(_) | Err(ApiError::NotFound { .. }) => BbIdentityResolution::NotWorker,
            Err(_) => BbIdentityResolution::TransientError(Some((wave, role, m.attempt))),
        }
    }

    async fn try_wave_observe_detailed(
        &self,
        wave: WaveSlug,
        role: RoleName,
        observation: Observation,
    ) -> (bool, bool) {
        if let Some(backend) = self.backend.get() {
            let res = backend
                .call_as(
                    Principal::System {
                        part: SystemPart::BbBridge,
                    },
                    WaveObserve {
                        wave: wave.clone(),
                        role: role.clone(),
                        observation: observation.clone(),
                    }
                    .into_wire(),
                )
                .await;
            let Ok(WireReply::WaveObserve(ack)) = res else {
                return (false, false);
            };
            if ack.applied {
                let folded = ack.committed.unwrap_or(observation);
                self.observe_wave_event(
                    wave,
                    WaveEvent::WorkerObserved {
                        role,
                        observation: folded,
                    },
                );
            }
            return (true, ack.applied);
        }
        self.observe_wave_event(wave, WaveEvent::WorkerObserved { role, observation });
        (true, true)
    }

    async fn try_wave_observe(
        &self,
        wave: WaveSlug,
        role: RoleName,
        observation: Observation,
    ) -> bool {
        self.try_wave_observe_detailed(wave, role, observation)
            .await
            .0
    }

    async fn call_wave_observe(&self, wave: WaveSlug, role: RoleName, observation: Observation) {
        let _ = self.try_wave_observe(wave, role, observation).await;
    }

    async fn commit_bb_suppression_keys(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        keys: Vec<String>,
    ) -> bool {
        self.commit_bb_suppression_keys_with_seq(wave, role, thread, None, keys)
            .await
    }

    async fn commit_bb_suppression_keys_with_seq(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        host_seq: Option<u64>,
        keys: Vec<String>,
    ) -> bool {
        if keys.is_empty() {
            return true;
        }
        let mut committed = self
            .try_wave_observe(
                wave.clone(),
                role.clone(),
                Observation::turns_suppressed_with_seq(thread.clone(), host_seq, keys.clone()),
            )
            .await;
        if !committed {
            tokio::task::yield_now().await;
            committed = self
                .try_wave_observe(
                    wave.clone(),
                    role.clone(),
                    Observation::turns_suppressed_with_seq(thread.clone(), host_seq, keys),
                )
                .await;
        }
        committed
    }

    async fn record_suppressed_bb_segment(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        bounds: (Vec<u64>, Option<u64>, Option<u64>),
        failure: Option<PendingFailure>,
        consume_turn_started: bool,
    ) -> bool {
        let (start_seqs, end_seq, floor_seq) = bounds;
        let failure_host_seq = failure.as_ref().and_then(|(_, _, hs)| *hs);
        let keys = format_bb_segment_keys(
            &start_seqs,
            end_seq,
            floor_seq,
            failure.as_ref().map(|(a, _, _)| a),
            consume_turn_started,
        );
        if !self
            .commit_bb_suppression_keys_with_seq(wave, role, thread, failure_host_seq, keys)
            .await
        {
            let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                start_seqs,
                end_seq,
                floor_seq,
                failure,
                consume_turn_started,
            });
            return false;
        }
        let _ = self.owner.send(OwnerMsg::SuppressTurn {
            wave: wave.clone(),
            role: role.clone(),
            thread: thread.clone(),
            start_seqs,
            end_seq,
            floor_seq,
            consume_turn_started,
        });
        true
    }

    #[allow(clippy::too_many_arguments)]
    async fn commit_bb_failure_ticket(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        bounds: (Option<u64>, u64, Option<u64>),
        activity: Activity,
        host_seq: Option<u64>,
        check_live_before_activity: bool,
    ) {
        let (tx, rx) = oneshot::channel();
        let _ = self.owner.send(OwnerMsg::AllocateOrMergeTicket {
            wave: wave.clone(),
            role: role.clone(),
            thread: thread.clone(),
            bounds,
            activity: activity.clone(),
            host_seq,
            needs_activity_commit: true,
            reply: tx,
        });
        let Ok(((id, base, eff_min_match, eff_max_first), already_saved, outcome_already_saved)) =
            rx.await
        else {
            return;
        };
        let tkey = format_bb_ticket_key(id, base, eff_min_match, eff_max_first);
        let outcome_key = format_bb_failure_outcome_key(&format!("t{id}"), &activity);
        let mut unsaved_keys = Vec::new();
        if !already_saved {
            unsaved_keys.push(tkey);
        }
        if !outcome_already_saved && let Some(ref fk) = outcome_key {
            unsaved_keys.push(fk.clone());
        }
        let mut all_saved = unsaved_keys.is_empty();
        if !all_saved
            && self
                .commit_bb_suppression_keys_with_seq(
                    wave,
                    role,
                    thread,
                    host_seq,
                    unsaved_keys.clone(),
                )
                .await
        {
            all_saved = true;
            let mark_outcomes = outcome_key
                .as_ref()
                .map(|fk| vec![(id, fk.clone())])
                .unwrap_or_default();
            let _ = self.owner.send(OwnerMsg::MarkTicketSaved {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                ids: vec![id],
                outcome_keys: mark_outcomes,
            });
        }
        let can_observe_act =
            !check_live_before_activity || self.is_current_live_thread(wave, role, thread).await;
        if can_observe_act {
            let carry_keys = if all_saved { Vec::new() } else { unsaved_keys };
            let (obs_ok, obs_applied) = self
                .try_wave_observe_detailed(
                    wave.clone(),
                    role.clone(),
                    Observation::activity_with_seq_and_bounds(
                        activity,
                        thread.clone(),
                        host_seq,
                        (base > 0).then_some(base),
                        carry_keys.clone(),
                    ),
                )
                .await;
            if obs_ok && (carry_keys.is_empty() || obs_applied) {
                if !all_saved {
                    let mark_outcomes = outcome_key
                        .into_iter()
                        .map(|fk| (id, fk))
                        .collect::<Vec<_>>();
                    let _ = self.owner.send(OwnerMsg::MarkTicketSaved {
                        wave: wave.clone(),
                        role: role.clone(),
                        thread: thread.clone(),
                        ids: vec![id],
                        outcome_keys: mark_outcomes,
                    });
                }
                let _ = self.owner.send(OwnerMsg::MarkTicketActivityCommitted {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                });
            }
        }
    }

    fn build_unsaved_suppression_batch(
        snap: &PendingUnsavedReply,
        extra_key: Option<&str>,
    ) -> (
        Vec<String>,
        Vec<u64>,
        Vec<u64>,
        Option<u64>,
        Vec<u64>,
        Vec<u64>,
        Vec<(u64, String)>,
        Option<(Activity, Option<u64>)>,
    ) {
        let mut batch_keys = Vec::new();
        let mut saved_starts = Vec::new();
        let mut saved_ends = Vec::new();
        let mut saved_floor = None;
        let mut saved_consumed = Vec::new();
        let mut mark_ids = Vec::new();
        let mut mark_outcomes = Vec::new();
        let mut pending_failure_act: Option<(Activity, Option<u64>)> =
            snap.failure.as_ref().map(|(a, _, hs)| (a.clone(), *hs));

        for &s in &snap.starts {
            if s > 0 {
                batch_keys.push(format!("s{s}"));
                saved_starts.push(s);
            }
        }
        for &e in &snap.ends {
            if e > 0 {
                batch_keys.push(format!("e{e}"));
                saved_ends.push(e);
            }
        }
        if let Some(f) = snap.floor {
            batch_keys.push(format!("f{f}"));
            saved_floor = Some(f);
            if let Some((ref act, _, _)) = snap.failure
                && let Some(fk) = format_bb_failure_outcome_key(&format!("s{f}"), act)
            {
                batch_keys.push(fk);
            }
        }
        for &ca in &snap.consumed_anchors {
            batch_keys.push(format!("fa:s:{ca}"));
            saved_consumed.push(ca);
        }
        let mut max_crossed_unsaved_tid: Option<u64> = None;
        for t in &snap.open_tickets {
            if (t.needs_activity_commit || !t.saved_in_journal)
                && let Some(ref act) = t.activity
            {
                let preserve_refusal =
                    matches!(pending_failure_act, Some((Activity::Refused { .. }, _)))
                        && matches!(act, Activity::Errored { .. });
                if !preserve_refusal {
                    let prev_hs = pending_failure_act.as_ref().and_then(|(_, hs)| *hs);
                    pending_failure_act = Some((act.clone(), t.host_seq.or(prev_hs)));
                } else if let Some((_, ref mut hs)) = pending_failure_act
                    && hs.is_none()
                {
                    *hs = t.host_seq;
                }
            }
            if snap.hydrated {
                if !t.saved_in_journal {
                    batch_keys.push(format_bb_ticket_key(
                        t.id,
                        t.baseline_seq,
                        t.min_match_seq,
                        t.max_first_seq,
                    ));
                    mark_ids.push(t.id);
                    if t.turns_started_after > 0 {
                        max_crossed_unsaved_tid =
                            Some(max_crossed_unsaved_tid.map_or(t.id, |prev| prev.max(t.id)));
                    }
                }
                if let Some(ref act) = t.activity
                    && let Some(fk) = format_bb_failure_outcome_key(&format!("t{}", t.id), act)
                    && t.saved_outcome_key.as_ref() != Some(&fk)
                {
                    batch_keys.push(fk.clone());
                    mark_outcomes.push((t.id, fk));
                }
            }
        }
        if snap.hydrated {
            let effective_idle_tid = match (snap.idle_ticket_id, max_crossed_unsaved_tid) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (Some(a), None) => Some(a),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            };
            if let Some(idle_tid) = effective_idle_tid {
                let k = format!("fi:t{idle_tid}");
                if !batch_keys.contains(&k) {
                    batch_keys.push(k);
                }
            }
        }
        if let Some(idle_f) = snap.idle_anchor {
            let k = format!("fi:{idle_f}");
            if !batch_keys.contains(&k) {
                batch_keys.push(k);
            }
        }
        if let Some(extra) = extra_key
            && (!extra.starts_with("fi:t") || snap.hydrated)
        {
            let k = extra.to_owned();
            if !batch_keys.contains(&k) {
                batch_keys.push(k);
            }
        }
        (
            batch_keys,
            saved_starts,
            saved_ends,
            saved_floor,
            saved_consumed,
            mark_ids,
            mark_outcomes,
            pending_failure_act,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn mark_unsaved_batch_committed(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        saved_starts: Vec<u64>,
        saved_ends: Vec<u64>,
        saved_floor: Option<u64>,
        saved_consumed: Vec<u64>,
        mark_ids: Vec<u64>,
        mark_outcomes: Vec<(u64, String)>,
    ) {
        for e in saved_ends {
            let _ = self.owner.send(OwnerMsg::SuppressTurn {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                start_seqs: Vec::new(),
                end_seq: Some(e),
                floor_seq: None,
                consume_turn_started: false,
            });
        }
        if !saved_starts.is_empty() || saved_floor.is_some() {
            let _ = self.owner.send(OwnerMsg::SuppressTurn {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                start_seqs: saved_starts,
                end_seq: None,
                floor_seq: saved_floor,
                consume_turn_started: false,
            });
        }
        for ca in saved_consumed {
            let _ = self.owner.send(OwnerMsg::SuppressTurn {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                start_seqs: Vec::new(),
                end_seq: None,
                floor_seq: Some(ca),
                consume_turn_started: true,
            });
        }
        if !mark_ids.is_empty() || !mark_outcomes.is_empty() {
            let _ = self.owner.send(OwnerMsg::MarkTicketSaved {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                ids: mark_ids,
                outcome_keys: mark_outcomes,
            });
        }
    }

    async fn record_post_failure_idle_boundary(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        floor_hint: Option<u64>,
    ) {
        let _ = self
            .ensure_bb_journal_suppressions_hydrated(wave, role, thread)
            .await;
        let (tx, rx) = oneshot::channel();
        let _ = self.owner.send(OwnerMsg::NoteIdleWhileAnchored {
            wave: wave.clone(),
            role: role.clone(),
            thread: thread.clone(),
            floor_seq: floor_hint,
            ticket_id: None,
            saved: false,
            reply: Some(tx),
        });
        let Ok(Some(fi_key)) = rx.await else {
            return;
        };
        if self
            .flush_and_hydrate_bb_suppressions(wave, role, thread)
            .await
            .is_some()
        {
            return;
        }
        let (u_tx, u_rx) = oneshot::channel();
        let _ = self.owner.send(OwnerMsg::PendingUnsavedSuppressions {
            wave: wave.clone(),
            role: role.clone(),
            thread: thread.clone(),
            reply: u_tx,
        });
        let snap = u_rx.await.unwrap_or_default();
        let (
            batch_keys,
            saved_starts,
            saved_ends,
            saved_floor,
            saved_consumed,
            mark_ids,
            mark_outcomes,
            pending_failure_act,
        ) = Self::build_unsaved_suppression_batch(&snap, Some(&fi_key));
        if batch_keys.is_empty() {
            return;
        }
        let batch_failure_host_seq = pending_failure_act.as_ref().and_then(|(_, hs)| *hs);
        let mut fi_saved = self
            .commit_bb_suppression_keys_with_seq(
                wave,
                role,
                thread,
                batch_failure_host_seq,
                batch_keys.clone(),
            )
            .await;
        if !fi_saved && self.is_current_live_thread(wave, role, thread).await {
            let auth_act = self.authoritative_activity(wave, role).await;
            let fallback_act = match (auth_act, pending_failure_act) {
                (Some(act @ Activity::Refused { .. }), pend) => {
                    Some((act, pend.and_then(|(_, hs)| hs)))
                }
                (_, Some((pend, hs))) => Some((pend, hs)),
                (
                    Some(
                        act @ (Activity::Errored { .. }
                        | Activity::Working
                        | Activity::Parked { .. }
                        | Activity::Blocked { .. }),
                    ),
                    None,
                ) => Some((act, None)),
                (Some(Activity::Idle) | None, None) => None,
            };
            if let Some((act, hs)) = fallback_act {
                let (obs_ok, obs_applied) = self
                    .try_wave_observe_detailed(
                        wave.clone(),
                        role.clone(),
                        Observation::activity_with_seq_and_bounds(
                            act,
                            thread.clone(),
                            hs,
                            None,
                            batch_keys,
                        ),
                    )
                    .await;
                fi_saved = obs_ok && obs_applied;
            }
        }
        if fi_saved {
            self.mark_unsaved_batch_committed(
                wave,
                role,
                thread,
                saved_starts,
                saved_ends,
                saved_floor,
                saved_consumed,
                mark_ids,
                mark_outcomes,
            );
            let parsed_tid = fi_key
                .strip_prefix("fi:t")
                .and_then(|n| n.parse::<u64>().ok());
            let parsed_fseq = if parsed_tid.is_none() {
                fi_key
                    .strip_prefix("fi:")
                    .and_then(|n| n.parse::<u64>().ok())
            } else {
                None
            };
            let _ = self.owner.send(OwnerMsg::NoteIdleWhileAnchored {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                floor_seq: parsed_fseq,
                ticket_id: parsed_tid,
                saved: true,
                reply: None,
            });
        }
    }

    async fn flush_and_hydrate_bb_suppressions(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
    ) -> Option<FlushedSuppressionState> {
        let (mut starts, mut ends) = self
            .ensure_bb_journal_suppressions_hydrated(wave, role, thread)
            .await?;
        let (u_tx, u_rx) = oneshot::channel();
        let _ = self.owner.send(OwnerMsg::PendingUnsavedSuppressions {
            wave: wave.clone(),
            role: role.clone(),
            thread: thread.clone(),
            reply: u_tx,
        });
        let PendingUnsavedReply {
            starts: unsaved_starts,
            ends: unsaved_ends,
            floor: unsaved_floor,
            consumed_anchors: unsaved_consumed_anchors,
            idle_anchor: unsaved_idle_anchor,
            idle_ticket_id: unsaved_idle_ticket_id,
            failure: unsaved_failure,
            mut anchored_failure_floor,
            turn_started_since_anchor,
            mut open_tickets,
            hydrated: _,
        } = u_rx.await.ok()?;
        let mut keys = Vec::new();
        for &s in &unsaved_starts {
            if s > 0 && !starts.contains(&s) {
                keys.push(format!("s{s}"));
            }
        }
        for &e in &unsaved_ends {
            if e > 0 && !ends.contains(&e) {
                keys.push(format!("e{e}"));
            }
        }
        let mut flush_host_seq: Option<u64> = unsaved_failure.as_ref().and_then(|(_, _, hs)| *hs);
        if let Some(f) = unsaved_floor {
            keys.push(format!("f{f}"));
            if let Some((ref act, _, _)) = unsaved_failure
                && let Some(fk) = format_bb_failure_outcome_key(&format!("s{f}"), act)
            {
                keys.push(fk);
            }
        }
        for &ca in &unsaved_consumed_anchors {
            keys.push(format!("fa:s:{ca}"));
        }
        let mut unsaved_ticket_ids = Vec::new();
        let mut unsaved_ticket_outcomes = Vec::new();
        let mut max_crossed_unsaved_tid: Option<u64> = None;
        for t in &open_tickets {
            if flush_host_seq.is_none() && t.host_seq.is_some() {
                flush_host_seq = t.host_seq;
            }
            if !t.saved_in_journal {
                keys.push(format_bb_ticket_key(
                    t.id,
                    t.baseline_seq,
                    t.min_match_seq,
                    t.max_first_seq,
                ));
                unsaved_ticket_ids.push(t.id);
                if t.turns_started_after > 0 {
                    max_crossed_unsaved_tid =
                        Some(max_crossed_unsaved_tid.map_or(t.id, |prev| prev.max(t.id)));
                }
            }
            if let Some(ref act) = t.activity
                && let Some(fk) = format_bb_failure_outcome_key(&format!("t{}", t.id), act)
                && t.saved_outcome_key.as_ref() != Some(&fk)
            {
                keys.push(fk.clone());
                unsaved_ticket_outcomes.push((t.id, fk));
            }
        }
        let effective_idle_tid = match (unsaved_idle_ticket_id, max_crossed_unsaved_tid) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        if let Some(idle_tid) = effective_idle_tid {
            keys.push(format!("fi:t{idle_tid}"));
        }
        if let Some(idle_f) = unsaved_idle_anchor {
            keys.push(format!("fi:{idle_f}"));
        }
        if !keys.is_empty() {
            if !self
                .commit_bb_suppression_keys_with_seq(wave, role, thread, flush_host_seq, keys)
                .await
            {
                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                    since_end_seq: None,
                    mark_unknown_dirty: true,
                });
                return None;
            }
            let start_vec: Vec<u64> = unsaved_starts.iter().copied().collect();
            for &s in &start_vec {
                starts.insert(s);
            }
            for &e in &unsaved_ends {
                let _ = self.owner.send(OwnerMsg::SuppressTurn {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                    start_seqs: Vec::new(),
                    end_seq: Some(e),
                    floor_seq: None,
                    consume_turn_started: false,
                });
                ends.insert(e);
            }
            if !start_vec.is_empty() || unsaved_floor.is_some() {
                let _ = self.owner.send(OwnerMsg::SuppressTurn {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                    start_seqs: start_vec,
                    end_seq: None,
                    floor_seq: unsaved_floor,
                    consume_turn_started: false,
                });
            }
            for &ca in &unsaved_consumed_anchors {
                let _ = self.owner.send(OwnerMsg::SuppressTurn {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                    start_seqs: Vec::new(),
                    end_seq: None,
                    floor_seq: Some(ca),
                    consume_turn_started: true,
                });
            }
            if unsaved_idle_anchor.is_some() || unsaved_idle_ticket_id.is_some() {
                let _ = self.owner.send(OwnerMsg::NoteIdleWhileAnchored {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                    floor_seq: unsaved_idle_anchor,
                    ticket_id: unsaved_idle_ticket_id,
                    saved: true,
                    reply: None,
                });
            }
            if let Some(f) = unsaved_floor {
                anchored_failure_floor = Some(anchored_failure_floor.map_or(f, |a| a.max(f)));
            }
            if !unsaved_ticket_ids.is_empty() || !unsaved_ticket_outcomes.is_empty() {
                let _ = self.owner.send(OwnerMsg::MarkTicketSaved {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                    ids: unsaved_ticket_ids.clone(),
                    outcome_keys: unsaved_ticket_outcomes.clone(),
                });
                for t in &mut open_tickets {
                    if unsaved_ticket_ids.contains(&t.id) {
                        t.saved_in_journal = true;
                    }
                    for (oid, ok) in &unsaved_ticket_outcomes {
                        if *oid == t.id {
                            t.saved_outcome_key = Some(ok.clone());
                        }
                    }
                }
            }
        }
        Some(FlushedSuppressionState {
            starts,
            ends,
            unsaved_failure,
            anchored_failure_floor,
            turn_started_since_anchor,
            open_tickets,
        })
    }

    async fn resolve_unanchored_failures_in_rows(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        rows: &[serde_json::Value],
        flushed: &mut FlushedSuppressionState,
    ) -> Option<(Option<Activity>, Option<u64>, bool)> {
        if flushed.open_tickets.is_empty() {
            return Some((None, None, false));
        }
        let segments = extract_bb_turn_segments(rows);
        let total = flushed.open_tickets.len();
        let mut running_base = flushed.anchored_failure_floor;
        let rows_min_seq = rows
            .iter()
            .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
            .min()
            .unwrap_or(u64::MAX);
        let rows_max_seq = rows
            .iter()
            .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
            .max()
            .unwrap_or(0);
        for idx in 0..total {
            let entry = &flushed.open_tickets[idx];
            let effective_base = entry.baseline_seq.max(running_base.unwrap_or(0));
            let matched = segments
                .iter()
                .find(|seg| {
                    seg.first_seq > effective_base
                        && seg.max_seq >= entry.min_match_seq
                        && entry.max_first_seq.is_none_or(|mf| seg.first_seq <= mf)
                        && !is_segment_already_suppressed(seg, &flushed.starts, &flushed.ends)
                })
                .cloned();
            let Some(seg) = matched else {
                if let Some(mf) = entry.max_first_seq
                    && !rows.is_empty()
                    && rows_min_seq <= effective_base.saturating_add(1)
                    && rows_max_seq >= mf
                {
                    let res_keys = vec![format!("f{mf}"), format!("fr:{}:{mf}", entry.id)];
                    if !self
                        .commit_bb_suppression_keys(wave, role, thread, res_keys)
                        .await
                    {
                        flushed.open_tickets.drain(0..idx);
                        let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                            wave: wave.clone(),
                            role: role.clone(),
                            thread: thread.clone(),
                            since_end_seq: None,
                            mark_unknown_dirty: true,
                        });
                        return None;
                    }
                    let promote = if entry.needs_activity_commit {
                        entry.activity.clone().map(|a| (a, entry.host_seq))
                    } else {
                        None
                    };
                    if let Some((ref act, hseq)) = promote {
                        let preserve_refusal = matches!(
                            flushed.unsaved_failure,
                            Some((Activity::Refused { .. }, _, _))
                        ) && matches!(act, Activity::Errored { .. });
                        if !preserve_refusal {
                            let merged_seq = Some(
                                flushed
                                    .unsaved_failure
                                    .as_ref()
                                    .and_then(|(_, s, _)| *s)
                                    .map_or(mf, |a| a.max(mf)),
                            );
                            let merged_hseq = hseq.or_else(|| {
                                flushed.unsaved_failure.as_ref().and_then(|(_, _, hs)| *hs)
                            });
                            flushed.unsaved_failure = Some((act.clone(), merged_seq, merged_hseq));
                        }
                    }
                    flushed.anchored_failure_floor =
                        Some(flushed.anchored_failure_floor.map_or(mf, |a| a.max(mf)));
                    running_base = flushed.anchored_failure_floor;
                    let _ = self.owner.send(OwnerMsg::ResolveTicket {
                        wave: wave.clone(),
                        role: role.clone(),
                        thread: thread.clone(),
                        id: entry.id,
                        start_seqs: Vec::new(),
                        end_seq: None,
                        resolved_max_seq: mf,
                        promote_unsaved_activity: promote,
                    });
                    continue;
                }
                let mut pending_act: Option<Activity> = None;
                for rem in &flushed.open_tickets[idx..] {
                    if rem.needs_activity_commit
                        && let Some(ref act) = rem.activity
                    {
                        let preserve_refusal =
                            matches!(pending_act, Some(Activity::Refused { .. }))
                                && matches!(act, Activity::Errored { .. });
                        if !preserve_refusal {
                            pending_act = Some(act.clone());
                        }
                    }
                }
                flushed.open_tickets.drain(0..idx);
                return Some((
                    pending_act,
                    (effective_base > 0).then_some(effective_base),
                    true,
                ));
            };
            let (seg_starts, seg_end, resolved_seq) = (seg.start_seqs, seg.end_seq, seg.max_seq);
            let mut res_keys = Vec::new();
            for &s in &seg_starts {
                if s > 0 && !flushed.starts.contains(&s) {
                    res_keys.push(format!("s{s}"));
                }
            }
            if let Some(e) = seg_end.filter(|&e| e > 0 && !flushed.ends.contains(&e)) {
                res_keys.push(format!("e{e}"));
            }
            res_keys.push(format!("f{resolved_seq}"));
            res_keys.push(format!("fr:{}:{resolved_seq}", entry.id));
            if !self
                .commit_bb_suppression_keys(wave, role, thread, res_keys)
                .await
            {
                flushed.open_tickets.drain(0..idx);
                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                    since_end_seq: None,
                    mark_unknown_dirty: true,
                });
                return None;
            }
            for &s in &seg_starts {
                if s > 0 {
                    flushed.starts.insert(s);
                }
            }
            if let Some(e) = seg_end.filter(|&e| e > 0) {
                flushed.ends.insert(e);
            }
            let promote = if entry.needs_activity_commit {
                entry.activity.clone().map(|a| (a, entry.host_seq))
            } else {
                None
            };
            if let Some((ref act, hseq)) = promote {
                let preserve_refusal = matches!(
                    flushed.unsaved_failure,
                    Some((Activity::Refused { .. }, _, _))
                ) && matches!(act, Activity::Errored { .. });
                if !preserve_refusal {
                    let merged_seq = Some(
                        flushed
                            .unsaved_failure
                            .as_ref()
                            .and_then(|(_, s, _)| *s)
                            .map_or(resolved_seq, |a| a.max(resolved_seq)),
                    );
                    let merged_hseq = hseq
                        .or_else(|| flushed.unsaved_failure.as_ref().and_then(|(_, _, hs)| *hs));
                    flushed.unsaved_failure = Some((act.clone(), merged_seq, merged_hseq));
                }
            }
            flushed.anchored_failure_floor = Some(
                flushed
                    .anchored_failure_floor
                    .map_or(resolved_seq, |a| a.max(resolved_seq)),
            );
            running_base = flushed.anchored_failure_floor;
            let _ = self.owner.send(OwnerMsg::ResolveTicket {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                id: entry.id,
                start_seqs: seg_starts,
                end_seq: seg_end,
                resolved_max_seq: resolved_seq,
                promote_unsaved_activity: promote,
            });
        }
        flushed.open_tickets.clear();
        Some((None, running_base, false))
    }

    async fn ensure_bb_journal_suppressions_hydrated(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
    ) -> Option<(BTreeSet<u64>, BTreeSet<u64>)> {
        let (tx, rx) = oneshot::channel();
        let _ = self.owner.send(OwnerMsg::HydrationStatus {
            wave: wave.clone(),
            role: role.clone(),
            thread: thread.clone(),
            reply: tx,
        });
        if let Ok(Some(cached)) = rx.await {
            return Some(cached);
        }
        let Some(backend) = self.backend.get() else {
            return Some((BTreeSet::new(), BTreeSet::new()));
        };
        let sys = Principal::System {
            part: SystemPart::BbBridge,
        };
        let mut cursor = Seq::ORIGIN;
        let mut wave_project: Option<BbProjectId> = None;
        let mut spawned_thread: Option<BbThreadId> = None;
        let mut saw_target_pre_spawn = false;
        let mut auth_activity = Activity::Working;
        let mut orphan_failures: Vec<(u64, usize, Activity, Option<u64>)> = Vec::new();
        let mut scratch =
            TrackedWorker::new_empty(1, Some(thread.clone()), true, Activity::Working);
        let mut reached_end = false;
        loop {
            let Ok(WireReply::Read(page)) = backend
                .call_as(
                    sys.clone(),
                    rex_wave_api::read::Read::stream(
                        StreamId::Wave { wave: wave.clone() },
                        cursor,
                        Some(500),
                    )
                    .into_wire(),
                )
                .await
            else {
                break;
            };
            let Some(last) = page.entries.last() else {
                reached_end = true;
                break;
            };
            if last.seq <= cursor {
                break;
            }
            cursor = last.seq;
            let count = page.entries.len();
            for env in &page.entries {
                if let Event::Wave(ev) = &env.event {
                    match ev {
                        WaveEvent::Started { spec, .. } => {
                            wave_project = Some(spec.project.clone());
                        }
                        WaveEvent::WorkerRequested { role: r, .. } if r == role => {
                            spawned_thread = None;
                            saw_target_pre_spawn = false;
                            auth_activity = Activity::Working;
                            orphan_failures.clear();
                            scratch.reset_for_new_thread();
                        }
                        WaveEvent::WorkerObserved {
                            role: r,
                            observation: Observation::Spawned { thread: th, .. },
                        } if r == role => {
                            if spawned_thread.as_ref() != Some(th) {
                                let preserve_pre_spawn = spawned_thread.is_none()
                                    && saw_target_pre_spawn
                                    && th == thread
                                    && is_bb_thread_id(th);
                                spawned_thread = Some(th.clone());
                                saw_target_pre_spawn = false;
                                if !preserve_pre_spawn {
                                    auth_activity = Activity::Working;
                                    orphan_failures.clear();
                                    scratch.reset_for_new_thread();
                                } else if !matches!(
                                    auth_activity,
                                    Activity::Refused { .. } | Activity::Errored { .. }
                                ) {
                                    auth_activity = Activity::Working;
                                }
                            }
                        }
                        WaveEvent::WorkerObserved {
                            role: r,
                            observation:
                                Observation::Activity {
                                    activity,
                                    thread: obs_thread,
                                    host_seq,
                                    settled_seq,
                                    suppress_keys,
                                },
                        } if r == role => {
                            if spawned_thread
                                .as_ref()
                                .is_some_and(|prev| !is_bb_thread_id(prev))
                            {
                                continue;
                            }
                            if let Some(th) = obs_thread {
                                if !is_bb_thread_id(th) || spawned_thread.as_ref() != Some(th) {
                                    continue;
                                }
                            } else if spawned_thread.is_none() {
                                continue;
                            }
                            if let Some(hs) = host_seq.filter(|&s| s > 0) {
                                if hs <= scratch.last_activity_host_seq {
                                    continue;
                                }
                                scratch.last_activity_host_seq = hs;
                                if matches!(activity, Activity::Idle) {
                                    scratch.last_idle_host_seq = scratch.last_idle_host_seq.max(hs);
                                }
                            }
                            if let Some(s) = settled_seq.filter(|&s| s > 0) {
                                scratch.last_settled_turn_seq =
                                    scratch.last_settled_turn_seq.max(s);
                            }
                            if !suppress_keys.is_empty() {
                                scratch.fold_suppression_keys_with_seq(suppress_keys, *host_seq);
                                if orphan_failures.last().is_some_and(|o| o.1 == 0) {
                                    orphan_failures.pop();
                                }
                                if suppress_keys.iter().any(|k| k.starts_with("fi:")) {
                                    for o in &mut orphan_failures {
                                        o.1 = o.1.max(1);
                                    }
                                }
                            }
                            if matches!(activity, Activity::Idle) {
                                scratch.unsaved_failure = None;
                                scratch.anchored_failure_floor = None;
                                scratch.turn_started_since_anchor = false;
                                scratch.idle_seen_since_anchor = false;
                                orphan_failures.clear();
                            } else if matches!(activity, Activity::Working) {
                                if !matches!(auth_activity, Activity::Working) {
                                    scratch.idle_seen_since_anchor = false;
                                    if scratch.anchored_failure_floor.is_some()
                                        || matches!(
                                            auth_activity,
                                            Activity::Errored { .. } | Activity::Refused { .. }
                                        )
                                    {
                                        scratch.turn_started_since_anchor = true;
                                    }
                                    for u in &mut scratch.open_tickets {
                                        u.turns_started_after =
                                            u.turns_started_after.saturating_add(1);
                                    }
                                    for o in &mut orphan_failures {
                                        o.1 = o.1.saturating_add(1);
                                    }
                                }
                            } else if matches!(
                                activity,
                                Activity::Errored { .. } | Activity::Refused { .. }
                            ) {
                                scratch.unsaved_failure = None;
                                for u in &mut scratch.open_tickets {
                                    if u.activity.as_ref() == Some(activity)
                                        || (matches!(activity, Activity::Refused { .. })
                                            && matches!(u.activity, Some(Activity::Errored { .. })))
                                    {
                                        u.needs_activity_commit = false;
                                    }
                                }
                                if suppress_keys.is_empty() {
                                    let covered_by_open_ticket = scratch
                                        .open_tickets
                                        .last()
                                        .is_some_and(|t| t.turns_started_after == 0);
                                    if !covered_by_open_ticket {
                                        if let Some(last_orph) =
                                            orphan_failures.last_mut().filter(|o| o.1 == 0)
                                        {
                                            let base = scratch.settled_seq_floor().unwrap_or(0);
                                            last_orph.0 = last_orph.0.max(base);
                                            let preserve_refusal =
                                                matches!(last_orph.2, Activity::Refused { .. })
                                                    && matches!(activity, Activity::Errored { .. });
                                            if !preserve_refusal {
                                                last_orph.2 = activity.clone();
                                                if host_seq.is_some() {
                                                    last_orph.3 = *host_seq;
                                                }
                                            }
                                        } else if scratch.anchored_failure_floor.is_none()
                                            || scratch.turn_started_since_anchor
                                            || scratch.idle_seen_since_anchor
                                            || !scratch.open_tickets.is_empty()
                                        {
                                            let base = scratch.settled_seq_floor().unwrap_or(0);
                                            orphan_failures.push((
                                                base,
                                                0,
                                                activity.clone(),
                                                *host_seq,
                                            ));
                                            scratch.turn_started_since_anchor = false;
                                            scratch.idle_seen_since_anchor = false;
                                        }
                                    }
                                }
                            }
                            if !(matches!(auth_activity, Activity::Refused { .. })
                                && matches!(activity, Activity::Errored { .. }))
                            {
                                auth_activity = activity.clone();
                            }
                        }
                        WaveEvent::WorkerObserved {
                            role: r,
                            observation:
                                Observation::TurnsSuppressed {
                                    thread: th,
                                    host_seq,
                                    keys: ks,
                                },
                        } if r == role => {
                            if !is_bb_thread_id(th) || th != thread {
                                continue;
                            }
                            if let Some(ref sp) = spawned_thread {
                                if sp != thread {
                                    continue;
                                }
                            } else {
                                saw_target_pre_spawn = true;
                            }
                            let clean_hs = host_seq.filter(|&s| s > 0);
                            let stale_hs = clean_hs.is_some_and(|s| {
                                s <= scratch.last_activity_host_seq
                                    || s <= scratch.last_idle_host_seq
                            });
                            scratch.fold_suppression_keys_with_seq(ks, *host_seq);
                            if !stale_hs && orphan_failures.last().is_some_and(|o| o.1 == 0) {
                                orphan_failures.pop();
                            }
                            if ks.iter().any(|k| k.starts_with("fi:")) {
                                for o in &mut orphan_failures {
                                    o.1 = o.1.max(1);
                                }
                            }
                            if !stale_hs
                                && let Some(outcome) =
                                    rex_wave_api::wave::failure_activity_from_suppression_keys(ks)
                            {
                                if let Some(hs) = clean_hs {
                                    scratch.last_activity_host_seq =
                                        scratch.last_activity_host_seq.max(hs);
                                }
                                if !(matches!(auth_activity, Activity::Refused { .. })
                                    && matches!(outcome, Activity::Errored { .. }))
                                {
                                    auth_activity = outcome;
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
            if count < 500 {
                reached_end = true;
                break;
            }
        }
        if !reached_end {
            return None;
        }
        let matches_target = match &spawned_thread {
            Some(sp) => sp == thread,
            None => saw_target_pre_spawn,
        };
        let mut hydrated = if matches_target {
            HydratedSuppressionData {
                starts: scratch.suppressed_start_seqs,
                ends: scratch.suppressed_end_seqs,
                anchored_floor: scratch.anchored_failure_floor,
                max_mirrored_end: 0,
                max_settled_seq: scratch.last_settled_turn_seq,
                last_activity_host_seq: scratch.last_activity_host_seq,
                last_idle_host_seq: scratch.last_idle_host_seq,
                hydrated_activity: (scratch.last_activity_host_seq > 0).then_some(auth_activity),
                turn_started_since_anchor: scratch.turn_started_since_anchor,
                idle_seen_since_anchor: scratch.idle_seen_since_anchor,
                consumed_anchor_seqs: scratch.consumed_anchor_seqs,
                last_consumed_anchor_seq: scratch.last_consumed_anchor_seq,
                max_idle_boundary_ticket_id: scratch.max_idle_boundary_ticket_id,
                unsaved_failure: scratch.unsaved_failure,
                max_ticket_id: scratch.next_ticket_id.saturating_sub(1),
                resolved_ticket_ids: scratch.resolved_ticket_ids,
                open_tickets: scratch.open_tickets,
            }
        } else {
            HydratedSuppressionData::default()
        };
        if matches_target && let Some(proj) = wave_project {
            let room = rex_wave_waves::wave_room(wave, &proj);
            let worker_principal = Principal::Worker {
                wave: wave.clone(),
                role: role.clone(),
            };
            let idem_prefix = format!("wave:{wave}:turn:{role}:{thread}:e");
            let mut r_cur = Seq::ORIGIN;
            let mut max_mirrored_end: u64 = 0;
            loop {
                let Ok(WireReply::Read(r_page)) = backend
                    .call_as(
                        sys.clone(),
                        rex_wave_api::read::Read::stream(
                            StreamId::Room { room: room.clone() },
                            r_cur,
                            Some(500),
                        )
                        .into_wire(),
                    )
                    .await
                else {
                    return None;
                };
                let Some(r_last) = r_page.entries.last() else {
                    break;
                };
                if r_last.seq <= r_cur {
                    break;
                }
                r_cur = r_last.seq;
                let r_cnt = r_page.entries.len();
                for env in &r_page.entries {
                    if env.by == worker_principal
                        && let Event::Room(RoomEvent::Posted {
                            idem: Some(idem), ..
                        }) = &env.event
                        && let Some(es) = idem
                            .as_str()
                            .strip_prefix(&idem_prefix)
                            .and_then(|n| n.parse::<u64>().ok())
                            .filter(|&n| n > 0)
                    {
                        max_mirrored_end = max_mirrored_end.max(es);
                    }
                }
                if r_cnt < 500 {
                    break;
                }
            }
            hydrated.max_mirrored_end = max_mirrored_end;
        }
        if matches_target && !orphan_failures.is_empty() {
            for (orph_base, orph_turns_after, orph_act, orph_hseq) in orphan_failures {
                let synth_base = if orph_base > 0 || hydrated.max_settled_seq > 0 {
                    orph_base.max(hydrated.max_mirrored_end)
                } else {
                    [
                        hydrated.max_mirrored_end,
                        hydrated.ends.last().copied().unwrap_or(0),
                        hydrated.starts.last().copied().unwrap_or(0),
                        hydrated.anchored_floor.unwrap_or(0),
                    ]
                    .into_iter()
                    .max()
                    .unwrap_or(0)
                };
                let synth_id = hydrated.max_ticket_id.saturating_add(1);
                hydrated.max_ticket_id = synth_id;
                hydrated.open_tickets.push(BbFailureTicket {
                    id: synth_id,
                    baseline_seq: synth_base,
                    min_match_seq: 0,
                    max_first_seq: None,
                    turns_started_after: orph_turns_after,
                    saved_in_journal: false,
                    saved_outcome_key: None,
                    activity: Some(orph_act),
                    host_seq: orph_hseq.filter(|&s| s > 0),
                    needs_activity_commit: false,
                });
            }
            hydrated.turn_started_since_anchor = false;
        }
        let fallback_pair = (hydrated.starts.clone(), hydrated.ends.clone());
        let (ap_tx, ap_rx) = oneshot::channel();
        let _ = self.owner.send(OwnerMsg::ApplyHydratedSuppressions {
            wave: wave.clone(),
            role: role.clone(),
            thread: thread.clone(),
            hydrated,
            reply: ap_tx,
        });
        Some(ap_rx.await.unwrap_or(fallback_pair))
    }

    async fn observe_runtime_meta_if_present(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        attempt: u32,
        actual_model: Option<ModelId>,
        actual_account: Option<String>,
    ) {
        if actual_model.is_none() && actual_account.is_none() {
            return;
        }
        self.call_wave_observe(
            wave.clone(),
            role.clone(),
            Observation::runtime_meta(
                actual_model,
                actual_account,
                Some(thread.clone()),
                Some(attempt),
            ),
        )
        .await;
    }

    fn handle_terminal_failure_signal(
        &self,
        target: (WaveSlug, RoleName, u32, BbThreadId),
        activity: Activity,
        sequence: Option<u64>,
        rows_res: Result<(Vec<serde_json::Value>, bool), HostError>,
        runtime_meta: (Option<ModelId>, Option<String>),
        check_live_before_activity: bool,
    ) -> BoxFut<'_, ()> {
        Box::pin(async move {
            let (wave, role, attempt, thread) = target;
            let (parsed_model, parsed_account) = runtime_meta;
            let (b_tx, b_rx) = oneshot::channel();
            let _ = self.owner.send(OwnerMsg::LookupFailureBaseline {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                reply: b_tx,
            });
            let (
                owner_settled,
                owner_anchored,
                owner_tickets_empty,
                owner_can_merge_ticket,
                owner_turn_started_since_anchor,
            ) = b_rx.await.unwrap_or((None, None, true, false, false));

            if !self
                .try_wave_observe(
                    wave.clone(),
                    role.clone(),
                    Observation::Spawned {
                        attempt,
                        thread: thread.clone(),
                    },
                )
                .await
            {
                let mut fallback_min_match = 0u64;
                let mut fallback_max_first = None;
                if let Ok((ref rows, initial_incomplete)) = rows_res {
                    let settled_num = owner_settled.unwrap_or(0);
                    let (tail_seg, body_max, non_meta_max) = inspect_partial_tail_window(rows);
                    let min_r = rows
                        .iter()
                        .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                        .min()
                        .unwrap_or(0);
                    let max_row_seq = rows
                        .iter()
                        .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                        .max()
                        .unwrap_or(0);
                    if owner_tickets_empty {
                        if let Some(seg) = tail_seg.clone().filter(|s| s.first_seq > settled_num) {
                            let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                                wave,
                                role,
                                thread,
                                start_seqs: seg.start_seqs,
                                end_seq: seg.end_seq,
                                floor_seq: Some(seg.max_seq),
                                failure: Some((activity, Some(seg.max_seq), sequence)),
                                consume_turn_started: true,
                            });
                            return;
                        }
                        if !owner_turn_started_since_anchor
                            && let Some(af) = owner_anchored.filter(|&af| {
                                max_row_seq <= af
                                    || (min_r <= af.saturating_add(1) && non_meta_max <= af)
                            })
                        {
                            let new_floor = af.max(max_row_seq);
                            let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                                wave,
                                role,
                                thread,
                                start_seqs: Vec::new(),
                                end_seq: None,
                                floor_seq: Some(new_floor),
                                failure: Some((activity, Some(new_floor), sequence)),
                                consume_turn_started: false,
                            });
                            return;
                        }
                    }
                    if (owner_tickets_empty || owner_can_merge_ticket)
                        && !owner_turn_started_since_anchor
                        && (initial_incomplete || rows.len() >= 200)
                        && tail_seg.is_none()
                        && body_max.is_none()
                        && max_row_seq > settled_num
                    {
                        fallback_max_first = Some(max_row_seq);
                    }
                    if initial_incomplete || rows.len() >= 200 {
                        fallback_min_match = body_max.filter(|&m| m > settled_num).unwrap_or(0);
                    }
                } else if rows_res.is_err()
                    && !owner_turn_started_since_anchor
                    && owner_tickets_empty
                    && let Some(af) = owner_anchored
                {
                    let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                        wave,
                        role,
                        thread,
                        start_seqs: Vec::new(),
                        end_seq: None,
                        floor_seq: Some(af),
                        failure: Some((activity, Some(af), sequence)),
                        consume_turn_started: false,
                    });
                    return;
                }
                let (tx, rx) = oneshot::channel();
                let _ = self.owner.send(OwnerMsg::AllocateOrMergeTicket {
                    wave,
                    role,
                    thread,
                    bounds: (
                        Some(owner_settled.unwrap_or(0)),
                        fallback_min_match,
                        fallback_max_first,
                    ),
                    activity,
                    host_seq: sequence,
                    needs_activity_commit: true,
                    reply: tx,
                });
                let _ = rx.await;
                return;
            }

            let (row_model, row_account) = rows_res
                .as_ref()
                .ok()
                .map(|(r, _)| extract_runtime_meta_from_rows(r))
                .unwrap_or((None, None));
            self.observe_runtime_meta_if_present(
                &wave,
                &role,
                &thread,
                attempt,
                parsed_model.or(row_model),
                parsed_account.or(row_account),
            )
            .await;

            let Ok((mut rows, initial_incomplete)) = rows_res else {
                let _ = self
                    .ensure_bb_journal_suppressions_hydrated(&wave, &role, &thread)
                    .await;
                let (hb_tx, hb_rx) = oneshot::channel();
                let _ = self.owner.send(OwnerMsg::LookupFailureBaseline {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                    reply: hb_tx,
                });
                let (settled_h, anchored_h, tickets_empty_h, _, started_h) =
                    hb_rx.await.unwrap_or((
                        owner_settled,
                        owner_anchored,
                        owner_tickets_empty,
                        owner_can_merge_ticket,
                        owner_turn_started_since_anchor,
                    ));
                if !started_h
                    && tickets_empty_h
                    && let Some(af) = anchored_h
                {
                    let can_observe_act = !check_live_before_activity
                        || self.is_current_live_thread(&wave, &role, &thread).await;
                    if can_observe_act
                        && !self
                            .try_wave_observe(
                                wave.clone(),
                                role.clone(),
                                Observation::activity_with_seq_and_bounds(
                                    activity.clone(),
                                    thread.clone(),
                                    sequence,
                                    settled_h,
                                    vec![format!("f{af}")],
                                ),
                            )
                            .await
                    {
                        let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                            wave,
                            role,
                            thread,
                            start_seqs: Vec::new(),
                            end_seq: None,
                            floor_seq: Some(af),
                            failure: Some((activity, Some(af), sequence)),
                            consume_turn_started: false,
                        });
                    }
                    return;
                }
                self.commit_bb_failure_ticket(
                    &wave,
                    &role,
                    &thread,
                    (settled_h, 0, None),
                    activity,
                    sequence,
                    check_live_before_activity,
                )
                .await;
                return;
            };

            let Some(mut flushed) = self
                .flush_and_hydrate_bb_suppressions(&wave, &role, &thread)
                .await
            else {
                let settled_num = owner_settled.unwrap_or(0);
                let (tail_seg, body_max, non_meta_max) = inspect_partial_tail_window(&rows);
                let min_r = rows
                    .iter()
                    .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                    .min()
                    .unwrap_or(0);
                let max_row_seq = rows
                    .iter()
                    .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                    .max()
                    .unwrap_or(0);
                if owner_tickets_empty
                    && let Some(seg) = tail_seg.clone().filter(|s| s.first_seq > settled_num)
                {
                    let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                        wave: wave.clone(),
                        role: role.clone(),
                        thread: thread.clone(),
                        start_seqs: seg.start_seqs,
                        end_seq: seg.end_seq,
                        floor_seq: Some(seg.max_seq),
                        failure: Some((activity.clone(), Some(seg.max_seq), sequence)),
                        consume_turn_started: true,
                    });
                } else if owner_tickets_empty
                    && !owner_turn_started_since_anchor
                    && let Some(af) = owner_anchored.filter(|&af| {
                        max_row_seq <= af || (min_r <= af.saturating_add(1) && non_meta_max <= af)
                    })
                {
                    let new_floor = af.max(max_row_seq);
                    let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                        wave: wave.clone(),
                        role: role.clone(),
                        thread: thread.clone(),
                        start_seqs: Vec::new(),
                        end_seq: None,
                        floor_seq: Some(new_floor),
                        failure: Some((activity.clone(), Some(new_floor), sequence)),
                        consume_turn_started: false,
                    });
                } else {
                    let fallback_min = if initial_incomplete || rows.len() >= 200 {
                        body_max.filter(|&m| m > settled_num).unwrap_or(0)
                    } else {
                        0
                    };
                    let fallback_max_first = if (owner_tickets_empty || owner_can_merge_ticket)
                        && !owner_turn_started_since_anchor
                        && (initial_incomplete || rows.len() >= 200)
                        && tail_seg.is_none()
                        && body_max.is_none()
                        && max_row_seq > settled_num
                    {
                        Some(max_row_seq)
                    } else {
                        None
                    };
                    let (tx, rx) = oneshot::channel();
                    let _ = self.owner.send(OwnerMsg::AllocateOrMergeTicket {
                        wave: wave.clone(),
                        role: role.clone(),
                        thread: thread.clone(),
                        bounds: (Some(settled_num), fallback_min, fallback_max_first),
                        activity: activity.clone(),
                        host_seq: sequence,
                        needs_activity_commit: true,
                        reply: tx,
                    });
                    let _ = rx.await;
                }
                let can_observe_act = !check_live_before_activity
                    || self.is_current_live_thread(&wave, &role, &thread).await;
                if can_observe_act {
                    let (u_tx, u_rx) = oneshot::channel();
                    let _ = self.owner.send(OwnerMsg::PendingUnsavedSuppressions {
                        wave: wave.clone(),
                        role: role.clone(),
                        thread: thread.clone(),
                        reply: u_tx,
                    });
                    let snap = u_rx.await.unwrap_or_default();
                    let (
                        batch_keys,
                        saved_starts,
                        saved_ends,
                        saved_floor,
                        saved_consumed,
                        mark_ids,
                        mark_outcomes,
                        _,
                    ) = Self::build_unsaved_suppression_batch(&snap, None);
                    let carry = if snap.hydrated {
                        batch_keys
                    } else {
                        Vec::new()
                    };
                    if self
                        .try_wave_observe(
                            wave.clone(),
                            role.clone(),
                            Observation::activity_with_seq_and_bounds(
                                activity,
                                thread.clone(),
                                sequence,
                                (settled_num > 0).then_some(settled_num),
                                carry,
                            ),
                        )
                        .await
                    {
                        if snap.hydrated {
                            self.mark_unsaved_batch_committed(
                                &wave,
                                &role,
                                &thread,
                                saved_starts,
                                saved_ends,
                                saved_floor,
                                saved_consumed,
                                mark_ids,
                                mark_outcomes,
                            );
                        }
                        let _ = self.owner.send(OwnerMsg::MarkTicketActivityCommitted {
                            wave,
                            role,
                            thread,
                        });
                    }
                }
                return;
            };

            let mut new_turn_started_for_this_failure =
                owner_turn_started_since_anchor || flushed.turn_started_since_anchor;

            let min_row_seq = rows
                .iter()
                .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                .min()
                .unwrap_or(0);
            let min_needed = flushed
                .open_tickets
                .iter()
                .map(|t| t.baseline_seq)
                .min()
                .unwrap_or_else(|| owner_settled.unwrap_or(0));
            let last_seg_missing_start = extract_bb_turn_segments(&rows)
                .last()
                .is_some_and(|s| s.start_seqs.is_empty() && min_row_seq > 1);
            let pre_settled_floor = [
                owner_settled.unwrap_or(0),
                flushed.anchored_failure_floor.unwrap_or(0),
                flushed.starts.last().copied().unwrap_or(0),
                flushed.ends.last().copied().unwrap_or(0),
            ]
            .into_iter()
            .max()
            .unwrap_or(0);
            if !rows.is_empty()
                && (initial_incomplete
                    || (!flushed.open_tickets.is_empty()
                        && min_row_seq > min_needed.saturating_add(1))
                    || rows.len() >= 200
                    || last_seg_missing_start)
            {
                let (full_rows, incomplete) = if initial_incomplete {
                    (rows.clone(), true)
                } else {
                    self.fetch_all_thread_rows_through(&thread, &rows, false, true)
                        .await
                };
                if incomplete {
                    let partial_min_seq = full_rows
                        .iter()
                        .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                        .min()
                        .unwrap_or(0);
                    let partial_max_seq = full_rows
                        .iter()
                        .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                        .max()
                        .unwrap_or(0);
                    let (partial_tail_seg, partial_body_max, partial_non_meta_max) =
                        inspect_partial_tail_window(&full_rows);
                    let suppressed_tail = partial_tail_seg
                        .as_ref()
                        .filter(|seg| {
                            is_segment_already_suppressed(seg, &flushed.starts, &flushed.ends)
                        })
                        .cloned();
                    if !new_turn_started_for_this_failure
                        && flushed.open_tickets.is_empty()
                        && (flushed.anchored_failure_floor.is_some_and(|af| {
                            partial_max_seq <= af
                                || (partial_min_seq <= af.saturating_add(1)
                                    && partial_non_meta_max <= af)
                        }) || suppressed_tail.is_some())
                    {
                        let new_floor = flushed
                            .anchored_failure_floor
                            .unwrap_or(0)
                            .max(partial_max_seq);
                        let (sup_starts, sup_end) = match suppressed_tail {
                            Some(seg) => (seg.start_seqs, seg.end_seq),
                            None => (Vec::new(), None),
                        };
                        let dup_keys = format_bb_segment_keys(
                            &sup_starts,
                            sup_end,
                            Some(new_floor),
                            Some(&activity),
                            false,
                        );
                        let saved = self
                            .record_suppressed_bb_segment(
                                &wave,
                                &role,
                                &thread,
                                (sup_starts.clone(), sup_end, Some(new_floor)),
                                Some((activity.clone(), Some(new_floor), sequence)),
                                false,
                            )
                            .await;
                        let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                            wave: wave.clone(),
                            role: role.clone(),
                            thread: thread.clone(),
                            since_end_seq: None,
                            mark_unknown_dirty: true,
                        });
                        let can_observe_act = !check_live_before_activity
                            || self.is_current_live_thread(&wave, &role, &thread).await;
                        if can_observe_act {
                            let carry = if saved { Vec::new() } else { dup_keys };
                            if self
                                .try_wave_observe(
                                    wave.clone(),
                                    role.clone(),
                                    Observation::activity_with_seq_and_bounds(
                                        activity.clone(),
                                        thread.clone(),
                                        sequence,
                                        owner_settled,
                                        carry,
                                    ),
                                )
                                .await
                            {
                                if !saved {
                                    let _ = self.owner.send(OwnerMsg::SuppressTurn {
                                        wave,
                                        role,
                                        thread,
                                        start_seqs: sup_starts,
                                        end_seq: sup_end,
                                        floor_seq: Some(new_floor),
                                        consume_turn_started: false,
                                    });
                                }
                            } else if saved {
                                let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                                    wave,
                                    role,
                                    thread,
                                    start_seqs: Vec::new(),
                                    end_seq: None,
                                    floor_seq: Some(new_floor),
                                    failure: Some((activity, Some(new_floor), sequence)),
                                    consume_turn_started: false,
                                });
                            }
                        }
                        return;
                    }
                    if flushed.open_tickets.is_empty()
                        && let Some(seg) = partial_tail_seg.as_ref().filter(|seg| {
                            seg.first_seq > pre_settled_floor
                                && !is_segment_already_suppressed(
                                    seg,
                                    &flushed.starts,
                                    &flushed.ends,
                                )
                        })
                    {
                        let seg_keys = format_bb_segment_keys(
                            &seg.start_seqs,
                            seg.end_seq,
                            Some(seg.max_seq),
                            Some(&activity),
                            true,
                        );
                        let failure = Some((activity.clone(), Some(seg.max_seq), sequence));
                        let saved = self
                            .record_suppressed_bb_segment(
                                &wave,
                                &role,
                                &thread,
                                (seg.start_seqs.clone(), seg.end_seq, Some(seg.max_seq)),
                                failure.clone(),
                                true,
                            )
                            .await;
                        let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                            wave: wave.clone(),
                            role: role.clone(),
                            thread: thread.clone(),
                            since_end_seq: None,
                            mark_unknown_dirty: true,
                        });
                        let can_observe_act = !check_live_before_activity
                            || self.is_current_live_thread(&wave, &role, &thread).await;
                        if can_observe_act {
                            let carry = if saved { Vec::new() } else { seg_keys };
                            if self
                                .try_wave_observe(
                                    wave.clone(),
                                    role.clone(),
                                    Observation::activity_with_seq_and_bounds(
                                        activity,
                                        thread.clone(),
                                        sequence,
                                        owner_settled,
                                        carry,
                                    ),
                                )
                                .await
                            {
                                if !saved {
                                    let _ = self.owner.send(OwnerMsg::SuppressTurn {
                                        wave,
                                        role,
                                        thread,
                                        start_seqs: seg.start_seqs.clone(),
                                        end_seq: seg.end_seq,
                                        floor_seq: Some(seg.max_seq),
                                        consume_turn_started: true,
                                    });
                                }
                            } else if saved {
                                let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                                    wave,
                                    role,
                                    thread,
                                    start_seqs: Vec::new(),
                                    end_seq: None,
                                    floor_seq: Some(seg.max_seq),
                                    failure,
                                    consume_turn_started: true,
                                });
                            }
                        }
                        return;
                    }
                    let partial_min_match = partial_body_max
                        .filter(|&m| m > pre_settled_floor)
                        .unwrap_or(0);
                    let can_merge_tail_ticket = flushed
                        .open_tickets
                        .last()
                        .is_some_and(|t| t.turns_started_after == 0);
                    let partial_max_first = if !new_turn_started_for_this_failure
                        && (flushed.open_tickets.is_empty() || can_merge_tail_ticket)
                        && partial_body_max.is_none()
                        && partial_max_seq > pre_settled_floor
                    {
                        Some(partial_max_seq)
                    } else {
                        None
                    };
                    self.commit_bb_failure_ticket(
                        &wave,
                        &role,
                        &thread,
                        (
                            Some(pre_settled_floor),
                            partial_min_match,
                            partial_max_first,
                        ),
                        activity,
                        sequence,
                        check_live_before_activity,
                    )
                    .await;
                    return;
                }
                rows = full_rows;
            }

            if !flushed.open_tickets.is_empty() {
                let tail_turns_after = flushed
                    .open_tickets
                    .last()
                    .map_or(0, |t| t.turns_started_after);
                let strict_prior = strict_rows_before_terminal_turn(&rows);
                let Some((_, _, still_open_in_prior)) = self
                    .resolve_unanchored_failures_in_rows(
                        &wave,
                        &role,
                        &thread,
                        &strict_prior,
                        &mut flushed,
                    )
                    .await
                else {
                    self.commit_bb_failure_ticket(
                        &wave,
                        &role,
                        &thread,
                        (None, 0, None),
                        activity,
                        sequence,
                        check_live_before_activity,
                    )
                    .await;
                    return;
                };
                if still_open_in_prior {
                    let Some((_, _, still_open_in_full)) = self
                        .resolve_unanchored_failures_in_rows(
                            &wave,
                            &role,
                            &thread,
                            &rows,
                            &mut flushed,
                        )
                        .await
                    else {
                        self.commit_bb_failure_ticket(
                            &wave,
                            &role,
                            &thread,
                            (None, 0, None),
                            activity,
                            sequence,
                            check_live_before_activity,
                        )
                        .await;
                        return;
                    };
                    if still_open_in_full {
                        self.commit_bb_failure_ticket(
                            &wave,
                            &role,
                            &thread,
                            (None, 0, None),
                            activity,
                            sequence,
                            check_live_before_activity,
                        )
                        .await;
                        return;
                    }
                    if tail_turns_after == 0 {
                        let prior_rows = rows_before_terminal_turn(&rows);
                        let prior_settled =
                            latest_completed_turn_end_seq(&strict_prior).or(owner_settled);
                        let mirrored_ok = self
                            .mirror_outstanding_turns_from_tail(&wave, &role, &thread, &prior_rows)
                            .await;
                        let fseq_now = flushed.anchored_failure_floor.unwrap_or(0);
                        let can_observe_act = !check_live_before_activity
                            || self.is_current_live_thread(&wave, &role, &thread).await;
                        if can_observe_act
                            && !self
                                .try_wave_observe(
                                    wave.clone(),
                                    role.clone(),
                                    Observation::activity_with_seq_and_bounds(
                                        activity.clone(),
                                        thread.clone(),
                                        sequence,
                                        prior_settled,
                                        Vec::new(),
                                    ),
                                )
                                .await
                        {
                            let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                                wave,
                                role,
                                thread,
                                start_seqs: Vec::new(),
                                end_seq: None,
                                floor_seq: Some(fseq_now),
                                failure: Some((activity, Some(fseq_now), sequence)),
                                consume_turn_started: false,
                            });
                        } else if !mirrored_ok {
                            let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                                wave,
                                role,
                                thread,
                                since_end_seq: None,
                                mark_unknown_dirty: true,
                            });
                        }
                        return;
                    }
                    new_turn_started_for_this_failure = true;
                }
            }

            let (b2_tx, b2_rx) = oneshot::channel();
            let _ = self.owner.send(OwnerMsg::LookupFailureBaseline {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                reply: b2_tx,
            });
            let (owner_settled_now, _, _, _, _) =
                b2_rx
                    .await
                    .unwrap_or((owner_settled, None, true, false, false));
            let settled_floor = [
                owner_settled_now.unwrap_or(0),
                flushed.anchored_failure_floor.unwrap_or(0),
                flushed.starts.last().copied().unwrap_or(0),
                flushed.ends.last().copied().unwrap_or(0),
            ]
            .into_iter()
            .max()
            .unwrap_or(0);

            let segments = extract_bb_turn_segments(&rows);
            if let Some(seg) = segments
                .iter()
                .rfind(|seg| {
                    seg.first_seq > settled_floor
                        && !is_segment_already_suppressed(seg, &flushed.starts, &flushed.ends)
                })
                .cloned()
            {
                let strict_prior = strict_rows_before_terminal_turn(&rows);
                let prior_settled =
                    latest_completed_turn_end_seq(&strict_prior).or(owner_settled_now);
                let seg_keys = format_bb_segment_keys(
                    &seg.start_seqs,
                    seg.end_seq,
                    Some(seg.max_seq),
                    Some(&activity),
                    true,
                );
                let failure = Some((activity.clone(), Some(seg.max_seq), sequence));
                if !self
                    .record_suppressed_bb_segment(
                        &wave,
                        &role,
                        &thread,
                        (seg.start_seqs.clone(), seg.end_seq, Some(seg.max_seq)),
                        failure.clone(),
                        true,
                    )
                    .await
                {
                    let can_observe_act = !check_live_before_activity
                        || self.is_current_live_thread(&wave, &role, &thread).await;
                    if can_observe_act
                        && self
                            .try_wave_observe(
                                wave.clone(),
                                role.clone(),
                                Observation::activity_with_seq_and_bounds(
                                    activity,
                                    thread.clone(),
                                    sequence,
                                    prior_settled,
                                    seg_keys,
                                ),
                            )
                            .await
                    {
                        let _ = self.owner.send(OwnerMsg::SuppressTurn {
                            wave,
                            role,
                            thread,
                            start_seqs: seg.start_seqs,
                            end_seq: seg.end_seq,
                            floor_seq: Some(seg.max_seq),
                            consume_turn_started: true,
                        });
                    }
                    return;
                }
                let prior_rows = rows_before_terminal_turn(&rows);
                let mirrored_ok = self
                    .mirror_outstanding_turns_from_tail(&wave, &role, &thread, &prior_rows)
                    .await;
                let can_observe_act = !check_live_before_activity
                    || self.is_current_live_thread(&wave, &role, &thread).await;
                if can_observe_act
                    && !self
                        .try_wave_observe(
                            wave.clone(),
                            role.clone(),
                            Observation::activity_with_seq_and_bounds(
                                activity.clone(),
                                thread.clone(),
                                sequence,
                                prior_settled,
                                Vec::new(),
                            ),
                        )
                        .await
                {
                    let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                        wave,
                        role,
                        thread,
                        start_seqs: Vec::new(),
                        end_seq: None,
                        floor_seq: Some(seg.max_seq),
                        failure,
                        consume_turn_started: true,
                    });
                } else if !mirrored_ok {
                    let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                        wave,
                        role,
                        thread,
                        since_end_seq: None,
                        mark_unknown_dirty: true,
                    });
                }
                return;
            }

            let max_row_seq = rows
                .iter()
                .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                .max()
                .unwrap_or(0);
            let suppressed_last_seg = segments
                .last()
                .filter(|ls| is_segment_already_suppressed(ls, &flushed.starts, &flushed.ends))
                .cloned();
            let is_duplicate_of_anchored_failure = !new_turn_started_for_this_failure
                && (flushed
                    .anchored_failure_floor
                    .is_some_and(|af| max_row_seq <= af)
                    || suppressed_last_seg.is_some());
            if is_duplicate_of_anchored_failure {
                let strict_prior = strict_rows_before_terminal_turn(&rows);
                let prior_settled =
                    latest_completed_turn_end_seq(&strict_prior).or(owner_settled_now);
                let new_floor = flushed.anchored_failure_floor.unwrap_or(0).max(
                    suppressed_last_seg
                        .as_ref()
                        .map_or(max_row_seq, |ls| ls.max_seq),
                );
                if let Some(last_seg) = suppressed_last_seg {
                    let dup_keys = format_bb_segment_keys(
                        &last_seg.start_seqs,
                        last_seg.end_seq,
                        Some(new_floor),
                        Some(&activity),
                        false,
                    );
                    if !self
                        .record_suppressed_bb_segment(
                            &wave,
                            &role,
                            &thread,
                            (
                                last_seg.start_seqs.clone(),
                                last_seg.end_seq,
                                Some(new_floor),
                            ),
                            Some((activity.clone(), Some(new_floor), sequence)),
                            false,
                        )
                        .await
                    {
                        let can_observe_act = !check_live_before_activity
                            || self.is_current_live_thread(&wave, &role, &thread).await;
                        if can_observe_act
                            && self
                                .try_wave_observe(
                                    wave.clone(),
                                    role.clone(),
                                    Observation::activity_with_seq_and_bounds(
                                        activity,
                                        thread.clone(),
                                        sequence,
                                        prior_settled,
                                        dup_keys,
                                    ),
                                )
                                .await
                        {
                            let _ = self.owner.send(OwnerMsg::SuppressTurn {
                                wave,
                                role,
                                thread,
                                start_seqs: last_seg.start_seqs,
                                end_seq: last_seg.end_seq,
                                floor_seq: Some(new_floor),
                                consume_turn_started: false,
                            });
                        }
                        return;
                    }
                }
                let prior_rows = rows_before_terminal_turn(&rows);
                let _ = self
                    .mirror_outstanding_turns_from_tail(&wave, &role, &thread, &prior_rows)
                    .await;
                let can_observe_act = !check_live_before_activity
                    || self.is_current_live_thread(&wave, &role, &thread).await;
                if can_observe_act
                    && !self
                        .try_wave_observe(
                            wave.clone(),
                            role.clone(),
                            Observation::activity_with_seq_and_bounds(
                                activity.clone(),
                                thread.clone(),
                                sequence,
                                prior_settled,
                                Vec::new(),
                            ),
                        )
                        .await
                {
                    let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                        wave,
                        role,
                        thread,
                        start_seqs: Vec::new(),
                        end_seq: None,
                        floor_seq: Some(new_floor),
                        failure: Some((activity, Some(new_floor), sequence)),
                        consume_turn_started: false,
                    });
                }
                return;
            }

            self.commit_bb_failure_ticket(
                &wave,
                &role,
                &thread,
                (Some(settled_floor), 0, None),
                activity,
                sequence,
                check_live_before_activity,
            )
            .await;
        })
    }

    #[cfg(test)]
    async fn on_thread_signal(&self, up: protocol::Up) {
        let guard = self.acquire_terminal_signal_guard(&up);
        self.on_thread_signal_with_guard(up, guard).await;
    }

    fn on_thread_signal_with_guard(
        &self,
        up: protocol::Up,
        queued_guard: Option<QueuedTerminalSignalGuard>,
    ) -> BoxFut<'_, ()> {
        Box::pin(async move {
            let _reconcile_guard = self.reconcile_lock.lock().await;
            drop(queued_guard);
            match up {
                protocol::Up::Thread {
                    signal,
                    thread_id,
                    meta,
                    error,
                    stop_reason,
                    model,
                    account,
                    sequence,
                    input_accepted,
                    ..
                } => {
                    let Ok(thread) = BbThreadId::parse(thread_id) else {
                        return;
                    };
                    let (wave, role, attempt, retiring) = match self
                        .resolve_worker_identity_checked(&thread, meta.as_ref())
                        .await
                    {
                        BbIdentityResolution::Resolved(w, r, a, ret) => (w, r, a, ret),
                        BbIdentityResolution::LateSpawnOnRetired(w, r, a) => {
                            if !matches!(signal, protocol::ThreadSignal::Archived)
                                && !self
                                    .try_wave_observe(
                                        w.clone(),
                                        r.clone(),
                                        Observation::Spawned {
                                            attempt: a,
                                            thread: thread.clone(),
                                        },
                                    )
                                    .await
                            {
                                self.enqueue_pending_late_spawn((w, r, a, thread));
                            }
                            return;
                        }
                        BbIdentityResolution::NotWorker => return,
                        BbIdentityResolution::TransientError(maybe_target) => {
                            if let Some((w, r, a)) = maybe_target {
                                if matches!(signal, protocol::ThreadSignal::Archived) {
                                    self.enqueue_pending_archive((w, r, a, thread));
                                } else {
                                    self.enqueue_pending_late_spawn((w, r, a, thread));
                                }
                            }
                            return;
                        }
                    };
                    if retiring {
                        if matches!(signal, protocol::ThreadSignal::Archived) {
                            self.handle_thread_archived(wave, role, thread, attempt)
                                .await;
                        }
                        return;
                    }
                    let parsed_model = model
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .and_then(|m| ModelId::parse(m).ok());
                    let parsed_account = account
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned);
                    match signal {
                        protocol::ThreadSignal::Created => {
                            self.call_wave_observe(
                                wave.clone(),
                                role.clone(),
                                Observation::Spawned {
                                    attempt,
                                    thread: thread.clone(),
                                },
                            )
                            .await;
                            self.observe_runtime_meta_if_present(
                                &wave,
                                &role,
                                &thread,
                                attempt,
                                parsed_model,
                                parsed_account,
                            )
                            .await;
                        }
                        protocol::ThreadSignal::Active => {
                            self.call_wave_observe(
                                wave.clone(),
                                role.clone(),
                                Observation::Spawned {
                                    attempt,
                                    thread: thread.clone(),
                                },
                            )
                            .await;
                            self.observe_runtime_meta_if_present(
                                &wave,
                                &role,
                                &thread,
                                attempt,
                                parsed_model,
                                parsed_account,
                            )
                            .await;
                            let (obs_ok, obs_applied) = self
                                .try_wave_observe_detailed(
                                    wave.clone(),
                                    role.clone(),
                                    Observation::activity_with_seq_and_bounds(
                                        Activity::Working,
                                        thread.clone(),
                                        sequence,
                                        None,
                                        Vec::new(),
                                    ),
                                )
                                .await;
                            if !obs_ok || obs_applied || sequence.is_none() {
                                let _ = self.owner.send(OwnerMsg::NoteTurnStartedAfterFailure {
                                    wave,
                                    role,
                                    thread,
                                });
                            }
                        }
                        protocol::ThreadSignal::Idle => {
                            let direct_refusal = stop_reason
                                .as_deref()
                                .filter(|sr| rex_wave_api::wave::is_refusal_stop_reason(sr))
                                .map(str::to_owned);
                            if direct_refusal.is_none() && self.has_queued_terminal_signal(&thread)
                            {
                                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                                    wave,
                                    role,
                                    thread,
                                    since_end_seq: None,
                                    mark_unknown_dirty: true,
                                });
                                return;
                            }
                            let rows_res =
                                self.fetch_recent_terminal_turn_rows_checked(&thread).await;
                            let row_refusal = if direct_refusal.is_some() {
                                None
                            } else {
                                rows_res
                                    .as_ref()
                                    .ok()
                                    .and_then(|(rows, _)| refusal_from_latest_turn(rows))
                            };
                            if let Some(reason) = direct_refusal.or(row_refusal) {
                                self.handle_terminal_failure_signal(
                                    (wave, role, attempt, thread),
                                    Activity::Refused { reason },
                                    sequence,
                                    rows_res,
                                    (parsed_model, parsed_account),
                                    true,
                                )
                                .await;
                                return;
                            }
                            if self.has_queued_terminal_signal(&thread) {
                                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                                    wave,
                                    role,
                                    thread,
                                    since_end_seq: None,
                                    mark_unknown_dirty: true,
                                });
                                return;
                            }
                            if !self
                                .try_wave_observe(
                                    wave.clone(),
                                    role.clone(),
                                    Observation::Spawned {
                                        attempt,
                                        thread: thread.clone(),
                                    },
                                )
                                .await
                            {
                                self.record_post_failure_idle_boundary(&wave, &role, &thread, None)
                                    .await;
                                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                                    wave,
                                    role,
                                    thread,
                                    since_end_seq: None,
                                    mark_unknown_dirty: true,
                                });
                                return;
                            }
                            let Ok((rows, initial_incomplete)) = rows_res else {
                                self.record_post_failure_idle_boundary(&wave, &role, &thread, None)
                                    .await;
                                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                                    wave,
                                    role,
                                    thread,
                                    since_end_seq: None,
                                    mark_unknown_dirty: true,
                                });
                                return;
                            };
                            let max_row_seq = rows
                                .iter()
                                .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                                .max();
                            if initial_incomplete {
                                self.record_post_failure_idle_boundary(
                                    &wave,
                                    &role,
                                    &thread,
                                    max_row_seq,
                                )
                                .await;
                                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                                    wave,
                                    role,
                                    thread,
                                    since_end_seq: None,
                                    mark_unknown_dirty: true,
                                });
                                return;
                            }
                            let fseq_now = max_row_seq.unwrap_or(0);
                            let (row_model, row_account) = extract_runtime_meta_from_rows(&rows);
                            self.observe_runtime_meta_if_present(
                                &wave,
                                &role,
                                &thread,
                                attempt,
                                parsed_model.or(row_model),
                                parsed_account.or(row_account),
                            )
                            .await;
                            let Some(mut flushed) = self
                                .flush_and_hydrate_bb_suppressions(&wave, &role, &thread)
                                .await
                            else {
                                self.record_post_failure_idle_boundary(
                                    &wave,
                                    &role,
                                    &thread,
                                    max_row_seq,
                                )
                                .await;
                                return;
                            };
                            let mut working_rows = rows;
                            if !flushed.open_tickets.is_empty() {
                                let min_base = flushed
                                    .open_tickets
                                    .iter()
                                    .map(|u| u.baseline_seq)
                                    .min()
                                    .unwrap_or(0);
                                let min_row_seq = working_rows
                                    .iter()
                                    .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                                    .min()
                                    .unwrap_or(0);
                                if min_row_seq > min_base.saturating_add(1) {
                                    let (full_rows, incomplete) = self
                                        .fetch_all_thread_rows_through(
                                            &thread,
                                            &working_rows,
                                            false,
                                            true,
                                        )
                                        .await;
                                    if incomplete {
                                        self.record_post_failure_idle_boundary(
                                            &wave,
                                            &role,
                                            &thread,
                                            max_row_seq,
                                        )
                                        .await;
                                        let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                                            wave,
                                            role,
                                            thread,
                                            since_end_seq: None,
                                            mark_unknown_dirty: true,
                                        });
                                        return;
                                    }
                                    working_rows = full_rows;
                                }
                                let Some((unresolved_act, unresolved_base, has_unresolved)) = self
                                    .resolve_unanchored_failures_in_rows(
                                        &wave,
                                        &role,
                                        &thread,
                                        &working_rows,
                                        &mut flushed,
                                    )
                                    .await
                                else {
                                    self.record_post_failure_idle_boundary(
                                        &wave,
                                        &role,
                                        &thread,
                                        max_row_seq,
                                    )
                                    .await;
                                    return;
                                };
                                if has_unresolved {
                                    if let Some(safe_max) = unresolved_base.filter(|&b| b > 0) {
                                        let safe_rows: Vec<serde_json::Value> = working_rows
                                            .iter()
                                            .filter(|r| {
                                                r.get("seq").and_then(|v| v.as_u64()).unwrap_or(0)
                                                    <= safe_max
                                            })
                                            .cloned()
                                            .collect();
                                        let _ = self
                                            .mirror_outstanding_turns_from_tail(
                                                &wave, &role, &thread, &safe_rows,
                                            )
                                            .await;
                                    }
                                    if let Some(act) = unresolved_act
                                        && self.is_current_live_thread(&wave, &role, &thread).await
                                        && self
                                            .try_wave_observe(
                                                wave.clone(),
                                                role.clone(),
                                                Observation::activity_with_bounds(
                                                    act,
                                                    thread.clone(),
                                                    unresolved_base,
                                                    Vec::new(),
                                                ),
                                            )
                                            .await
                                    {
                                        let _ = self.owner.send(
                                            OwnerMsg::MarkTicketActivityCommitted {
                                                wave: wave.clone(),
                                                role: role.clone(),
                                                thread: thread.clone(),
                                            },
                                        );
                                    }
                                    self.record_post_failure_idle_boundary(
                                        &wave,
                                        &role,
                                        &thread,
                                        unresolved_base,
                                    )
                                    .await;
                                    let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                                        wave,
                                        role,
                                        thread,
                                        since_end_seq: None,
                                        mark_unknown_dirty: true,
                                    });
                                    return;
                                }
                            }
                            let auth_activity = self.authoritative_activity(&wave, &role).await;
                            let auth_terminal_failure = matches!(
                                auth_activity,
                                Some(Activity::Refused { .. } | Activity::Errored { .. })
                            );
                            let has_active_failure = flushed.anchored_failure_floor.is_some()
                                || flushed.unsaved_failure.is_some()
                                || auth_terminal_failure;
                            if has_active_failure {
                                let max_sup_seq = flushed
                                    .starts
                                    .last()
                                    .copied()
                                    .into_iter()
                                    .chain(flushed.ends.last().copied())
                                    .max();
                                let effective_floor = flushed
                                    .anchored_failure_floor
                                    .or_else(|| {
                                        flushed.unsaved_failure.as_ref().and_then(|(_, s, _)| *s)
                                    })
                                    .or(max_sup_seq);
                                let mut recovered = has_unsuppressed_turn_after(
                                    &working_rows,
                                    &flushed.starts,
                                    &flushed.ends,
                                    effective_floor,
                                );
                                let needs_backfill = effective_floor.is_some_and(|fseq| {
                                    working_rows.len() >= 200
                                        || working_rows
                                            .iter()
                                            .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                                            .min()
                                            .is_some_and(|min_s| min_s > fseq)
                                });
                                if needs_backfill && let Some(fseq) = effective_floor {
                                    let (full_rows, incomplete) = self
                                        .fetch_all_thread_rows_through(
                                            &thread,
                                            &working_rows,
                                            false,
                                            true,
                                        )
                                        .await;
                                    if incomplete {
                                        self.record_post_failure_idle_boundary(
                                            &wave,
                                            &role,
                                            &thread,
                                            Some(fseq),
                                        )
                                        .await;
                                        let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                                            wave,
                                            role,
                                            thread,
                                            since_end_seq: None,
                                            mark_unknown_dirty: true,
                                        });
                                        return;
                                    }
                                    working_rows = full_rows;
                                    recovered = has_unsuppressed_turn_after(
                                        &working_rows,
                                        &flushed.starts,
                                        &flushed.ends,
                                        Some(fseq),
                                    );
                                }
                                if !recovered {
                                    let segments = extract_bb_turn_segments(&working_rows);
                                    let tail_ok = if effective_floor.is_none() {
                                        let (sup_starts, sup_end, sup_max) = match segments.last() {
                                            Some(seg) => {
                                                (seg.start_seqs.clone(), seg.end_seq, seg.max_seq)
                                            }
                                            None => (Vec::new(), None, fseq_now),
                                        };
                                        if !self
                                            .record_suppressed_bb_segment(
                                                &wave,
                                                &role,
                                                &thread,
                                                (sup_starts, sup_end, Some(sup_max)),
                                                flushed.unsaved_failure.clone(),
                                                false,
                                            )
                                            .await
                                        {
                                            self.record_post_failure_idle_boundary(
                                                &wave,
                                                &role,
                                                &thread,
                                                Some(sup_max),
                                            )
                                            .await;
                                            return;
                                        }
                                        let prior_rows = rows_before_terminal_turn(&working_rows);
                                        self.mirror_outstanding_turns_from_tail(
                                            &wave,
                                            &role,
                                            &thread,
                                            &prior_rows,
                                        )
                                        .await
                                    } else {
                                        if let Some(last_seg) = segments.last() {
                                            let already_fully_recorded = last_seg
                                                .start_seqs
                                                .iter()
                                                .all(|s| *s == 0 || flushed.starts.contains(s))
                                                && last_seg.end_seq.is_none_or(|e| {
                                                    e == 0 || flushed.ends.contains(&e)
                                                })
                                                && flushed
                                                    .anchored_failure_floor
                                                    .is_some_and(|af| af >= last_seg.max_seq);
                                            if is_segment_already_suppressed(
                                                last_seg,
                                                &flushed.starts,
                                                &flushed.ends,
                                            ) && !already_fully_recorded
                                                && !self
                                                    .record_suppressed_bb_segment(
                                                        &wave,
                                                        &role,
                                                        &thread,
                                                        (
                                                            last_seg.start_seqs.clone(),
                                                            last_seg.end_seq,
                                                            Some(last_seg.max_seq),
                                                        ),
                                                        flushed.unsaved_failure.clone(),
                                                        false,
                                                    )
                                                    .await
                                            {
                                                self.record_post_failure_idle_boundary(
                                                    &wave,
                                                    &role,
                                                    &thread,
                                                    effective_floor,
                                                )
                                                .await;
                                                return;
                                            }
                                        }
                                        self.mirror_outstanding_turns_from_tail(
                                            &wave,
                                            &role,
                                            &thread,
                                            &working_rows,
                                        )
                                        .await
                                    };
                                    let idle_floor = effective_floor.unwrap_or(fseq_now);
                                    if let Some((fail_act, _, fail_hseq)) = flushed.unsaved_failure
                                        && self.is_current_live_thread(&wave, &role, &thread).await
                                        && !self
                                            .try_wave_observe(
                                                wave.clone(),
                                                role.clone(),
                                                Observation::activity_with_seq_and_bounds(
                                                    fail_act.clone(),
                                                    thread.clone(),
                                                    fail_hseq,
                                                    None,
                                                    Vec::new(),
                                                ),
                                            )
                                            .await
                                    {
                                        let _ =
                                            self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                                                wave: wave.clone(),
                                                role: role.clone(),
                                                thread: thread.clone(),
                                                start_seqs: Vec::new(),
                                                end_seq: None,
                                                floor_seq: Some(idle_floor),
                                                failure: Some((
                                                    fail_act,
                                                    Some(idle_floor),
                                                    fail_hseq,
                                                )),
                                                consume_turn_started: false,
                                            });
                                        self.record_post_failure_idle_boundary(
                                            &wave,
                                            &role,
                                            &thread,
                                            Some(idle_floor),
                                        )
                                        .await;
                                        return;
                                    }
                                    if !tail_ok {
                                        let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                                            wave: wave.clone(),
                                            role: role.clone(),
                                            thread: thread.clone(),
                                            since_end_seq: None,
                                            mark_unknown_dirty: true,
                                        });
                                    }
                                    self.record_post_failure_idle_boundary(
                                        &wave,
                                        &role,
                                        &thread,
                                        Some(idle_floor),
                                    )
                                    .await;
                                    return;
                                }
                            }
                            if self.has_queued_terminal_signal(&thread) {
                                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                                    wave,
                                    role,
                                    thread,
                                    since_end_seq: None,
                                    mark_unknown_dirty: true,
                                });
                                return;
                            }
                            if self
                                .mirror_outstanding_turns_from_tail(
                                    &wave,
                                    &role,
                                    &thread,
                                    &working_rows,
                                )
                                .await
                                && !self.has_queued_terminal_signal(&thread)
                                && self.is_current_live_thread(&wave, &role, &thread).await
                            {
                                let settled_seq = latest_completed_turn_end_seq(&working_rows);
                                if self
                                    .try_wave_observe(
                                        wave.clone(),
                                        role.clone(),
                                        Observation::activity_with_seq_and_bounds(
                                            Activity::Idle,
                                            thread.clone(),
                                            sequence,
                                            settled_seq,
                                            Vec::new(),
                                        ),
                                    )
                                    .await
                                {
                                    let _ = self.owner.send(OwnerMsg::ClearUnsavedFailure {
                                        wave,
                                        role,
                                        thread,
                                        settled_seq,
                                    });
                                } else {
                                    let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                                        wave,
                                        role,
                                        thread,
                                        since_end_seq: None,
                                        mark_unknown_dirty: true,
                                    });
                                }
                            }
                        }
                        protocol::ThreadSignal::Failed => {
                            let msg = error.unwrap_or_else(|| "BB thread failed".into());
                            let is_direct_refusal = stop_reason
                                .as_deref()
                                .is_some_and(rex_wave_api::wave::is_refusal_stop_reason)
                                || rex_wave_api::wave::is_refusal_error_text(&msg);
                            let direct_failure_activity = || {
                                if is_direct_refusal {
                                    let reason = match stop_reason.as_deref() {
                                        Some(sr)
                                            if !msg
                                                .to_ascii_lowercase()
                                                .contains(&sr.to_ascii_lowercase()) =>
                                        {
                                            format!("{sr}: {msg}")
                                        }
                                        _ => msg.clone(),
                                    };
                                    Activity::Refused { reason }
                                } else {
                                    Activity::Errored { error: msg.clone() }
                                }
                            };
                            let rows_res =
                                self.fetch_recent_terminal_turn_rows_checked(&thread).await;
                            if input_accepted == Some(false) {
                                let activity = direct_failure_activity();
                                if !self
                                    .try_wave_observe(
                                        wave.clone(),
                                        role.clone(),
                                        Observation::Spawned {
                                            attempt,
                                            thread: thread.clone(),
                                        },
                                    )
                                    .await
                                {
                                    let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                                        wave,
                                        role,
                                        thread,
                                        start_seqs: Vec::new(),
                                        end_seq: None,
                                        floor_seq: None,
                                        failure: Some((activity, None, sequence)),
                                        consume_turn_started: false,
                                    });
                                    return;
                                }
                                let mut settled_seq = None;
                                if let Ok((ref rows, false)) = rows_res {
                                    let (row_model, row_account) =
                                        extract_runtime_meta_from_rows(rows);
                                    self.observe_runtime_meta_if_present(
                                        &wave,
                                        &role,
                                        &thread,
                                        attempt,
                                        parsed_model.or(row_model),
                                        parsed_account.or(row_account),
                                    )
                                    .await;
                                    let _ = self
                                        .mirror_outstanding_turns_from_tail(
                                            &wave, &role, &thread, rows,
                                        )
                                        .await;
                                    settled_seq = latest_completed_turn_end_seq(rows);
                                } else {
                                    self.observe_runtime_meta_if_present(
                                        &wave,
                                        &role,
                                        &thread,
                                        attempt,
                                        parsed_model,
                                        parsed_account,
                                    )
                                    .await;
                                }
                                if !self
                                    .try_wave_observe(
                                        wave.clone(),
                                        role.clone(),
                                        Observation::activity_with_seq_and_bounds(
                                            activity.clone(),
                                            thread.clone(),
                                            sequence,
                                            settled_seq,
                                            Vec::new(),
                                        ),
                                    )
                                    .await
                                {
                                    let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                                        wave,
                                        role,
                                        thread,
                                        start_seqs: Vec::new(),
                                        end_seq: None,
                                        floor_seq: settled_seq,
                                        failure: Some((activity, settled_seq, sequence)),
                                        consume_turn_started: false,
                                    });
                                }
                                return;
                            }
                            let row_refusal = if is_direct_refusal {
                                None
                            } else {
                                rows_res
                                    .as_ref()
                                    .ok()
                                    .and_then(|(rows, _)| refusal_from_latest_turn(rows))
                            };
                            let activity = if let Some(reason) = row_refusal {
                                Activity::Refused { reason }
                            } else {
                                direct_failure_activity()
                            };
                            self.handle_terminal_failure_signal(
                                (wave, role, attempt, thread),
                                activity,
                                sequence,
                                rows_res,
                                (parsed_model, parsed_account),
                                false,
                            )
                            .await;
                        }
                        protocol::ThreadSignal::Archived => {
                            self.handle_thread_archived(wave, role, thread, attempt)
                                .await;
                        }
                    }
                }
                protocol::Up::Interaction {
                    thread_id,
                    meta,
                    interaction,
                    sequence,
                } => {
                    let Ok(thread) = BbThreadId::parse(thread_id) else {
                        return;
                    };
                    let Some(pending) = parse_pending_interaction(&interaction) else {
                        return;
                    };
                    let (wave, role, attempt, retiring) = match self
                        .resolve_worker_identity_checked(&thread, meta.as_ref())
                        .await
                    {
                        BbIdentityResolution::Resolved(w, r, a, ret) => (w, r, a, ret),
                        BbIdentityResolution::LateSpawnOnRetired(w, r, a) => {
                            if !self
                                .try_wave_observe(
                                    w.clone(),
                                    r.clone(),
                                    Observation::Spawned {
                                        attempt: a,
                                        thread: thread.clone(),
                                    },
                                )
                                .await
                            {
                                self.enqueue_pending_late_spawn((w, r, a, thread));
                            }
                            return;
                        }
                        BbIdentityResolution::NotWorker => {
                            return;
                        }
                        BbIdentityResolution::TransientError(maybe_target) => {
                            if let Some((w, r, a)) = maybe_target {
                                self.enqueue_pending_late_spawn((w, r, a, thread));
                            }
                            return;
                        }
                    };
                    if retiring {
                        return;
                    }
                    self.call_wave_observe(
                        wave.clone(),
                        role.clone(),
                        Observation::Spawned {
                            attempt,
                            thread: thread.clone(),
                        },
                    )
                    .await;
                    self.call_wave_observe(
                        wave,
                        role,
                        Observation::activity_with_seq_and_bounds(
                            Activity::Blocked {
                                interaction: pending,
                            },
                            thread,
                            sequence,
                            None,
                            Vec::new(),
                        ),
                    )
                    .await;
                }
                _ => {}
            }
        })
    }

    async fn on_tool_call(
        self: &Arc<Self>,
        call_id: String,
        thread_raw: String,
        meta: Option<protocol::WaveMeta>,
        tool: String,
        args: serde_json::Value,
    ) {
        let send_reply = |ok: bool, text: String| async move {
            let _ = self
                .fire(protocol::Down::ToolResult { call_id, ok, text })
                .await;
        };

        let Ok(thread) = BbThreadId::parse(thread_raw) else {
            send_reply(false, "invalid BB thread id".into()).await;
            return;
        };
        let Some((wave, role, _, _)) = self.resolve_worker_identity(&thread, meta.as_ref()).await
        else {
            send_reply(false, format!("unrecognized wave worker thread {thread}")).await;
            return;
        };
        let Some(backend) = self.backend.get().cloned() else {
            send_reply(false, "rex-wave router unavailable".into()).await;
            return;
        };

        let router_handles_park = backend.handles_worker_wait_parking();
        let aborted_wait = Arc::new(AtomicBool::new(false));
        let worker_client = WorkerToolClient {
            bridge: self.clone(),
            backend,
            me: Principal::Worker {
                wave: wave.clone(),
                role: role.clone(),
            },
            wave: wave.clone(),
            role: role.clone(),
            thread,
            aborted_wait: aborted_wait.clone(),
        };

        if tool == "run_code" {
            let Some(runner) = self.code_runner.as_ref() else {
                send_reply(false, "run_code runner is not configured".into()).await;
                return;
            };
            let res = (runner)(worker_client, args).await;
            let key = (wave, role);
            if !router_handles_park && aborted_wait.load(Ordering::Relaxed) {
                self.restore_fallback_working_if_idle(&key).await;
            }
            match res {
                Ok(text) => send_reply(true, text).await,
                Err(err) => send_reply(false, err).await,
            }
            return;
        }

        let wire_json = serde_json::json!({ "cmd": tool, "args": args });
        let cmd: WireCommand = match serde_json::from_value(wire_json) {
            Ok(c) => c,
            Err(e) => {
                send_reply(false, format!("invalid arguments for {tool}: {e}")).await;
                return;
            }
        };

        match worker_client.call_wire(cmd).await {
            Ok(reply) => {
                let val = serde_json::to_value(&reply).unwrap_or(serde_json::Value::Null);
                let payload = val.get("value").unwrap_or(&val);
                let text = serde_json::to_string(payload).unwrap_or_else(|_| "null".into());
                send_reply(true, text).await;
            }
            Err(err) => {
                send_reply(false, err.to_string()).await;
            }
        }
    }

    async fn authoritative_activity(&self, wave: &WaveSlug, role: &RoleName) -> Option<Activity> {
        let backend = self.backend.get()?;
        let me = Principal::System {
            part: SystemPart::BbBridge,
        };
        let WireReply::WaveView(snap) = backend
            .call_as(me, WireCommand::WaveView(WaveView { wave: wave.clone() }))
            .await
            .ok()?
        else {
            return None;
        };
        snap.workers.into_iter().find_map(|(r, _, phase)| {
            if &r == role
                && let WorkerPhase::Live { activity, .. } = phase
            {
                Some(activity)
            } else {
                None
            }
        })
    }

    async fn fetch_recent_thread_rows_checked(
        &self,
        thread: &BbThreadId,
    ) -> Result<Vec<serde_json::Value>, HostError> {
        let rows_val = self
            .rpc(protocol::Down::EventsPage {
                req_id: 0,
                thread_id: thread.to_string(),
                after_seq: None,
                before_seq: None,
                limit: 200,
                order: Some(protocol::EventsOrder::Desc),
            })
            .await?;
        Ok(rows_val.as_array().cloned().unwrap_or_default())
    }

    async fn fetch_recent_terminal_turn_rows_checked(
        &self,
        thread: &BbThreadId,
    ) -> Result<(Vec<serde_json::Value>, bool), HostError> {
        let mut combined = self.fetch_recent_thread_rows_checked(thread).await?;
        let has_turn_marker = combined.iter().any(|r| {
            matches!(
                r.get("type").and_then(|v| v.as_str()),
                Some("turn/completed" | "turn/started" | "client/turn/start")
            )
        });
        if combined.len() < 200 || has_turn_marker {
            return Ok((combined, false));
        }
        let mut before_seq = combined
            .iter()
            .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
            .min();
        let mut backscan_incomplete = false;
        for page_idx in 0..MAX_TURN_BACKSCAN_PAGES {
            let Some(cur_before) = before_seq.filter(|&b| b > 1) else {
                break;
            };
            let Ok(rows_val) = self
                .rpc(protocol::Down::EventsPage {
                    req_id: 0,
                    thread_id: thread.to_string(),
                    after_seq: None,
                    before_seq: Some(cur_before),
                    limit: 200,
                    order: Some(protocol::EventsOrder::Desc),
                })
                .await
            else {
                backscan_incomplete = true;
                break;
            };
            let Some(page) = rows_val.as_array() else {
                backscan_incomplete = true;
                break;
            };
            if page.is_empty() {
                break;
            }
            let count = page.len();
            let mut next_before = cur_before;
            let mut saw_start = false;
            for row in page {
                if let Some(s) = row.get("seq").and_then(|v| v.as_u64())
                    && s < next_before
                {
                    next_before = s;
                }
                if matches!(
                    row.get("type").and_then(|v| v.as_str()),
                    Some("turn/started" | "client/turn/start")
                ) {
                    saw_start = true;
                }
                combined.push(row.clone());
            }
            if saw_start || count < 200 || next_before <= 1 || next_before == cur_before {
                break;
            }
            before_seq = Some(next_before);
            if page_idx % 8 == 7 {
                tokio::task::yield_now().await;
            }
        }
        Ok((combined, backscan_incomplete))
    }

    #[cfg(test)]
    async fn fetch_recent_thread_rows(&self, thread: &BbThreadId) -> Vec<serde_json::Value> {
        self.fetch_recent_thread_rows_checked(thread)
            .await
            .unwrap_or_default()
    }

    async fn backfill_latest_turn_rows(
        &self,
        thread: &BbThreadId,
        initial_rows: &[serde_json::Value],
        ever_connected: bool,
    ) -> (Vec<serde_json::Value>, bool, bool) {
        let Some(mut before_seq) = latest_completed_turn_missing_start_boundary(initial_rows)
        else {
            let reached_origin = initial_rows
                .iter()
                .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                .min()
                .is_some_and(|s| s <= 1);
            return (initial_rows.to_vec(), false, reached_origin);
        };
        let mut combined = initial_rows.to_vec();
        let mut complete = false;
        let mut reached_origin = false;
        for _ in 0..MAX_TURN_BACKSCAN_PAGES {
            let Ok(rows_val) = self
                .rpc(protocol::Down::EventsPage {
                    req_id: 0,
                    thread_id: thread.to_string(),
                    after_seq: None,
                    before_seq: Some(before_seq),
                    limit: 200,
                    order: Some(protocol::EventsOrder::Desc),
                })
                .await
            else {
                break;
            };
            let Some(page) = rows_val.as_array() else {
                break;
            };
            if page.is_empty() {
                complete = true;
                reached_origin = true;
                break;
            }
            let count = page.len();
            let prev_before = before_seq;
            let mut found_boundary = false;
            for row in page {
                if let Some(s) = row.get("seq").and_then(|v| v.as_u64())
                    && s < before_seq
                {
                    before_seq = s;
                }
                if matches!(
                    row.get("type").and_then(|v| v.as_str()),
                    Some("turn/started" | "client/turn/start" | "turn/completed")
                ) {
                    found_boundary = true;
                }
                combined.push(row.clone());
            }
            if count < 200 || before_seq <= 1 {
                complete = true;
                reached_origin = true;
                break;
            }
            if found_boundary {
                complete = true;
                break;
            }
            if before_seq == prev_before {
                break;
            }
        }
        let history_incomplete = ever_connected && !complete;
        (combined, history_incomplete, reached_origin)
    }

    async fn fetch_all_thread_rows_through(
        &self,
        thread: &BbThreadId,
        working_rows: &[serde_json::Value],
        already_reached_origin: bool,
        ever_connected: bool,
    ) -> (Vec<serde_json::Value>, bool) {
        if !ever_connected || already_reached_origin {
            return (working_rows.to_vec(), false);
        }
        let Some(mut before_seq) = working_rows
            .iter()
            .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
            .min()
            .filter(|&s| s > 1)
        else {
            return (working_rows.to_vec(), false);
        };
        let mut combined = working_rows.to_vec();
        let mut reached_origin = false;
        for _ in 0..MAX_TURN_BACKSCAN_PAGES {
            let Ok(rows_val) = self
                .rpc(protocol::Down::EventsPage {
                    req_id: 0,
                    thread_id: thread.to_string(),
                    after_seq: None,
                    before_seq: Some(before_seq),
                    limit: 200,
                    order: Some(protocol::EventsOrder::Desc),
                })
                .await
            else {
                break;
            };
            let Some(page) = rows_val.as_array() else {
                break;
            };
            if page.is_empty() {
                reached_origin = true;
                break;
            }
            let count = page.len();
            let prev_before = before_seq;
            for row in page {
                if let Some(s) = row.get("seq").and_then(|v| v.as_u64())
                    && s < before_seq
                {
                    before_seq = s;
                }
                combined.push(row.clone());
            }
            if count < 200 || before_seq <= 1 {
                reached_origin = true;
                break;
            }
            if before_seq == prev_before {
                break;
            }
        }
        (combined, !reached_origin)
    }

    async fn can_archive_worker_for_thread(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        expected_attempt: u32,
    ) -> Option<bool> {
        if !is_bb_thread_id(thread) {
            return Some(false);
        }
        if let Some(backend) = self.backend.get() {
            let snap = match backend
                .call_as(
                    Principal::System {
                        part: SystemPart::BbBridge,
                    },
                    WaveView { wave: wave.clone() }.into_wire(),
                )
                .await
            {
                Ok(WireReply::WaveView(snap)) => snap,
                Ok(_) | Err(ApiError::NotFound { .. }) => return Some(false),
                Err(_) => return None,
            };
            return Some(snap.workers.iter().any(|(r, spec, phase)| {
                r == role
                    && match phase {
                        WorkerPhase::Live { thread: t, .. }
                        | WorkerPhase::Retiring { thread: t, .. } => t == thread,
                        WorkerPhase::Requested { attempt } => {
                            *attempt == expected_attempt && self.routes_to_bb(&spec.provider)
                        }
                        WorkerPhase::Retired { .. } | WorkerPhase::Failed { .. } => false,
                    }
            }));
        }
        let (tx, rx) = oneshot::channel();
        if self
            .owner
            .send(OwnerMsg::LookupByRole {
                wave: wave.clone(),
                role: role.clone(),
                reply: tx,
            })
            .is_err()
        {
            return Some(false);
        }
        match rx.await {
            Ok(Some(rec)) => Some(
                !rec.foreign_bound
                    && rec.attempt == expected_attempt
                    && rec.thread.as_ref() == Some(thread),
            ),
            _ => Some(false),
        }
    }

    async fn handle_thread_archived(
        &self,
        wave: WaveSlug,
        role: RoleName,
        thread: BbThreadId,
        attempt: u32,
    ) {
        let key: PendingArchiveKey = (wave.clone(), role.clone(), attempt, thread.clone());
        match self
            .can_archive_worker_for_thread(&wave, &role, &thread, attempt)
            .await
        {
            Some(true) => {
                if self
                    .try_wave_observe(wave, role, Observation::archived_for(thread, Some(attempt)))
                    .await
                {
                    self.pending_archives
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&key);
                } else {
                    self.enqueue_pending_archive(key);
                }
            }
            Some(false) => {
                self.pending_archives
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&key);
            }
            None => {
                self.enqueue_pending_archive(key);
            }
        }
    }

    async fn is_current_live_thread(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
    ) -> bool {
        let (tx, rx) = oneshot::channel();
        if self
            .owner
            .send(OwnerMsg::LookupByRole {
                wave: wave.clone(),
                role: role.clone(),
                reply: tx,
            })
            .is_err()
        {
            return false;
        }
        match rx.await {
            Ok(Some(rec)) => !rec.foreign_bound && rec.live && rec.thread.as_ref() == Some(thread),
            Ok(None) => true,
            Err(_) => false,
        }
    }

    async fn mirror_outstanding_turns_from_tail(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        rows: &[serde_json::Value],
    ) -> bool {
        let Some(FlushedSuppressionState {
            starts: hyd_starts,
            ends: hyd_ends,
            ..
        }) = self
            .flush_and_hydrate_bb_suppressions(wave, role, thread)
            .await
        else {
            let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                since_end_seq: None,
                mark_unknown_dirty: true,
            });
            return false;
        };
        let (cur_tx, cur_rx) = oneshot::channel();
        let _ = self.owner.send(OwnerMsg::WorkerMirrorCursor {
            wave: wave.clone(),
            role: role.clone(),
            thread: thread.clone(),
            reply: cur_tx,
        });
        let (
            _cursor_seq,
            pending_mirror_since,
            last_mirrored_end_seq,
            ever_connected,
            mut suppressed_start_seqs,
            mut suppressed_end_seqs,
        ) = cur_rx
            .await
            .unwrap_or((None, None, 0, false, BTreeSet::new(), BTreeSet::new()));
        suppressed_start_seqs.extend(hyd_starts);
        suppressed_end_seqs.extend(hyd_ends);
        let settled_floor = match (pending_mirror_since, last_mirrored_end_seq) {
            (Some(pend), last_m) if last_m > 0 => last_m.min(pend.saturating_sub(1)),
            (Some(pend), _) => pend.saturating_sub(1),
            (None, last_m) => last_m,
        };
        let floor_opt = (settled_floor > 0).then_some(settled_floor);

        let mut working = rows.to_vec();
        if ever_connected && (floor_opt.is_some() || working.len() >= 200) {
            let mut before_seq = working
                .iter()
                .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                .min();
            for page_idx in 0..MAX_TURN_BACKSCAN_PAGES {
                let Some(cur_before) = before_seq else {
                    break;
                };
                if (settled_floor > 0 && cur_before <= settled_floor.saturating_add(1))
                    || cur_before <= 1
                {
                    break;
                }
                let Ok(rows_val) = self
                    .rpc(protocol::Down::EventsPage {
                        req_id: 0,
                        thread_id: thread.to_string(),
                        after_seq: None,
                        before_seq: Some(cur_before),
                        limit: 200,
                        order: Some(protocol::EventsOrder::Desc),
                    })
                    .await
                else {
                    let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                        wave: wave.clone(),
                        role: role.clone(),
                        thread: thread.clone(),
                        since_end_seq: Some(settled_floor.saturating_add(1)),
                        mark_unknown_dirty: false,
                    });
                    return false;
                };
                let Some(page) = rows_val.as_array() else {
                    break;
                };
                if page.is_empty() {
                    break;
                };
                let count = page.len();
                let mut next_before = cur_before;
                for row in page {
                    if let Some(s) = row.get("seq").and_then(|v| v.as_u64())
                        && s < next_before
                    {
                        next_before = s;
                    }
                    working.push(row.clone());
                }
                if count < 200 || next_before == cur_before {
                    break;
                }
                before_seq = Some(next_before);
                if page_idx % 8 == 7 {
                    tokio::task::yield_now().await;
                }
            }
        }

        let completions: Vec<(u64, Option<u64>)> = mirrorable_turn_completions_in_order(
            &working,
            &suppressed_start_seqs,
            &suppressed_end_seqs,
        )
        .into_iter()
        .filter(|&(end_seq, _)| floor_opt.is_none_or(|fl| end_seq > fl))
        .collect();
        if completions.is_empty() {
            let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                since_end_seq: None,
                mark_unknown_dirty: false,
            });
            return true;
        }

        let total = completions.len();
        for (idx, (target_end_seq, next_start_at)) in completions.into_iter().enumerate() {
            let is_last = idx + 1 == total;
            let prefix_rows: Vec<serde_json::Value> = if target_end_seq > 0 {
                working
                    .iter()
                    .filter(|r| {
                        r.get("seq").and_then(|v| v.as_u64()).unwrap_or(0) <= target_end_seq
                    })
                    .cloned()
                    .collect()
            } else {
                working.clone()
            };
            if !self
                .mirror_completed_turn_from_rows_inner(
                    wave,
                    role,
                    thread,
                    &prefix_rows,
                    next_start_at,
                    is_last,
                )
                .await
            {
                return false;
            }
        }
        true
    }

    #[cfg(test)]
    async fn mirror_completed_turn_from_rows(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        rows: &[serde_json::Value],
    ) -> bool {
        self.mirror_completed_turn_from_rows_inner(wave, role, thread, rows, None, true)
            .await
    }

    async fn mirror_completed_turn_from_rows_inner(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        rows: &[serde_json::Value],
        next_turn_start_at: Option<u64>,
        clear_pending_on_settle: bool,
    ) -> bool {
        let _mirror_guard = self.mirror_lock.lock().await;
        let Some(end_seq_hint) = latest_nonfailed_turn_end_seq(rows) else {
            if clear_pending_on_settle {
                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                    since_end_seq: None,
                    mark_unknown_dirty: false,
                });
            }
            return true;
        };
        let allow_watermark_advance = clear_pending_on_settle && next_turn_start_at.is_none();
        let mark_pending = || {
            let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                since_end_seq: Some(end_seq_hint.max(1)),
                mark_unknown_dirty: false,
            });
            false
        };
        let settle_without_post = |seq: Seq,
                                   watermark_floor: Seq,
                                   end_seq: Option<u64>,
                                   anchor: Option<String>,
                                   claimed_seqs: Vec<Seq>| {
            let next_seq = if allow_watermark_advance {
                seq
            } else {
                watermark_floor
            };
            let _ = self.owner.send(OwnerMsg::AdvanceMirrorWatermark {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                seq: next_seq,
                end_seq,
                anchor,
                claimed_seqs,
                clear_pending: clear_pending_on_settle,
            });
            true
        };

        let Some(FlushedSuppressionState {
            starts: suppressed_starts,
            ends: suppressed_ends,
            ..
        }) = self
            .flush_and_hydrate_bb_suppressions(wave, role, thread)
            .await
        else {
            return mark_pending();
        };
        if end_seq_hint > 0
            && !mirrorable_turn_completions_in_order(rows, &suppressed_starts, &suppressed_ends)
                .iter()
                .any(|&(es, _)| es == end_seq_hint)
        {
            return settle_without_post(
                Seq::ORIGIN,
                Seq::ORIGIN,
                Some(end_seq_hint),
                None,
                Vec::new(),
            );
        }

        let Some(backend) = self.backend.get() else {
            return mark_pending();
        };
        let sys = Principal::System {
            part: SystemPart::BbBridge,
        };
        let snap = match backend
            .call_as(sys.clone(), WaveView { wave: wave.clone() }.into_wire())
            .await
        {
            Ok(WireReply::WaveView(snap)) => snap,
            Err(ApiError::NotFound { .. }) => {
                return settle_without_post(Seq::ORIGIN, Seq::ORIGIN, None, None, Vec::new());
            }
            _ => return mark_pending(),
        };
        let room = rex_wave_waves::wave_room(wave, &snap.spec.project);
        let worker_principal = Principal::Worker {
            wave: wave.clone(),
            role: role.clone(),
        };

        let anchor_hint = if end_seq_hint > 0 {
            format!("e{end_seq_hint}")
        } else {
            String::new()
        };
        let (wm_tx, wm_rx) = oneshot::channel();
        let _ = self.owner.send(OwnerMsg::MirrorState {
            wave: wave.clone(),
            role: role.clone(),
            thread: thread.clone(),
            end_seq: end_seq_hint,
            anchor: anchor_hint.clone(),
            reply: wm_tx,
        });
        let (watermark, already_mirrored, ever_connected, claimed_direct_posts) = wm_rx
            .await
            .unwrap_or((Seq::ORIGIN, false, false, BTreeSet::new()));
        if already_mirrored {
            return settle_without_post(
                watermark,
                watermark,
                (end_seq_hint > 0).then_some(end_seq_hint),
                (!anchor_hint.is_empty()).then_some(anchor_hint),
                Vec::new(),
            );
        }

        let (working_rows, history_incomplete, reached_origin) = self
            .backfill_latest_turn_rows(thread, rows, ever_connected)
            .await;
        if history_incomplete {
            return mark_pending();
        }
        let check = inspect_latest_completed_turn(&working_rows);

        let stream = StreamId::Room { room: room.clone() };
        let mut cursor = watermark;
        let mut room_head = watermark;
        let mut safe_watermark = watermark;
        let mut watermark_pinned = !allow_watermark_advance;
        let mut effective_next_start_at = next_turn_start_at;
        let mut checked_live_tail_after_turn = false;
        let completed = match check {
            TurnMirrorCheck::Ignore => {
                return settle_without_post(
                    watermark,
                    watermark,
                    (end_seq_hint > 0).then_some(end_seq_hint),
                    (!anchor_hint.is_empty()).then_some(anchor_hint),
                    Vec::new(),
                );
            }
            TurnMirrorCheck::PostedViaTool {
                turn_start_at,
                turn_end_at,
                turn_end_seq,
            } => {
                let mut tool_reached_end = false;
                let mut tool_claimed = Vec::new();
                loop {
                    let Ok(WireReply::Read(page)) = backend
                        .call_as(
                            sys.clone(),
                            Read::stream(stream.clone(), cursor, Some(500)).into_wire(),
                        )
                        .await
                    else {
                        return mark_pending();
                    };
                    let Some(last) = page.entries.last() else {
                        tool_reached_end = true;
                        break;
                    };
                    if last.seq <= cursor {
                        break;
                    }
                    cursor = last.seq;
                    for env in &page.entries {
                        if env.by == worker_principal
                            && let Event::Room(RoomEvent::Posted { idem, origin, .. }) = &env.event
                        {
                            let is_mirrored_row = *origin
                                == rex_wave_api::room::PostOrigin::MirroredTurn
                                || idem
                                    .as_ref()
                                    .is_some_and(rex_wave_waves::is_legacy_mirror_idem_key);
                            if !is_mirrored_row {
                                if ever_connected
                                    && effective_next_start_at.is_none()
                                    && !checked_live_tail_after_turn
                                    && turn_end_seq > 0
                                    && (turn_start_at == 0 || env.at.0 >= turn_start_at)
                                {
                                    checked_live_tail_after_turn = true;
                                    let Ok(tail_val) = self
                                        .rpc(protocol::Down::EventsPage {
                                            req_id: 0,
                                            thread_id: thread.to_string(),
                                            after_seq: Some(turn_end_seq),
                                            before_seq: None,
                                            limit: 20,
                                            order: None,
                                        })
                                        .await
                                    else {
                                        return mark_pending();
                                    };
                                    if let Some(tail_rows) = tail_val.as_array() {
                                        let next_start = tail_rows
                                            .iter()
                                            .filter(|r| {
                                                r.get("seq").and_then(|v| v.as_u64())
                                                    > Some(turn_end_seq)
                                                    && matches!(
                                                        r.get("type").and_then(|v| v.as_str()),
                                                        Some("turn/started" | "client/turn/start")
                                                    )
                                            })
                                            .filter_map(|r| {
                                                r.get("createdAt").and_then(|v| v.as_u64())
                                            })
                                            .find(|&at| at > 0);
                                        if let Some(ns) = next_start {
                                            watermark_pinned = true;
                                            effective_next_start_at = Some(ns);
                                        }
                                    }
                                }
                                let post_after = (turn_end_at > 0 && env.at.0 > turn_end_at)
                                    || effective_next_start_at.is_some_and(|ns| env.at.0 >= ns);
                                if post_after {
                                    watermark_pinned = true;
                                } else if !claimed_direct_posts.contains(&env.seq)
                                    && (turn_end_at > 0
                                        || effective_next_start_at.is_some()
                                        || tool_claimed.is_empty())
                                {
                                    tool_claimed.push(env.seq);
                                }
                            }
                        }
                        if !watermark_pinned {
                            safe_watermark = env.seq;
                        }
                    }
                    if page.entries.len() < 500 {
                        tool_reached_end = true;
                        break;
                    }
                }
                if !tool_reached_end {
                    return mark_pending();
                }
                return settle_without_post(
                    safe_watermark,
                    watermark,
                    (end_seq_hint > 0).then_some(end_seq_hint),
                    (!anchor_hint.is_empty()).then_some(anchor_hint),
                    tool_claimed,
                );
            }
            TurnMirrorCheck::Unposted(c) => c,
        };

        let Ok(idem_key) = rex_wave_waves::mirror_idem_key(wave, role, thread, &completed.anchor)
        else {
            return settle_without_post(
                watermark,
                watermark,
                (completed.turn_end_seq > 0).then_some(completed.turn_end_seq),
                Some(completed.anchor),
                Vec::new(),
            );
        };
        let trimmed = truncate_with_notice(&completed.text, 64 * 1024);

        let mut already_posted = false;
        let mut needs_shared_legacy_reconcile = false;
        let mut reached_end = false;
        let mut claimed_seqs = Vec::new();
        loop {
            let Ok(WireReply::Read(page)) = backend
                .call_as(
                    sys.clone(),
                    Read::stream(stream.clone(), cursor, Some(500)).into_wire(),
                )
                .await
            else {
                return mark_pending();
            };
            let Some(last) = page.entries.last() else {
                reached_end = true;
                break;
            };
            if last.seq <= cursor {
                break;
            }
            cursor = last.seq;
            room_head = last.seq;
            let count = page.entries.len();
            for env in &page.entries {
                if let Event::Room(RoomEvent::Posted {
                    body, idem, origin, ..
                }) = &env.event
                {
                    if idem.as_ref() == Some(&idem_key) {
                        if !watermark_pinned {
                            safe_watermark = env.seq;
                        }
                        already_posted = true;
                        break;
                    }
                    let is_mirrored_row = *origin == rex_wave_api::room::PostOrigin::MirroredTurn
                        || idem
                            .as_ref()
                            .is_some_and(rex_wave_waves::is_legacy_mirror_idem_key);
                    if is_mirrored_row {
                        let legacy_min_at = if completed.turn_start_at > 0 {
                            completed.turn_start_at
                        } else {
                            completed.turn_end_at
                        };
                        if env.by == worker_principal
                            && let Some(existing_idem) = idem.as_ref()
                            && let Some(exact) = classify_turn_legacy_mirror_idem(
                                existing_idem,
                                wave,
                                role,
                                thread,
                                &completed,
                            )
                        {
                            if exact {
                                if !watermark_pinned {
                                    safe_watermark = env.seq;
                                }
                                already_posted = true;
                                break;
                            }
                            if body.as_str() == trimmed
                                && (legacy_min_at == 0 || env.at.0 >= legacy_min_at)
                            {
                                needs_shared_legacy_reconcile = true;
                            }
                        }
                    } else if env.by == worker_principal
                        && !claimed_direct_posts.contains(&env.seq)
                        && (completed.turn_start_at == 0 || env.at.0 >= completed.turn_start_at)
                    {
                        if ever_connected
                            && effective_next_start_at.is_none()
                            && !checked_live_tail_after_turn
                            && completed.turn_end_seq > 0
                        {
                            checked_live_tail_after_turn = true;
                            let Ok(tail_val) = self
                                .rpc(protocol::Down::EventsPage {
                                    req_id: 0,
                                    thread_id: thread.to_string(),
                                    after_seq: Some(completed.turn_end_seq),
                                    before_seq: None,
                                    limit: 20,
                                    order: None,
                                })
                                .await
                            else {
                                return mark_pending();
                            };
                            if let Some(tail_rows) = tail_val.as_array() {
                                let next_start = tail_rows
                                    .iter()
                                    .filter(|r| {
                                        r.get("seq").and_then(|v| v.as_u64())
                                            > Some(completed.turn_end_seq)
                                            && matches!(
                                                r.get("type").and_then(|v| v.as_str()),
                                                Some("turn/started" | "client/turn/start")
                                            )
                                    })
                                    .filter_map(|r| r.get("createdAt").and_then(|v| v.as_u64()))
                                    .find(|&at| at > 0);
                                if let Some(ns) = next_start {
                                    watermark_pinned = true;
                                    effective_next_start_at = Some(ns);
                                }
                            }
                        }
                        let bounded_window =
                            completed.turn_end_at > 0 || effective_next_start_at.is_some();
                        let post_after_turn = (completed.turn_end_at > 0
                            && env.at.0 > completed.turn_end_at)
                            || effective_next_start_at.is_some_and(|ns| env.at.0 >= ns);
                        if post_after_turn {
                            watermark_pinned = true;
                        } else {
                            if !watermark_pinned {
                                safe_watermark = env.seq;
                            }
                            claimed_seqs.push(env.seq);
                            already_posted = true;
                            if !bounded_window {
                                break;
                            }
                        }
                    }
                }
                if !watermark_pinned {
                    safe_watermark = env.seq;
                }
            }
            if already_posted && !(completed.turn_end_at > 0 || effective_next_start_at.is_some()) {
                break;
            }
            if count < 500 {
                reached_end = true;
                break;
            }
        }

        if !already_posted && !reached_end {
            return mark_pending();
        }

        if !already_posted && needs_shared_legacy_reconcile {
            let (full_thread_rows, full_incomplete) = self
                .fetch_all_thread_rows_through(
                    thread,
                    &working_rows,
                    reached_origin,
                    ever_connected,
                )
                .await;
            if full_incomplete {
                return mark_pending();
            }
            let mut all_worker_posts = Vec::new();
            let mut full_cursor = Seq::ORIGIN;
            let mut full_room_end = false;
            loop {
                let Ok(WireReply::Read(page)) = backend
                    .call_as(
                        sys.clone(),
                        Read::stream(stream.clone(), full_cursor, Some(500)).into_wire(),
                    )
                    .await
                else {
                    return mark_pending();
                };
                let Some(last) = page.entries.last() else {
                    full_room_end = true;
                    break;
                };
                if last.seq <= full_cursor {
                    break;
                }
                full_cursor = last.seq;
                if room_head < last.seq {
                    room_head = last.seq;
                }
                let count = page.entries.len();
                for env in &page.entries {
                    if env.by != worker_principal {
                        continue;
                    }
                    if let Event::Room(RoomEvent::Posted {
                        body, idem, origin, ..
                    }) = &env.event
                    {
                        let is_mirrored = *origin == rex_wave_api::room::PostOrigin::MirroredTurn
                            || idem
                                .as_ref()
                                .is_some_and(rex_wave_waves::is_legacy_mirror_idem_key);
                        all_worker_posts.push(WorkerRoomPost {
                            at: env.at,
                            body: body.as_str().to_owned(),
                            idem: idem.clone(),
                            is_mirrored,
                        });
                    }
                }
                if count < 500 {
                    full_room_end = true;
                    break;
                }
            }
            if !full_room_end {
                return mark_pending();
            }
            let all_turns =
                inspect_all_unposted_completed_turns(&full_thread_rows, completed.turn_end_seq);
            already_posted = reconcile_shared_legacy_mirror(
                wave,
                role,
                thread,
                &all_turns,
                &all_worker_posts,
                completed.turn_end_seq,
            );
        }

        if already_posted {
            return settle_without_post(
                safe_watermark,
                watermark,
                (completed.turn_end_seq > 0).then_some(completed.turn_end_seq),
                Some(completed.anchor),
                claimed_seqs,
            );
        }

        let Ok(body) = Body::parse(trimmed) else {
            return settle_without_post(
                safe_watermark,
                watermark,
                (completed.turn_end_seq > 0).then_some(completed.turn_end_seq),
                Some(completed.anchor),
                Vec::new(),
            );
        };
        if self.has_queued_terminal_signal(thread) {
            return mark_pending();
        }
        let post_cmd = RoomPost::mirrored_turn(RoomRef::Id { id: room.clone() }, body, idem_key);
        let first_try = backend
            .call_as(worker_principal.clone(), post_cmd.clone().into_wire())
            .await;
        let post_res = match first_try {
            Err(ApiError::Denied { .. }) => {
                let _ = backend
                    .call_as(
                        sys.clone(),
                        RoomEnsure {
                            room: RoomRef::Id { id: room.clone() },
                            topic: None,
                            origin: Some(RoomOrigin::Wave { wave: wave.clone() }),
                        }
                        .into_wire(),
                    )
                    .await;
                let _ = backend
                    .call_as(
                        sys,
                        RoomJoin {
                            room: RoomRef::Id { id: room },
                            member: Some(worker_principal.clone()),
                            handle: Handle::parse(role.as_str()).ok(),
                        }
                        .into_wire(),
                    )
                    .await;
                if self.has_queued_terminal_signal(thread) {
                    return mark_pending();
                }
                backend
                    .call_as(worker_principal, post_cmd.into_wire())
                    .await
            }
            other => other,
        };
        if let Ok(WireReply::RoomPost(posted)) = post_res {
            let posted_head = if !watermark_pinned && posted.seq.0 == room_head.0.saturating_add(1)
            {
                posted.seq
            } else {
                safe_watermark
            };
            return settle_without_post(
                posted_head,
                watermark,
                (completed.turn_end_seq > 0).then_some(completed.turn_end_seq),
                Some(completed.anchor),
                Vec::new(),
            );
        }
        mark_pending()
    }

    async fn reconcile_live_workers(&self) {
        let _reconcile_guard = self.reconcile_lock.lock().await;
        self.drain_pending_archives().await;
        let (tx, rx) = oneshot::channel();
        if self
            .owner
            .send(OwnerMsg::ListLiveWorkers { reply: tx })
            .is_err()
        {
            return;
        }
        let Ok(workers) = rx.await else { return };
        'workers: for (
            wave,
            role,
            attempt,
            thread,
            tracked_activity,
            mut cursor_seq,
            pending_mirror_since,
            last_mirrored_end_seq,
            mut suppressed_start_seqs,
            mut suppressed_end_seqs,
        ) in workers
        {
            if self.has_queued_terminal_signal(&thread) {
                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                    wave,
                    role,
                    thread,
                    since_end_seq: None,
                    mark_unknown_dirty: true,
                });
                continue 'workers;
            }
            if !self
                .try_wave_observe(
                    wave.clone(),
                    role.clone(),
                    Observation::Spawned {
                        attempt,
                        thread: thread.clone(),
                    },
                )
                .await
            {
                continue 'workers;
            }
            let Some(mut flushed) = self
                .flush_and_hydrate_bb_suppressions(&wave, &role, &thread)
                .await
            else {
                continue 'workers;
            };
            suppressed_start_seqs.extend(flushed.starts.iter().copied());
            suppressed_end_seqs.extend(flushed.ends.iter().copied());
            flushed.starts = suppressed_start_seqs.clone();
            flushed.ends = suppressed_end_seqs.clone();
            let min_unanchored_base = flushed.open_tickets.iter().map(|u| u.baseline_seq).min();
            let initial_cursor = cursor_seq;
            let had_prev_cursor = initial_cursor.is_some();
            let mut forward_rows: Vec<serde_json::Value> = Vec::new();
            let mut backscan_rows: Vec<serde_json::Value> = Vec::new();
            let mut thread_gone: Option<Observation> = None;
            let mut saw_new_turn_start = false;
            let mut fetch_complete = true;
            if let Some(init_cur) = initial_cursor {
                loop {
                    match self
                        .rpc(protocol::Down::EventsPage {
                            req_id: 0,
                            thread_id: thread.to_string(),
                            after_seq: cursor_seq,
                            before_seq: None,
                            limit: 200,
                            order: None,
                        })
                        .await
                    {
                        Ok(rows_val) => {
                            let Some(rows) = rows_val.as_array() else {
                                break;
                            };
                            if rows.is_empty() {
                                break;
                            }
                            let count = rows.len();
                            let prev = cursor_seq;
                            for row in rows {
                                if let Some(s) = row.get("seq").and_then(|v| v.as_u64()) {
                                    cursor_seq = Some(cursor_seq.map_or(s, |cur| cur.max(s)));
                                }
                                if matches!(
                                    row.get("type").and_then(|v| v.as_str()),
                                    Some("turn/started" | "client/turn/start")
                                ) {
                                    saw_new_turn_start = true;
                                }
                                forward_rows.push(row.clone());
                            }
                            if count < 200 || cursor_seq == prev {
                                break;
                            }
                        }
                        Err(HostError::Rejected(msg)) => {
                            thread_gone = classify_missing_or_archived_thread(&msg);
                            fetch_complete = false;
                            break;
                        }
                        Err(HostError::Unreachable(_)) => {
                            fetch_complete = false;
                            break;
                        }
                    }
                }
                let forward_has_completion = forward_rows
                    .iter()
                    .any(|r| r.get("type").and_then(|v| v.as_str()) == Some("turn/completed"));
                let forward_starts_with_turn_started = forward_rows
                    .first()
                    .and_then(|r| r.get("type").and_then(|v| v.as_str()))
                    == Some("turn/started");
                let needs_pending_backscan =
                    pending_mirror_since.is_some_and(|pend| pend <= init_cur);
                let needs_unanchored_backscan =
                    min_unanchored_base.is_some_and(|base| base < init_cur);
                let needs_failure_boundary_backscan = (flushed.anchored_failure_floor.is_some()
                    || !suppressed_start_seqs.is_empty())
                    && !forward_rows.is_empty();
                let needs_turn_start_backscan = forward_has_completion && !saw_new_turn_start;
                if fetch_complete
                    && (needs_pending_backscan
                        || needs_unanchored_backscan
                        || needs_failure_boundary_backscan
                        || forward_starts_with_turn_started
                        || needs_turn_start_backscan)
                {
                    let mut before_seq = Some(init_cur.saturating_add(1));
                    let mut saw_turn_boundary = false;
                    let mut saw_completed_boundary = false;
                    for page_idx in 0..MAX_TURN_BACKSCAN_PAGES {
                        match self
                            .rpc(protocol::Down::EventsPage {
                                req_id: 0,
                                thread_id: thread.to_string(),
                                after_seq: None,
                                before_seq,
                                limit: 200,
                                order: Some(protocol::EventsOrder::Desc),
                            })
                            .await
                        {
                            Ok(rows_val) => {
                                let Some(rows) = rows_val.as_array() else {
                                    break;
                                };
                                if rows.is_empty() {
                                    break;
                                };
                                let count = rows.len();
                                let prev_before = before_seq;
                                for row in rows {
                                    if let Some(s) = row.get("seq").and_then(|v| v.as_u64()) {
                                        cursor_seq = Some(cursor_seq.map_or(s, |cur| cur.max(s)));
                                        before_seq = Some(before_seq.map_or(s, |cur| cur.min(s)));
                                    }
                                    let row_ty = row.get("type").and_then(|v| v.as_str());
                                    if row_ty == Some("turn/completed") {
                                        saw_completed_boundary = true;
                                        saw_turn_boundary = true;
                                    } else if matches!(
                                        row_ty,
                                        Some("turn/started" | "client/turn/start")
                                    ) {
                                        saw_turn_boundary = true;
                                    }
                                    backscan_rows.push(row.clone());
                                }
                                let covered_pending = pending_mirror_since
                                    .filter(|&p| p <= init_cur)
                                    .is_none_or(|pend| before_seq.is_some_and(|b| b <= pend));
                                let covered_unanchored = min_unanchored_base
                                    .filter(|&b| b < init_cur)
                                    .is_none_or(|base| {
                                        if base == 0 {
                                            count < 200 || before_seq.is_some_and(|b| b <= 1)
                                        } else {
                                            before_seq.is_some_and(|b| b <= base.saturating_add(1))
                                        }
                                    });
                                let covered_failure_boundary = !(needs_failure_boundary_backscan
                                    || forward_starts_with_turn_started)
                                    || saw_completed_boundary;
                                let covered_turn_start =
                                    !needs_turn_start_backscan || saw_turn_boundary;
                                if (covered_pending
                                    && covered_unanchored
                                    && covered_failure_boundary
                                    && covered_turn_start)
                                    || count < 200
                                    || before_seq.is_some_and(|b| b <= 1)
                                    || before_seq == prev_before
                                {
                                    break;
                                }
                                if page_idx % 8 == 7 {
                                    tokio::task::yield_now().await;
                                }
                            }
                            Err(HostError::Rejected(msg)) => {
                                thread_gone = classify_missing_or_archived_thread(&msg);
                                fetch_complete = false;
                                break;
                            }
                            Err(HostError::Unreachable(_)) => {
                                fetch_complete = false;
                                break;
                            }
                        }
                    }
                }
            } else {
                let base_settled = match (pending_mirror_since, last_mirrored_end_seq) {
                    (Some(pend), last_m) if last_m > 0 => last_m.min(pend.saturating_sub(1)),
                    (Some(pend), _) => pend.saturating_sub(1),
                    (None, last_m) => last_m,
                };
                let settled_floor = match min_unanchored_base {
                    Some(ub) => base_settled.min(ub),
                    None => base_settled,
                };
                let mut before_seq: Option<u64> = None;
                let mut reached_turn_start = false;
                'desc: for page_idx in 0..MAX_TURN_BACKSCAN_PAGES {
                    match self
                        .rpc(protocol::Down::EventsPage {
                            req_id: 0,
                            thread_id: thread.to_string(),
                            after_seq: None,
                            before_seq,
                            limit: 200,
                            order: Some(protocol::EventsOrder::Desc),
                        })
                        .await
                    {
                        Ok(rows_val) => {
                            let Some(rows) = rows_val.as_array() else {
                                break;
                            };
                            if rows.is_empty() {
                                break;
                            }
                            let count = rows.len();
                            let prev_before = before_seq;
                            for row in rows {
                                if let Some(s) = row.get("seq").and_then(|v| v.as_u64()) {
                                    cursor_seq = Some(cursor_seq.map_or(s, |cur| cur.max(s)));
                                    before_seq = Some(before_seq.map_or(s, |cur| cur.min(s)));
                                }
                                forward_rows.push(row.clone());
                                if matches!(
                                    row.get("type").and_then(|v| v.as_str()),
                                    Some("turn/started" | "client/turn/start")
                                ) {
                                    reached_turn_start = true;
                                }
                            }
                            let reached_settled_floor = settled_floor > 0
                                && reached_turn_start
                                && before_seq.is_some_and(|b| b <= settled_floor);
                            let reached_origin = count < 200
                                || before_seq.is_some_and(|b| b <= 1)
                                || before_seq == prev_before;
                            if reached_settled_floor || reached_origin {
                                break 'desc;
                            }
                            if page_idx % 8 == 7 {
                                tokio::task::yield_now().await;
                            }
                        }
                        Err(HostError::Rejected(msg)) => {
                            thread_gone = classify_missing_or_archived_thread(&msg);
                            fetch_complete = false;
                            break;
                        }
                        Err(HostError::Unreachable(_)) => {
                            fetch_complete = false;
                            break;
                        }
                    }
                }
            }
            if self.has_queued_terminal_signal(&thread) {
                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                    wave,
                    role,
                    thread,
                    since_end_seq: None,
                    mark_unknown_dirty: true,
                });
                continue 'workers;
            }
            if !self.is_current_live_thread(&wave, &role, &thread).await {
                continue;
            }
            let current_activity = self
                .authoritative_activity(&wave, &role)
                .await
                .unwrap_or(tracked_activity);
            if let Some(obs) = thread_gone {
                let already_terminal_failure = matches!(
                    current_activity,
                    Activity::Errored { .. } | Activity::Refused { .. }
                );
                if matches!(obs, Observation::Archived { .. }) {
                    self.handle_thread_archived(wave, role, thread, attempt)
                        .await;
                } else if !already_terminal_failure {
                    let scoped = match obs {
                        Observation::Activity {
                            activity,
                            host_seq,
                            settled_seq,
                            suppress_keys,
                            ..
                        } => Observation::Activity {
                            activity,
                            thread: Some(thread),
                            host_seq,
                            settled_seq,
                            suppress_keys,
                        },
                        other => other,
                    };
                    self.call_wave_observe(wave, role, scoped).await;
                }
                continue;
            }
            if !fetch_complete {
                continue;
            }
            let mut collected_rows = Vec::with_capacity(backscan_rows.len() + forward_rows.len());
            collected_rows.extend(backscan_rows.iter().cloned());
            collected_rows.extend(forward_rows.iter().cloned());
            let max_collected_seq = collected_rows
                .iter()
                .filter_map(|r| r.get("seq").and_then(|v| v.as_u64()))
                .max()
                .or(cursor_seq);
            let (row_model, row_account) = extract_runtime_meta_from_rows(&collected_rows);
            self.observe_runtime_meta_if_present(
                &wave,
                &role,
                &thread,
                attempt,
                row_model,
                row_account,
            )
            .await;
            let Some((unresolved_act, unresolved_base, has_unresolved)) = self
                .resolve_unanchored_failures_in_rows(
                    &wave,
                    &role,
                    &thread,
                    &collected_rows,
                    &mut flushed,
                )
                .await
            else {
                continue 'workers;
            };
            suppressed_start_seqs = flushed.starts.clone();
            suppressed_end_seqs = flushed.ends.clone();
            if has_unresolved {
                if let Some(safe_max) = unresolved_base.filter(|&b| b > 0) {
                    let safe_rows: Vec<serde_json::Value> = collected_rows
                        .iter()
                        .filter(|r| r.get("seq").and_then(|v| v.as_u64()).unwrap_or(0) <= safe_max)
                        .cloned()
                        .collect();
                    let _ = self
                        .mirror_outstanding_turns_from_tail(&wave, &role, &thread, &safe_rows)
                        .await;
                    let _ = self.owner.send(OwnerMsg::AdvanceSeq {
                        thread: thread.clone(),
                        seq: safe_max,
                    });
                }
                if let Some(act) = unresolved_act
                    && self.is_current_live_thread(&wave, &role, &thread).await
                    && self
                        .try_wave_observe(
                            wave.clone(),
                            role.clone(),
                            Observation::activity_with_bounds(
                                act,
                                thread.clone(),
                                unresolved_base,
                                Vec::new(),
                            ),
                        )
                        .await
                {
                    let _ = self.owner.send(OwnerMsg::MarkTicketActivityCommitted {
                        wave: wave.clone(),
                        role: role.clone(),
                        thread: thread.clone(),
                    });
                }
                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                    wave,
                    role,
                    thread,
                    since_end_seq: None,
                    mark_unknown_dirty: true,
                });
                continue 'workers;
            }
            let auth_terminal_failure = matches!(
                current_activity,
                Activity::Refused { .. } | Activity::Errored { .. }
            );
            let (
                active_unsaved_failure,
                suppress_historical_completions,
                anchor_floor_after,
                clear_failure_after,
            ) = match (flushed.anchored_failure_floor, flushed.unsaved_failure) {
                (Some(fseq), unsaved_opt) => {
                    if has_unsuppressed_turn_after(
                        &collected_rows,
                        &suppressed_start_seqs,
                        &suppressed_end_seqs,
                        Some(fseq),
                    ) {
                        (None, false, false, true)
                    } else {
                        (unsaved_opt, true, false, false)
                    }
                }
                (None, Some((act, Some(fseq), hseq))) => {
                    if has_unsuppressed_turn_after(
                        &collected_rows,
                        &suppressed_start_seqs,
                        &suppressed_end_seqs,
                        Some(fseq),
                    ) {
                        (None, false, false, true)
                    } else {
                        (Some((act, Some(fseq), hseq)), true, true, false)
                    }
                }
                (None, Some((act, None, hseq))) => (
                    Some((act, Some(max_collected_seq.unwrap_or(0)), hseq)),
                    true,
                    true,
                    false,
                ),
                (None, None) => {
                    if auth_terminal_failure {
                        let max_sup = suppressed_start_seqs
                            .last()
                            .copied()
                            .into_iter()
                            .chain(suppressed_end_seqs.last().copied())
                            .max();
                        let recovered = match max_sup {
                            Some(fseq) => has_unsuppressed_turn_after(
                                &collected_rows,
                                &suppressed_start_seqs,
                                &suppressed_end_seqs,
                                Some(fseq),
                            ),
                            None => had_prev_cursor && saw_new_turn_start,
                        };
                        (None, !recovered, !recovered, recovered)
                    } else {
                        (None, false, false, false)
                    }
                }
            };
            let mut derived_activity =
                if !had_prev_cursor || !forward_rows.is_empty() || clear_failure_after {
                    derive_latest_turn_activity(&collected_rows)
                } else {
                    None
                };
            if matches!(
                current_activity,
                Activity::Blocked { .. } | Activity::Parked { .. }
            ) && matches!(derived_activity, Some(Activity::Working))
            {
                derived_activity = None;
            }
            let mirror_rows: std::borrow::Cow<'_, [serde_json::Value]> =
                if suppress_historical_completions {
                    let segments = extract_bb_turn_segments(&collected_rows);
                    if let Some(last_seg) = segments.last() {
                        let already_fully_recorded = last_seg
                            .start_seqs
                            .iter()
                            .all(|s| *s == 0 || suppressed_start_seqs.contains(s))
                            && last_seg
                                .end_seq
                                .is_none_or(|e| e == 0 || suppressed_end_seqs.contains(&e))
                            && flushed
                                .anchored_failure_floor
                                .is_some_and(|af| af >= last_seg.max_seq);
                        let needs_upgrade = anchor_floor_after
                            || (matches!(derived_activity, Some(Activity::Idle))
                                && !already_fully_recorded)
                            || (is_segment_already_suppressed(
                                last_seg,
                                &suppressed_start_seqs,
                                &suppressed_end_seqs,
                            ) && !already_fully_recorded);
                        if needs_upgrade {
                            if !self
                                .record_suppressed_bb_segment(
                                    &wave,
                                    &role,
                                    &thread,
                                    (
                                        last_seg.start_seqs.clone(),
                                        last_seg.end_seq,
                                        Some(last_seg.max_seq),
                                    ),
                                    active_unsaved_failure.clone(),
                                    false,
                                )
                                .await
                            {
                                continue 'workers;
                            }
                            for &s in &last_seg.start_seqs {
                                suppressed_start_seqs.insert(s);
                            }
                            if let Some(e) = last_seg.end_seq {
                                suppressed_end_seqs.insert(e);
                            }
                        }
                    } else if anchor_floor_after
                        && !self
                            .record_suppressed_bb_segment(
                                &wave,
                                &role,
                                &thread,
                                (Vec::new(), None, Some(max_collected_seq.unwrap_or(0))),
                                active_unsaved_failure.clone(),
                                false,
                            )
                            .await
                    {
                        continue 'workers;
                    }
                    if matches!(derived_activity, Some(Activity::Idle | Activity::Working)) {
                        derived_activity = None;
                    }
                    std::borrow::Cow::Owned(rows_before_terminal_turn(&collected_rows))
                } else {
                    std::borrow::Cow::Borrowed(&collected_rows)
                };
            let derived_host_seq = active_unsaved_failure.as_ref().and_then(|(_, _, hs)| *hs);
            if let Some((ref fail_act, _, _)) = active_unsaved_failure {
                derived_activity = Some(fail_act.clone());
            }

            let floor = match (pending_mirror_since, initial_cursor, last_mirrored_end_seq) {
                (Some(pend), Some(cur), _) => cur.min(pend.saturating_sub(1)),
                (Some(pend), None, last_m) => {
                    if last_m > 0 {
                        last_m.min(pend.saturating_sub(1))
                    } else {
                        pend.saturating_sub(1)
                    }
                }
                (None, Some(cur), last_m) => {
                    if last_m > 0 {
                        cur.min(last_m)
                    } else {
                        cur
                    }
                }
                (None, None, last_m) => last_m,
            };
            let completions: Vec<(u64, Option<u64>)> = mirrorable_turn_completions_in_order(
                &mirror_rows,
                &suppressed_start_seqs,
                &suppressed_end_seqs,
            )
            .into_iter()
            .filter(|&(end_seq, _)| end_seq > floor)
            .collect();
            let total = completions.len();
            for (idx, (target_end_seq, next_start_at)) in completions.into_iter().enumerate() {
                if self.has_queued_terminal_signal(&thread) {
                    let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                        wave,
                        role,
                        thread,
                        since_end_seq: None,
                        mark_unknown_dirty: true,
                    });
                    continue 'workers;
                }
                let is_last = idx + 1 == total;
                let prefix_rows: Vec<serde_json::Value> = if target_end_seq > 0 {
                    mirror_rows
                        .iter()
                        .filter(|r| {
                            r.get("seq").and_then(|v| v.as_u64()).unwrap_or(0) <= target_end_seq
                        })
                        .cloned()
                        .collect()
                } else {
                    mirror_rows.to_vec()
                };
                if !self
                    .mirror_completed_turn_from_rows_inner(
                        &wave,
                        &role,
                        &thread,
                        &prefix_rows,
                        next_start_at,
                        is_last,
                    )
                    .await
                {
                    continue 'workers;
                }
                if target_end_seq > 0 {
                    let _ = self.owner.send(OwnerMsg::AdvanceSeq {
                        thread: thread.clone(),
                        seq: target_end_seq,
                    });
                }
            }
            if self.has_queued_terminal_signal(&thread) {
                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                    wave,
                    role,
                    thread,
                    since_end_seq: None,
                    mark_unknown_dirty: true,
                });
                continue 'workers;
            }
            if total == 0 && pending_mirror_since.is_some() {
                let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                    since_end_seq: None,
                    mark_unknown_dirty: false,
                });
            }

            let is_clean_idle = matches!(derived_activity, Some(Activity::Idle));
            let settled_for_obs = if is_clean_idle {
                latest_completed_turn_end_seq(&collected_rows)
            } else {
                None
            };
            if let Some(activity) = derived_activity
                && self.is_current_live_thread(&wave, &role, &thread).await
                && !self
                    .try_wave_observe(
                        wave.clone(),
                        role.clone(),
                        Observation::activity_with_seq_and_bounds(
                            activity.clone(),
                            thread.clone(),
                            derived_host_seq,
                            settled_for_obs,
                            Vec::new(),
                        ),
                    )
                    .await
            {
                if matches!(
                    activity,
                    Activity::Refused { .. } | Activity::Errored { .. }
                ) {
                    let _ = self.owner.send(OwnerMsg::QueueUnsavedSuppressions {
                        wave: wave.clone(),
                        role: role.clone(),
                        thread: thread.clone(),
                        start_seqs: Vec::new(),
                        end_seq: None,
                        floor_seq: Some(cursor_seq.unwrap_or(0)),
                        failure: Some((activity, Some(cursor_seq.unwrap_or(0)), derived_host_seq)),
                        consume_turn_started: false,
                    });
                } else {
                    let _ = self.owner.send(OwnerMsg::SetPendingMirror {
                        wave: wave.clone(),
                        role: role.clone(),
                        thread: thread.clone(),
                        since_end_seq: None,
                        mark_unknown_dirty: true,
                    });
                }
                continue 'workers;
            }
            if clear_failure_after || is_clean_idle {
                let _ = self.owner.send(OwnerMsg::ClearUnsavedFailure {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                    settled_seq: settled_for_obs,
                });
            }
            if let Some(seq) = cursor_seq {
                let _ = self.owner.send(OwnerMsg::AdvanceSeq {
                    thread: thread.clone(),
                    seq,
                });
            }
        }
    }

    async fn seed_tail_seq(&self, thread: &BbThreadId) -> Option<u64> {
        let rows_val = self
            .rpc(protocol::Down::EventsPage {
                req_id: 0,
                thread_id: thread.to_string(),
                after_seq: None,
                before_seq: None,
                limit: 1,
                order: Some(protocol::EventsOrder::Desc),
            })
            .await
            .ok()?;
        let seq = rows_val
            .as_array()?
            .first()
            .and_then(|r| r.get("seq"))
            .and_then(|v| v.as_u64());
        if let Some(seq) = seq {
            let _ = self.owner.send(OwnerMsg::AdvanceFeedSeq {
                thread: thread.clone(),
                seq,
            });
        }
        seq
    }

    async fn lookup_worker(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
    ) -> Result<TrackedWorker, ApiError> {
        let (tx, rx) = oneshot::channel();
        let _ = self.owner.send(OwnerMsg::LookupByRole {
            wave: wave.clone(),
            role: role.clone(),
            reply: tx,
        });
        if let Ok(Some(rec)) = rx.await
            && let Some(ref th) = rec.thread
            && is_bb_thread_id(th)
        {
            return Ok(rec);
        }

        if let Some(backend) = self.backend.get()
            && let WireReply::WaveView(snap) = backend
                .call_as(
                    Principal::System {
                        part: SystemPart::BbBridge,
                    },
                    WaveView { wave: wave.clone() }.into_wire(),
                )
                .await?
        {
            for (r, _, phase) in snap.workers {
                if &r == role {
                    return match phase {
                        WorkerPhase::Live { thread, activity } if is_bb_thread_id(&thread) => {
                            let _ = self.owner.send(OwnerMsg::BindThread {
                                wave: wave.clone(),
                                role: role.clone(),
                                attempt: 1,
                                thread: thread.clone(),
                            });
                            Ok(TrackedWorker::new_empty(1, Some(thread), true, activity))
                        }
                        WorkerPhase::Retiring { thread, .. }
                        | WorkerPhase::Retired {
                            thread: Some(thread),
                            ..
                        } if is_bb_thread_id(&thread) => Ok(TrackedWorker::new_empty(
                            1,
                            Some(thread),
                            false,
                            Activity::Idle,
                        )),
                        _ => Err(ApiError::NotFound {
                            what: format!("live BB thread for @{wave}/{role}"),
                        }),
                    };
                }
            }
        }

        Err(ApiError::NotFound {
            what: format!("worker @{wave}/{role}"),
        })
    }

    async fn open_live_channel(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
    ) -> Result<mpsc::Receiver<Result<Frame, ApiError>>, ApiError> {
        let rec = self.lookup_worker(wave, role).await?;
        let thread = rec.thread.ok_or_else(|| ApiError::NotFound {
            what: format!("thread for @{wave}/{role}"),
        })?;
        let initial_seq = match rec.feed_seq.or(rec.last_seq) {
            Some(seq) => Some(seq),
            None => self.seed_tail_seq(&thread).await,
        };

        let (tx_open, rx_open) = oneshot::channel();
        self.owner
            .send(OwnerMsg::WatchOpen {
                thread: thread.clone(),
                after_seq: initial_seq,
                reply: tx_open,
            })
            .map_err(|_| ApiError::Internal("BB bridge stopped".into()))?;
        let (lease_id, mut seq_rx) = rx_open
            .await
            .map_err(|_| ApiError::Internal("BB bridge dropped watch".into()))?;
        let lease = WatchLeaseGuard {
            owner: self.owner.clone(),
            thread: thread.clone(),
            lease_id,
        };

        let (frame_tx, frame_rx) = mpsc::channel(128);
        let owner = self.owner.clone();
        let wave = wave.clone();
        let role = role.clone();

        tokio::spawn(async move {
            let _lease = lease;
            let mut cursor_seq = initial_seq;
            loop {
                tokio::select! {
                    biased;
                    () = frame_tx.closed() => break,
                    maybe_seq = seq_rx.recv() => {
                        let Some(target_seq) = maybe_seq else { break };
                        while cursor_seq.is_none_or(|c| c < target_seq) {
                            let (rpc_tx, rpc_rx) = oneshot::channel();
                            if owner.send(OwnerMsg::Rpc {
                                down: protocol::Down::EventsPage {
                                    req_id: 0,
                                    thread_id: thread.to_string(),
                                    after_seq: cursor_seq,
                                    before_seq: None,
                                    limit: 200,
                                    order: None,
                                },
                                started: rpc_tx,
                            }).is_err() {
                                return;
                            }
                            let Ok(Ok((req_id, res_rx))) = rpc_rx.await else { break };
                            let rows_val = match tokio::time::timeout(RPC_TIMEOUT, res_rx).await {
                                Ok(Ok(Ok(v))) => v,
                                Ok(_) => break,
                                Err(_) => {
                                    let _ = owner.send(OwnerMsg::CancelRpc { req_id });
                                    break;
                                }
                            };
                            let Some(rows) = rows_val.as_array() else { break };
                            if rows.is_empty() {
                                cursor_seq = Some(target_seq);
                                break;
                            }
                            for row in rows {
                                if let Some(ev) = normalize_agent_event(row) {
                                    cursor_seq = Some(cursor_seq.map_or(ev.seq.0, |prev| prev.max(ev.seq.0)));
                                    let _ = owner.send(OwnerMsg::AdvanceFeedSeq { thread: thread.clone(), seq: ev.seq.0 });
                                    if frame_tx.send(Ok(Frame::Agent {
                                        wave: wave.clone(),
                                        role: role.clone(),
                                        event: ev,
                                    })).await.is_err() {
                                        return;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        });

        Ok(frame_rx)
    }

    async fn spawn_worker_thread(&self, req: SpawnRequest) -> Result<BbThreadId, HostError> {
        let meta = protocol::WaveMeta {
            wave_id: req.wave.to_string(),
            role: req.role.to_string(),
            attempt: req.attempt,
            room_id: serde_json::to_string(&req.room).unwrap_or_default(),
            run_stamp: (!req.run_stamp.is_empty()).then(|| req.run_stamp.clone()),
            output_dir: req.output_dir.as_ref().map(|p| p.display().to_string()),
            writes: req.writes.iter().map(|p| p.display().to_string()).collect(),
            account: req.agent.account.clone(),
        };

        let existing = self
            .rpc(protocol::Down::FindByMeta { req_id: 0, meta })
            .await?;
        if let Some(id_str) = existing.get("thread_id").and_then(|v| v.as_str()) {
            let thread =
                BbThreadId::parse(id_str).map_err(|e| HostError::Rejected(e.to_string()))?;
            let _ = self.owner.send(OwnerMsg::BindThread {
                wave: req.wave,
                role: req.role,
                attempt: req.attempt,
                thread: thread.clone(),
            });
            return Ok(thread);
        }

        let created = self
            .rpc(protocol::Down::Spawn {
                req_id: 0,
                args: spawn_args(&req),
            })
            .await?;
        let id_str = created
            .get("thread_id")
            .or_else(|| created.get("id"))
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                HostError::Rejected(format!("missing thread_id in spawn reply: {created}"))
            })?;
        let thread = BbThreadId::parse(id_str).map_err(|e| HostError::Rejected(e.to_string()))?;
        let actual_model = created
            .get("model")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(|m| ModelId::parse(m).ok());
        let actual_account = created
            .get("account")
            .or_else(|| created.get("accountEmail"))
            .or_else(|| created.get("profile"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let _ = self.owner.send(OwnerMsg::BindThread {
            wave: req.wave.clone(),
            role: req.role.clone(),
            attempt: req.attempt,
            thread: thread.clone(),
        });
        self.observe_runtime_meta_if_present(
            &req.wave,
            &req.role,
            &thread,
            req.attempt,
            actual_model,
            actual_account,
        )
        .await;
        Ok(thread)
    }

    async fn check_thread_live(
        &self,
        thread: &BbThreadId,
    ) -> Result<Option<Observation>, HostError> {
        match self
            .rpc_if_connected(protocol::Down::EventsPage {
                req_id: 0,
                thread_id: thread.to_string(),
                after_seq: None,
                before_seq: None,
                limit: 20,
                order: Some(protocol::EventsOrder::Desc),
            })
            .await
        {
            Ok(rows_val) => {
                if let Some(rows) = rows_val.as_array()
                    && let Some(act @ Activity::Refused { .. }) = derive_latest_turn_activity(rows)
                {
                    return Ok(Some(Observation::activity_with_bounds(
                        act,
                        thread.clone(),
                        None,
                        Vec::new(),
                    )));
                }
                Ok(None)
            }
            Err(HostError::Rejected(msg)) => Ok(classify_missing_or_archived_thread(&msg).map(
                |obs| match obs {
                    Observation::Activity {
                        activity,
                        host_seq,
                        settled_seq,
                        suppress_keys,
                        ..
                    } => Observation::Activity {
                        activity,
                        thread: Some(thread.clone()),
                        host_seq,
                        settled_seq,
                        suppress_keys,
                    },
                    Observation::Archived { .. } => Observation::archived_for(thread.clone(), None),
                    other => other,
                },
            )),
            Err(HostError::Unreachable(msg)) => Err(HostError::Unreachable(msg)),
        }
    }
}

#[derive(Clone)]
pub struct BbHost(pub Arc<BbBridge>);

impl AgentHost for BbHost {
    fn spawn(&self, req: SpawnRequest) -> BoxFut<'_, Result<BbThreadId, HostError>> {
        let bridge = self.0.clone();
        Box::pin(async move { bridge.spawn_worker_thread(req).await })
    }

    fn tell(
        &self,
        thread: &BbThreadId,
        body: &Body,
        mode: SteerDeliveryMode,
    ) -> BoxFut<'_, Result<(), HostError>> {
        let bridge = self.0.clone();
        let down = protocol::Down::Send {
            req_id: 0,
            thread_id: thread.to_string(),
            mode: send_mode(mode).into(),
            text: body.as_str().into(),
        };
        Box::pin(async move { bridge.rpc(down).await.map(|_| ()) })
    }

    fn resolve(
        &self,
        thread: &BbThreadId,
        interaction: &BbInteractionId,
        resolution: &InteractionResolution,
    ) -> BoxFut<'_, Result<(), HostError>> {
        let bridge = self.0.clone();
        let down = protocol::Down::Resolve {
            req_id: 0,
            thread_id: thread.to_string(),
            interaction_id: interaction.to_string(),
            resolution: resolution_json(resolution),
        };
        Box::pin(async move { bridge.rpc(down).await.map(|_| ()) })
    }

    fn retire(&self, thread: &BbThreadId) -> BoxFut<'_, Result<(), HostError>> {
        let bridge = self.0.clone();
        let down = protocol::Down::Retire {
            req_id: 0,
            thread_id: thread.to_string(),
        };
        Box::pin(async move { bridge.rpc(down).await.map(|_| ()) })
    }

    fn check_live(
        &self,
        thread: &BbThreadId,
    ) -> BoxFut<'_, Result<Option<Observation>, HostError>> {
        let bridge = self.0.clone();
        let thread = thread.clone();
        Box::pin(async move { bridge.check_thread_live(&thread).await })
    }
}

impl AgentFeed for BbBridge {
    fn page(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        after: Option<BbSeq>,
        limit: u32,
    ) -> BoxFut<'_, Result<ThreadPageView, ApiError>> {
        let wave = wave.clone();
        let role = role.clone();
        Box::pin(async move {
            let rec = self.lookup_worker(&wave, &role).await?;
            let thread = rec.thread.ok_or_else(|| ApiError::NotFound {
                what: format!("thread for @{wave}/{role}"),
            })?;

            let rows_val = self
                .rpc(protocol::Down::EventsPage {
                    req_id: 0,
                    thread_id: thread.to_string(),
                    after_seq: after.map(|s| s.0),
                    before_seq: None,
                    limit,
                    order: None,
                })
                .await
                .map_err(|e| ApiError::Transport(e.to_string()))?;

            let ctx_val = self
                .rpc(protocol::Down::ThreadContext {
                    req_id: 0,
                    thread_id: thread.to_string(),
                })
                .await
                .map_err(|e| ApiError::Transport(e.to_string()))?;

            let mut events = Vec::new();
            if let Some(arr) = rows_val.as_array() {
                for row in arr {
                    if let Some(ev) = normalize_agent_event(row) {
                        events.push(ev);
                    }
                }
            }
            if let Some(last) = events.last() {
                let _ = self.owner.send(OwnerMsg::AdvanceFeedSeq {
                    thread: thread.clone(),
                    seq: last.seq.0,
                });
            }
            let next = events.last().map(|e| e.seq);
            let usage = parse_context_usage(&ctx_val);

            Ok(ThreadPageView {
                thread,
                activity: rec.activity,
                events,
                usage,
                pending: rec.pending_interaction,
                next,
            })
        })
    }

    fn live(&self, wave: &WaveSlug, role: &RoleName) -> BoxFut<'_, Result<FrameStream, ApiError>> {
        let wave = wave.clone();
        let role = role.clone();
        Box::pin(async move {
            let mut rx = self.open_live_channel(&wave, &role).await?;
            let (tx, stream) = frame_channel(128);
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        () = tx.closed() => break,
                        item = rx.recv() => match item {
                            Some(frame) => {
                                if tx.send(frame).await.is_err() {
                                    break;
                                }
                            }
                            None => break,
                        }
                    }
                }
            });
            Ok(stream)
        })
    }

    fn project_names(&self) -> Option<watch::Receiver<Arc<BTreeMap<BbProjectId, String>>>> {
        Some(self.project_names_rx.clone())
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests {
    use super::*;
    use rex_wave_api::board::{BoardEnsure, BoardEvent, BoardId, BoardInfo};
    use rex_wave_api::read::{Page, ThreadPage, Wait};
    use rex_wave_api::room::{
        Mentions, Posted, RoomEvent, RoomInfo, RoomOrigin, RoomPost, RoomRef,
    };
    use rex_wave_api::wave::{
        AgentSpec, FileSystemGrant, GrantedPermissions, NetworkGrant, UserAnswer, WaveFinish,
        WaveOutcome, WaveResolve, WaveSpec, WaveStart, WorkerSpec,
    };
    use rex_wave_runtime::{DecideCtx, Decider, EntryMeta, authorize};
    use rex_wave_waves::{WaveConductor, WaveState, Waves};
    use std::collections::{BTreeMap, BTreeSet};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::Mutex;

    #[test]
    fn rfc6455_accept_vector_and_protocol_fixtures_round_trip() {
        assert_eq!(
            ws::ws_accept("dGhlIHNhbXBsZSBub25jZQ=="),
            "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
        );

        let raw = include_str!("../../../bb-plugin/protocol.fixtures.json");
        let doc: serde_json::Value = serde_json::from_str(raw).unwrap();
        let ups: Vec<protocol::Up> = serde_json::from_value(doc["up"].clone()).unwrap();
        let downs: Vec<protocol::Down> = serde_json::from_value(doc["down"].clone()).unwrap();
        assert_eq!(ups.len(), 6);
        assert_eq!(downs.len(), 11);
        assert_eq!(serde_json::to_value(&ups).unwrap(), doc["up"]);
        assert_eq!(serde_json::to_value(&downs).unwrap(), doc["down"]);
    }

    #[tokio::test]
    async fn ws_auth_enforces_x_bb_plugin_token_and_concurrent_duplex_frames_never_desync() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let token = "tok_x_bb_check";

        let server = tokio::spawn(async move {
            let (bad_tcp, _) = listener.accept().await.unwrap();
            assert!(ws::WsConn::accept(bad_tcp, token).await.is_err());

            let (good_tcp, _) = listener.accept().await.unwrap();
            let conn = ws::WsConn::accept(good_tcp, token).await.unwrap();
            let (mut reader, mut writer) = conn.into_split();
            let big = "S".repeat(32 * 1024);
            let writer_task = tokio::spawn(async move {
                for i in 0..8 {
                    writer.send_text(&format!("srv:{i}:{big}")).await.unwrap();
                }
            });
            let mut got = 0usize;
            while got < 8 {
                if let Some(ws::WsInbound::Text(txt)) = reader.recv().await.unwrap() {
                    assert!(txt.starts_with("cli:") && txt.len() > 32 * 1024);
                    got += 1;
                }
            }
            writer_task.await.unwrap();

            let (frag_tcp, _) = listener.accept().await.unwrap();
            let frag_conn = ws::WsConn::accept(frag_tcp, token).await.unwrap();
            let (mut frag_reader, _frag_writer) = frag_conn.into_split();
            assert!(matches!(
                frag_reader.recv().await.unwrap(),
                Some(ws::WsInbound::Ping(ref p)) if p == b"hb"
            ));
            assert!(matches!(
                frag_reader.recv().await.unwrap(),
                Some(ws::WsInbound::Text(ref t)) if t == "hello world"
            ));
        });

        let mut raw_bad = TcpStream::connect(addr).await.unwrap();
        raw_bad
            .write_all(
                b"GET /bridge HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
                  Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\
                  Authorization: Bearer tok_x_bb_check\r\n\r\n",
            )
            .await
            .unwrap();
        let mut resp = vec![0u8; 64];
        let n = raw_bad.read(&mut resp).await.unwrap();
        assert!(
            std::str::from_utf8(&resp[..n])
                .unwrap()
                .starts_with("HTTP/1.1 401")
        );

        let good = ws::WsConn::connect(&format!("ws://{addr}/bridge"), token)
            .await
            .unwrap();
        let (mut reader, mut writer) = good.into_split();
        let big = "C".repeat(32 * 1024);
        let send_task = tokio::spawn(async move {
            for i in 0..8 {
                writer.send_text(&format!("cli:{i}:{big}")).await.unwrap();
            }
        });
        let mut recv_count = 0usize;
        while recv_count < 8 {
            if let Some(ws::WsInbound::Text(txt)) = reader.recv().await.unwrap() {
                assert!(txt.starts_with("srv:") && txt.len() > 32 * 1024);
                recv_count += 1;
            }
        }
        send_task.await.unwrap();

        let mut raw_frag = TcpStream::connect(addr).await.unwrap();
        raw_frag
            .write_all(
                b"GET /bridge HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
                  Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\
                  x-bb-plugin-token: tok_x_bb_check\r\n\r\n",
            )
            .await
            .unwrap();
        let mut hs_buf = vec![0u8; 256];
        let hs_n = raw_frag.read(&mut hs_buf).await.unwrap();
        assert!(
            std::str::from_utf8(&hs_buf[..hs_n])
                .unwrap()
                .starts_with("HTTP/1.1 101")
        );
        // Fragment 1 (`fin=0, opcode=1`, unmasked for loopback reader): "hello "
        // Interleaved Ping (`fin=1, opcode=9`): "hb"
        // Continuation (`fin=1, opcode=0`): "world"
        let frames: &[u8] = &[
            0x01, 0x06, b'h', b'e', b'l', b'l', b'o', b' ', 0x89, 0x02, b'h', b'b', 0x80, 0x05,
            b'w', b'o', b'r', b'l', b'd',
        ];
        raw_frag.write_all(frames).await.unwrap();

        server.await.unwrap();
    }

    #[test]
    fn spawn_args_and_resolutions_match_bb_sdk_0_6_132_shapes() {
        let room = rex_wave_waves::wave_room(
            &WaveSlug::parse("w1").unwrap(),
            &BbProjectId::parse("proj_1").unwrap(),
        );
        let mk_req = |provider: &str,
                      model: Option<&str>,
                      permission: PermissionMode,
                      workspace: Workspace| SpawnRequest {
            wave: WaveSlug::parse("w1").unwrap(),
            role: RoleName::parse("worker").unwrap(),
            attempt: 2,
            project: BbProjectId::parse("proj_1").unwrap(),
            agent: AgentSpec {
                provider: ProviderId::parse(provider).unwrap(),
                model: model.map(|m| ModelId::parse(m).unwrap()),
                account: None,
                reasoning: Some("xhigh".into()),
                service_tier: Some("fast".into()),
                permission,
                workspace,
            },
            room: room.clone(),
            prompt: Body::parse("ship it").unwrap(),
            title: "[w1] @worker".into(),
            run_stamp: "w1:worker:attempt-2:seq-1".into(),
            output_dir: None,
            writes: Vec::new(),
            return_schema: None,
        };

        let wt = spawn_args(&mk_req(
            "codex",
            Some("gpt-6.1-sol"),
            PermissionMode::AcceptEdits,
            Workspace::ManagedWorktree {
                base: BaseBranch::Named {
                    name: "feat/x".into(),
                },
            },
        ));
        assert_eq!(wt["environment"]["type"], "host");
        assert_eq!(wt["environment"]["workspace"]["type"], "managed-worktree");
        assert_eq!(
            wt["environment"]["workspace"]["baseBranch"],
            serde_json::json!({"kind": "named", "name": "feat/x"})
        );
        assert_eq!(wt["visibility"], "hidden");
        assert!(wt.get("input").is_none());
        assert_eq!(wt["pluginMetadata"]["rexWave"]["waveId"], "w1");
        assert_eq!(wt["pluginMetadata"]["rexWave"]["attempt"], 2);

        let wt_default = spawn_args(&mk_req(
            "codex",
            Some("gpt-6.1-sol"),
            PermissionMode::AcceptEdits,
            Workspace::ManagedWorktree {
                base: BaseBranch::Default,
            },
        ));
        assert_eq!(
            wt_default["environment"],
            serde_json::json!({
                "type": "host",
                "workspace": {
                    "type": "managed-worktree",
                    "baseBranch": { "kind": "default" },
                },
            })
        );

        let existing = spawn_args(&mk_req(
            "acp-opencode",
            Some("opencode/gemini-4-carbon"),
            PermissionMode::Auto,
            Workspace::ExistingPath {
                path: "/tmp/wt".into(),
            },
        ));
        assert_eq!(
            existing["environment"],
            serde_json::json!({
                "type": "host",
                "workspace": { "type": "unmanaged", "path": "/tmp/wt" },
            })
        );

        let checkout = spawn_args(&mk_req(
            "pi",
            None,
            PermissionMode::Full,
            Workspace::ProjectDefault,
        ));
        assert_eq!(
            checkout["environment"],
            serde_json::json!({ "type": "project-default" })
        );
        assert!(checkout.get("model").is_none());

        let allow = resolution_json(&InteractionResolution::AllowForSession {
            granted_permissions: Some(GrantedPermissions {
                file_system: Some(FileSystemGrant {
                    read: vec!["/a".into()],
                    write: vec!["/b".into()],
                }),
                network: Some(NetworkGrant {
                    enabled: Some(true),
                }),
            }),
        });
        assert_eq!(
            allow,
            serde_json::json!({
                "decision": "allow_for_session",
                "grantedPermissions": {
                    "fileSystem": { "read": ["/a"], "write": ["/b"] },
                    "network": { "enabled": true },
                }
            })
        );

        let mut answers = BTreeMap::new();
        answers.insert(
            "q1".into(),
            UserAnswer {
                selected: vec!["opt-a".into()],
                free_text: None,
            },
        );
        let ua = resolution_json(&InteractionResolution::UserAnswer { answers });
        assert_eq!(
            ua,
            serde_json::json!({"kind": "user_answer", "answers": {"q1": {"selected": ["opt-a"]}}})
        );
        assert_eq!(
            resolution_json(&InteractionResolution::RequestAnswer {
                value: serde_json::json!({"ok": 1})
            }),
            serde_json::json!({"kind": "request_answer", "value": {"ok": 1}})
        );
        assert_eq!(
            resolution_json(&InteractionResolution::Deny),
            serde_json::json!({"decision": "deny"})
        );
    }

    struct InMemState {
        waves: BTreeMap<WaveSlug, WaveState>,
        room_members: BTreeMap<RoomId, BTreeMap<Handle, Principal>>,
        room_posts: BTreeMap<(RoomId, IdemKey), Seq>,
        boards: BTreeSet<BoardId>,
        entries: BTreeMap<StreamId, Vec<Envelope>>,
        waiters: Vec<mpsc::UnboundedSender<Envelope>>,
        fail_next_error_activity: bool,
        fail_next_turns_suppressed: usize,
        fail_next_spawned_observe: usize,
        fail_next_wave_reads: usize,
        fail_next_wave_views: usize,
        on_next_room_read: Option<protocol::Up>,
    }

    #[derive(Clone)]
    struct LoopbackHarness {
        inner: Arc<Mutex<InMemState>>,
        frame_tx: mpsc::UnboundedSender<Envelope>,
        bridge: Arc<BbBridge>,
    }

    impl LoopbackHarness {
        fn new(bridge: Arc<BbBridge>) -> (Self, mpsc::UnboundedReceiver<Envelope>) {
            let (frame_tx, frame_rx) = mpsc::unbounded_channel();
            let inner = Arc::new(Mutex::new(InMemState {
                waves: BTreeMap::new(),
                room_members: BTreeMap::new(),
                room_posts: BTreeMap::new(),
                boards: BTreeSet::new(),
                entries: BTreeMap::new(),
                waiters: Vec::new(),
                fail_next_error_activity: false,
                fail_next_turns_suppressed: 0,
                fail_next_spawned_observe: 0,
                fail_next_wave_reads: 0,
                fail_next_wave_views: 0,
                on_next_room_read: None,
            }));
            (
                LoopbackHarness {
                    inner,
                    frame_tx,
                    bridge,
                },
                frame_rx,
            )
        }
    }

    #[derive(Clone)]
    struct HarnessClient {
        me: Principal,
        harness: LoopbackHarness,
    }

    impl BridgeBackend for LoopbackHarness {
        type C = HarnessClient;
        fn client(&self, me: Principal) -> HarnessClient {
            HarnessClient {
                me,
                harness: self.clone(),
            }
        }
    }

    impl InMemState {
        fn commit(
            &mut self,
            stream: StreamId,
            by: Principal,
            event: Event,
            tx: &mpsc::UnboundedSender<Envelope>,
        ) -> Envelope {
            let log = self.entries.entry(stream.clone()).or_default();
            let seq = Seq(log.len() as u64 + 1);
            let env = Envelope {
                stream,
                seq,
                at: UnixMs(1_000 + seq.0),
                by,
                event,
            };
            log.push(env.clone());
            let _ = tx.send(env.clone());
            self.waiters.retain(|w| w.send(env.clone()).is_ok());
            env
        }
    }

    impl Client for HarnessClient {
        fn me(&self) -> &Principal {
            &self.me
        }

        fn call_wire(
            &self,
            cmd: WireCommand,
        ) -> impl Future<Output = Result<WireReply, ApiError>> + Send {
            let me = self.me.clone();
            let harness = self.harness.clone();
            async move {
                authorize(cmd.meta().audience, &me)?;
                match cmd.route() {
                    Routed::Wave(wc) => {
                        let mut g = harness.inner.lock().await;
                        if matches!(&wc, rex_wave_api::WaveCommand::WaveView(_))
                            && g.fail_next_wave_views > 0
                        {
                            g.fail_next_wave_views -= 1;
                            return Err(ApiError::Internal(
                                "injected WaveView read failure".into(),
                            ));
                        }
                        if matches!(
                            &wc,
                            rex_wave_api::WaveCommand::WaveObserve(WaveObserve {
                                observation: Observation::TurnsSuppressed { .. },
                                ..
                            })
                        ) && g.fail_next_turns_suppressed > 0
                        {
                            g.fail_next_turns_suppressed -= 1;
                            return Err(ApiError::Internal(
                                "injected TurnsSuppressed write failure".into(),
                            ));
                        }
                        if matches!(
                            &wc,
                            rex_wave_api::WaveCommand::WaveObserve(WaveObserve {
                                observation: Observation::Spawned { .. },
                                ..
                            })
                        ) && g.fail_next_spawned_observe > 0
                        {
                            g.fail_next_spawned_observe -= 1;
                            return Err(ApiError::Internal(
                                "injected Spawned write failure".into(),
                            ));
                        }
                        if g.fail_next_error_activity
                            && matches!(
                                &wc,
                                rex_wave_api::WaveCommand::WaveObserve(WaveObserve {
                                    observation: Observation::Activity {
                                        activity: Activity::Errored { .. }
                                            | Activity::Refused { .. },
                                        ..
                                    },
                                    ..
                                })
                            )
                        {
                            g.fail_next_error_activity = false;
                            return Err(ApiError::Internal(
                                "injected Activity write failure".into(),
                            ));
                        }
                        let ctx = DecideCtx::for_test(me.clone(), UnixMs(1_000));
                        let stream = Waves::address(&wc, &ctx)?;
                        let StreamId::Wave { wave } = &stream else {
                            unreachable!()
                        };
                        let events = {
                            let st = g.waves.entry(wave.clone()).or_default();
                            Waves::decide(st, &wc, &ctx)?
                        };
                        let mut committed = Vec::new();
                        for ev in events {
                            harness.bridge.observe_wave_event(wave.clone(), ev.clone());
                            let env = g.commit(
                                stream.clone(),
                                me.clone(),
                                Event::Wave(ev.clone()),
                                &harness.frame_tx,
                            );
                            let meta = EntryMeta {
                                seq: env.seq,
                                at: env.at,
                                by: me.clone(),
                            };
                            Waves::evolve(g.waves.get_mut(wave).unwrap(), &ev, &meta);
                            committed.push(env);
                        }
                        let st = g.waves.get(wave).unwrap();
                        Ok(Waves::reply(st, wc, &committed))
                    }
                    Routed::Room(rc) => {
                        let mut g = harness.inner.lock().await;
                        match rc {
                            RoomCommand::RoomEnsure(c) => {
                                let id = c.room.resolve(&me)?;
                                let origin = c.origin.unwrap_or(RoomOrigin::Manual);
                                let stream = StreamId::Room { room: id.clone() };
                                if !g.entries.contains_key(&stream) {
                                    g.commit(
                                        stream.clone(),
                                        me,
                                        Event::Room(RoomEvent::Opened {
                                            id: id.clone(),
                                            origin: origin.clone(),
                                            topic: c.topic.clone(),
                                        }),
                                        &harness.frame_tx,
                                    );
                                }
                                let head = Seq(g.entries.get(&stream).map_or(0, Vec::len) as u64);
                                let members = g
                                    .room_members
                                    .get(&id)
                                    .cloned()
                                    .unwrap_or_default()
                                    .into_iter()
                                    .collect();
                                Ok(WireReply::RoomEnsure(RoomInfo {
                                    id,
                                    origin,
                                    topic: c.topic,
                                    head,
                                    members,
                                }))
                            }
                            RoomCommand::RoomJoin(c) => {
                                let id = c.room.resolve(&me)?;
                                let member = c.member.unwrap_or_else(|| me.clone());
                                let handle = match c.handle {
                                    Some(h) => h,
                                    None => match &member {
                                        Principal::Operator { seat } | Principal::Seat { seat } => {
                                            Handle::parse(seat.as_str())?
                                        }
                                        Principal::Worker { role, .. } => {
                                            Handle::parse(role.as_str())?
                                        }
                                        Principal::System { part } => {
                                            Handle::parse(format!("{part:?}").to_lowercase())?
                                        }
                                    },
                                };
                                g.room_members
                                    .entry(id.clone())
                                    .or_default()
                                    .insert(handle.clone(), member.clone());
                                g.commit(
                                    StreamId::Room { room: id },
                                    me,
                                    Event::Room(RoomEvent::MemberJoined { member, handle }),
                                    &harness.frame_tx,
                                );
                                Ok(WireReply::RoomJoin(Ack))
                            }
                            RoomCommand::RoomPost(c) => {
                                let id = c.room.resolve(&me)?;
                                if let Some(idem) = &c.idem
                                    && let Some(&seq) =
                                        g.room_posts.get(&(id.clone(), idem.clone()))
                                {
                                    return Ok(WireReply::RoomPost(Posted {
                                        room: id,
                                        seq,
                                        mentions: Mentions::default(),
                                        re: None,
                                        org_id: None,
                                        delivery_notice: None,
                                    }));
                                }
                                let map = g.room_members.get(&id).cloned().unwrap_or_default();
                                let mut principals = Vec::new();
                                let mut all = false;
                                for tok in c.body.as_str().split_whitespace() {
                                    if let Some(raw) = tok.strip_prefix('@') {
                                        let clean = raw.trim_end_matches(|ch: char| {
                                            !ch.is_ascii_alphanumeric() && ch != '-' && ch != '_'
                                        });
                                        if clean == "all" {
                                            all = true;
                                        } else if let Ok(h) = Handle::parse(clean)
                                            && let Some(p) = map.get(&h)
                                            && !principals.contains(p)
                                        {
                                            principals.push(p.clone());
                                        }
                                    }
                                }
                                let mentions = Mentions { principals, all };
                                let env = g.commit(
                                    StreamId::Room { room: id.clone() },
                                    me,
                                    Event::Room(RoomEvent::Posted {
                                        body: c.body,
                                        mentions: mentions.clone(),
                                        re: c.re,
                                        after: c.after,
                                        labels: c.labels,
                                        task: c.task,
                                        idem: c.idem.clone(),
                                        origin: Default::default(),
                                    }),
                                    &harness.frame_tx,
                                );
                                if let Some(idem) = c.idem {
                                    g.room_posts.insert((id.clone(), idem), env.seq);
                                }
                                Ok(WireReply::RoomPost(Posted {
                                    room: id,
                                    seq: env.seq,
                                    mentions,
                                    re: c.re,
                                    org_id: None,
                                    delivery_notice: None,
                                }))
                            }
                            RoomCommand::RoomLeave(_) => Ok(WireReply::RoomLeave(Ack)),
                            _ => Err(ApiError::Unavailable {
                                family: Family::Room,
                            }),
                        }
                    }
                    Routed::Board(BoardCommand::BoardEnsure(BoardEnsure { board, lanes })) => {
                        let mut g = harness.inner.lock().await;
                        g.boards.insert(board.clone());
                        g.commit(
                            StreamId::Board {
                                board: board.clone(),
                            },
                            me,
                            Event::Board(BoardEvent::Opened {
                                board: board.clone(),
                                lanes: lanes.clone().unwrap_or_default(),
                            }),
                            &harness.frame_tx,
                        );
                        Ok(WireReply::BoardEnsure(BoardInfo {
                            board,
                            lanes: lanes.unwrap_or_default(),
                            head: 1,
                        }))
                    }
                    Routed::Read(ReadCommand::Read(r)) => {
                        if matches!(r.stream, StreamId::Room { .. }) {
                            let up = harness.inner.lock().await.on_next_room_read.take();
                            if let Some(up) = up {
                                harness.bridge.handle_up(up);
                            }
                        }
                        let mut g = harness.inner.lock().await;
                        if matches!(r.stream, StreamId::Wave { .. }) && g.fail_next_wave_reads > 0 {
                            g.fail_next_wave_reads -= 1;
                            return Err(ApiError::Internal(
                                "injected wave stream read failure".into(),
                            ));
                        }
                        let limit = r.limit.unwrap_or(200) as usize;
                        let entries: Vec<Envelope> = g
                            .entries
                            .get(&r.stream)
                            .into_iter()
                            .flatten()
                            .filter(|e| e.seq > r.after)
                            .take(limit)
                            .cloned()
                            .collect();
                        let total_count = entries.len();
                        let last = entries.last().map_or(r.after, |e| e.seq);
                        Ok(WireReply::Read(Page {
                            entries,
                            cursor: Cursor::default().with(r.stream, last),
                            timed_out: false,
                            total_count,
                            truncated: false,
                        }))
                    }
                    Routed::Read(ReadCommand::ThreadPage(t)) => {
                        let limit = t.limit.unwrap_or(100);
                        Ok(WireReply::ThreadPage(
                            harness
                                .bridge
                                .page(&t.wave, &t.role, t.after, limit)
                                .await?,
                        ))
                    }
                    Routed::Read(ReadCommand::Wait(w)) => {
                        let (wtx, mut wrx) = mpsc::unbounded_channel();
                        let target_room = match &w.interest {
                            Interest::Room { room } => Some(room.resolve(&me)?),
                            _ => None,
                        };
                        {
                            let mut g = harness.inner.lock().await;
                            if let Some(room_id) = &target_room {
                                let stream = StreamId::Room {
                                    room: room_id.clone(),
                                };
                                let since = w.after.at(&stream);
                                if let Some(log) = g.entries.get(&stream) {
                                    let catchup: Vec<Envelope> =
                                        log.iter().filter(|e| e.seq > since).cloned().collect();
                                    if !catchup.is_empty() {
                                        let total_count = catchup.len();
                                        let last = catchup.last().unwrap().seq;
                                        return Ok(WireReply::Wait(Page {
                                            entries: catchup,
                                            cursor: w.after.with(stream, last),
                                            timed_out: false,
                                            total_count,
                                            truncated: false,
                                        }));
                                    }
                                }
                            }
                            g.waiters.push(wtx);
                        }
                        let deadline = Duration::from_millis(w.timeout_ms.unwrap_or(5_000));
                        loop {
                            match tokio::time::timeout(deadline, wrx.recv()).await {
                                Ok(Some(env)) => {
                                    if let Some(room_id) = &target_room
                                        && env.stream
                                            == (StreamId::Room {
                                                room: room_id.clone(),
                                            })
                                    {
                                        let cursor =
                                            w.after.clone().with(env.stream.clone(), env.seq);
                                        return Ok(WireReply::Wait(Page {
                                            entries: vec![env],
                                            cursor,
                                            timed_out: false,
                                            total_count: 1,
                                            truncated: false,
                                        }));
                                    }
                                }
                                _ => {
                                    return Ok(WireReply::Wait(Page {
                                        entries: vec![],
                                        cursor: w.after,
                                        timed_out: true,
                                        total_count: 0,
                                        truncated: false,
                                    }));
                                }
                            }
                        }
                    }
                    _ => Err(ApiError::Unavailable {
                        family: Family::Mail,
                    }),
                }
            }
        }

        fn watch(
            &self,
            interest: Interest,
            _from: Cursor,
        ) -> impl Future<Output = Result<FrameStream, ApiError>> + Send {
            let bridge = self.harness.bridge.clone();
            async move {
                match interest {
                    Interest::Agent { wave, role }
                    | Interest::Stage {
                        target: StageTarget::Agent { wave, role },
                    } => bridge.live(&wave, &role).await,
                    _ => Err(ApiError::Unavailable {
                        family: Family::Read,
                    }),
                }
            }
        }
    }

    #[derive(Default)]
    struct MockPluginLedger {
        ops: Vec<String>,
        kv: HashMap<String, String>,
        runtime_active: BTreeSet<String>,
        fail_next_retire: bool,
        spawned_args: Vec<serde_json::Value>,
        sends: Vec<(String, String, String)>,
        resolves: Vec<(String, String, serde_json::Value)>,
        watched: BTreeSet<String>,
        tool_results: Vec<(String, bool, String)>,
        events_by_thread: HashMap<String, Vec<serde_json::Value>>,
        events_page_calls: Vec<(Option<u64>, Option<u64>, u32, Option<protocol::EventsOrder>)>,
    }

    #[tokio::test]
    async fn loopback_bb_plugin_e2e_spawn_resolve_doorbell_lease_cancel_reconnect_and_stop_before_archive()
     {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let token = "tok_secret_pr3";

        let ledger = Arc::new(Mutex::new(MockPluginLedger::default()));
        let (push_up_tx, push_up_rx) = mpsc::unbounded_channel::<protocol::Up>();
        let (reload_tx, reload_rx) = mpsc::unbounded_channel::<()>();
        let (unwatch_notify_tx, mut unwatch_notify_rx) = mpsc::unbounded_channel::<String>();

        let server_ledger = ledger.clone();
        let server_task = tokio::spawn(async move {
            let mut push_up_rx = push_up_rx;
            let mut reload_rx = reload_rx;
            while let Ok((tcp, _)) = listener.accept().await {
                let Ok(ws) = ws::WsConn::accept(tcp, token).await else {
                    continue;
                };
                let (mut ws_reader, mut ws_writer) = ws.into_split();
                if ws_writer
                    .send_text(
                        &serde_json::to_string(&protocol::Up::Hello {
                            plugin_version: "0.1.0".into(),
                            sdk_version: "0.6.132".into(),
                        })
                        .unwrap(),
                    )
                    .await
                    .is_err()
                {
                    continue;
                }

                loop {
                    tokio::select! {
                        Some(()) = reload_rx.recv() => {
                            let _ = ws_writer.send_close(1012, "plugin reload").await;
                            break;
                        }
                        Some(up) = push_up_rx.recv() => {
                            if ws_writer.send_text(&serde_json::to_string(&up).unwrap()).await.is_err() {
                                break;
                            }
                        }
                        inbound = ws_reader.recv() => {
                            let Ok(Some(ws::WsInbound::Text(raw))) = inbound else { break };
                            let down: protocol::Down = serde_json::from_str(&raw).unwrap();
                            let mut st = server_ledger.lock().await;
                            match down {
                                protocol::Down::FindByMeta { req_id, meta } => {
                                    let key = format!("spawn:{}/{}/{}", meta.wave_id, meta.role, meta.attempt);
                                    let found = st.kv.get(&key).cloned();
                                    let reply = protocol::Up::Result {
                                        req_id,
                                        ok: true,
                                        value: serde_json::json!({ "thread_id": found }),
                                    };
                                    ws_writer.send_text(&serde_json::to_string(&reply).unwrap()).await.unwrap();
                                }
                                protocol::Down::Spawn { req_id, args } => {
                                    st.spawned_args.push(args.clone());
                                    let meta: protocol::WaveMeta =
                                        serde_json::from_value(args["pluginMetadata"]["rexWave"].clone()).unwrap();
                                    let tid = format!("th_{}_{}", meta.wave_id, meta.role);
                                    let key = format!("spawn:{}/{}/{}", meta.wave_id, meta.role, meta.attempt);
                                    st.kv.insert(key, tid.clone());
                                    st.runtime_active.insert(tid.clone());
                                    st.ops.push(format!("spawn:{tid}"));
                                    st.events_by_thread.insert(
                                        tid.clone(),
                                        vec![
                                            serde_json::json!({
                                                "seq": 1,
                                                "createdAt": 1001,
                                                "type": "turn/started",
                                                "data": {}
                                            }),
                                            serde_json::json!({
                                                "seq": 2,
                                                "createdAt": 1002,
                                                "type": "item/completed",
                                                "data": { "item": { "type": "agentMessage", "text": "Checking slice" } }
                                            }),
                                        ],
                                    );
                                    let reply = protocol::Up::Result {
                                        req_id,
                                        ok: true,
                                        value: serde_json::json!({ "thread_id": tid }),
                                    };
                                    ws_writer.send_text(&serde_json::to_string(&reply).unwrap()).await.unwrap();
                                }
                                protocol::Down::Send { req_id, thread_id, mode, text } => {
                                    st.ops.push(format!("send:{thread_id}:{mode}"));
                                    st.sends.push((thread_id, mode, text));
                                    let reply = protocol::Up::Result {
                                        req_id,
                                        ok: true,
                                        value: serde_json::json!({ "delivery": "sent" }),
                                    };
                                    ws_writer.send_text(&serde_json::to_string(&reply).unwrap()).await.unwrap();
                                }
                                protocol::Down::Resolve { req_id, thread_id, interaction_id, resolution } => {
                                    st.ops.push(format!("resolve:{thread_id}:{interaction_id}"));
                                    st.resolves.push((thread_id, interaction_id, resolution));
                                    let reply = protocol::Up::Result { req_id, ok: true, value: serde_json::Value::Null };
                                    ws_writer.send_text(&serde_json::to_string(&reply).unwrap()).await.unwrap();
                                }
                                protocol::Down::Retire { req_id, thread_id } => {
                                    if st.fail_next_retire {
                                        st.fail_next_retire = false;
                                        let reply = protocol::Up::Result {
                                            req_id,
                                            ok: false,
                                            value: serde_json::Value::String("thread remained stopping".into()),
                                        };
                                        ws_writer.send_text(&serde_json::to_string(&reply).unwrap()).await.unwrap();
                                        continue;
                                    }
                                    st.runtime_active.remove(&thread_id);
                                    st.ops.push(format!("stop:{thread_id}"));
                                    assert!(!st.runtime_active.contains(&thread_id));
                                    st.ops.push(format!("archive:{thread_id}"));
                                    let reply = protocol::Up::Result { req_id, ok: true, value: serde_json::Value::Null };
                                    ws_writer.send_text(&serde_json::to_string(&reply).unwrap()).await.unwrap();
                                }
                                protocol::Down::EventsPage {
                                    req_id,
                                    thread_id,
                                    after_seq,
                                    before_seq,
                                    limit,
                                    order,
                                } => {
                                    st.events_page_calls.push((after_seq, before_seq, limit, order));
                                    let mut rows: Vec<serde_json::Value> = st
                                        .events_by_thread
                                        .get(&thread_id)
                                        .cloned()
                                        .unwrap_or_default()
                                        .into_iter()
                                        .filter(|r| {
                                            let s = r["seq"].as_u64().unwrap_or(0);
                                            after_seq.is_none_or(|a| s > a)
                                                && before_seq.is_none_or(|b| s < b)
                                        })
                                        .collect();
                                    if matches!(order, Some(protocol::EventsOrder::Desc)) {
                                        rows.reverse();
                                    }
                                    rows.truncate(limit as usize);
                                    let reply = protocol::Up::Result {
                                        req_id,
                                        ok: true,
                                        value: serde_json::Value::Array(rows),
                                    };
                                    ws_writer.send_text(&serde_json::to_string(&reply).unwrap()).await.unwrap();
                                }
                                protocol::Down::ThreadContext { req_id, .. } => {
                                    let reply = protocol::Up::Result {
                                        req_id,
                                        ok: true,
                                        value: serde_json::json!({
                                            "used_tokens": 24_000,
                                            "model_context_window": 200_000,
                                            "estimated": false,
                                            "auto_compact_at_tokens": 160_000,
                                            "cost_usd": 0.18,
                                            "categories": [
                                                { "id": "messages", "label": "Messages", "kind": "used", "tokens": 24_000 }
                                            ]
                                        }),
                                    };
                                    ws_writer.send_text(&serde_json::to_string(&reply).unwrap()).await.unwrap();
                                }
                                protocol::Down::WatchThread { thread_id, .. } => {
                                    st.ops.push(format!("watch:{thread_id}"));
                                    st.watched.insert(thread_id);
                                }
                                protocol::Down::UnwatchThread { thread_id } => {
                                    st.ops.push(format!("unwatch:{thread_id}"));
                                    st.watched.remove(&thread_id);
                                    let _ = unwatch_notify_tx.send(thread_id);
                                }
                                protocol::Down::ToolResult { call_id, ok, text } => {
                                    st.tool_results.push((call_id, ok, text));
                                }
                                protocol::Down::Push { title, body } => {
                                    st.ops.push(format!("push:{title}:{body}"));
                                }
                            }
                        }
                    }
                }
            }
        });

        let bridge = BbBridge::new(BridgeConfig {
            url: format!("ws://{addr}/api/v1/plugins/rex-wave/http/bridge"),
            token: token.into(),
        });
        let (harness, mut frame_rx) = LoopbackHarness::new(bridge.clone());
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let bridge_runner = tokio::spawn({
            let bridge = bridge.clone();
            let harness = harness.clone();
            async move { bridge.run_until(harness, shutdown_rx).await }
        });

        let mut conductor = WaveConductor::new(BbHost(bridge.clone()));
        let sys_conductor = harness.client(Principal::System {
            part: SystemPart::WaveConductor,
        });
        conductor
            .handle_frame(
                Frame::CaughtUp {
                    cursor: Cursor::default(),
                },
                &sys_conductor,
            )
            .await
            .unwrap();

        let conductor_task = tokio::spawn(async move {
            while let Some(env) = frame_rx.recv().await {
                let _ = conductor
                    .handle_frame(Frame::Committed(env), &sys_conductor)
                    .await;
            }
        });

        let op = harness.client(Principal::Operator {
            seat: SeatName::parse("owner").unwrap(),
        });
        let wave = WaveSlug::parse("auth").unwrap();
        let role = RoleName::parse("verifier").unwrap();
        let spec = WaveSpec {
            slug: wave.clone(),
            project: BbProjectId::parse("proj_demo_main").unwrap(),
            goal: Body::parse("Verify OAuth refresh").unwrap(),
            defaults: AgentSpec {
                provider: ProviderId::parse("codex").unwrap(),
                model: Some(ModelId::parse("gpt-6.1-sol").unwrap()),
                account: None,
                reasoning: Some("xhigh".into()),
                service_tier: None,
                permission: PermissionMode::AcceptEdits,
                workspace: Workspace::ManagedWorktree {
                    base: BaseBranch::Default,
                },
            },
            output_dir: None,
            workers: vec![WorkerSpec {
                role: role.clone(),
                brief: Body::parse("Audit token rotation").unwrap(),
                agent: None,
                output_dir: None,
                writes: Vec::new(),
                return_schema: None,
            }],
        };

        let started = op
            .call(WaveStart {
                spec,
                idem: None,
                config_defaults: Default::default(),
            })
            .await
            .unwrap();

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let snap = op.call(WaveView { wave: wave.clone() }).await.unwrap();
                if matches!(&snap.workers[0].2, WorkerPhase::Live { thread, .. } if thread.as_str() == "th_auth_verifier") {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("worker spawned over real loopback RFC 6455 bridge");

        {
            let st = ledger.lock().await;
            assert_eq!(st.spawned_args.len(), 1);
            assert_eq!(st.spawned_args[0]["environment"]["type"], "host");
            assert_eq!(
                st.spawned_args[0]["environment"]["workspace"]["type"],
                "managed-worktree"
            );
            assert_eq!(
                st.spawned_args[0]["pluginMetadata"]["rexWave"]["role"],
                "verifier"
            );
        }

        let idempotent_tid = BbHost(bridge.clone())
            .spawn(SpawnRequest {
                wave: wave.clone(),
                role: role.clone(),
                attempt: 1,
                project: BbProjectId::parse("proj_demo_main").unwrap(),
                agent: AgentSpec {
                    provider: ProviderId::parse("codex").unwrap(),
                    model: Some(ModelId::parse("gpt-6.1-sol").unwrap()),
                    account: None,
                    reasoning: None,
                    service_tier: None,
                    permission: PermissionMode::AcceptEdits,
                    workspace: Workspace::ProjectDefault,
                },
                room: started.room.clone(),
                prompt: Body::parse("retry").unwrap(),
                title: "[auth] @verifier".into(),
                run_stamp: "auth:verifier:attempt-1:seq-1".into(),
                output_dir: None,
                writes: Vec::new(),
                return_schema: None,
            })
            .await
            .unwrap();
        assert_eq!(idempotent_tid.as_str(), "th_auth_verifier");
        assert_eq!(
            ledger.lock().await.spawned_args.len(),
            1,
            "FindByMeta prevented duplicate spawn"
        );

        push_up_tx
            .send(protocol::Up::Interaction {
                thread_id: "th_auth_verifier".into(),
                meta: None,
                interaction: serde_json::json!({
                    "id": "int_8f2",
                    "payload": {
                        "kind": "approval",
                        "reason": "Run integration suite"
                    }
                }),
                sequence: None,
            })
            .unwrap();

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let snap = op.call(WaveView { wave: wave.clone() }).await.unwrap();
                if matches!(&snap.workers[0].2, WorkerPhase::Live { activity: Activity::Blocked { interaction }, .. } if interaction.id.as_str() == "int_8f2") {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("worker entered Blocked state on interaction.pending");

        op.call(WaveResolve {
            wave: wave.clone(),
            role: role.clone(),
            interaction: BbInteractionId::parse("int_8f2").unwrap(),
            resolution: InteractionResolution::AllowOnce {
                granted_permissions: None,
            },
        })
        .await
        .unwrap();

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if !ledger.lock().await.resolves.is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("wave_resolve forwarded to BB interactions.resolve");
        assert_eq!(
            ledger.lock().await.resolves[0],
            (
                "th_auth_verifier".into(),
                "int_8f2".into(),
                serde_json::json!({ "decision": "allow_once", "grantedPermissions": null }),
            )
        );

        push_up_tx
            .send(protocol::Up::ToolCall {
                call_id: "call_wait_1".into(),
                thread_id: "th_auth_verifier".into(),
                project_id: "proj_demo_main".into(),
                meta: None,
                tool: "wait".into(),
                args: serde_json::to_value(Wait::room(started.room.clone(), Seq(4), false))
                    .unwrap(),
            })
            .unwrap();

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let snap = op.call(WaveView { wave: wave.clone() }).await.unwrap();
                if matches!(
                    &snap.workers[0].2,
                    WorkerPhase::Live {
                        activity: Activity::Parked { .. },
                        ..
                    }
                ) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("worker entered Parked state during rex_wait");

        op.call(RoomPost {
            room: RoomRef::Id {
                id: started.room.clone(),
            },
            body: Body::parse("@verifier slice A ready").unwrap(),
            re: None,
            after: None,
            labels: Vec::new(),
            task: None,
            idem: None,
            origin: Default::default(),
        })
        .await
        .unwrap();

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if ledger
                    .lock()
                    .await
                    .tool_results
                    .iter()
                    .any(|(id, ok, _)| id == "call_wait_1" && *ok)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("rex_wait woke and returned catch-up slice");
        assert!(
            ledger.lock().await.sends.is_empty(),
            "Parked worker woke via ReadSide with zero doorbell sends"
        );

        push_up_tx
            .send(protocol::Up::Interaction {
                thread_id: "th_auth_verifier".into(),
                meta: None,
                interaction: serde_json::json!({
                    "id": "int_perm_2",
                    "payload": {
                        "kind": "approval",
                        "reason": "Run check"
                    }
                }),
                sequence: None,
            })
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let snap = op.call(WaveView { wave: wave.clone() }).await.unwrap();
                if matches!(
                    &snap.workers[0].2,
                    WorkerPhase::Live {
                        activity: Activity::Blocked { interaction },
                        ..
                    } if interaction.id.as_str() == "int_perm_2"
                ) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("worker entered Blocked state on int_perm_2");

        {
            let mut st = ledger.lock().await;
            st.events_page_calls.clear();
            let list = st.events_by_thread.get_mut("th_auth_verifier").unwrap();
            for seq in 3..=249u64 {
                list.push(serde_json::json!({
                    "seq": seq,
                    "createdAt": 1000 + seq,
                    "type": "turn/started",
                    "data": {}
                }));
            }
        }
        bridge.observe_wave_event(
            wave.clone(),
            WaveEvent::WorkerRequested {
                role: role.clone(),
                agent: AgentSpec {
                    provider: ProviderId::parse("codex").unwrap(),
                    model: Some(ModelId::parse("gpt-6.1-sol").unwrap()),
                    account: None,
                    reasoning: None,
                    service_tier: None,
                    permission: PermissionMode::AcceptEdits,
                    workspace: Workspace::ProjectDefault,
                },
                brief: Body::parse("verify").unwrap(),
                attempt: 1,
                output_dir: None,
                writes: Vec::new(),
                return_schema: None,
            },
        );
        bridge.observe_wave_event(
            wave.clone(),
            WaveEvent::WorkerObserved {
                role: role.clone(),
                observation: Observation::Spawned {
                    attempt: 1,
                    thread: BbThreadId::parse("th_auth_verifier").unwrap(),
                },
            },
        );
        bridge.observe_wave_event(
            wave.clone(),
            WaveEvent::WorkerObserved {
                role: role.clone(),
                observation: Observation::activity(Activity::Blocked {
                    interaction: PendingInteraction {
                        id: BbInteractionId::parse("int_perm_2").unwrap(),
                        kind: InteractionKind::Permission,
                        summary: "Run check".into(),
                    },
                }),
            },
        );
        bridge.reconcile_live_workers().await;
        {
            let calls = &ledger.lock().await.events_page_calls;
            assert_eq!(
                calls.len(),
                2,
                "cold reconcile paged descending through 249 rows to reach thread origin"
            );
            assert!(
                calls
                    .iter()
                    .all(|c| c.3 == Some(protocol::EventsOrder::Desc))
            );
        }
        let still_blocked = op.call(WaveView { wave: wave.clone() }).await.unwrap();
        assert!(
            matches!(
                &still_blocked.workers[0].2,
                WorkerPhase::Live {
                    activity: Activity::Blocked { interaction },
                    ..
                } if interaction.id.as_str() == "int_perm_2"
            ),
            "trailing turn/started during reconcile must never overwrite Blocked"
        );

        {
            let mut st = ledger.lock().await;
            st.events_by_thread
                .get_mut("th_auth_verifier")
                .unwrap()
                .push(serde_json::json!({
                    "seq": 250,
                    "createdAt": 1250,
                    "type": "turn/completed",
                    "data": {}
                }));
        }
        reload_tx.send(()).unwrap();

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let snap = op.call(WaveView { wave: wave.clone() }).await.unwrap();
                if matches!(
                    &snap.workers[0].2,
                    WorkerPhase::Live {
                        activity: Activity::Idle,
                        ..
                    }
                ) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("reconnect cleared Blocked to Idle once turn/completed arrived");

        op.call(RoomPost {
            room: RoomRef::Id {
                id: started.room.clone(),
            },
            body: Body::parse("@verifier check #4").unwrap(),
            re: None,
            after: None,
            labels: Vec::new(),
            task: None,
            idem: None,
            origin: Default::default(),
        })
        .await
        .unwrap();

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if !ledger.lock().await.sends.is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("idle @mention rang send(auto) doorbell");
        {
            let st = ledger.lock().await;
            assert_eq!(st.sends[0].0, "th_auth_verifier");
            assert_eq!(st.sends[0].1, "auto");
            assert!(st.sends[0].2.contains("@verifier check #4"));
        }

        let page = op
            .call(ThreadPage {
                wave: wave.clone(),
                role: role.clone(),
                after: Some(BbSeq(248)),
                limit: Some(50),
            })
            .await
            .unwrap();
        assert_eq!(page.events.len(), 2);
        assert_eq!(page.usage.as_ref().unwrap().used_tokens, 24_000);
        assert_eq!(page.usage.as_ref().unwrap().cost_usd, Some(0.18));

        let mut live_rx = bridge.open_live_channel(&wave, &role).await.unwrap();
        let stage_stream = op
            .watch(
                Interest::Stage {
                    target: StageTarget::Agent {
                        wave: wave.clone(),
                        role: role.clone(),
                    },
                },
                Cursor::live(),
            )
            .await
            .unwrap();

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if ledger.lock().await.watched.contains("th_auth_verifier") {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("WatchThread sent on AgentInspector lease open");

        {
            let mut st = ledger.lock().await;
            st.events_by_thread
                .get_mut("th_auth_verifier")
                .unwrap()
                .push(serde_json::json!({
                    "seq": 251,
                    "createdAt": 1251,
                    "type": "item/completed",
                    "data": { "item": { "type": "agentMessage", "text": "Slice #4 looks clean" } }
                }));
        }
        push_up_tx
            .send(protocol::Up::ThreadEvents {
                thread_id: "th_auth_verifier".into(),
                sequence: 251,
            })
            .unwrap();

        let live_frame = tokio::time::timeout(Duration::from_secs(2), live_rx.recv())
            .await
            .expect("received live agent frame")
            .unwrap()
            .unwrap();
        assert!(matches!(
            live_frame,
            Frame::Agent { event: AgentEvent { seq: HostSeq(251), kind: AgentEventKind::AssistantText { ref text }, .. }, .. }
                if text == "Slice #4 looks clean"
        ));

        drop(live_rx);
        drop(stage_stream);

        let unwatched = tokio::time::timeout(Duration::from_secs(2), unwatch_notify_rx.recv())
            .await
            .expect("dropping AgentInspector watch leases immediately sent UnwatchThread")
            .unwrap();
        assert_eq!(unwatched, "th_auth_verifier");

        ledger.lock().await.ops.clear();
        ledger.lock().await.fail_next_retire = true;
        op.call(WaveFinish {
            wave: wave.clone(),
            outcome: WaveOutcome::Completed {
                summary: Body::parse("Verified").unwrap(),
            },
            allow_incomplete: false,
        })
        .await
        .unwrap();

        tokio::time::sleep(Duration::from_millis(40)).await;
        let mid_snap = op.call(WaveView { wave: wave.clone() }).await.unwrap();
        assert!(
            matches!(&mid_snap.workers[0].2, WorkerPhase::Retiring { .. }),
            "rejected retire leaves worker Retiring until retry succeeds"
        );

        op.call(RoomPost {
            room: RoomRef::Id { id: started.room },
            body: Body::parse("nudge dirty reconcile").unwrap(),
            re: None,
            after: None,
            labels: Vec::new(),
            task: None,
            idem: None,
            origin: Default::default(),
        })
        .await
        .unwrap();

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let snap = op.call(WaveView { wave: wave.clone() }).await.unwrap();
                if matches!(&snap.workers[0].2, WorkerPhase::Retired { thread: Some(t), .. } if t.as_str() == "th_auth_verifier") {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("worker retired cleanly on retry");

        assert_eq!(
            ledger.lock().await.ops,
            vec!["stop:th_auth_verifier", "archive:th_auth_verifier"],
            "stop executed and deactivated runtime before archive"
        );

        let _ = shutdown_tx.send(true);
        let _ = bridge_runner.await;
        conductor_task.abort();
        server_task.abort();
    }

    #[test]
    fn extract_unposted_final_turn_picks_final_message_skips_room_posts_and_ignores_failures() {
        let unposted_rows = vec![
            serde_json::json!({ "seq": 10, "createdAt": 1000, "type": "turn/started", "data": {} }),
            serde_json::json!({
                "seq": 11,
                "createdAt": 1010,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "Reading files first..." } }
            }),
            serde_json::json!({
                "seq": 12,
                "createdAt": 1020,
                "type": "item/completed",
                "data": { "item": { "type": "commandExecution", "command": "cargo test", "status": "completed" } }
            }),
            serde_json::json!({
                "seq": 13,
                "createdAt": 1030,
                "type": "item/agentMessage/delta",
                "data": { "delta": "partial" }
            }),
            serde_json::json!({
                "seq": 14,
                "createdAt": 1040,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "Final audit: 0 regressions." } }
            }),
            serde_json::json!({
                "seq": 15,
                "createdAt": 1050,
                "type": "turn/completed",
                "data": { "status": "completed" }
            }),
            serde_json::json!({ "seq": 16, "createdAt": 1060, "type": "turn/started", "data": {} }),
            serde_json::json!({
                "seq": 17,
                "createdAt": 1070,
                "type": "item/agentMessage/delta",
                "data": { "delta": "queued next turn..." }
            }),
        ];
        let mut desc = unposted_rows.clone();
        desc.reverse();
        let extracted = extract_unposted_final_turn(&desc).expect("final turn extracted");
        assert_eq!(extracted.anchor, "e15");
        assert_eq!(extracted.turn_start_seq, Some(10));
        assert_eq!(extracted.turn_end_seq, 15);
        assert_eq!(extracted.turn_start_at, 1000);
        assert_eq!(extracted.text, "Final audit: 0 regressions.");

        let posted_rows = vec![
            serde_json::json!({ "seq": 20, "createdAt": 2000, "type": "turn/started", "data": {} }),
            serde_json::json!({
                "seq": 21,
                "createdAt": 2010,
                "type": "item/completed",
                "data": {
                    "item": {
                        "type": "toolCall",
                        "tool": "rex_room_post",
                        "status": "completed",
                        "arguments": { "room": { "ref": "channel", "name": "wave-w1" } }
                    }
                }
            }),
            serde_json::json!({
                "seq": 22,
                "createdAt": 2020,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "Posted the review to @dave." } }
            }),
            serde_json::json!({ "seq": 23, "createdAt": 2030, "type": "turn/completed", "data": {} }),
        ];
        assert_eq!(
            extract_unposted_final_turn(&posted_rows),
            None,
            "turn that already called rex_room_post to channel is not mirrored"
        );

        let failed_rows = vec![
            serde_json::json!({ "seq": 30, "createdAt": 3000, "type": "turn/started", "data": {} }),
            serde_json::json!({
                "seq": 31,
                "createdAt": 3010,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "Halfway through..." } }
            }),
            serde_json::json!({
                "seq": 32,
                "createdAt": 3020,
                "type": "turn/completed",
                "data": { "status": "failed" }
            }),
        ];
        assert_eq!(extract_unposted_final_turn(&failed_rows), None);
    }

    #[test]
    fn local_bb_project_cache_loads_cleanly_with_offline_fallback() {
        let unique = format!(
            "rex-bb-cache-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let dir = std::env::temp_dir().join(unique);
        std::fs::create_dir_all(&dir).unwrap();

        assert!(
            load_bb_projects_from_dir(&dir).is_empty(),
            "missing cache files fall back cleanly to empty map"
        );

        std::fs::write(
            dir.join("projects.json"),
            r#"[{"id":"proj_demo_alpha","name":"demo-work"},{"id":"proj_demo_beta","name":"demo-house"}]"#,
        )
        .unwrap();
        let loaded = load_bb_projects_from_dir(&dir);
        assert_eq!(
            loaded
                .get(&BbProjectId::parse("proj_demo_alpha").unwrap())
                .map(String::as_str),
            Some("demo-work")
        );
        assert_eq!(
            loaded
                .get(&BbProjectId::parse("proj_demo_beta").unwrap())
                .map(String::as_str),
            Some("demo-house")
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn final_turn_mirroring_three_turn_sequence_and_project_names_work_end_to_end() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let token = "tok_mirror_e2e";

        let events_by_thread: Arc<Mutex<HashMap<String, Vec<serde_json::Value>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let spawned_envs: Arc<Mutex<Vec<serde_json::Value>>> = Arc::new(Mutex::new(Vec::new()));
        let sends: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let (push_up_tx, mut push_up_rx) = mpsc::unbounded_channel::<protocol::Up>();

        let srv_events = events_by_thread.clone();
        let srv_envs = spawned_envs.clone();
        let srv_sends = sends.clone();
        let server_task = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let ws = ws::WsConn::accept(tcp, token).await.unwrap();
            let (mut ws_reader, mut ws_writer) = ws.into_split();
            ws_writer
                .send_text(
                    &serde_json::to_string(&protocol::Up::Hello {
                        plugin_version: "0.1.0".into(),
                        sdk_version: "0.6.132".into(),
                    })
                    .unwrap(),
                )
                .await
                .unwrap();

            loop {
                tokio::select! {
                    Some(up) = push_up_rx.recv() => {
                        if ws_writer.send_text(&serde_json::to_string(&up).unwrap()).await.is_err() {
                            break;
                        }
                    }
                    inbound = ws_reader.recv() => {
                        let Ok(Some(ws::WsInbound::Text(raw))) = inbound else { break };
                        let down: protocol::Down = serde_json::from_str(&raw).unwrap();
                        match down {
                            protocol::Down::FindByMeta { req_id, .. } => {
                                let reply = protocol::Up::Result {
                                    req_id,
                                    ok: true,
                                    value: serde_json::json!({ "thread_id": null }),
                                };
                                let _ = ws_writer.send_text(&serde_json::to_string(&reply).unwrap()).await;
                            }
                            protocol::Down::Spawn { req_id, args } => {
                                srv_envs.lock().await.push(args["environment"].clone());
                                let role = args["pluginMetadata"]["rexWave"]["role"].as_str().unwrap();
                                let tid = format!("th_mirror_{role}");
                                let reply = protocol::Up::Result {
                                    req_id,
                                    ok: true,
                                    value: serde_json::json!({ "thread_id": tid }),
                                };
                                let _ = ws_writer.send_text(&serde_json::to_string(&reply).unwrap()).await;
                            }
                            protocol::Down::EventsPage { req_id, thread_id, order, .. } => {
                                let mut rows = srv_events
                                    .lock()
                                    .await
                                    .get(&thread_id)
                                    .cloned()
                                    .unwrap_or_default();
                                if order == Some(protocol::EventsOrder::Desc) {
                                    rows.reverse();
                                }
                                let reply = protocol::Up::Result {
                                    req_id,
                                    ok: true,
                                    value: serde_json::Value::Array(rows),
                                };
                                let _ = ws_writer.send_text(&serde_json::to_string(&reply).unwrap()).await;
                            }
                            protocol::Down::Send { req_id, thread_id, .. } => {
                                srv_sends.lock().await.push(thread_id);
                                let reply = protocol::Up::Result {
                                    req_id,
                                    ok: true,
                                    value: serde_json::json!({ "delivery": "sent" }),
                                };
                                let _ = ws_writer.send_text(&serde_json::to_string(&reply).unwrap()).await;
                            }
                            protocol::Down::ToolResult { .. } => {}
                            _ => {}
                        }
                    }
                }
            }
        });

        let tmp_dir = std::env::temp_dir().join(format!("rex-bb-mirror-{}", std::process::id()));
        std::fs::create_dir_all(&tmp_dir).unwrap();
        std::fs::write(
            tmp_dir.join("projects.json"),
            r#"[{"id":"proj_demo_alpha","name":"demo-work"}]"#,
        )
        .unwrap();

        let bridge = BbBridge::with_data_dir(
            BridgeConfig {
                url: format!("ws://{addr}/bridge"),
                token: token.into(),
            },
            Some(tmp_dir.clone()),
        );
        let (harness, mut frame_rx) = LoopbackHarness::new(bridge.clone());
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let bridge_runner = tokio::spawn({
            let bridge = bridge.clone();
            let harness = harness.clone();
            async move { bridge.run_until(harness, shutdown_rx).await }
        });

        let sys_conductor = harness.client(Principal::System {
            part: SystemPart::WaveConductor,
        });
        let mut conductor = WaveConductor::new(BbHost(bridge.clone()));
        conductor
            .handle_frame(
                Frame::CaughtUp {
                    cursor: Cursor::default(),
                },
                &sys_conductor,
            )
            .await
            .unwrap();
        let conductor_task = tokio::spawn(async move {
            while let Some(env) = frame_rx.recv().await {
                let _ = conductor
                    .handle_frame(Frame::Committed(env), &sys_conductor)
                    .await;
            }
        });

        let op = harness.client(Principal::Operator {
            seat: SeatName::parse("dave").unwrap(),
        });
        let project = BbProjectId::parse("proj_demo_alpha").unwrap();
        let wave = WaveSlug::parse("demo-r2").unwrap();
        let role = RoleName::parse("council-claude").unwrap();
        let peer_role = RoleName::parse("council-gpt").unwrap();

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let names = bridge.project_names().unwrap().borrow().clone();
                if names.get(&project).map(String::as_str) == Some("demo-work") {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("local BB cache populated human project name asynchronously");

        let started = op
            .call(WaveStart {
                spec: WaveSpec {
                    slug: wave.clone(),
                    project: project.clone(),
                    goal: Body::parse("Review spec").unwrap(),
                    defaults: AgentSpec {
                        provider: ProviderId::parse("claude-code").unwrap(),
                        model: Some(ModelId::parse("claude-opus-5-5").unwrap()),
                        account: None,
                        reasoning: None,
                        service_tier: None,
                        permission: PermissionMode::Full,
                        workspace: Workspace::ManagedWorktree {
                            base: BaseBranch::Default,
                        },
                    },
                    output_dir: None,
                    workers: vec![
                        WorkerSpec {
                            role: role.clone(),
                            brief: Body::parse("Audit spec").unwrap(),
                            agent: None,
                            output_dir: None,
                            writes: Vec::new(),
                            return_schema: None,
                        },
                        WorkerSpec {
                            role: peer_role.clone(),
                            brief: Body::parse("Audit concurrency").unwrap(),
                            agent: None,
                            output_dir: None,
                            writes: Vec::new(),
                            return_schema: None,
                        },
                    ],
                },
                idem: None,
                config_defaults: Default::default(),
            })
            .await
            .unwrap();

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let snap = op.call(WaveView { wave: wave.clone() }).await.unwrap();
                if snap
                    .workers
                    .iter()
                    .all(|(_, _, p)| matches!(p, WorkerPhase::Live { .. }))
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("workers spawned");

        {
            let envs = spawned_envs.lock().await;
            assert_eq!(envs[0]["type"], "host");
            assert!(envs[0].get("hostId").is_none());
            assert_eq!(envs[0]["workspace"]["type"], "managed-worktree");
        }

        let peer_meta = protocol::WaveMeta {
            wave_id: wave.to_string(),
            role: peer_role.to_string(),
            attempt: 1,
            room_id: serde_json::to_string(&started.room).unwrap(),
            run_stamp: None,
            output_dir: None,
            writes: Vec::new(),
            account: None,
        };
        push_up_tx
            .send(protocol::Up::Thread {
                signal: protocol::ThreadSignal::Idle,
                thread_id: "th_mirror_council-gpt".into(),
                project_id: project.to_string(),
                meta: Some(peer_meta),
                error: None,
                stop_reason: None,
                model: None,
                account: None,
                sequence: None,
                turn_id: None,
                request_id: None,
                input_accepted: None,
            })
            .unwrap();

        let meta = protocol::WaveMeta {
            wave_id: wave.to_string(),
            role: role.to_string(),
            attempt: 1,
            room_id: serde_json::to_string(&started.room).unwrap(),
            run_stamp: None,
            output_dir: None,
            writes: Vec::new(),
            account: None,
        };

        events_by_thread.lock().await.insert(
            "th_mirror_council-claude".into(),
            vec![
                serde_json::json!({ "seq": 1, "createdAt": 1_000, "type": "turn/started", "data": {} }),
                serde_json::json!({
                    "seq": 2,
                    "createdAt": 1_001,
                    "type": "item/completed",
                    "data": { "item": { "type": "agentMessage", "text": "Checking files..." } }
                }),
                serde_json::json!({
                    "seq": 3,
                    "createdAt": 1_002,
                    "type": "item/completed",
                    "data": { "item": { "type": "agentMessage", "text": "@dave Round 1 score: 8/10." } }
                }),
                serde_json::json!({ "seq": 4, "createdAt": 1_003, "type": "turn/completed", "data": { "status": "completed" } }),
            ],
        );
        for _ in 0..2 {
            push_up_tx
                .send(protocol::Up::Thread {
                    signal: protocol::ThreadSignal::Idle,
                    thread_id: "th_mirror_council-claude".into(),
                    project_id: project.to_string(),
                    meta: Some(meta.clone()),
                    error: None,
                    stop_reason: None,
                    model: None,
                    account: None,
                    sequence: None,
                    turn_id: None,
                    request_id: None,
                    input_accepted: None,
                })
                .unwrap();
        }

        let worker_p = Principal::Worker {
            wave: wave.clone(),
            role: role.clone(),
        };
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let page = op
                    .call(Read::stream(
                        StreamId::Room {
                            room: started.room.clone(),
                        },
                        Seq::ORIGIN,
                        Some(50),
                    ))
                    .await
                    .unwrap();
                if page.entries.iter().any(|e| e.by == worker_p) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Turn 1 mirrored into wave room");

        let worker_client = harness.client(worker_p.clone());
        let explicit_t2 = worker_client
            .call(RoomPost {
                room: RoomRef::Id {
                    id: started.room.clone(),
                },
                body: Body::parse("Explicit Turn 2 post").unwrap(),
                re: None,
                after: None,
                labels: Vec::new(),
                task: None,
                idem: None,
                origin: Default::default(),
            })
            .await
            .unwrap();
        let t2_start_at = 1_000 + explicit_t2.seq.0;
        {
            let mut map = events_by_thread.lock().await;
            let list = map.get_mut("th_mirror_council-claude").unwrap();
            list.push(serde_json::json!({ "seq": 5, "createdAt": t2_start_at, "type": "turn/started", "data": {} }));
            list.push(serde_json::json!({
                "seq": 7,
                "createdAt": t2_start_at + 1,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "Ack: posted Turn 2." } }
            }));
            list.push(serde_json::json!({ "seq": 8, "createdAt": t2_start_at + 2, "type": "turn/completed", "data": { "status": "completed" } }));
        }
        push_up_tx
            .send(protocol::Up::Thread {
                signal: protocol::ThreadSignal::Idle,
                thread_id: "th_mirror_council-claude".into(),
                project_id: project.to_string(),
                meta: Some(meta.clone()),
                error: None,
                stop_reason: None,
                model: None,
                account: None,
                sequence: None,
                turn_id: None,
                request_id: None,
                input_accepted: None,
            })
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        let fresh_bridge = BbBridge::with_data_dir(
            BridgeConfig {
                url: format!("ws://{addr}/bridge"),
                token: token.into(),
            },
            None,
        );
        let _ = fresh_bridge.backend.set(Arc::new(harness.clone()));
        let t3_rows = vec![
            serde_json::json!({ "seq": 9, "createdAt": t2_start_at + 10, "type": "turn/started", "data": {} }),
            serde_json::json!({
                "seq": 10,
                "createdAt": t2_start_at + 11,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "@council-gpt @dave Turn 3 unposted addendum." } }
            }),
            serde_json::json!({ "seq": 11, "createdAt": t2_start_at + 12, "type": "turn/completed", "data": { "status": "completed" } }),
        ];
        sends.lock().await.clear();
        fresh_bridge
            .mirror_completed_turn_from_rows(
                &wave,
                &role,
                &BbThreadId::parse("th_mirror_council-claude").unwrap(),
                &t3_rows,
            )
            .await;

        let t3_posts = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let page = op
                    .call(Read::stream(
                        StreamId::Room {
                            room: started.room.clone(),
                        },
                        Seq::ORIGIN,
                        Some(50),
                    ))
                    .await
                    .unwrap();
                let posts: Vec<String> = page
                    .entries
                    .iter()
                    .filter(|e| e.by == worker_p)
                    .filter_map(|e| match &e.event {
                        Event::Room(RoomEvent::Posted { body, .. }) => {
                            Some(body.as_str().to_owned())
                        }
                        _ => None,
                    })
                    .collect();
                if posts.len() == 3 {
                    break posts;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Turn 3 unposted deliverable mirrored after Turn 2 tool post");

        assert_eq!(
            t3_posts,
            vec![
                "@dave Round 1 score: 8/10.".to_owned(),
                "Explicit Turn 2 post".to_owned(),
                "@council-gpt @dave Turn 3 unposted addendum.".to_owned(),
            ]
        );
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(
            sends.lock().await.is_empty(),
            "mirrored fallback turn must not wake idle peer @council-gpt"
        );

        let _ = shutdown_tx.send(true);
        let _ = bridge_runner.await;
        conductor_task.abort();
        server_task.abort();
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn bb_refusal_stop_reasons_runtime_meta_and_spawn_provenance_work() {
        // BB-shaped failed turn (provider/error policy + turn/completed status=failed with nested error.message)
        // must resolve to Refused, never Idle.
        let bb_refused_turn = vec![
            serde_json::json!({ "seq": 1, "type": "turn/started", "data": {} }),
            serde_json::json!({
                "seq": 2,
                "type": "provider/error",
                "data": {
                    "message": "blocked by policy",
                    "errorInfo": { "category": "policy", "providerCode": "cyber_safeguard", "httpStatusCode": 400 }
                }
            }),
            serde_json::json!({
                "seq": 3,
                "type": "turn/completed",
                "data": { "status": "failed", "error": { "message": "turn failed" } }
            }),
        ];
        assert_eq!(
            derive_latest_turn_activity(&bb_refused_turn),
            Some(Activity::Refused {
                reason: "cyber_safeguard: blocked by policy".into()
            })
        );
        assert_eq!(
            refusal_from_latest_turn(&bb_refused_turn).as_deref(),
            Some("cyber_safeguard: blocked by policy")
        );

        // BB-shaped generic failed turn (non-refusal) resolves to Errored with nested error.message.
        let bb_failed_turn = vec![
            serde_json::json!({ "seq": 1, "type": "turn/started", "data": {} }),
            serde_json::json!({
                "seq": 2,
                "type": "turn/completed",
                "data": { "status": "failed", "error": { "message": "upstream timeout" } }
            }),
        ];
        assert_eq!(
            derive_latest_turn_activity(&bb_failed_turn),
            Some(Activity::Errored {
                error: "upstream timeout".into()
            })
        );

        // A retrying provider/error (willRetry: true) in a turn that completes normally stays Idle.
        let retried_then_ok = vec![
            serde_json::json!({ "seq": 1, "type": "turn/started", "data": {} }),
            serde_json::json!({
                "seq": 2,
                "type": "provider/error",
                "data": {
                    "message": "transient policy hiccup",
                    "willRetry": true,
                    "errorInfo": { "category": "policy", "providerCode": null, "httpStatusCode": null }
                }
            }),
            serde_json::json!({
                "seq": 3,
                "type": "turn/completed",
                "data": { "status": "completed" }
            }),
        ];
        assert_eq!(
            derive_latest_turn_activity(&retried_then_ok),
            Some(Activity::Idle)
        );
        assert_eq!(refusal_from_latest_turn(&retried_then_ok), None);

        // Runtime model extraction reads actual BB runtime events (contextWindowUsage.snapshot.model
        // and provider/modelFallback), ignoring request echoes in client/turn/start.
        let runtime_rows = vec![
            serde_json::json!({
                "seq": 1,
                "type": "client/turn/start",
                "data": { "execution": { "model": "requested-echo", "account": "echo-acct" } }
            }),
            serde_json::json!({
                "seq": 2,
                "type": "thread/contextWindowUsage/updated",
                "data": { "contextWindowUsage": { "snapshot": { "model": "claude-opus-5-5" } } }
            }),
            serde_json::json!({
                "seq": 3,
                "type": "provider/modelFallback",
                "data": { "originalModel": "claude-opus-5-5", "fallbackModel": "claude-sonnet-5-0", "reason": "refusal", "message": "fallback" }
            }),
        ];
        let (model, account) = extract_runtime_meta_from_rows(&runtime_rows);
        assert_eq!(
            model.as_ref().map(ModelId::as_str),
            Some("claude-sonnet-5-0")
        );
        assert_eq!(account, None);

        // Narrow missing-thread matching ignores unrelated "missing required field" errors.
        assert_eq!(
            classify_missing_or_archived_thread("missing required field: threadId"),
            None
        );
        assert!(matches!(
            classify_missing_or_archived_thread("thread not found"),
            Some(Observation::Activity {
                activity: Activity::Errored { ref error },
                ..
            }) if error.contains("missing after restart")
        ));

        // Spawn_args keeps account in pluginMetadata.rexWave, not provider sessionOptions.
        let room = rex_wave_waves::wave_room(
            &WaveSlug::parse("w-prov").unwrap(),
            &BbProjectId::parse("proj_1").unwrap(),
        );
        let args = spawn_args(&SpawnRequest {
            wave: WaveSlug::parse("w-prov").unwrap(),
            role: RoleName::parse("auditor").unwrap(),
            attempt: 1,
            project: BbProjectId::parse("proj_1").unwrap(),
            agent: AgentSpec {
                provider: ProviderId::parse("claude-code").unwrap(),
                model: Some(ModelId::parse("claude-opus-5-5").unwrap()),
                account: Some("enterprise".into()),
                reasoning: None,
                service_tier: None,
                permission: PermissionMode::Full,
                workspace: Workspace::ProjectDefault,
            },
            room,
            prompt: Body::parse("audit").unwrap(),
            title: "[w-prov] @auditor".into(),
            run_stamp: "w-prov:auditor:attempt-1:at-1000".into(),
            output_dir: Some(PathBuf::from("runs/w-prov/auditor")),
            writes: vec![PathBuf::from("reports/a.md")],
            return_schema: None,
        });
        assert!(
            args.get("sessionOptions").is_none(),
            "account must not be injected as an undeclared BB provider sessionOption"
        );
        assert_eq!(
            args["pluginMetadata"]["rexWave"]["runStamp"],
            "w-prov:auditor:attempt-1:at-1000"
        );
        assert_eq!(
            args["pluginMetadata"]["rexWave"]["outputDir"],
            "runs/w-prov/auditor"
        );
        assert_eq!(args["pluginMetadata"]["rexWave"]["account"], "enterprise");
    }

    #[tokio::test]
    async fn bb_reconnect_reconcile_preserves_refused_and_flags_missing_threads() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let token = "tok_reconcile_honesty";
        let server_task = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let ws = ws::WsConn::accept(tcp, token).await.unwrap();
            let (mut ws_reader, mut ws_writer) = ws.into_split();
            ws_writer
                .send_text(
                    &serde_json::to_string(&protocol::Up::Hello {
                        plugin_version: "0.1.0".into(),
                        sdk_version: "0.6.132".into(),
                    })
                    .unwrap(),
                )
                .await
                .unwrap();
            while let Ok(Some(ws::WsInbound::Text(raw))) = ws_reader.recv().await {
                let down: protocol::Down = serde_json::from_str(&raw).unwrap();
                if let protocol::Down::EventsPage {
                    req_id, thread_id, ..
                } = down
                {
                    let reply = if thread_id == "th_reconcile_refused" {
                        // Return newest-first BB-shaped failed refusal turn rows.
                        protocol::Up::Result {
                            req_id,
                            ok: true,
                            value: serde_json::json!([
                                {
                                    "seq": 3,
                                    "type": "turn/completed",
                                    "data": { "status": "failed", "error": { "message": "turn failed" } }
                                },
                                {
                                    "seq": 2,
                                    "type": "provider/error",
                                    "data": {
                                        "message": "policy refused",
                                        "errorInfo": { "category": "policy", "providerCode": "cyber_safeguard", "httpStatusCode": 400 }
                                    }
                                },
                                {
                                    "seq": 1,
                                    "type": "turn/started",
                                    "data": {}
                                }
                            ]),
                        }
                    } else {
                        protocol::Up::Result {
                            req_id,
                            ok: false,
                            value: serde_json::Value::String("thread not found".into()),
                        }
                    };
                    let _ = ws_writer
                        .send_text(&serde_json::to_string(&reply).unwrap())
                        .await;
                }
            }
        });

        let bridge = BbBridge::with_data_dir(
            BridgeConfig {
                url: format!("ws://{addr}/bridge"),
                token: token.into(),
            },
            None,
        );
        let (harness, _frame_rx) = LoopbackHarness::new(bridge.clone());
        let op = harness.client(Principal::Operator {
            seat: SeatName::parse("owner").unwrap(),
        });
        let sys = harness.client(Principal::System {
            part: SystemPart::BbBridge,
        });

        let wave = WaveSlug::parse("reconcile-honesty").unwrap();
        let ref_role = RoleName::parse("refused-w").unwrap();
        let gone_role = RoleName::parse("gone-w").unwrap();
        let spec = WaveSpec {
            slug: wave.clone(),
            project: BbProjectId::parse("proj_1").unwrap(),
            goal: Body::parse("reconcile").unwrap(),
            output_dir: None,
            defaults: AgentSpec {
                provider: ProviderId::parse("claude-code").unwrap(),
                model: None,
                account: None,
                reasoning: None,
                service_tier: None,
                permission: PermissionMode::Full,
                workspace: Workspace::ProjectDefault,
            },
            workers: vec![
                WorkerSpec {
                    role: ref_role.clone(),
                    brief: Body::parse("a").unwrap(),
                    agent: None,
                    output_dir: None,
                    writes: Vec::new(),
                    return_schema: None,
                },
                WorkerSpec {
                    role: gone_role.clone(),
                    brief: Body::parse("b").unwrap(),
                    agent: None,
                    output_dir: None,
                    writes: Vec::new(),
                    return_schema: None,
                },
            ],
        };
        op.call(WaveStart {
            spec,
            idem: None,
            config_defaults: Default::default(),
        })
        .await
        .unwrap();
        sys.call(WaveObserve {
            wave: wave.clone(),
            role: ref_role.clone(),
            observation: Observation::Spawned {
                attempt: 1,
                thread: BbThreadId::parse("th_reconcile_refused").unwrap(),
            },
        })
        .await
        .unwrap();
        sys.call(WaveObserve {
            wave: wave.clone(),
            role: gone_role.clone(),
            observation: Observation::Spawned {
                attempt: 1,
                thread: BbThreadId::parse("th_reconcile_gone").unwrap(),
            },
        })
        .await
        .unwrap();

        // Simulate restart: bridge learns live workers from journal replay (cursor_seq == None).
        bridge.observe_wave_event(
            wave.clone(),
            WaveEvent::WorkerObserved {
                role: ref_role.clone(),
                observation: Observation::Spawned {
                    attempt: 1,
                    thread: BbThreadId::parse("th_reconcile_refused").unwrap(),
                },
            },
        );
        bridge.observe_wave_event(
            wave.clone(),
            WaveEvent::WorkerObserved {
                role: gone_role.clone(),
                observation: Observation::Spawned {
                    attempt: 1,
                    thread: BbThreadId::parse("th_reconcile_gone").unwrap(),
                },
            },
        );

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let bridge_runner = tokio::spawn({
            let bridge = bridge.clone();
            let harness = harness.clone();
            async move { bridge.run_until(harness, shutdown_rx).await }
        });

        let snap = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let s = op.call(WaveView { wave: wave.clone() }).await.unwrap();
                let ref_ok = s
                    .workers
                    .iter()
                    .find(|(r, _, _)| r == &ref_role)
                    .is_some_and(|(_, _, p)| p.refusal().is_some());
                let gone_ok = s
                    .workers
                    .iter()
                    .find(|(r, _, _)| r == &gone_role)
                    .is_some_and(|(_, _, p)| {
                        p.error()
                            .is_some_and(|e| e.contains("missing after restart"))
                    });
                if ref_ok && gone_ok {
                    break s;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("reconcile_live_workers must observe BB-shaped Refused and missing-thread Errored");

        assert_eq!(snap.counts.refused, 1);
        assert_eq!(snap.counts.errored, 1);
        assert_eq!(snap.counts.idle, 0);

        let _ = shutdown_tx.send(true);
        let _ = bridge_runner.await;
        server_task.abort();
    }

    #[tokio::test]
    async fn cancelled_run_code_wait_does_not_mark_still_waiting_worker_working() {
        #[derive(Clone)]
        struct RouterModeHarness(LoopbackHarness);
        impl BridgeBackend for RouterModeHarness {
            type C = HarnessClient;
            fn client(&self, me: Principal) -> HarnessClient {
                self.0.client(me)
            }
            fn handles_worker_wait_parking(&self) -> bool {
                true
            }
        }

        for router_owns_parking in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let ws_srv = tokio::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                let ws = ws::WsConn::accept(tcp, "tok").await.unwrap();
                let (mut rd, mut wr) = ws.into_split();
                wr.send_text(
                    &serde_json::to_string(&protocol::Up::Hello {
                        plugin_version: "0.1.0".into(),
                        sdk_version: "0.6.132".into(),
                    })
                    .unwrap(),
                )
                .await
                .unwrap();
                while let Ok(Some(_)) = rd.recv().await {}
            });

            let room_slot: Arc<std::sync::OnceLock<RoomId>> = Arc::new(std::sync::OnceLock::new());
            let runner_room = room_slot.clone();
            let runner: CodeRunner = Arc::new(move |client, args| {
                let room = runner_room.get().unwrap().clone();
                Box::pin(async move {
                    let mode = args.get("mode").and_then(|v| v.as_str()).unwrap_or("hold");
                    let room_stream = StreamId::Room { room: room.clone() };
                    if mode == "repark_race" {
                        let c1 = client.clone();
                        let c2 = client;
                        let r1 = room.clone();
                        let r2 = room;
                        let rs1 = room_stream.clone();
                        let rs2 = room_stream;
                        let first = tokio::spawn(async move {
                            let w1 = rex_wave_api::read::Wait {
                                timeout_ms: Some(15),
                                ..rex_wave_api::read::Wait::new(
                                    Interest::Room {
                                        room: RoomRef::Id { id: r1 },
                                    },
                                    Cursor::default().with(rs1, Seq(1)),
                                )
                            };
                            let _ = c1.call(w1).await;
                        });
                        tokio::time::sleep(Duration::from_millis(15)).await;
                        tokio::task::yield_now().await;
                        let second = tokio::spawn(async move {
                            let w2 = rex_wave_api::read::Wait {
                                timeout_ms: Some(5_000),
                                ..rex_wave_api::read::Wait::new(
                                    Interest::Room {
                                        room: RoomRef::Id { id: r2 },
                                    },
                                    Cursor::default().with(rs2, Seq(1)),
                                )
                            };
                            let _ = c2.call(w2).await;
                        });
                        first.await.unwrap();
                        second.await.unwrap();
                        return Ok("reparked".into());
                    }
                    let w = rex_wave_api::read::Wait {
                        timeout_ms: Some(5_000),
                        ..rex_wave_api::read::Wait::new(
                            Interest::Room {
                                room: RoomRef::Id { id: room },
                            },
                            Cursor::default().with(room_stream, Seq(999)),
                        )
                    };
                    if mode == "abort" {
                        let fut = client.call(w);
                        let _ = tokio::time::timeout(Duration::from_millis(30), fut).await;
                        Err("script cancelled wait".into())
                    } else {
                        let _ = client.call(w).await;
                        Ok("done".into())
                    }
                })
            });

            let bridge = BbBridge::with_options(
                BridgeConfig {
                    url: format!("ws://{addr}/bridge"),
                    token: "tok".into(),
                },
                None,
                Some(runner),
            );
            let (harness, _frame_rx) = LoopbackHarness::new(bridge.clone());
            let (shutdown_tx, shutdown_rx) = watch::channel(false);
            let bridge_runner = if router_owns_parking {
                let b = bridge.clone();
                let h = RouterModeHarness(harness.clone());
                tokio::spawn(async move { b.run_until(h, shutdown_rx).await })
            } else {
                let b = bridge.clone();
                let h = harness.clone();
                tokio::spawn(async move { b.run_until(h, shutdown_rx).await })
            };

            let op = harness.client(Principal::Operator {
                seat: SeatName::parse("owner").unwrap(),
            });
            let sys = harness.client(Principal::System {
                part: SystemPart::BbBridge,
            });
            let wave = WaveSlug::parse("w-cancel").unwrap();
            let role = RoleName::parse("coder").unwrap();
            let started = op
                .call(rex_wave_api::wave::WaveStart {
                    spec: rex_wave_api::wave::WaveSpec {
                        slug: wave.clone(),
                        project: BbProjectId::parse("proj_cancel").unwrap(),
                        goal: Body::parse("cancel guard").unwrap(),
                        output_dir: None,
                        defaults: rex_wave_api::wave::AgentSpec {
                            provider: ProviderId::parse("claude").unwrap(),
                            model: None,
                            account: None,
                            reasoning: None,
                            service_tier: None,
                            permission: PermissionMode::Full,
                            workspace: Workspace::ProjectDefault,
                        },
                        workers: vec![rex_wave_api::wave::WorkerSpec {
                            role: role.clone(),
                            brief: Body::parse("test").unwrap(),
                            agent: None,
                            output_dir: None,
                            writes: Vec::new(),
                            return_schema: None,
                        }],
                    },
                    idem: None,
                    config_defaults: Default::default(),
                })
                .await
                .unwrap();
            let _ = room_slot.set(started.room.clone());

            let thread = BbThreadId::parse("th_cancel_1").unwrap();
            sys.call(WaveObserve {
                wave: wave.clone(),
                role: role.clone(),
                observation: Observation::Spawned {
                    attempt: 1,
                    thread: thread.clone(),
                },
            })
            .await
            .unwrap();
            bridge.observe_wave_event(
                wave.clone(),
                WaveEvent::WorkerObserved {
                    role: role.clone(),
                    observation: Observation::Spawned {
                        attempt: 1,
                        thread: thread.clone(),
                    },
                },
            );

            if router_owns_parking {
                let park_ev = Observation::activity(Activity::Parked {
                    room: Some(started.room.clone()),
                    since: Seq::ORIGIN,
                });
                sys.call(WaveObserve {
                    wave: wave.clone(),
                    role: role.clone(),
                    observation: park_ev.clone(),
                })
                .await
                .unwrap();
                bridge.observe_wave_event(
                    wave.clone(),
                    WaveEvent::WorkerObserved {
                        role: role.clone(),
                        observation: park_ev,
                    },
                );
            }

            let b1 = bridge.clone();
            let hold_handle = tokio::spawn(async move {
                b1.on_tool_call(
                    "call_hold".into(),
                    "th_cancel_1".into(),
                    None,
                    "run_code".into(),
                    serde_json::json!({ "mode": "hold" }),
                )
                .await;
            });

            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    let s = op.call(WaveView { wave: wave.clone() }).await.unwrap();
                    if matches!(
                        &s.workers[0].2,
                        WorkerPhase::Live {
                            activity: Activity::Parked { .. },
                            ..
                        }
                    ) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("hold call parked worker");

            bridge
                .on_tool_call(
                    "call_abort".into(),
                    "th_cancel_1".into(),
                    None,
                    "run_code".into(),
                    serde_json::json!({ "mode": "abort" }),
                )
                .await;

            tokio::time::sleep(Duration::from_millis(25)).await;
            let mid_snap = op.call(WaveView { wave: wave.clone() }).await.unwrap();
            assert!(
                matches!(
                    &mid_snap.workers[0].2,
                    WorkerPhase::Live {
                        activity: Activity::Parked { .. },
                        ..
                    }
                ),
                "cancelling one run_code wait (router_owns_parking={router_owns_parking}) must not overwrite sibling parked wait: {:?}",
                mid_snap.workers[0].2
            );

            op.call(RoomPost {
                room: RoomRef::Id {
                    id: started.room.clone(),
                },
                body: Body::parse("wake hold wait").unwrap(),
                re: None,
                after: None,
                labels: Vec::new(),
                task: None,
                idem: None,
                origin: Default::default(),
            })
            .await
            .unwrap();
            hold_handle.await.unwrap();
            if !router_owns_parking {
                let end_snap = op.call(WaveView { wave: wave.clone() }).await.unwrap();
                assert!(
                    matches!(
                        &end_snap.workers[0].2,
                        WorkerPhase::Live {
                            activity: Activity::Working,
                            ..
                        }
                    ),
                    "finishing final fallback wait restores Working: {:?}",
                    end_snap.workers[0].2
                );

                let b_race = bridge.clone();
                let race_handle = tokio::spawn(async move {
                    b_race
                        .on_tool_call(
                            "call_repark".into(),
                            "th_cancel_1".into(),
                            None,
                            "run_code".into(),
                            serde_json::json!({ "mode": "repark_race" }),
                        )
                        .await;
                });
                tokio::time::sleep(Duration::from_millis(45)).await;
                let race_snap = op.call(WaveView { wave: wave.clone() }).await.unwrap();
                assert!(
                    matches!(
                        &race_snap.workers[0].2,
                        WorkerPhase::Live {
                            activity: Activity::Parked { .. },
                            ..
                        }
                    ),
                    "new fallback wait parking during prior cleanup must stay Parked: {:?}",
                    race_snap.workers[0].2
                );
                op.call(RoomPost {
                    room: RoomRef::Id {
                        id: started.room.clone(),
                    },
                    body: Body::parse("wake repark wait").unwrap(),
                    re: None,
                    after: None,
                    labels: Vec::new(),
                    task: None,
                    idem: None,
                    origin: Default::default(),
                })
                .await
                .unwrap();
                race_handle.await.unwrap();
                assert!(
                    bridge
                        .fallback_active_waits
                        .lock()
                        .unwrap()
                        .entries
                        .is_empty(),
                    "completed fallback waits must reclaim per-worker gate entries"
                );

                // Obsolete gate queued across entry reclamation + recreation must never publish Working.
                let key = (wave.clone(), role.clone());
                let (e_old, g_old) = bridge.increment_fallback_wait(&key);
                assert_eq!(bridge.decrement_fallback_wait(&key), 0);
                let held_old = g_old.lock().await;
                let stale_cleanup = tokio::spawn({
                    let b = bridge.clone();
                    let k = key.clone();
                    async move {
                        b.restore_fallback_working_if_idle(&k).await;
                    }
                });
                tokio::task::yield_now().await;
                bridge.reclaim_idle_fallback_wait(&key, e_old, &g_old);

                let b_hold2 = bridge.clone();
                let hold2 = tokio::spawn(async move {
                    b_hold2
                        .on_tool_call(
                            "call_hold_after_recreate".into(),
                            "th_cancel_1".into(),
                            None,
                            "run_code".into(),
                            serde_json::json!({ "mode": "hold" }),
                        )
                        .await;
                });
                tokio::time::sleep(Duration::from_millis(25)).await;
                drop(held_old);
                stale_cleanup.await.unwrap();
                let after_stale = op.call(WaveView { wave: wave.clone() }).await.unwrap();
                assert!(
                    matches!(
                        &after_stale.workers[0].2,
                        WorkerPhase::Live {
                            activity: Activity::Parked { .. },
                            ..
                        }
                    ),
                    "obsolete gate cleanup must not overwrite recreated active wait: {:?}",
                    after_stale.workers[0].2
                );
                op.call(RoomPost {
                    room: RoomRef::Id {
                        id: started.room.clone(),
                    },
                    body: Body::parse("wake recreated hold").unwrap(),
                    re: None,
                    after: None,
                    labels: Vec::new(),
                    task: None,
                    idem: None,
                    origin: Default::default(),
                })
                .await
                .unwrap();
                hold2.await.unwrap();
                assert!(
                    bridge
                        .fallback_active_waits
                        .lock()
                        .unwrap()
                        .entries
                        .is_empty()
                );

                // Cancelling a fallback wait after `Wait` returned while `Working` restoration is
                // in flight still completes `Working` and reclaims the map entry.
                #[derive(Clone)]
                struct SlowWorkingClient(HarnessClient);
                impl Client for SlowWorkingClient {
                    fn me(&self) -> &Principal {
                        self.0.me()
                    }
                    fn call_wire(
                        &self,
                        cmd: WireCommand,
                    ) -> impl Future<Output = Result<WireReply, ApiError>> + Send
                    {
                        let inner = self.0.clone();
                        let delay_working = matches!(
                            &cmd,
                            WireCommand::WaveObserve(WaveObserve {
                                observation: Observation::Activity {
                                    activity: Activity::Working,
                                    ..
                                },
                                ..
                            })
                        );
                        async move {
                            if delay_working {
                                tokio::time::sleep(Duration::from_millis(40)).await;
                            }
                            inner.call_wire(cmd).await
                        }
                    }
                    fn watch(
                        &self,
                        interest: Interest,
                        from: Cursor,
                    ) -> impl Future<Output = Result<FrameStream, ApiError>> + Send
                    {
                        self.0.watch(interest, from)
                    }
                }
                #[derive(Clone)]
                struct SlowWorkingBackend(LoopbackHarness);
                impl BridgeBackend for SlowWorkingBackend {
                    type C = SlowWorkingClient;
                    fn client(&self, me: Principal) -> SlowWorkingClient {
                        SlowWorkingClient(self.0.client(me))
                    }
                }

                let bridge_slow = BbBridge::with_options(
                    BridgeConfig {
                        url: "ws://127.0.0.1:1/disabled".into(),
                        token: "tok".into(),
                    },
                    None,
                    None,
                );
                let _ = bridge_slow
                    .backend
                    .set(Arc::new(SlowWorkingBackend(harness.clone())));
                let slow_aborted = Arc::new(AtomicBool::new(false));
                let direct_client = WorkerToolClient {
                    bridge: bridge_slow.clone(),
                    backend: bridge_slow.backend.get().unwrap().clone(),
                    me: Principal::Worker {
                        wave: wave.clone(),
                        role: role.clone(),
                    },
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                    aborted_wait: slow_aborted.clone(),
                };
                let short_wait = rex_wave_api::read::Wait {
                    timeout_ms: Some(10),
                    ..rex_wave_api::read::Wait::new(
                        Interest::Room {
                            room: RoomRef::Id {
                                id: started.room.clone(),
                            },
                        },
                        Cursor::default().with(
                            StreamId::Room {
                                room: started.room.clone(),
                            },
                            Seq(999),
                        ),
                    )
                };
                let timed =
                    tokio::time::timeout(Duration::from_millis(25), direct_client.call(short_wait))
                        .await;
                assert!(timed.is_err(), "cancelled mid-restoration");
                assert!(
                    slow_aborted.load(Ordering::Relaxed),
                    "mid-restoration cancel must mark aborted_wait"
                );
                tokio::time::sleep(Duration::from_millis(55)).await;
                let restored_snap = op.call(WaveView { wave }).await.unwrap();
                assert!(
                    matches!(
                        &restored_snap.workers[0].2,
                        WorkerPhase::Live {
                            activity: Activity::Working,
                            ..
                        }
                    ),
                    "detached restoration must still transition worker back to Working: {:?}",
                    restored_snap.workers[0].2
                );
                assert!(
                    bridge_slow
                        .fallback_active_waits
                        .lock()
                        .unwrap()
                        .entries
                        .is_empty(),
                    "detached restoration must reclaim fallback map entry"
                );

                // 16 concurrent OS-thread registrations where 15 cancel must always leave the
                // sole survivor live (`fallback_wait_is_live == true`) with monotonic epochs.
                for survivor_idx in 0..16usize {
                    let barrier = std::sync::Barrier::new(16);
                    let regs: Vec<(u64, Arc<tokio::sync::Mutex<()>>)> = std::thread::scope(|s| {
                        let mut handles = Vec::with_capacity(16);
                        for _ in 0..16 {
                            let b_ref = &bridge_slow;
                            let k_ref = &key;
                            let bar_ref = &barrier;
                            handles.push(s.spawn(move || {
                                bar_ref.wait();
                                b_ref.increment_fallback_wait(k_ref)
                            }));
                        }
                        handles.into_iter().map(|h| h.join().unwrap()).collect()
                    });
                    for i in 0..16 {
                        if i != survivor_idx {
                            bridge_slow.decrement_fallback_wait(&key);
                        }
                    }
                    let (surv_epoch, surv_gate) = &regs[survivor_idx];
                    assert!(
                        bridge_slow.fallback_wait_is_live(&key, *surv_epoch, surv_gate),
                        "survivor {survivor_idx} (epoch={surv_epoch}) must remain live after 15 sibling cancellations"
                    );
                    assert_eq!(bridge_slow.decrement_fallback_wait(&key), 0);
                    bridge_slow.restore_fallback_working_if_idle(&key).await;
                }
            }
            let _ = shutdown_tx.send(true);
            let _ = bridge_runner.await;
            ws_srv.abort();
        }
    }

    #[tokio::test]
    async fn bb_bridge_ignores_non_bb_runner_threads_across_fold_lookup_and_reconcile() {
        let bridge = BbBridge::with_data_dir(
            BridgeConfig {
                url: "ws://127.0.0.1:9/unused".into(),
                token: String::new(),
            },
            None,
        );
        let (harness, _frame_rx) = LoopbackHarness::new(bridge.clone());
        let _ = bridge.backend.set(Arc::new(harness.clone()));

        let op = harness.client(Principal::Operator {
            seat: SeatName::parse("owner").unwrap(),
        });
        let sys = harness.client(Principal::System {
            part: SystemPart::WaveConductor,
        });
        let wave = WaveSlug::parse("cross-host").unwrap();
        let project = BbProjectId::parse("proj_demo_1").unwrap();
        let make_worker = |role: &str, provider: &str| rex_wave_api::wave::WorkerSpec {
            role: RoleName::parse(role).unwrap(),
            brief: Body::parse(format!("@{role} go")).unwrap(),
            agent: Some(rex_wave_api::wave::AgentSpec {
                provider: ProviderId::parse(provider).unwrap(),
                model: None,
                account: None,
                reasoning: None,
                service_tier: None,
                permission: rex_wave_api::wave::PermissionMode::Full,
                workspace: rex_wave_api::wave::Workspace::ProjectDefault,
            }),
            output_dir: None,
            writes: Vec::new(),
            return_schema: None,
        };
        op.call(rex_wave_api::wave::WaveStart {
            spec: rex_wave_api::wave::WaveSpec {
                slug: wave.clone(),
                project,
                goal: Body::parse("mixed runner wave").unwrap(),
                output_dir: None,
                defaults: rex_wave_api::wave::AgentSpec {
                    provider: ProviderId::parse("pi").unwrap(),
                    model: None,
                    account: None,
                    reasoning: None,
                    service_tier: None,
                    permission: rex_wave_api::wave::PermissionMode::Full,
                    workspace: rex_wave_api::wave::Workspace::ProjectDefault,
                },
                workers: vec![
                    make_worker("t3role", "antigravity"),
                    make_worker("acprole", "acp:opencode"),
                    make_worker("clrole", "claude:claude-code"),
                    make_worker("cxrole", "codex:codex"),
                    make_worker("bbrole", "pi"),
                ],
            },
            idem: None,
            config_defaults: Default::default(),
        })
        .await
        .unwrap();

        for (role_str, tid_str) in [
            ("t3role", "t3:cross-host:t3role:a1"),
            ("acprole", "acp:cross-host:acprole:a1"),
            ("clrole", "claude:cross-host:clrole:a1"),
            ("cxrole", "codex:cross-host:cxrole:a1"),
            ("bbrole", "th_bb_live_1"),
        ] {
            let role = RoleName::parse(role_str).unwrap();
            let thread = BbThreadId::parse(tid_str).unwrap();
            let obs = Observation::Spawned {
                attempt: 1,
                thread: thread.clone(),
            };
            sys.call(WaveObserve {
                wave: wave.clone(),
                role: role.clone(),
                observation: obs.clone(),
            })
            .await
            .unwrap();
            bridge.observe_wave_event(
                wave.clone(),
                WaveEvent::WorkerObserved {
                    role,
                    observation: obs,
                },
            );
        }

        let (list_tx, list_rx) = oneshot::channel();
        bridge
            .owner
            .send(OwnerMsg::ListLiveWorkers { reply: list_tx })
            .unwrap();
        let live = list_rx.await.unwrap();
        assert_eq!(live.len(), 1, "only BB threads may enter ListLiveWorkers");
        assert_eq!(live[0].3.as_str(), "th_bb_live_1");

        for non_bb_role in ["t3role", "acprole", "clrole", "cxrole"] {
            let role = RoleName::parse(non_bb_role).unwrap();
            assert!(
                matches!(
                    bridge.lookup_worker(&wave, &role).await,
                    Err(ApiError::NotFound { .. })
                ),
                "BbBridge::lookup_worker must return NotFound for {non_bb_role}"
            );
        }

        let spoof_meta = protocol::WaveMeta {
            wave_id: wave.to_string(),
            role: "t3role".into(),
            attempt: 1,
            room_id: String::new(),
            run_stamp: None,
            output_dir: None,
            writes: Vec::new(),
            account: None,
        };
        assert_eq!(
            bridge
                .resolve_worker_identity(
                    &BbThreadId::parse("t3:cross-host:t3role:a1").unwrap(),
                    Some(&spoof_meta),
                )
                .await,
            None,
            "BbBridge must reject non-BB thread IDs even with matching WaveMeta"
        );

        // Retiring BB worker must accept terminal Archived without re-entering ListLiveWorkers on Active.
        let bbrole = RoleName::parse("bbrole").unwrap();
        op.call(rex_wave_api::wave::WaveRetireWorker {
            wave: wave.clone(),
            role: bbrole.clone(),
            reason: Some("done".into()),
        })
        .await
        .unwrap();
        bridge.observe_wave_event(
            wave.clone(),
            WaveEvent::WorkerRetiring {
                role: bbrole.clone(),
                reason: Some("done".into()),
            },
        );
        let bb_meta = protocol::WaveMeta {
            wave_id: wave.to_string(),
            role: "bbrole".into(),
            attempt: 1,
            room_id: String::new(),
            run_stamp: None,
            output_dir: None,
            writes: Vec::new(),
            account: None,
        };
        bridge
            .on_thread_signal(protocol::Up::Thread {
                signal: protocol::ThreadSignal::Active,
                thread_id: "th_bb_live_1".into(),
                project_id: "proj_demo_1".into(),
                meta: Some(bb_meta.clone()),
                error: None,
                stop_reason: None,
                model: None,
                account: None,
                sequence: None,
                turn_id: None,
                request_id: None,
                input_accepted: None,
            })
            .await;
        let (list_tx2, list_rx2) = oneshot::channel();
        bridge
            .owner
            .send(OwnerMsg::ListLiveWorkers { reply: list_tx2 })
            .unwrap();
        assert!(
            list_rx2.await.unwrap().is_empty(),
            "retiring worker must not re-enter ListLiveWorkers on Active signal"
        );
        bridge
            .on_thread_signal(protocol::Up::Thread {
                signal: protocol::ThreadSignal::Archived,
                thread_id: "th_bb_live_1".into(),
                project_id: "proj_demo_1".into(),
                meta: Some(bb_meta),
                error: None,
                stop_reason: None,
                model: None,
                account: None,
                sequence: None,
                turn_id: None,
                request_id: None,
                input_accepted: None,
            })
            .await;
        let snap = op.call(WaveView { wave: wave.clone() }).await.unwrap();
        let bb_phase = &snap
            .workers
            .iter()
            .find(|(r, _, _)| r == &bbrole)
            .unwrap()
            .2;
        assert!(matches!(bb_phase, WorkerPhase::Retired { .. }));
    }

    #[tokio::test]
    async fn pre_upgrade_truncated_bb_mirror_turn_does_not_duplicate_across_retries() {
        let bridge = BbBridge::with_data_dir(
            BridgeConfig {
                url: "ws://127.0.0.1:9/unused".into(),
                token: String::new(),
            },
            None,
        );
        let (harness, _frame_rx) = LoopbackHarness::new(bridge.clone());
        let _ = bridge.backend.set(Arc::new(harness.clone()));
        let sys = harness.client(Principal::System {
            part: SystemPart::WaveConductor,
        });
        let owner = harness.client(Principal::Operator {
            seat: SeatName::parse("owner").unwrap(),
        });
        let wave = WaveSlug::parse("long-mirror").unwrap();
        let proj = BbProjectId::parse("proj_mirror").unwrap();
        let role = RoleName::parse("writer").unwrap();
        let long_tid = BbThreadId::parse(format!("th_{}", "x".repeat(235))).unwrap();

        owner
            .call(rex_wave_api::wave::WaveStart {
                spec: rex_wave_api::wave::WaveSpec {
                    slug: wave.clone(),
                    project: proj.clone(),
                    goal: Body::parse("test upgrade mirror dedupe").unwrap(),
                    output_dir: None,
                    defaults: rex_wave_api::wave::AgentSpec {
                        provider: ProviderId::parse("pi").unwrap(),
                        model: None,
                        account: None,
                        reasoning: None,
                        service_tier: None,
                        permission: rex_wave_api::wave::PermissionMode::Full,
                        workspace: rex_wave_api::wave::Workspace::ProjectDefault,
                    },
                    workers: vec![rex_wave_api::wave::WorkerSpec {
                        role: role.clone(),
                        agent: None,
                        brief: Body::parse("write").unwrap(),
                        output_dir: None,
                        writes: Vec::new(),
                        return_schema: None,
                    }],
                },
                idem: None,
                config_defaults: Default::default(),
            })
            .await
            .unwrap();
        let spawned = Observation::Spawned {
            attempt: 1,
            thread: long_tid.clone(),
        };
        sys.call(WaveObserve {
            wave: wave.clone(),
            role: role.clone(),
            observation: spawned.clone(),
        })
        .await
        .unwrap();
        bridge.observe_wave_event(
            wave.clone(),
            WaveEvent::WorkerObserved {
                role: role.clone(),
                observation: spawned,
            },
        );

        let room = rex_wave_waves::wave_room(&wave, &proj);
        sys.call(RoomEnsure {
            room: RoomRef::Id { id: room.clone() },
            topic: None,
            origin: Some(RoomOrigin::Wave { wave: wave.clone() }),
        })
        .await
        .unwrap();
        let worker_principal = Principal::Worker {
            wave: wave.clone(),
            role: role.clone(),
        };
        sys.call(RoomJoin {
            room: RoomRef::Id { id: room.clone() },
            member: Some(worker_principal.clone()),
            handle: Handle::parse("writer").ok(),
        })
        .await
        .unwrap();

        let anchor = "s999999999";
        let legacy_idem =
            rex_wave_waves::legacy_truncated_mirror_idem_key(&wave, &role, &long_tid, anchor)
                .expect("exceeds 256 bytes");
        let worker_client = harness.client(worker_principal);
        worker_client
            .call(RoomPost {
                room: RoomRef::Id { id: room.clone() },
                body: Body::parse("pre-upgrade mirrored turn").unwrap(),
                re: None,
                after: None,
                labels: Vec::new(),
                task: None,
                idem: Some(legacy_idem.clone()),
                origin: rex_wave_api::room::PostOrigin::Direct,
            })
            .await
            .unwrap();

        let rows = vec![
            serde_json::json!({
                "seq": 999_999_999u64,
                "createdAt": 900u64,
                "type": "turn/started",
                "data": {}
            }),
            serde_json::json!({
                "seq": 1_000_000_000u64,
                "createdAt": 950u64,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "pre-upgrade mirrored turn" } }
            }),
            serde_json::json!({
                "seq": 1_000_000_001u64,
                "createdAt": 990u64,
                "type": "turn/completed",
                "data": {}
            }),
        ];
        assert!(extract_unposted_final_turn(&rows).is_some());

        bridge
            .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &rows)
            .await;
        bridge
            .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &rows)
            .await;

        let page = owner
            .call(Read::stream(
                StreamId::Room { room: room.clone() },
                Seq::ORIGIN,
                Some(50),
            ))
            .await
            .unwrap();
        let posts: Vec<_> = page
            .entries
            .iter()
            .filter(|e| matches!(e.event, Event::Room(RoomEvent::Posted { .. })))
            .collect();
        assert_eq!(
            posts.len(),
            1,
            "pre-upgrade truncated mirror post must not duplicate on consecutive retries"
        );

        let cold_bridge = BbBridge::with_data_dir(
            BridgeConfig {
                url: "ws://127.0.0.1:9/unused".into(),
                token: String::new(),
            },
            None,
        );
        let _ = cold_bridge.backend.set(Arc::new(harness.clone()));
        cold_bridge.observe_wave_event(
            wave.clone(),
            WaveEvent::WorkerObserved {
                role: role.clone(),
                observation: Observation::Spawned {
                    attempt: 1,
                    thread: long_tid.clone(),
                },
            },
        );
        assert_eq!(
            rex_wave_waves::legacy_truncated_mirror_idem_key(
                &wave,
                &role,
                &long_tid,
                "s1000000002",
            )
            .as_ref(),
            Some(&legacy_idem),
            "both anchors collide under legacy 256-byte truncation"
        );
        let second_turn_rows = vec![
            serde_json::json!({
                "seq": 1_000_000_002u64,
                "createdAt": 900u64,
                "type": "turn/started",
                "data": {}
            }),
            serde_json::json!({
                "seq": 1_000_000_003u64,
                "createdAt": 950u64,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "post-upgrade second turn" } }
            }),
            serde_json::json!({
                "seq": 1_000_000_004u64,
                "createdAt": 990u64,
                "type": "turn/completed",
                "data": {}
            }),
        ];
        assert!(extract_unposted_final_turn(&second_turn_rows).is_some());
        cold_bridge
            .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &second_turn_rows)
            .await;

        let third_cold_bridge = BbBridge::with_data_dir(
            BridgeConfig {
                url: "ws://127.0.0.1:9/unused".into(),
                token: String::new(),
            },
            None,
        );
        let _ = third_cold_bridge.backend.set(Arc::new(harness.clone()));
        third_cold_bridge.observe_wave_event(
            wave.clone(),
            WaveEvent::WorkerObserved {
                role: role.clone(),
                observation: Observation::Spawned {
                    attempt: 1,
                    thread: long_tid.clone(),
                },
            },
        );
        let third_turn_rows = vec![
            serde_json::json!({
                "seq": 1_000_000_005u64,
                "createdAt": 5_000u64,
                "type": "turn/started",
                "data": {}
            }),
            serde_json::json!({
                "seq": 1_000_000_006u64,
                "createdAt": 5_100u64,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "pre-upgrade mirrored turn" } }
            }),
            serde_json::json!({
                "seq": 1_000_000_007u64,
                "createdAt": 5_200u64,
                "type": "turn/completed",
                "data": {}
            }),
        ];
        assert!(extract_unposted_final_turn(&third_turn_rows).is_some());
        third_cold_bridge
            .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &third_turn_rows)
            .await;

        let fourth_cold_bridge = BbBridge::with_data_dir(
            BridgeConfig {
                url: "ws://127.0.0.1:9/unused".into(),
                token: String::new(),
            },
            None,
        );
        let _ = fourth_cold_bridge.backend.set(Arc::new(harness.clone()));
        fourth_cold_bridge.observe_wave_event(
            wave.clone(),
            WaveEvent::WorkerObserved {
                role: role.clone(),
                observation: Observation::Spawned {
                    attempt: 1,
                    thread: long_tid.clone(),
                },
            },
        );
        let full_page_turn4_rows = vec![
            serde_json::json!({
                "seq": 1_000_000_249u64,
                "createdAt": 8_000u64,
                "type": "turn/started",
                "data": {}
            }),
            serde_json::json!({
                "seq": 1_000_000_250u64,
                "createdAt": 8_100u64,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "pre-upgrade mirrored turn" } }
            }),
            serde_json::json!({
                "seq": 1_000_000_251u64,
                "createdAt": 8_200u64,
                "type": "turn/completed",
                "data": {}
            }),
        ];
        let partial_page_turn4_rows = vec![
            serde_json::json!({
                "seq": 1_000_000_250u64,
                "createdAt": 8_100u64,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "pre-upgrade mirrored turn" } }
            }),
            serde_json::json!({
                "seq": 1_000_000_251u64,
                "createdAt": 8_200u64,
                "type": "turn/completed",
                "data": {}
            }),
        ];
        let full_extracted =
            extract_unposted_final_turn(&full_page_turn4_rows).expect("unposted with start");
        let partial_extracted =
            extract_unposted_final_turn(&partial_page_turn4_rows).expect("unposted without start");
        assert_eq!(full_extracted.anchor, "e1000000251");
        assert_eq!(partial_extracted.anchor, "e1000000251");
        assert_eq!(partial_extracted.turn_start_at, 0);
        assert_eq!(partial_extracted.turn_end_at, 8_200);
        fourth_cold_bridge
            .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &full_page_turn4_rows)
            .await;
        fourth_cold_bridge
            .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &partial_page_turn4_rows)
            .await;

        let fifth_cold_bridge = BbBridge::with_data_dir(
            BridgeConfig {
                url: "ws://127.0.0.1:9/unused".into(),
                token: String::new(),
            },
            None,
        );
        let _ = fifth_cold_bridge.backend.set(Arc::new(harness.clone()));
        fifth_cold_bridge.observe_wave_event(
            wave.clone(),
            WaveEvent::WorkerObserved {
                role: role.clone(),
                observation: Observation::Spawned {
                    attempt: 1,
                    thread: long_tid.clone(),
                },
            },
        );
        fifth_cold_bridge
            .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &partial_page_turn4_rows)
            .await;

        let sixth_cold_bridge = BbBridge::with_data_dir(
            BridgeConfig {
                url: "ws://127.0.0.1:9/unused".into(),
                token: String::new(),
            },
            None,
        );
        let _ = sixth_cold_bridge.backend.set(Arc::new(harness.clone()));
        sixth_cold_bridge.observe_wave_event(
            wave.clone(),
            WaveEvent::WorkerObserved {
                role: role.clone(),
                observation: Observation::Spawned {
                    attempt: 1,
                    thread: long_tid.clone(),
                },
            },
        );
        let missing_start_turn5_rows = vec![
            serde_json::json!({
                "seq": 1_000_000_500u64,
                "createdAt": 9_100u64,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "pre-upgrade mirrored turn" } }
            }),
            serde_json::json!({
                "seq": 1_000_000_501u64,
                "createdAt": 9_200u64,
                "type": "turn/completed",
                "data": {}
            }),
        ];
        sixth_cold_bridge
            .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &missing_start_turn5_rows)
            .await;
        sixth_cold_bridge
            .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &missing_start_turn5_rows)
            .await;

        let page2 = owner
            .call(Read::stream(StreamId::Room { room }, Seq::ORIGIN, Some(50)))
            .await
            .unwrap();
        let posts2: Vec<_> = page2
            .entries
            .iter()
            .filter(|e| matches!(e.event, Event::Room(RoomEvent::Posted { .. })))
            .collect();
        assert_eq!(
            posts2.len(),
            5,
            "full-page-then-partial-page retry must not duplicate, while genuinely new missing-start turn mirrors"
        );
    }

    #[tokio::test]
    async fn long_turn_backfills_start_seq_over_ws_for_delayed_legacy_s_keys() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let token = "tok_backfill_s_keys";

        let mut turn2_events = vec![
            serde_json::json!({ "seq": 10u64, "createdAt": 100u64, "type": "turn/started", "data": {} }),
            serde_json::json!({
                "seq": 11u64,
                "createdAt": 150u64,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "Identical verdict." } }
            }),
            serde_json::json!({ "seq": 15u64, "createdAt": 200u64, "type": "turn/completed", "data": { "status": "completed" } }),
            serde_json::json!({ "seq": 20u64, "createdAt": 300u64, "type": "turn/started", "data": {} }),
        ];
        for s in 21u64..240u64 {
            turn2_events.push(serde_json::json!({
                "seq": s,
                "createdAt": 300u64 + (s - 20),
                "type": "item/agentMessage/delta",
                "data": { "delta": "." }
            }));
        }
        turn2_events.push(serde_json::json!({
            "seq": 240u64,
            "createdAt": 890u64,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "Identical verdict." } }
        }));
        turn2_events.push(serde_json::json!({
            "seq": 241u64,
            "createdAt": 999u64,
            "type": "turn/completed",
            "data": { "status": "completed" }
        }));

        let mut single_long_turn_events = vec![serde_json::json!({
            "seq": 300u64,
            "createdAt": 100u64,
            "type": "turn/started",
            "data": {}
        })];
        for s in 301u64..524u64 {
            single_long_turn_events.push(serde_json::json!({
                "seq": s,
                "createdAt": 100u64 + (s - 300),
                "type": "item/agentMessage/delta",
                "data": { "delta": "." }
            }));
        }
        single_long_turn_events.push(serde_json::json!({
            "seq": 524u64,
            "createdAt": 890u64,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "Long single turn." } }
        }));
        single_long_turn_events.push(serde_json::json!({
            "seq": 525u64,
            "createdAt": 999u64,
            "type": "turn/completed",
            "data": { "status": "completed" }
        }));

        let mut early_msg_events = vec![
            serde_json::json!({ "seq": 600u64, "createdAt": 100u64, "type": "turn/started", "data": {} }),
            serde_json::json!({
                "seq": 601u64,
                "createdAt": 110u64,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "Early message before tool output." } }
            }),
        ];
        for s in 602u64..807u64 {
            early_msg_events.push(serde_json::json!({
                "seq": s,
                "createdAt": 110u64 + (s - 601),
                "type": "item/commandExecution/outputDelta",
                "data": { "delta": "log line\n" }
            }));
        }
        early_msg_events.push(serde_json::json!({
            "seq": 807u64,
            "createdAt": 999u64,
            "type": "turn/completed",
            "data": { "status": "completed" }
        }));

        let mut delta_disconnect_events = vec![
            serde_json::json!({ "seq": 900u64, "createdAt": 100u64, "type": "turn/started", "data": {} }),
            serde_json::json!({
                "seq": 901u64,
                "createdAt": 101u64,
                "type": "item/agentMessage/delta",
                "data": { "delta": "Prefix " }
            }),
        ];
        let mut full_delta_body = String::from("Prefix ");
        for s in 902u64..1125u64 {
            delta_disconnect_events.push(serde_json::json!({
                "seq": s,
                "createdAt": 101u64 + (s - 901),
                "type": "item/agentMessage/delta",
                "data": { "delta": "x" }
            }));
            full_delta_body.push('x');
        }
        delta_disconnect_events.push(serde_json::json!({
            "seq": 1125u64,
            "createdAt": 990u64,
            "type": "item/agentMessage/delta",
            "data": { "delta": " suffix" }
        }));
        full_delta_body.push_str(" suffix");
        delta_disconnect_events.push(serde_json::json!({
            "seq": 1126u64,
            "createdAt": 999u64,
            "type": "turn/completed",
            "data": { "status": "completed" }
        }));

        let wave = WaveSlug::parse("ws-backfill").unwrap();
        let proj = BbProjectId::parse("proj_backfill").unwrap();
        let role_a = RoleName::parse("delayed-turn2").unwrap();
        let role_b = RoleName::parse("same-turn1").unwrap();
        let role_c = RoleName::parse("shared-s").unwrap();
        let role_d = RoleName::parse("end-trunc").unwrap();
        let role_e = RoleName::parse("early-msg").unwrap();
        let role_f = RoleName::parse("disc-delta").unwrap();

        let prefix_c_len = format!("wave:{wave}:turn:{role_c}:").len();
        let tid_c_fill = 256 - prefix_c_len - 2 - "th_c_".len();
        let tid_c = BbThreadId::parse(format!("th_c_{}", "z".repeat(tid_c_fill))).unwrap();
        let trunc_c_s10 =
            rex_wave_waves::legacy_truncated_mirror_idem_key(&wave, &role_c, &tid_c, "s10")
                .unwrap();
        let trunc_c_s20 =
            rex_wave_waves::legacy_truncated_mirror_idem_key(&wave, &role_c, &tid_c, "s20")
                .unwrap();
        assert_eq!(trunc_c_s10, trunc_c_s20);
        assert!(trunc_c_s10.as_str().ends_with(":s"));

        let prefix_d_len = format!("wave:{wave}:turn:{role_d}:").len();
        let tid_d_fill = 256 - prefix_d_len - 3 - "th_d_".len();
        let tid_d = BbThreadId::parse(format!("th_d_{}", "y".repeat(tid_d_fill))).unwrap();
        let trunc_d_e525 =
            rex_wave_waves::legacy_truncated_mirror_idem_key(&wave, &role_d, &tid_d, "e525")
                .unwrap();
        assert!(trunc_d_e525.as_str().ends_with(":e5"));

        let tid_a = BbThreadId::parse("th_backfill_delayed").unwrap();
        let tid_b = BbThreadId::parse("th_backfill_same").unwrap();
        let tid_e = BbThreadId::parse("th_backfill_early_msg").unwrap();
        let tid_f = BbThreadId::parse("th_backfill_disc_delta").unwrap();

        let tid_c_srv = tid_c.to_string();
        let tid_d_srv = tid_d.to_string();
        let drop_next_backfill = Arc::new(AtomicBool::new(false));
        let drop_srv = drop_next_backfill.clone();

        let server_task = tokio::spawn(async move {
            loop {
                let Ok((tcp, _)) = listener.accept().await else {
                    break;
                };
                let ws = ws::WsConn::accept(tcp, token).await.unwrap();
                let (mut ws_reader, mut ws_writer) = ws.into_split();
                ws_writer
                    .send_text(
                        &serde_json::to_string(&protocol::Up::Hello {
                            plugin_version: "0.1.0".into(),
                            sdk_version: "0.6.132".into(),
                        })
                        .unwrap(),
                    )
                    .await
                    .unwrap();
                while let Ok(Some(ws::WsInbound::Text(raw))) = ws_reader.recv().await {
                    let down: protocol::Down = serde_json::from_str(&raw).unwrap();
                    if let protocol::Down::EventsPage {
                        req_id,
                        thread_id,
                        before_seq,
                        limit,
                        order,
                        ..
                    } = down
                    {
                        if thread_id == "th_backfill_disc_delta"
                            && before_seq.is_some()
                            && drop_srv.swap(false, Ordering::SeqCst)
                        {
                            break;
                        }
                        let source = if thread_id == "th_backfill_delayed" || thread_id == tid_c_srv
                        {
                            &turn2_events
                        } else if thread_id == "th_backfill_early_msg" {
                            &early_msg_events
                        } else if thread_id == "th_backfill_disc_delta" {
                            &delta_disconnect_events
                        } else {
                            let _ = &tid_d_srv;
                            &single_long_turn_events
                        };
                        let mut filtered: Vec<serde_json::Value> = source
                            .iter()
                            .filter(|r| {
                                let seq = r.get("seq").and_then(|v| v.as_u64()).unwrap_or(0);
                                before_seq.is_none_or(|b| seq < b)
                            })
                            .cloned()
                            .collect();
                        if order == Some(protocol::EventsOrder::Desc) {
                            filtered.reverse();
                        }
                        filtered.truncate(limit as usize);
                        let reply = protocol::Up::Result {
                            req_id,
                            ok: true,
                            value: serde_json::Value::Array(filtered),
                        };
                        let _ = ws_writer
                            .send_text(&serde_json::to_string(&reply).unwrap())
                            .await;
                    }
                }
            }
        });

        let bridge = BbBridge::with_data_dir(
            BridgeConfig {
                url: format!("ws://{addr}/bridge"),
                token: token.into(),
            },
            None,
        );
        let (harness, _frame_rx) = LoopbackHarness::new(bridge.clone());
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let bridge_runner = tokio::spawn({
            let bridge = bridge.clone();
            let harness = harness.clone();
            async move { bridge.run_until(harness, shutdown_rx).await }
        });
        let (wc_tx, wc_rx) = oneshot::channel();
        bridge
            .owner
            .send(OwnerMsg::WaitConnected { reply: wc_tx })
            .unwrap();
        wc_rx.await.unwrap();

        let sys = harness.client(Principal::System {
            part: SystemPart::WaveConductor,
        });
        let owner = harness.client(Principal::Operator {
            seat: SeatName::parse("owner").unwrap(),
        });

        owner
            .call(WaveStart {
                spec: WaveSpec {
                    slug: wave.clone(),
                    project: proj.clone(),
                    goal: Body::parse("test ws start backfill").unwrap(),
                    output_dir: None,
                    defaults: AgentSpec {
                        provider: ProviderId::parse("pi").unwrap(),
                        model: None,
                        account: None,
                        reasoning: None,
                        service_tier: None,
                        permission: PermissionMode::Full,
                        workspace: Workspace::ProjectDefault,
                    },
                    workers: [&role_a, &role_b, &role_c, &role_d, &role_e, &role_f]
                        .into_iter()
                        .map(|r| WorkerSpec {
                            role: r.clone(),
                            agent: None,
                            brief: Body::parse("work").unwrap(),
                            output_dir: None,
                            writes: Vec::new(),
                            return_schema: None,
                        })
                        .collect(),
                },
                idem: None,
                config_defaults: Default::default(),
            })
            .await
            .unwrap();

        let room = rex_wave_waves::wave_room(&wave, &proj);
        sys.call(RoomEnsure {
            room: RoomRef::Id { id: room.clone() },
            topic: None,
            origin: Some(RoomOrigin::Wave { wave: wave.clone() }),
        })
        .await
        .unwrap();

        for (role, tid) in [
            (&role_a, &tid_a),
            (&role_b, &tid_b),
            (&role_c, &tid_c),
            (&role_d, &tid_d),
            (&role_e, &tid_e),
            (&role_f, &tid_f),
        ] {
            let obs = Observation::Spawned {
                attempt: 1,
                thread: tid.clone(),
            };
            sys.call(WaveObserve {
                wave: wave.clone(),
                role: role.clone(),
                observation: obs.clone(),
            })
            .await
            .unwrap();
            bridge.observe_wave_event(
                wave.clone(),
                WaveEvent::WorkerObserved {
                    role: role.clone(),
                    observation: obs,
                },
            );
            sys.call(RoomJoin {
                room: RoomRef::Id { id: room.clone() },
                member: Some(Principal::Worker {
                    wave: wave.clone(),
                    role: role.clone(),
                }),
                handle: Handle::parse(role.as_str()).ok(),
            })
            .await
            .unwrap();
        }

        let worker_p = |r: &RoleName| Principal::Worker {
            wave: wave.clone(),
            role: r.clone(),
        };

        harness
            .client(worker_p(&role_a))
            .call(RoomPost {
                room: RoomRef::Id { id: room.clone() },
                body: Body::parse("Identical verdict.").unwrap(),
                re: None,
                after: None,
                labels: Vec::new(),
                task: None,
                idem: Some(rex_wave_waves::mirror_idem_key(&wave, &role_a, &tid_a, "s10").unwrap()),
                origin: rex_wave_api::room::PostOrigin::Direct,
            })
            .await
            .unwrap();

        harness
            .client(worker_p(&role_b))
            .call(RoomPost {
                room: RoomRef::Id { id: room.clone() },
                body: Body::parse("Long single turn.").unwrap(),
                re: None,
                after: None,
                labels: Vec::new(),
                task: None,
                idem: Some(
                    rex_wave_waves::mirror_idem_key(&wave, &role_b, &tid_b, "s300").unwrap(),
                ),
                origin: rex_wave_api::room::PostOrigin::Direct,
            })
            .await
            .unwrap();

        harness
            .client(worker_p(&role_c))
            .call(RoomPost {
                room: RoomRef::Id { id: room.clone() },
                body: Body::parse("Identical verdict.").unwrap(),
                re: None,
                after: None,
                labels: Vec::new(),
                task: None,
                idem: Some(trunc_c_s10),
                origin: rex_wave_api::room::PostOrigin::Direct,
            })
            .await
            .unwrap();

        harness
            .client(worker_p(&role_d))
            .call(RoomPost {
                room: RoomRef::Id { id: room.clone() },
                body: Body::parse("Long single turn.").unwrap(),
                re: None,
                after: None,
                labels: Vec::new(),
                task: None,
                idem: Some(trunc_d_e525),
                origin: rex_wave_api::room::PostOrigin::Direct,
            })
            .await
            .unwrap();

        harness
            .client(worker_p(&role_f))
            .call(RoomPost {
                room: RoomRef::Id { id: room.clone() },
                body: Body::parse(full_delta_body).unwrap(),
                re: None,
                after: None,
                labels: Vec::new(),
                task: None,
                idem: Some(
                    rex_wave_waves::mirror_idem_key(&wave, &role_f, &tid_f, "s900").unwrap(),
                ),
                origin: rex_wave_api::room::PostOrigin::Direct,
            })
            .await
            .unwrap();

        for (role, tid) in [
            (&role_a, &tid_a),
            (&role_b, &tid_b),
            (&role_c, &tid_c),
            (&role_d, &tid_d),
            (&role_e, &tid_e),
        ] {
            let page1 = bridge.fetch_recent_thread_rows(tid).await;
            assert_eq!(page1.len(), 200);
            bridge
                .mirror_completed_turn_from_rows(&wave, role, tid, &page1)
                .await;
            bridge
                .mirror_completed_turn_from_rows(&wave, role, tid, &page1)
                .await;
        }

        let page1_f = bridge.fetch_recent_thread_rows(&tid_f).await;
        assert_eq!(page1_f.len(), 200);
        drop_next_backfill.store(true, Ordering::SeqCst);
        bridge
            .mirror_completed_turn_from_rows(&wave, &role_f, &tid_f, &page1_f)
            .await;

        let (wc_tx2, wc_rx2) = oneshot::channel();
        bridge
            .owner
            .send(OwnerMsg::WaitConnected { reply: wc_tx2 })
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), wc_rx2)
            .await
            .unwrap()
            .unwrap();
        bridge
            .mirror_completed_turn_from_rows(&wave, &role_f, &tid_f, &page1_f)
            .await;

        let read_page = owner
            .call(Read::stream(
                StreamId::Room { room },
                Seq::ORIGIN,
                Some(100),
            ))
            .await
            .unwrap();
        let count_for = |r: &RoleName| -> usize {
            let p = worker_p(r);
            read_page
                .entries
                .iter()
                .filter(|e| e.by == p && matches!(e.event, Event::Room(RoomEvent::Posted { .. })))
                .count()
        };

        assert_eq!(count_for(&role_a), 2, "untruncated s10 vs backfilled s20");
        assert_eq!(count_for(&role_b), 1, "untruncated s300 deduped");
        assert_eq!(
            count_for(&role_c),
            2,
            "shared 256-byte ':s' truncation reconciled across T1 and T2"
        );
        assert_eq!(
            count_for(&role_d),
            1,
            "identifiable ':e5' legacy end-key still matches after s300 backfill"
        );
        assert_eq!(
            count_for(&role_e),
            1,
            "final agentMessage outside newest 200 events backfills before Ignore"
        );
        assert_eq!(
            count_for(&role_f),
            1,
            "disconnect during older-page backfill never publishes partial delta suffix"
        );

        let _ = shutdown_tx.send(true);
        let _ = bridge_runner.await;
        server_task.abort();
    }

    #[tokio::test]
    async fn reconnect_reconciles_unmirrored_turn_after_mid_backfill_disconnect() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let token = "tok_reconnect_mirror";
        let drop_backfill_f = Arc::new(AtomicBool::new(false));
        let drop_backfill_g = Arc::new(AtomicBool::new(false));
        let drop_srv_f = drop_backfill_f.clone();
        let drop_srv_g = drop_backfill_g.clone();

        let full_delta_body = "HEAD-FROM-OLDER-PAGE::TAIL-IN-NEWEST-PAGE";
        let build_long_turn_events = || {
            let mut events = Vec::with_capacity(235);
            events.push(serde_json::json!({
                "seq": 905u64,
                "createdAt": 1_000u64,
                "type": "turn/started",
                "data": {}
            }));
            events.push(serde_json::json!({
                "seq": 906u64,
                "createdAt": 1_001u64,
                "type": "item/agentMessage/delta",
                "data": { "delta": "HEAD-FROM-OLDER-PAGE::" }
            }));
            for i in 0..218u64 {
                events.push(serde_json::json!({
                    "seq": 907 + i,
                    "createdAt": 1_002 + i,
                    "type": "tool/progress",
                    "data": { "step": i }
                }));
            }
            events.push(serde_json::json!({
                "seq": 1125u64,
                "createdAt": 1_225u64,
                "type": "item/agentMessage/delta",
                "data": { "delta": "TAIL-IN-NEWEST-PAGE" }
            }));
            events.push(serde_json::json!({
                "seq": 1126u64,
                "createdAt": 1_226u64,
                "type": "turn/completed",
                "data": { "status": "completed" }
            }));
            events
        };
        let mut events_f = build_long_turn_events();
        let mut events_g = build_long_turn_events();

        let server_task = tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                let Ok(ws) = ws::WsConn::accept(tcp, token).await else {
                    continue;
                };
                let (mut ws_reader, mut ws_writer) = ws.into_split();
                let _ = ws_writer
                    .send_text(
                        &serde_json::to_string(&protocol::Up::Hello {
                            plugin_version: "0.1.0".into(),
                            sdk_version: "0.6.132".into(),
                        })
                        .unwrap(),
                    )
                    .await;
                while let Ok(Some(ws::WsInbound::Text(raw))) = ws_reader.recv().await {
                    let down: protocol::Down = serde_json::from_str(&raw).unwrap();
                    match down {
                        protocol::Down::EventsPage {
                            req_id,
                            thread_id,
                            after_seq,
                            before_seq,
                            limit,
                            order,
                        } => {
                            if thread_id == "th_reconnect_f"
                                && before_seq.is_some()
                                && drop_srv_f.swap(false, Ordering::SeqCst)
                            {
                                events_f.extend([
                                    serde_json::json!({
                                        "seq": 1127u64,
                                        "createdAt": 1_300u64,
                                        "type": "turn/started",
                                        "data": {}
                                    }),
                                    serde_json::json!({
                                        "seq": 1128u64,
                                        "createdAt": 1_301u64,
                                        "type": "item/agentMessage/delta",
                                        "data": { "delta": "second reply" }
                                    }),
                                    serde_json::json!({
                                        "seq": 1129u64,
                                        "createdAt": 1_302u64,
                                        "type": "turn/completed",
                                        "data": { "status": "completed" }
                                    }),
                                ]);
                                break;
                            }
                            if thread_id == "th_reconnect_g"
                                && before_seq.is_some()
                                && drop_srv_g.swap(false, Ordering::SeqCst)
                            {
                                events_g.extend([
                                    serde_json::json!({
                                        "seq": 1127u64,
                                        "createdAt": 1_300u64,
                                        "type": "turn/started",
                                        "data": {}
                                    }),
                                    serde_json::json!({
                                        "seq": 1128u64,
                                        "createdAt": 1_301u64,
                                        "type": "item/completed",
                                        "data": {
                                            "item": {
                                                "type": "agentMessage",
                                                "text": "second reply"
                                            }
                                        }
                                    }),
                                    serde_json::json!({
                                        "seq": 1129u64,
                                        "createdAt": 1_302u64,
                                        "type": "turn/completed",
                                        "data": { "status": "completed" }
                                    }),
                                ]);
                                break;
                            }
                            let source = if thread_id == "th_reconnect_f" {
                                &events_f
                            } else {
                                &events_g
                            };
                            let mut filtered: Vec<serde_json::Value> = source
                                .iter()
                                .filter(|r| {
                                    let seq = r.get("seq").and_then(|v| v.as_u64()).unwrap_or(0);
                                    after_seq.is_none_or(|a| seq > a)
                                        && before_seq.is_none_or(|b| seq < b)
                                })
                                .cloned()
                                .collect();
                            if order == Some(protocol::EventsOrder::Desc) {
                                filtered.reverse();
                            }
                            filtered.truncate(limit as usize);
                            let reply = protocol::Up::Result {
                                req_id,
                                ok: true,
                                value: serde_json::Value::Array(filtered),
                            };
                            let _ = ws_writer
                                .send_text(&serde_json::to_string(&reply).unwrap())
                                .await;
                        }
                        protocol::Down::ThreadContext { req_id, .. } => {
                            let reply = protocol::Up::Result {
                                req_id,
                                ok: true,
                                value: serde_json::json!({}),
                            };
                            let _ = ws_writer
                                .send_text(&serde_json::to_string(&reply).unwrap())
                                .await;
                        }
                        _ => {}
                    }
                }
            }
        });

        let bridge = BbBridge::with_data_dir(
            BridgeConfig {
                url: format!("ws://{addr}/bridge"),
                token: token.into(),
            },
            None,
        );
        let (harness, _frame_rx) = LoopbackHarness::new(bridge.clone());
        let _ = bridge.backend.set(Arc::new(harness.clone()));
        let sys = harness.client(Principal::System {
            part: SystemPart::WaveConductor,
        });
        let owner = harness.client(Principal::Operator {
            seat: SeatName::parse("owner").unwrap(),
        });
        let wave = WaveSlug::parse("reconnect-mirror").unwrap();
        let proj = BbProjectId::parse("proj_reconnect").unwrap();
        let role_f = RoleName::parse("reconcile-disc").unwrap();
        let role_g = RoleName::parse("signal-disc").unwrap();
        let tid_f = BbThreadId::parse("th_reconnect_f").unwrap();
        let tid_g = BbThreadId::parse("th_reconnect_g").unwrap();

        owner
            .call(WaveStart {
                spec: WaveSpec {
                    slug: wave.clone(),
                    project: proj.clone(),
                    goal: Body::parse("test reconnect mirror recovery").unwrap(),
                    output_dir: None,
                    defaults: AgentSpec {
                        provider: ProviderId::parse("pi").unwrap(),
                        model: None,
                        account: None,
                        reasoning: None,
                        service_tier: None,
                        permission: PermissionMode::Full,
                        workspace: Workspace::ProjectDefault,
                    },
                    workers: [&role_f, &role_g]
                        .into_iter()
                        .map(|r| WorkerSpec {
                            role: r.clone(),
                            agent: None,
                            brief: Body::parse("work").unwrap(),
                            output_dir: None,
                            writes: Vec::new(),
                            return_schema: None,
                        })
                        .collect(),
                },
                idem: None,
                config_defaults: Default::default(),
            })
            .await
            .unwrap();

        let room = rex_wave_waves::wave_room(&wave, &proj);
        sys.call(RoomEnsure {
            room: RoomRef::Id { id: room.clone() },
            topic: None,
            origin: Some(RoomOrigin::Wave { wave: wave.clone() }),
        })
        .await
        .unwrap();

        for (role, tid) in [(&role_f, &tid_f), (&role_g, &tid_g)] {
            let obs = Observation::Spawned {
                attempt: 1,
                thread: tid.clone(),
            };
            sys.call(WaveObserve {
                wave: wave.clone(),
                role: role.clone(),
                observation: obs.clone(),
            })
            .await
            .unwrap();
            bridge.observe_wave_event(
                wave.clone(),
                WaveEvent::WorkerObserved {
                    role: role.clone(),
                    observation: obs,
                },
            );
            sys.call(RoomJoin {
                room: RoomRef::Id { id: room.clone() },
                member: Some(Principal::Worker {
                    wave: wave.clone(),
                    role: role.clone(),
                }),
                handle: Handle::parse(role.as_str()).ok(),
            })
            .await
            .unwrap();
        }

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let bridge_runner = tokio::spawn({
            let bridge = bridge.clone();
            let harness = harness.clone();
            async move { bridge.run_until(harness, shutdown_rx).await }
        });
        let (wc_tx, wc_rx) = oneshot::channel();
        bridge
            .owner
            .send(OwnerMsg::WaitConnected { reply: wc_tx })
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), wc_rx)
            .await
            .unwrap()
            .unwrap();
        bridge.reconcile_live_workers().await;

        let reset_for_probe = |r: &RoleName| Principal::Worker {
            wave: wave.clone(),
            role: r.clone(),
        };

        let _ = shutdown_tx.send(true);
        let _ = bridge_runner.await;

        let bridge2 = BbBridge::with_data_dir(
            BridgeConfig {
                url: format!("ws://{addr}/bridge"),
                token: token.into(),
            },
            None,
        );
        let (harness2, _frame_rx2) = LoopbackHarness::new(bridge2.clone());
        let _ = bridge2.backend.set(Arc::new(harness2.clone()));
        let sys2 = harness2.client(Principal::System {
            part: SystemPart::WaveConductor,
        });
        let owner2 = harness2.client(Principal::Operator {
            seat: SeatName::parse("owner").unwrap(),
        });
        owner2
            .call(WaveStart {
                spec: WaveSpec {
                    slug: wave.clone(),
                    project: proj.clone(),
                    goal: Body::parse("test reconnect mirror recovery").unwrap(),
                    output_dir: None,
                    defaults: AgentSpec {
                        provider: ProviderId::parse("pi").unwrap(),
                        model: None,
                        account: None,
                        reasoning: None,
                        service_tier: None,
                        permission: PermissionMode::Full,
                        workspace: Workspace::ProjectDefault,
                    },
                    workers: [&role_f, &role_g]
                        .into_iter()
                        .map(|r| WorkerSpec {
                            role: r.clone(),
                            agent: None,
                            brief: Body::parse("work").unwrap(),
                            output_dir: None,
                            writes: Vec::new(),
                            return_schema: None,
                        })
                        .collect(),
                },
                idem: None,
                config_defaults: Default::default(),
            })
            .await
            .unwrap();
        sys2.call(RoomEnsure {
            room: RoomRef::Id { id: room.clone() },
            topic: None,
            origin: Some(RoomOrigin::Wave { wave: wave.clone() }),
        })
        .await
        .unwrap();
        for (role, tid) in [(&role_f, &tid_f), (&role_g, &tid_g)] {
            let obs = Observation::Spawned {
                attempt: 1,
                thread: tid.clone(),
            };
            sys2.call(WaveObserve {
                wave: wave.clone(),
                role: role.clone(),
                observation: obs.clone(),
            })
            .await
            .unwrap();
            bridge2.observe_wave_event(
                wave.clone(),
                WaveEvent::WorkerObserved {
                    role: role.clone(),
                    observation: obs,
                },
            );
            sys2.call(RoomJoin {
                room: RoomRef::Id { id: room.clone() },
                member: Some(reset_for_probe(role)),
                handle: Handle::parse(role.as_str()).ok(),
            })
            .await
            .unwrap();
        }

        bridge2
            .owner
            .send(OwnerMsg::AdvanceSeq {
                thread: tid_f.clone(),
                seq: 925,
            })
            .unwrap();
        bridge2
            .owner
            .send(OwnerMsg::AdvanceSeq {
                thread: tid_g.clone(),
                seq: 1126,
            })
            .unwrap();
        drop_backfill_f.store(true, Ordering::SeqCst);

        let (shutdown_tx2, shutdown_rx2) = watch::channel(false);
        let bridge_runner2 = tokio::spawn({
            let b = bridge2.clone();
            let h = harness2.clone();
            async move { b.run_until(h, shutdown_rx2).await }
        });

        tokio::time::timeout(Duration::from_secs(5), async {
            while drop_backfill_f.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();

        let (wc_tx2, wc_rx2) = oneshot::channel();
        bridge2
            .owner
            .send(OwnerMsg::WaitConnected { reply: wc_tx2 })
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), wc_rx2)
            .await
            .unwrap()
            .unwrap();

        let _ = AgentFeed::page(&*bridge2, &wave, &role_g, Some(BbSeq(1120)), 50)
            .await
            .unwrap();
        drop_backfill_g.store(true, Ordering::SeqCst);
        bridge2
            .on_thread_signal(protocol::Up::Thread {
                signal: protocol::ThreadSignal::Idle,
                thread_id: tid_g.to_string(),
                project_id: proj.to_string(),
                meta: None,
                error: None,
                stop_reason: None,
                model: None,
                account: None,
                sequence: None,
                turn_id: None,
                request_id: None,
                input_accepted: None,
            })
            .await;
        assert!(!drop_backfill_g.load(Ordering::SeqCst));

        let (wc_tx3, wc_rx3) = oneshot::channel();
        bridge2
            .owner
            .send(OwnerMsg::WaitConnected { reply: wc_tx3 })
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), wc_rx3)
            .await
            .unwrap()
            .unwrap();
        bridge2.reconcile_live_workers().await;

        let read_page = owner2
            .call(Read::stream(
                StreamId::Room { room },
                Seq::ORIGIN,
                Some(100),
            ))
            .await
            .unwrap();
        for (label, role) in [("reconcile-disc", &role_f), ("signal-disc", &role_g)] {
            let p = reset_for_probe(role);
            let bodies: Vec<&str> = read_page
                .entries
                .iter()
                .filter(|e| e.by == p)
                .filter_map(|e| match &e.event {
                    Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                    _ => None,
                })
                .collect();
            assert_eq!(
                bodies,
                vec![full_delta_body, "second reply"],
                "{label}: reconnect must publish all completed turns in sequence order"
            );
        }

        let _ = shutdown_tx2.send(true);
        let _ = bridge_runner2.await;
        server_task.abort();
    }

    #[tokio::test]
    async fn late_mirror_from_replaced_thread_never_suppresses_replacement_replies() {
        let bridge = BbBridge::with_data_dir(
            BridgeConfig {
                url: "ws://127.0.0.1:9/unused".into(),
                token: String::new(),
            },
            None,
        );
        let (harness, _frame_rx) = LoopbackHarness::new(bridge.clone());
        let _ = bridge.backend.set(Arc::new(harness.clone()));
        let sys = harness.client(Principal::System {
            part: SystemPart::WaveConductor,
        });
        let owner = harness.client(Principal::Operator {
            seat: SeatName::parse("owner").unwrap(),
        });
        let wave = WaveSlug::parse("replaced-thread-mirror").unwrap();
        let proj = BbProjectId::parse("proj_replaced").unwrap();
        let role_a = RoleName::parse("writer").unwrap();
        let role_b = RoleName::parse("same-text").unwrap();
        let old_tid_a = BbThreadId::parse(format!("th_old_a_{}", "x".repeat(230))).unwrap();
        let new_tid_a = BbThreadId::parse("th_new_a").unwrap();
        let old_tid_b = BbThreadId::parse("th_old_b").unwrap();
        let new_tid_b = BbThreadId::parse("th_new_b").unwrap();

        owner
            .call(WaveStart {
                spec: WaveSpec {
                    slug: wave.clone(),
                    project: proj.clone(),
                    goal: Body::parse("test replacement thread mirror isolation").unwrap(),
                    output_dir: None,
                    defaults: AgentSpec {
                        provider: ProviderId::parse("pi").unwrap(),
                        model: None,
                        account: None,
                        reasoning: None,
                        service_tier: None,
                        permission: PermissionMode::Full,
                        workspace: Workspace::ProjectDefault,
                    },
                    workers: [&role_a, &role_b]
                        .into_iter()
                        .map(|r| WorkerSpec {
                            role: r.clone(),
                            agent: None,
                            brief: Body::parse("write").unwrap(),
                            output_dir: None,
                            writes: Vec::new(),
                            return_schema: None,
                        })
                        .collect(),
                },
                idem: None,
                config_defaults: Default::default(),
            })
            .await
            .unwrap();

        let room = rex_wave_waves::wave_room(&wave, &proj);
        sys.call(RoomEnsure {
            room: RoomRef::Id { id: room.clone() },
            topic: None,
            origin: Some(RoomOrigin::Wave { wave: wave.clone() }),
        })
        .await
        .unwrap();

        for (role, old_tid, new_tid) in [
            (&role_a, &old_tid_a, &new_tid_a),
            (&role_b, &old_tid_b, &new_tid_b),
        ] {
            let spawned1 = Observation::Spawned {
                attempt: 1,
                thread: old_tid.clone(),
            };
            sys.call(WaveObserve {
                wave: wave.clone(),
                role: role.clone(),
                observation: spawned1.clone(),
            })
            .await
            .unwrap();
            bridge.observe_wave_event(
                wave.clone(),
                WaveEvent::WorkerObserved {
                    role: role.clone(),
                    observation: spawned1,
                },
            );
            sys.call(RoomJoin {
                room: RoomRef::Id { id: room.clone() },
                member: Some(Principal::Worker {
                    wave: wave.clone(),
                    role: role.clone(),
                }),
                handle: Handle::parse(role.as_str()).ok(),
            })
            .await
            .unwrap();
            bridge.observe_wave_event(
                wave.clone(),
                WaveEvent::WorkerObserved {
                    role: role.clone(),
                    observation: Observation::Spawned {
                        attempt: 2,
                        thread: new_tid.clone(),
                    },
                },
            );
        }

        for (tid, start, body) in [
            (&old_tid_a, 701u64, "old reply"),
            (&new_tid_a, 1u64, "replacement reply"),
        ] {
            let rows = [
                serde_json::json!({ "seq": start, "type": "turn/started", "createdAt": 1_000 }),
                serde_json::json!({
                    "seq": start + 1,
                    "type": "item/completed",
                    "createdAt": 1_001,
                    "data": { "item": { "type": "agentMessage", "text": body } }
                }),
                serde_json::json!({
                    "seq": start + 2,
                    "type": "turn/completed",
                    "createdAt": 1_002,
                    "data": {}
                }),
            ];
            assert!(
                bridge
                    .mirror_completed_turn_from_rows(&wave, &role_a, tid, &rows)
                    .await
            );
        }

        for (tid, start) in [(&old_tid_b, 901u64), (&new_tid_b, 1u64)] {
            let rows = [
                serde_json::json!({ "seq": start, "type": "turn/started", "createdAt": 2_000 }),
                serde_json::json!({
                    "seq": start + 1,
                    "type": "item/completed",
                    "createdAt": 2_001,
                    "data": { "item": { "type": "agentMessage", "text": "Done." } }
                }),
                serde_json::json!({
                    "seq": start + 2,
                    "type": "turn/completed",
                    "createdAt": 2_002,
                    "data": {}
                }),
            ];
            assert!(
                bridge
                    .mirror_completed_turn_from_rows(&wave, &role_b, tid, &rows)
                    .await
            );
        }

        let locked = harness.inner.lock().await;
        let entries = &locked.entries[&StreamId::Room { room }];
        let pa = Principal::Worker {
            wave: wave.clone(),
            role: role_a.clone(),
        };
        let pb = Principal::Worker {
            wave: wave.clone(),
            role: role_b.clone(),
        };
        let bodies_a: Vec<&str> = entries
            .iter()
            .filter(|e| e.by == pa)
            .filter_map(|e| match &e.event {
                Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                _ => None,
            })
            .collect();
        let bodies_b: Vec<&str> = entries
            .iter()
            .filter(|e| e.by == pb)
            .filter_map(|e| match &e.event {
                Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(bodies_a, vec!["old reply", "replacement reply"]);
        assert_eq!(bodies_b, vec!["Done.", "Done."]);
    }

    #[tokio::test]
    async fn shared_legacy_key_survives_room_scan_past_8000_posts() {
        let bridge = BbBridge::with_data_dir(
            BridgeConfig {
                url: "ws://127.0.0.1:9/unused".into(),
                token: String::new(),
            },
            None,
        );
        let (harness, _frame_rx) = LoopbackHarness::new(bridge.clone());
        let _ = bridge.backend.set(Arc::new(harness.clone()));
        let sys = harness.client(Principal::System {
            part: SystemPart::WaveConductor,
        });
        let owner = harness.client(Principal::Operator {
            seat: SeatName::parse("owner").unwrap(),
        });
        let wave = WaveSlug::parse("long-mirror-scan").unwrap();
        let proj = BbProjectId::parse("proj_mirror").unwrap();
        let role = RoleName::parse("writer").unwrap();
        let long_tid = BbThreadId::parse(format!("th_{}", "x".repeat(235))).unwrap();

        owner
            .call(WaveStart {
                spec: WaveSpec {
                    slug: wave.clone(),
                    project: proj.clone(),
                    goal: Body::parse("test legacy mirror dedupe across 8000+ room posts").unwrap(),
                    output_dir: None,
                    defaults: AgentSpec {
                        provider: ProviderId::parse("pi").unwrap(),
                        model: None,
                        account: None,
                        reasoning: None,
                        service_tier: None,
                        permission: PermissionMode::Full,
                        workspace: Workspace::ProjectDefault,
                    },
                    workers: vec![WorkerSpec {
                        role: role.clone(),
                        agent: None,
                        brief: Body::parse("write").unwrap(),
                        output_dir: None,
                        writes: Vec::new(),
                        return_schema: None,
                    }],
                },
                idem: None,
                config_defaults: Default::default(),
            })
            .await
            .unwrap();
        let spawned = Observation::Spawned {
            attempt: 1,
            thread: long_tid.clone(),
        };
        sys.call(WaveObserve {
            wave: wave.clone(),
            role: role.clone(),
            observation: spawned.clone(),
        })
        .await
        .unwrap();
        bridge.observe_wave_event(
            wave.clone(),
            WaveEvent::WorkerObserved {
                role: role.clone(),
                observation: spawned.clone(),
            },
        );

        let room = rex_wave_waves::wave_room(&wave, &proj);
        sys.call(RoomEnsure {
            room: RoomRef::Id { id: room.clone() },
            topic: None,
            origin: Some(RoomOrigin::Wave { wave: wave.clone() }),
        })
        .await
        .unwrap();
        let worker_principal = Principal::Worker {
            wave: wave.clone(),
            role: role.clone(),
        };
        sys.call(RoomJoin {
            room: RoomRef::Id { id: room.clone() },
            member: Some(worker_principal.clone()),
            handle: Handle::parse("writer").ok(),
        })
        .await
        .unwrap();

        let legacy_idem =
            rex_wave_waves::legacy_truncated_mirror_idem_key(&wave, &role, &long_tid, "s999999999")
                .expect("exceeds 256 bytes");
        harness
            .client(worker_principal.clone())
            .call(RoomPost {
                room: RoomRef::Id { id: room.clone() },
                body: Body::parse("pre-upgrade mirrored turn").unwrap(),
                re: None,
                after: None,
                labels: Vec::new(),
                task: None,
                idem: Some(legacy_idem),
                origin: rex_wave_api::room::PostOrigin::Direct,
            })
            .await
            .unwrap();

        for _ in 0..8_001 {
            owner
                .call(RoomPost {
                    room: RoomRef::Id { id: room.clone() },
                    body: Body::parse("unrelated room traffic").unwrap(),
                    re: None,
                    after: None,
                    labels: Vec::new(),
                    task: None,
                    idem: None,
                    origin: rex_wave_api::room::PostOrigin::Direct,
                })
                .await
                .unwrap();
        }

        let turn1_rows = vec![
            serde_json::json!({
                "seq": 999_999_999u64,
                "createdAt": 900u64,
                "type": "turn/started",
                "data": {}
            }),
            serde_json::json!({
                "seq": 1_000_000_000u64,
                "createdAt": 950u64,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "pre-upgrade mirrored turn" } }
            }),
            serde_json::json!({
                "seq": 1_000_000_001u64,
                "createdAt": 990u64,
                "type": "turn/completed",
                "data": {}
            }),
        ];
        assert!(
            bridge
                .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &turn1_rows)
                .await
        );
        assert!(
            bridge
                .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &turn1_rows)
                .await
        );

        let count_mirrored = || async {
            let locked = harness.inner.lock().await;
            locked.entries[&StreamId::Room { room: room.clone() }]
                .iter()
                .filter(|e| {
                    matches!(
                        &e.event,
                        Event::Room(RoomEvent::Posted { body, .. })
                            if body.as_str() == "pre-upgrade mirrored turn"
                    )
                })
                .count()
        };
        assert_eq!(
            count_mirrored().await,
            1,
            "shared legacy key followed by 8,001 room posts must reconcile without duplicating"
        );

        let mut both_turns_rows = turn1_rows.clone();
        both_turns_rows.extend([
            serde_json::json!({
                "seq": 1_000_000_010u64,
                "createdAt": 2_000u64,
                "type": "turn/started",
                "data": {}
            }),
            serde_json::json!({
                "seq": 1_000_000_011u64,
                "createdAt": 2_050u64,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "pre-upgrade mirrored turn" } }
            }),
            serde_json::json!({
                "seq": 1_000_000_012u64,
                "createdAt": 2_090u64,
                "type": "turn/completed",
                "data": {}
            }),
        ]);
        let cold_bridge = BbBridge::with_data_dir(
            BridgeConfig {
                url: "ws://127.0.0.1:9/unused".into(),
                token: String::new(),
            },
            None,
        );
        let _ = cold_bridge.backend.set(Arc::new(harness.clone()));
        cold_bridge.observe_wave_event(
            wave.clone(),
            WaveEvent::WorkerObserved {
                role: role.clone(),
                observation: spawned,
            },
        );
        assert!(
            cold_bridge
                .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &both_turns_rows)
                .await
        );
        assert!(
            bridge
                .mirror_completed_turn_from_rows(&wave, &role, &long_tid, &both_turns_rows)
                .await
        );
        assert_eq!(
            count_mirrored().await,
            2,
            "distinct second turn with identical text must still publish once past 8,001 room posts"
        );
    }

    #[tokio::test]
    async fn failed_final_turn_still_mirrors_earlier_successful_reply_on_restart() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let token = "tok_failed_tail_restart";

        let mut short_fail_events = vec![
            serde_json::json!({ "seq": 905u64, "createdAt": 100u64, "type": "turn/started", "data": {} }),
            serde_json::json!({
                "seq": 906u64,
                "createdAt": 101u64,
                "type": "item/agentMessage/delta",
                "data": { "delta": "Prefix " }
            }),
        ];
        let mut full_delta_body = String::from("Prefix ");
        for s in 907u64..1125u64 {
            short_fail_events.push(serde_json::json!({
                "seq": s,
                "createdAt": 101u64 + (s - 906),
                "type": "item/agentMessage/delta",
                "data": { "delta": "x" }
            }));
            full_delta_body.push('x');
        }
        short_fail_events.push(serde_json::json!({
            "seq": 1125u64,
            "createdAt": 990u64,
            "type": "item/agentMessage/delta",
            "data": { "delta": " suffix" }
        }));
        full_delta_body.push_str(" suffix");
        short_fail_events.push(serde_json::json!({
            "seq": 1126u64,
            "createdAt": 999u64,
            "type": "turn/completed",
            "data": { "status": "completed" }
        }));
        let mut long_fail_events = short_fail_events.clone();
        let mut refused_page_events = short_fail_events.clone();
        refused_page_events.splice(
            0..0,
            [
                serde_json::json!({ "seq": 901u64, "createdAt": 80u64, "type": "turn/started", "data": {} }),
                serde_json::json!({
                    "seq": 902u64,
                    "createdAt": 81u64,
                    "type": "item/agentMessage/delta",
                    "data": { "delta": "First reply" }
                }),
                serde_json::json!({
                    "seq": 903u64,
                    "createdAt": 82u64,
                    "type": "turn/completed",
                    "data": { "status": "completed" }
                }),
            ],
        );
        let live_fail_events = {
            let mut v = short_fail_events.clone();
            v.push(serde_json::json!({
                "seq": 1127u64,
                "createdAt": 1_010u64,
                "type": "turn/started",
                "data": {}
            }));
            v.push(serde_json::json!({
                "seq": 1128u64,
                "createdAt": 1_011u64,
                "type": "item/agentMessage/delta",
                "data": { "delta": "failed turn partial" }
            }));
            v.push(serde_json::json!({
                "seq": 1129u64,
                "createdAt": 1_012u64,
                "type": "turn/completed",
                "data": { "status": "completed" }
            }));
            v.push(serde_json::json!({
                "seq": 1130u64,
                "createdAt": 1_013u64,
                "type": "thread/contextWindowUsage/updated",
                "data": {}
            }));
            v
        };
        short_fail_events.push(serde_json::json!({
            "seq": 1127u64,
            "createdAt": 1_010u64,
            "type": "turn/started",
            "data": {}
        }));
        short_fail_events.push(serde_json::json!({
            "seq": 1128u64,
            "createdAt": 1_012u64,
            "type": "turn/completed",
            "data": { "status": "failed", "error": { "message": "upstream timeout" } }
        }));

        long_fail_events.push(serde_json::json!({
            "seq": 1127u64,
            "createdAt": 1_010u64,
            "type": "turn/started",
            "data": {}
        }));
        for s in 1128u64..1330u64 {
            long_fail_events.push(serde_json::json!({
                "seq": s,
                "createdAt": 1_010u64 + (s - 1127),
                "type": "item/commandExecution/outputDelta",
                "data": { "delta": "stderr\n" }
            }));
        }
        long_fail_events.push(serde_json::json!({
            "seq": 1330u64,
            "createdAt": 1_300u64,
            "type": "turn/completed",
            "data": { "status": "failed", "error": { "message": "long turn crashed" } }
        }));

        refused_page_events.push(serde_json::json!({
            "seq": 1127u64,
            "createdAt": 1_010u64,
            "type": "turn/started",
            "data": {}
        }));
        for s in 1128u64..1975u64 {
            refused_page_events.push(serde_json::json!({
                "seq": s,
                "createdAt": 1_010u64 + (s - 1127),
                "type": "item/commandExecution/outputDelta",
                "data": { "delta": "stderr\n" }
            }));
        }
        refused_page_events.push(serde_json::json!({
            "seq": 1975u64,
            "createdAt": 1_999u64,
            "type": "item/agentMessage/delta",
            "data": { "delta": "refused draft that must never publish" }
        }));
        refused_page_events.push(serde_json::json!({
            "seq": 1976u64,
            "createdAt": 2_000u64,
            "type": "turn/completed",
            "data": { "status": "completed" }
        }));
        refused_page_events.push(serde_json::json!({
            "seq": 1977u64,
            "createdAt": 2_001u64,
            "type": "provider/error",
            "data": {
                "willRetry": false,
                "message": "blocked by policy",
                "errorInfo": { "category": "policy" }
            }
        }));
        for s in 1978u64..2828u64 {
            refused_page_events.push(serde_json::json!({
                "seq": s,
                "createdAt": 2_001u64 + (s - 1977),
                "type": "thread/contextWindowUsage/updated",
                "data": {}
            }));
        }

        let wave = WaveSlug::parse("failed-tail-restart").unwrap();
        let proj = BbProjectId::parse("proj_failed_tail").unwrap();
        let role_short = RoleName::parse("short-fail").unwrap();
        let role_long = RoleName::parse("long-fail").unwrap();
        let role_refused = RoleName::parse("refused-page").unwrap();
        let role_live = RoleName::parse("live-fail").unwrap();
        let tid_short = BbThreadId::parse("th_short_fail").unwrap();
        let tid_long = BbThreadId::parse("th_long_fail").unwrap();
        let tid_refused = BbThreadId::parse("th_refused_page").unwrap();
        let tid_live = BbThreadId::parse("th_live_fail").unwrap();

        let mut events_map: HashMap<String, Vec<serde_json::Value>> = HashMap::new();
        events_map.insert(tid_short.to_string(), short_fail_events);
        events_map.insert(tid_long.to_string(), long_fail_events);
        events_map.insert(tid_refused.to_string(), refused_page_events);
        events_map.insert(tid_live.to_string(), live_fail_events);
        let events_map = Arc::new(events_map);

        let server_task = tokio::spawn({
            let events_map = events_map.clone();
            async move {
                loop {
                    let Ok((tcp, _)) = listener.accept().await else {
                        break;
                    };
                    let Ok(ws) = ws::WsConn::accept(tcp, token).await else {
                        continue;
                    };
                    let (mut ws_reader, mut ws_writer) = ws.into_split();
                    let hello = protocol::Up::Hello {
                        plugin_version: "0.1.0".into(),
                        sdk_version: "0.6.132".into(),
                    };
                    let _ = ws_writer
                        .send_text(&serde_json::to_string(&hello).unwrap())
                        .await;
                    while let Ok(Some(ws::WsInbound::Text(raw))) = ws_reader.recv().await {
                        let Ok(down) = serde_json::from_str::<protocol::Down>(&raw) else {
                            continue;
                        };
                        if let protocol::Down::EventsPage {
                            req_id,
                            thread_id,
                            after_seq,
                            before_seq,
                            limit,
                            order,
                        } = down
                        {
                            let mut rows: Vec<serde_json::Value> = events_map
                                .get(&thread_id)
                                .cloned()
                                .unwrap_or_default()
                                .into_iter()
                                .filter(|r| {
                                    let s = r["seq"].as_u64().unwrap_or(0);
                                    after_seq.is_none_or(|a| s > a)
                                        && before_seq.is_none_or(|b| s < b)
                                })
                                .collect();
                            if matches!(order, Some(protocol::EventsOrder::Desc)) {
                                rows.reverse();
                            }
                            rows.truncate(limit as usize);
                            let reply = protocol::Up::Result {
                                req_id,
                                ok: true,
                                value: serde_json::Value::Array(rows),
                            };
                            let _ = ws_writer
                                .send_text(&serde_json::to_string(&reply).unwrap())
                                .await;
                        }
                    }
                }
            }
        });

        let bridge = BbBridge::with_data_dir(
            BridgeConfig {
                url: format!("ws://{addr}/bridge"),
                token: token.into(),
            },
            None,
        );
        let (harness, _frame_rx) = LoopbackHarness::new(bridge.clone());
        let sys = harness.client(Principal::System {
            part: SystemPart::WaveConductor,
        });
        let owner = harness.client(Principal::Operator {
            seat: SeatName::parse("owner").unwrap(),
        });

        owner
            .call(WaveStart {
                spec: WaveSpec {
                    slug: wave.clone(),
                    project: proj.clone(),
                    goal: Body::parse("settle earlier reply before failed final turn").unwrap(),
                    output_dir: None,
                    defaults: AgentSpec {
                        provider: ProviderId::parse("pi").unwrap(),
                        model: None,
                        account: None,
                        reasoning: None,
                        service_tier: None,
                        permission: PermissionMode::Full,
                        workspace: Workspace::ProjectDefault,
                    },
                    workers: [&role_short, &role_long, &role_refused, &role_live]
                        .into_iter()
                        .map(|r| WorkerSpec {
                            role: r.clone(),
                            agent: None,
                            brief: Body::parse("reply").unwrap(),
                            output_dir: None,
                            writes: Vec::new(),
                            return_schema: None,
                        })
                        .collect(),
                },
                idem: None,
                config_defaults: Default::default(),
            })
            .await
            .unwrap();

        let room = rex_wave_waves::wave_room(&wave, &proj);
        sys.call(RoomEnsure {
            room: RoomRef::Id { id: room.clone() },
            topic: None,
            origin: Some(RoomOrigin::Wave { wave: wave.clone() }),
        })
        .await
        .unwrap();

        for (role, tid) in [
            (&role_short, &tid_short),
            (&role_long, &tid_long),
            (&role_refused, &tid_refused),
        ] {
            let spawned = Observation::Spawned {
                attempt: 1,
                thread: tid.clone(),
            };
            sys.call(WaveObserve {
                wave: wave.clone(),
                role: role.clone(),
                observation: spawned.clone(),
            })
            .await
            .unwrap();
            bridge.observe_wave_event(
                wave.clone(),
                WaveEvent::WorkerObserved {
                    role: role.clone(),
                    observation: spawned,
                },
            );
            sys.call(RoomJoin {
                room: RoomRef::Id { id: room.clone() },
                member: Some(Principal::Worker {
                    wave: wave.clone(),
                    role: role.clone(),
                }),
                handle: Handle::parse(role.as_str()).ok(),
            })
            .await
            .unwrap();
        }

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let bridge_runner = tokio::spawn({
            let bridge = bridge.clone();
            let harness = harness.clone();
            async move { bridge.run_until(harness, shutdown_rx).await }
        });
        let (wc_tx, wc_rx) = oneshot::channel();
        bridge
            .owner
            .send(OwnerMsg::WaitConnected { reply: wc_tx })
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), wc_rx)
            .await
            .unwrap()
            .unwrap();

        bridge.reconcile_live_workers().await;
        bridge.reconcile_live_workers().await;

        let spawned_live = Observation::Spawned {
            attempt: 1,
            thread: tid_live.clone(),
        };
        sys.call(WaveObserve {
            wave: wave.clone(),
            role: role_live.clone(),
            observation: spawned_live.clone(),
        })
        .await
        .unwrap();
        bridge.observe_wave_event(
            wave.clone(),
            WaveEvent::WorkerObserved {
                role: role_live.clone(),
                observation: spawned_live,
            },
        );
        sys.call(RoomJoin {
            room: RoomRef::Id { id: room.clone() },
            member: Some(Principal::Worker {
                wave: wave.clone(),
                role: role_live.clone(),
            }),
            handle: Handle::parse(role_live.as_str()).ok(),
        })
        .await
        .unwrap();
        bridge
            .on_thread_signal(protocol::Up::Thread {
                signal: protocol::ThreadSignal::Failed,
                thread_id: tid_live.to_string(),
                project_id: proj.to_string(),
                meta: None,
                error: Some("upstream timeout".into()),
                stop_reason: None,
                model: None,
                account: None,
                sequence: None,
                turn_id: None,
                request_id: None,
                input_accepted: None,
            })
            .await;
        bridge.reconcile_live_workers().await;

        let read_page = owner
            .call(Read::stream(
                StreamId::Room { room },
                Seq::ORIGIN,
                Some(100),
            ))
            .await
            .unwrap();
        let snap = owner.call(WaveView { wave: wave.clone() }).await.unwrap();
        for (label, role, expect_refused) in [
            ("short-fail", &role_short, false),
            ("long-fail", &role_long, false),
            ("refused-page", &role_refused, true),
            ("live-fail", &role_live, false),
        ] {
            let p = Principal::Worker {
                wave: wave.clone(),
                role: role.clone(),
            };
            let bodies: Vec<&str> = read_page
                .entries
                .iter()
                .filter(|e| e.by == p)
                .filter_map(|e| match &e.event {
                    Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                    _ => None,
                })
                .collect();
            assert_eq!(
                bodies,
                if expect_refused {
                    vec!["First reply", full_delta_body.as_str()]
                } else {
                    vec![full_delta_body.as_str()]
                },
                "{label}: earlier completed replies must publish in order even when final turn failed"
            );
            let terminal_ok =
                snap.workers
                    .iter()
                    .find(|(r, _, _)| r == role)
                    .is_some_and(|(_, _, phase)| {
                        if expect_refused {
                            phase.refusal().is_some()
                        } else {
                            phase.error().is_some()
                        }
                    });
            assert!(
                terminal_ok,
                "{label}: worker must report terminal failure or refusal for final turn"
            );
        }

        let _ = shutdown_tx.send(true);
        let _ = bridge_runner.await;
        server_task.abort();
    }

    #[tokio::test]
    async fn direct_post_during_second_turn_does_not_duplicate_when_first_turn_mirrors() {
        let bridge = BbBridge::with_data_dir(
            BridgeConfig {
                url: "ws://127.0.0.1:9/unused".into(),
                token: String::new(),
            },
            None,
        );
        let (harness, _frame_rx) = LoopbackHarness::new(bridge.clone());
        let _ = bridge.backend.set(Arc::new(harness.clone()));
        let sys = harness.client(Principal::System {
            part: SystemPart::WaveConductor,
        });
        let owner = harness.client(Principal::Operator {
            seat: SeatName::parse("owner").unwrap(),
        });
        let wave = WaveSlug::parse("direct-second-turn").unwrap();
        let proj = BbProjectId::parse("proj_direct_second").unwrap();
        let role_batch = RoleName::parse("batch-w").unwrap();
        let role_stream = RoleName::parse("stream-w").unwrap();
        let role_two_snap = RoleName::parse("two-snap-w").unwrap();
        let tid_batch = BbThreadId::parse("th_batch_w").unwrap();
        let tid_stream = BbThreadId::parse("th_stream_w").unwrap();
        let tid_two_snap = BbThreadId::parse("th_two_snap_w").unwrap();

        owner
            .call(WaveStart {
                spec: WaveSpec {
                    slug: wave.clone(),
                    project: proj.clone(),
                    goal: Body::parse(
                        "preserve room watermark until all outstanding turns check direct posts",
                    )
                    .unwrap(),
                    output_dir: None,
                    defaults: AgentSpec {
                        provider: ProviderId::parse("pi").unwrap(),
                        model: None,
                        account: None,
                        reasoning: None,
                        service_tier: None,
                        permission: PermissionMode::Full,
                        workspace: Workspace::ProjectDefault,
                    },
                    workers: [&role_batch, &role_stream, &role_two_snap]
                        .into_iter()
                        .map(|r| WorkerSpec {
                            role: r.clone(),
                            agent: None,
                            brief: Body::parse("work").unwrap(),
                            output_dir: None,
                            writes: Vec::new(),
                            return_schema: None,
                        })
                        .collect(),
                },
                idem: None,
                config_defaults: Default::default(),
            })
            .await
            .unwrap();

        let room = rex_wave_waves::wave_room(&wave, &proj);
        sys.call(RoomEnsure {
            room: RoomRef::Id { id: room.clone() },
            topic: None,
            origin: Some(RoomOrigin::Wave { wave: wave.clone() }),
        })
        .await
        .unwrap();

        for (role, tid) in [
            (&role_batch, &tid_batch),
            (&role_stream, &tid_stream),
            (&role_two_snap, &tid_two_snap),
        ] {
            let spawned = Observation::Spawned {
                attempt: 1,
                thread: tid.clone(),
            };
            sys.call(WaveObserve {
                wave: wave.clone(),
                role: role.clone(),
                observation: spawned.clone(),
            })
            .await
            .unwrap();
            bridge.observe_wave_event(
                wave.clone(),
                WaveEvent::WorkerObserved {
                    role: role.clone(),
                    observation: spawned,
                },
            );
            sys.call(RoomJoin {
                room: RoomRef::Id { id: room.clone() },
                member: Some(Principal::Worker {
                    wave: wave.clone(),
                    role: role.clone(),
                }),
                handle: Handle::parse(role.as_str()).ok(),
            })
            .await
            .unwrap();
        }

        let p_batch = Principal::Worker {
            wave: wave.clone(),
            role: role_batch.clone(),
        };
        let direct_batch = harness
            .client(p_batch.clone())
            .call(RoomPost {
                room: RoomRef::Id { id: room.clone() },
                body: Body::parse("already sent via CLI").unwrap(),
                re: None,
                after: None,
                labels: Vec::new(),
                task: None,
                idem: None,
                origin: rex_wave_api::room::PostOrigin::Direct,
            })
            .await
            .unwrap();
        let start2_batch = {
            let locked = harness.inner.lock().await;
            locked.entries[&StreamId::Room { room: room.clone() }]
                .iter()
                .find(|e| e.seq == direct_batch.seq)
                .unwrap()
                .at
                .0
        };
        let batch_rows = vec![
            serde_json::json!({ "seq": 1u64, "createdAt": start2_batch - 5, "type": "turn/started", "data": {} }),
            serde_json::json!({
                "seq": 2u64,
                "createdAt": start2_batch - 4,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "first" } }
            }),
            serde_json::json!({
                "seq": 3u64,
                "createdAt": start2_batch - 3,
                "type": "turn/completed",
                "data": { "status": "completed" }
            }),
            serde_json::json!({ "seq": 4u64, "createdAt": start2_batch, "type": "turn/started", "data": {} }),
            serde_json::json!({
                "seq": 5u64,
                "createdAt": start2_batch + 1,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "second" } }
            }),
            serde_json::json!({
                "seq": 6u64,
                "createdAt": start2_batch + 2,
                "type": "turn/completed",
                "data": { "status": "completed" }
            }),
        ];
        assert!(
            bridge
                .mirror_outstanding_turns_from_tail(&wave, &role_batch, &tid_batch, &batch_rows)
                .await
        );

        let p_stream = Principal::Worker {
            wave: wave.clone(),
            role: role_stream.clone(),
        };
        let direct_stream = harness
            .client(p_stream.clone())
            .call(RoomPost {
                room: RoomRef::Id { id: room.clone() },
                body: Body::parse("already sent via CLI").unwrap(),
                re: None,
                after: None,
                labels: Vec::new(),
                task: None,
                idem: None,
                origin: rex_wave_api::room::PostOrigin::Direct,
            })
            .await
            .unwrap();
        let start2_stream = {
            let locked = harness.inner.lock().await;
            locked.entries[&StreamId::Room { room: room.clone() }]
                .iter()
                .find(|e| e.seq == direct_stream.seq)
                .unwrap()
                .at
                .0
        };
        let stream_pass1 = vec![
            serde_json::json!({ "seq": 1u64, "createdAt": start2_stream - 5, "type": "turn/started", "data": {} }),
            serde_json::json!({
                "seq": 2u64,
                "createdAt": start2_stream - 4,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "first" } }
            }),
            serde_json::json!({
                "seq": 3u64,
                "createdAt": start2_stream - 3,
                "type": "turn/completed",
                "data": { "status": "completed" }
            }),
            serde_json::json!({ "seq": 4u64, "createdAt": start2_stream, "type": "turn/started", "data": {} }),
        ];
        assert!(
            bridge
                .mirror_outstanding_turns_from_tail(&wave, &role_stream, &tid_stream, &stream_pass1)
                .await
        );
        let mut stream_pass2 = stream_pass1;
        stream_pass2.push(serde_json::json!({
            "seq": 5u64,
            "createdAt": start2_stream + 1,
            "type": "item/completed",
            "data": { "item": "unused" }
        }));
        let _ = stream_pass2.pop();
        stream_pass2.push(serde_json::json!({
            "seq": 5u64,
            "createdAt": start2_stream + 1,
            "type": "item/completed",
            "data": { "item": { "type": "agentMessage", "text": "second" } }
        }));
        stream_pass2.push(serde_json::json!({
            "seq": 6u64,
            "createdAt": start2_stream + 2,
            "type": "turn/completed",
            "data": { "status": "completed" }
        }));
        assert!(
            bridge
                .mirror_outstanding_turns_from_tail(&wave, &role_stream, &tid_stream, &stream_pass2)
                .await
        );

        let p_two_snap = Principal::Worker {
            wave: wave.clone(),
            role: role_two_snap.clone(),
        };
        let direct_two_snap = harness
            .client(p_two_snap.clone())
            .call(RoomPost {
                room: RoomRef::Id { id: room.clone() },
                body: Body::parse("already sent via CLI").unwrap(),
                re: None,
                after: None,
                labels: Vec::new(),
                task: None,
                idem: None,
                origin: rex_wave_api::room::PostOrigin::Direct,
            })
            .await
            .unwrap();
        let start2_two_snap = {
            let locked = harness.inner.lock().await;
            locked.entries[&StreamId::Room { room: room.clone() }]
                .iter()
                .find(|e| e.seq == direct_two_snap.seq)
                .unwrap()
                .at
                .0
        };
        let two_snap_full = vec![
            serde_json::json!({ "seq": 1u64, "createdAt": start2_two_snap - 5, "type": "turn/started", "data": {} }),
            serde_json::json!({
                "seq": 2u64,
                "createdAt": start2_two_snap - 4,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "first" } }
            }),
            serde_json::json!({
                "seq": 3u64,
                "createdAt": start2_two_snap - 3,
                "type": "turn/completed",
                "data": { "status": "completed" }
            }),
            serde_json::json!({ "seq": 4u64, "createdAt": start2_two_snap, "type": "turn/started", "data": {} }),
            serde_json::json!({
                "seq": 5u64,
                "createdAt": start2_two_snap + 1,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "second" } }
            }),
            serde_json::json!({
                "seq": 6u64,
                "createdAt": start2_two_snap + 2,
                "type": "turn/completed",
                "data": { "status": "completed" }
            }),
        ];
        assert!(
            bridge
                .mirror_outstanding_turns_from_tail(
                    &wave,
                    &role_two_snap,
                    &tid_two_snap,
                    &two_snap_full[..3]
                )
                .await
        );
        assert!(
            bridge
                .mirror_outstanding_turns_from_tail(
                    &wave,
                    &role_two_snap,
                    &tid_two_snap,
                    &two_snap_full
                )
                .await
        );

        let locked = harness.inner.lock().await;
        let entries = &locked.entries[&StreamId::Room { room }];
        for (label, p) in [
            ("batch", &p_batch),
            ("stream", &p_stream),
            ("two-snap", &p_two_snap),
        ] {
            let bodies: Vec<&str> = entries
                .iter()
                .filter(|e| &e.by == p)
                .filter_map(|e| match &e.event {
                    Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                    _ => None,
                })
                .collect();
            assert_eq!(
                bodies,
                vec!["already sent via CLI", "first"],
                "{label}: turn 2 direct post must suppress turn 2 mirror even after turn 1 mirrors"
            );
        }
    }

    async fn run_bb_suppression_fault_matrix_case(scenario: &str) {
        let scenario_owned = scenario.to_owned();
        tokio::task::spawn_blocking(move || {
            std::thread::Builder::new()
                .name(format!("bb-fault-{scenario_owned}"))
                .stack_size(16 * 1024 * 1024)
                .spawn(move || {
                    let rt = tokio::runtime::Builder::new_multi_thread()
                        .worker_threads(2)
                        .thread_stack_size(16 * 1024 * 1024)
                        .enable_all()
                        .build()
                        .unwrap();
                    rt.block_on(run_bb_suppression_fault_matrix_case_inner(&scenario_owned));
                })
                .unwrap()
                .join()
                .unwrap();
        })
        .await
        .unwrap();
    }

    async fn run_bb_suppression_fault_matrix_case_inner(scenario: &str) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let token = "tok_bb_faults";
        let wave = WaveSlug::parse("bb-fault-inject").unwrap();
        let proj = BbProjectId::parse("proj_bb_fault").unwrap();
        let role_live = RoleName::parse("live-retry").unwrap();
        let role_cursor = RoleName::parse("cursor-unanch").unwrap();
        let role_same_idle = RoleName::parse("same-idle").unwrap();
        let role_cold = RoleName::parse("cold-hydrate").unwrap();
        let tid_live = BbThreadId::parse("th_live_retry").unwrap();
        let tid_cursor = if scenario == "r28_r30_long_id_restart" {
            BbThreadId::parse(format!("th_{}", "x".repeat(235))).unwrap()
        } else {
            BbThreadId::parse("th_cursor_unanch").unwrap()
        };
        let tid_same_idle = BbThreadId::parse("th_same_idle").unwrap();
        let tid_cold = BbThreadId::parse("th_cold_hydrate").unwrap();

        let live_rows = vec![
            serde_json::json!({ "seq": 1u64, "createdAt": 100u64, "type": "turn/started", "data": {} }),
            serde_json::json!({
                "seq": 2u64,
                "createdAt": 101u64,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "Earlier completed reply" } }
            }),
            serde_json::json!({
                "seq": 3u64,
                "createdAt": 102u64,
                "type": "turn/completed",
                "data": { "status": "completed" }
            }),
            serde_json::json!({ "seq": 4u64, "createdAt": 110u64, "type": "turn/started", "data": {} }),
            serde_json::json!({
                "seq": 5u64,
                "createdAt": 111u64,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "failed turn partial" } }
            }),
            serde_json::json!({
                "seq": 6u64,
                "createdAt": 112u64,
                "type": "turn/completed",
                "data": { "status": "completed" }
            }),
        ];
        let cold_rows = vec![
            serde_json::json!({ "seq": 1u64, "createdAt": 200u64, "type": "turn/started", "data": {} }),
            serde_json::json!({
                "seq": 2u64,
                "createdAt": 201u64,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "Suppressed cold draft" } }
            }),
            serde_json::json!({
                "seq": 3u64,
                "createdAt": 202u64,
                "type": "turn/completed",
                "data": { "status": "completed" }
            }),
            serde_json::json!({ "seq": 4u64, "createdAt": 210u64, "type": "turn/started", "data": {} }),
            serde_json::json!({
                "seq": 5u64,
                "createdAt": 211u64,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "Clean cold reply" } }
            }),
            serde_json::json!({
                "seq": 6u64,
                "createdAt": 212u64,
                "type": "turn/completed",
                "data": { "status": "completed" }
            }),
        ];

        let server_rows: Arc<std::sync::Mutex<HashMap<String, Vec<serde_json::Value>>>> =
            Arc::new(std::sync::Mutex::new(HashMap::new()));
        let fail_events_page_once = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fail_backscan = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fail_backscan_srv = fail_backscan.clone();
        let first_rpc = Arc::new(tokio::sync::Notify::new());
        let server_first_rpc = first_rpc.clone();
        let server_rows_srv = server_rows.clone();
        let fail_ep_srv = fail_events_page_once.clone();
        let server_task = tokio::spawn(async move {
            loop {
                let Ok((tcp, _)) = listener.accept().await else {
                    break;
                };
                let ws = ws::WsConn::accept(tcp, token).await.unwrap();
                let (mut ws_reader, mut ws_writer) = ws.into_split();
                let hello = protocol::Up::Hello {
                    plugin_version: "0.1.0".into(),
                    sdk_version: "0.6.132".into(),
                };
                let _ = ws_writer
                    .send_text(&serde_json::to_string(&hello).unwrap())
                    .await;
                while let Ok(Some(ws::WsInbound::Text(raw))) = ws_reader.recv().await {
                    let Ok(down) = serde_json::from_str::<protocol::Down>(&raw) else {
                        continue;
                    };
                    if let protocol::Down::EventsPage {
                        req_id,
                        thread_id,
                        after_seq,
                        before_seq,
                        limit,
                        order,
                    } = down
                    {
                        server_first_rpc.notify_one();
                        if fail_ep_srv.swap(false, std::sync::atomic::Ordering::SeqCst)
                            || (before_seq.is_some()
                                && fail_backscan_srv
                                    .swap(false, std::sync::atomic::Ordering::SeqCst))
                        {
                            let err_reply = protocol::Up::Result {
                                req_id,
                                ok: false,
                                value: serde_json::json!("transient RPC error"),
                            };
                            let _ = ws_writer
                                .send_text(&serde_json::to_string(&err_reply).unwrap())
                                .await;
                            continue;
                        }
                        let src = server_rows_srv
                            .lock()
                            .unwrap()
                            .get(&thread_id)
                            .cloned()
                            .unwrap_or_default();
                        let mut rows: Vec<serde_json::Value> = src
                            .into_iter()
                            .filter(|r| {
                                let s = r["seq"].as_u64().unwrap_or(0);
                                after_seq.is_none_or(|a| s > a) && before_seq.is_none_or(|b| s < b)
                            })
                            .collect();
                        if matches!(order, Some(protocol::EventsOrder::Desc)) {
                            rows.reverse();
                        }
                        rows.truncate(limit as usize);
                        let reply = protocol::Up::Result {
                            req_id,
                            ok: true,
                            value: serde_json::Value::Array(rows),
                        };
                        let _ = ws_writer
                            .send_text(&serde_json::to_string(&reply).unwrap())
                            .await;
                    }
                }
            }
        });

        let bridge = BbBridge::with_data_dir(
            BridgeConfig {
                url: format!("ws://{addr}/bridge"),
                token: token.into(),
            },
            None,
        );
        let (harness, _frame_rx) = LoopbackHarness::new(bridge.clone());
        let sys = harness.client(Principal::System {
            part: SystemPart::WaveConductor,
        });
        let owner = harness.client(Principal::Operator {
            seat: SeatName::parse("owner").unwrap(),
        });

        owner
            .call(WaveStart {
                spec: WaveSpec {
                    slug: wave.clone(),
                    project: proj.clone(),
                    goal: Body::parse("survive suppression write and hydration read failures")
                        .unwrap(),
                    output_dir: None,
                    defaults: AgentSpec {
                        provider: ProviderId::parse(if scenario.starts_with("r28_x_cross_stale") {
                            "antigravity"
                        } else {
                            "pi"
                        })
                        .unwrap(),
                        model: None,
                        account: None,
                        reasoning: None,
                        service_tier: None,
                        permission: PermissionMode::Full,
                        workspace: Workspace::ProjectDefault,
                    },
                    workers: [&role_live, &role_cursor, &role_same_idle, &role_cold]
                        .into_iter()
                        .map(|r| WorkerSpec {
                            role: r.clone(),
                            agent: None,
                            brief: Body::parse("work").unwrap(),
                            output_dir: None,
                            writes: Vec::new(),
                            return_schema: None,
                        })
                        .collect(),
                },
                idem: None,
                config_defaults: Default::default(),
            })
            .await
            .unwrap();

        let room = rex_wave_waves::wave_room(&wave, &proj);
        sys.call(RoomEnsure {
            room: RoomRef::Id { id: room.clone() },
            topic: None,
            origin: Some(RoomOrigin::Wave { wave: wave.clone() }),
        })
        .await
        .unwrap();

        if scenario == "r28_x_pre_spawn" {
            sys.call(WaveObserve {
                wave: wave.clone(),
                role: role_cursor.clone(),
                observation: Observation::turns_suppressed(
                    tid_cursor.clone(),
                    vec!["s1".into(), "e3".into()],
                ),
            })
            .await
            .unwrap();
        }
        let t3_current = BbThreadId::parse("t3:actual_current").unwrap();
        for (role, tid) in [
            (&role_live, &tid_live),
            (
                &role_cursor,
                if scenario.starts_with("r28_x_cross_stale") {
                    &t3_current
                } else {
                    &tid_cursor
                },
            ),
            (&role_same_idle, &tid_same_idle),
            (&role_cold, &tid_cold),
        ] {
            let spawned = Observation::Spawned {
                attempt: 1,
                thread: tid.clone(),
            };
            sys.call(WaveObserve {
                wave: wave.clone(),
                role: role.clone(),
                observation: spawned.clone(),
            })
            .await
            .unwrap();
            bridge.observe_wave_event(
                wave.clone(),
                WaveEvent::WorkerObserved {
                    role: role.clone(),
                    observation: spawned,
                },
            );
            sys.call(RoomJoin {
                room: RoomRef::Id { id: room.clone() },
                member: Some(Principal::Worker {
                    wave: wave.clone(),
                    role: role.clone(),
                }),
                handle: Handle::parse(role.as_str()).ok(),
            })
            .await
            .unwrap();
        }

        sys.call(WaveObserve {
            wave: wave.clone(),
            role: role_cold.clone(),
            observation: Observation::turns_suppressed(
                tid_cold.clone(),
                vec!["s1".into(), "e3".into()],
            ),
        })
        .await
        .unwrap();

        if scenario == "r28_x_pre_spawn_control" {
            sys.call(WaveObserve {
                wave: wave.clone(),
                role: role_cursor.clone(),
                observation: Observation::turns_suppressed(
                    tid_cursor.clone(),
                    vec!["s1".into(), "e3".into()],
                ),
            })
            .await
            .unwrap();
        }

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let bridge_runner = tokio::spawn({
            let bridge = bridge.clone();
            let harness = harness.clone();
            async move { bridge.run_until(harness, shutdown_rx).await }
        });
        let (wc_tx, wc_rx) = oneshot::channel();
        bridge
            .owner
            .send(OwnerMsg::WaitConnected { reply: wc_tx })
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), wc_rx)
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), first_rpc.notified())
            .await
            .unwrap();
        bridge.flush_signal_queue().await;

        if scenario.starts_with("r28_") {
            let t = tid_cursor.clone();
            let failed = |msg: &str| protocol::Up::Thread {
                signal: protocol::ThreadSignal::Failed,
                thread_id: t.to_string(),
                project_id: proj.to_string(),
                meta: None,
                error: Some(msg.to_owned()),
                stop_reason: None,
                model: None,
                account: None,
                sequence: None,
                turn_id: None,
                request_id: None,
                input_accepted: None,
            };
            let idle = || protocol::Up::Thread {
                signal: protocol::ThreadSignal::Idle,
                thread_id: t.to_string(),
                project_id: proj.to_string(),
                meta: None,
                error: None,
                stop_reason: None,
                model: None,
                account: None,
                sequence: None,
                turn_id: None,
                request_id: None,
                input_accepted: None,
            };
            let publish_raw = |rows: &[serde_json::Value]| {
                server_rows
                    .lock()
                    .unwrap()
                    .insert(t.to_string(), rows.to_vec());
            };
            let mut live_rows = live_rows.clone();
            let mut prelude = Vec::new();
            if scenario == "r28_r30_legacy_double_start" {
                let mut client_start = live_rows[0].clone();
                client_start["type"] = serde_json::json!("client/turn/start");
                for row in &mut live_rows {
                    row["seq"] = serde_json::json!(row["seq"].as_u64().unwrap() + 1);
                }
                live_rows.insert(0, client_start);
                let worker = harness.client(Principal::Worker {
                    wave: wave.clone(),
                    role: role_cursor.clone(),
                });
                worker
                    .call(RoomPost {
                        room: RoomRef::Id { id: room.clone() },
                        body: Body::parse("Earlier completed reply").unwrap(),
                        re: None,
                        after: None,
                        labels: Vec::new(),
                        task: None,
                        idem: Some(
                            rex_wave_waves::mirror_idem_key(&wave, &role_cursor, &t, "s2").unwrap(),
                        ),
                        origin: rex_wave_api::room::PostOrigin::Direct,
                    })
                    .await
                    .unwrap();
                publish_raw(&live_rows[..4]);
                bridge.reconcile_live_workers().await;
                let page = owner
                    .call(Read::stream(
                        StreamId::Room { room },
                        Seq::ORIGIN,
                        Some(100),
                    ))
                    .await
                    .unwrap();
                let bodies: Vec<_> = page
                    .entries
                    .iter()
                    .filter_map(|e| match &e.event {
                        Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                        _ => None,
                    })
                    .collect();
                assert_eq!(bodies, vec!["Earlier completed reply"], "{scenario}");
                let _ = shutdown_tx.send(true);
                let _ = bridge_runner.await;
                server_task.abort();
                return;
            }
            if scenario == "r28_r30_empty_restart" {
                live_rows[1]["data"]["item"]["type"] = serde_json::json!("reasoning");
            }
            if scenario == "r28_probe_historical_restart" {
                prelude = live_rows[..3].to_vec();
                prelude[1]["data"]["item"]["text"] = serde_json::json!("older failed turn");
                publish_raw(&prelude);
                bridge.on_thread_signal(failed("older failed turn")).await;
                for row in &mut live_rows {
                    row["seq"] = serde_json::json!(row["seq"].as_u64().unwrap() + 3);
                    row["createdAt"] = serde_json::json!(row["createdAt"].as_u64().unwrap() + 10);
                }
            }
            let publish = |rows: &[serde_json::Value]| {
                let mut joined = prelude.clone();
                joined.extend_from_slice(rows);
                publish_raw(&joined);
            };
            let active = || {
                let mut up = idle();
                if let protocol::Up::Thread { ref mut signal, .. } = up {
                    *signal = protocol::ThreadSignal::Active;
                }
                up
            };
            let mut three = live_rows.clone();
            for (i, src_row) in live_rows[..3].iter().enumerate() {
                let mut row = src_row.clone();
                row["seq"] = serde_json::json!(prelude.len() + 7 + i);
                row["createdAt"] =
                    serde_json::json!(120 + i + if prelude.is_empty() { 0 } else { 10 });
                if i == 1 {
                    row["data"]["item"]["text"] = serde_json::json!("third reply");
                    row["data"]["item"]["type"] = serde_json::json!("agentMessage");
                }
                three.push(row);
            }
            if !matches!(
                scenario,
                "r28_probe_single_active"
                    | "r28_probe_first_restart"
                    | "r28_r30_anchor_write_restart"
            ) {
                publish(&live_rows[..3]);
                bridge.reconcile_live_workers().await;
            }
            if scenario != "r28_successful_stale_read"
                && !scenario.starts_with("r28_review_active_crash")
                && !scenario.starts_with("r28_review_open_")
            {
                publish(&live_rows);
            }
            let fail_page =
                || fail_events_page_once.store(true, std::sync::atomic::Ordering::SeqCst);
            if matches!(
                scenario,
                "r28_probe_single_active" | "r28_probe_first_restart"
            ) {
                for row in &mut three[3..] {
                    row["seq"] = serde_json::json!(row["seq"].as_u64().unwrap() - 3);
                }
                three.drain(..3);
                publish(&[]);
            }
            match scenario {
                "r28_probe_single_active" => {
                    fail_page();
                    bridge.on_thread_signal(failed("first failed")).await;
                    bridge.on_thread_signal(active()).await;
                    publish(&three);
                    bridge.on_thread_signal(idle()).await;
                }
                "r28_r30_duplicate_rpc_error" => {
                    publish(&live_rows[..5]);
                    bridge.on_thread_signal(failed("turn.failed")).await;
                    publish(&live_rows);
                    fail_page();
                    bridge.on_thread_signal(failed("thread.failed")).await;
                    bridge.on_thread_signal(active()).await;
                    publish(&three);
                    bridge.on_thread_signal(idle()).await;
                }
                "r28_r30_reconcile_between" => {
                    bridge.on_thread_signal(failed("second turn failed")).await;
                    bridge.on_thread_signal(active()).await;
                    bridge.reconcile_live_workers().await;
                    bridge.on_thread_signal(failed("third turn failed")).await;
                    publish(&three);
                    bridge.on_thread_signal(idle()).await;
                }
                "r28_r31_failed_resolution" | "r28_r31_failed_resolution_control" => {
                    fail_page();
                    bridge.on_thread_signal(failed("second turn failed")).await;
                    bridge.on_thread_signal(active()).await;
                    if scenario == "r28_r31_failed_resolution" {
                        harness.inner.lock().await.fail_next_turns_suppressed = 2;
                    }
                    bridge.on_thread_signal(failed("third turn failed")).await;
                    assert_eq!(harness.inner.lock().await.fail_next_turns_suppressed, 0);
                    publish(&three);
                    bridge.on_thread_signal(idle()).await;
                }
                "r28_r31_extended_anchor" | "r28_r31_extended_anchor_control" => {
                    let mut start = live_rows[3].clone();
                    start["type"] = serde_json::json!("client/turn/start");
                    let mut rows = live_rows[..3].to_vec();
                    rows.push(start);
                    publish(&rows);
                    bridge.on_thread_signal(failed("second turn failed")).await;
                    bridge.on_thread_signal(active()).await;
                    for mut row in three[3..].iter().cloned() {
                        row["seq"] = serde_json::json!(row["seq"].as_u64().unwrap() + 1);
                        rows.push(row);
                    }
                    publish(&rows[..7]);
                    if scenario == "r28_r31_extended_anchor" {
                        bridge.reconcile_live_workers().await;
                    }
                    fail_page();
                    bridge.on_thread_signal(failed("third turn failed")).await;
                    publish(&rows);
                    bridge.on_thread_signal(idle()).await;
                }
                "r28_r31_idle_restart_control" => {
                    bridge.on_thread_signal(failed("second turn failed")).await;
                    bridge.on_thread_signal(idle()).await;
                    fail_page();
                    bridge.on_thread_signal(failed("third turn failed")).await;
                    publish(&three);
                    bridge.on_thread_signal(idle()).await;
                }
                "r28_r31_ticket_resolve_between" | "r28_r31_ticket_resolve_between_control" => {
                    fail_page();
                    bridge.on_thread_signal(failed("second turn failed")).await;
                    bridge.on_thread_signal(active()).await;
                    if scenario == "r28_r31_ticket_resolve_between" {
                        bridge.reconcile_live_workers().await;
                    }
                    fail_page();
                    bridge.on_thread_signal(failed("third turn failed")).await;
                    publish(&three);
                    bridge.on_thread_signal(idle()).await;
                }
                "r28_r31_partial_backscan" | "r28_r31_partial_backscan_control" => {
                    bridge.on_thread_signal(failed("second turn failed")).await;
                    let mut rows = live_rows.clone();
                    for seq in 7u64..=208 {
                        rows.push(serde_json::json!({
                            "seq": seq,
                            "createdAt": seq + 120,
                            "type": "thread/contextWindowUsage/updated",
                            "data": {}
                        }));
                    }
                    for (i, row) in three[6..].iter().enumerate() {
                        let mut row = row.clone();
                        row["seq"] = serde_json::json!(209 + i);
                        row["createdAt"] = serde_json::json!(329 + i);
                        rows.push(row);
                    }
                    publish(&rows);
                    fail_backscan.store(
                        scenario == "r28_r31_partial_backscan",
                        std::sync::atomic::Ordering::SeqCst,
                    );
                    bridge.on_thread_signal(failed("third turn failed")).await;
                    assert!(!fail_backscan.load(std::sync::atomic::Ordering::SeqCst));
                    bridge.on_thread_signal(idle()).await;
                }
                "r28_x_meta"
                | "r28_x_meta_control"
                | "r28_x_meta_no_turn"
                | "r28_x_meta_no_turn_duplicate"
                | "r28_x_meta_no_turn_duplicate_rpc_err"
                | "r28_x_meta_no_turn_flush"
                | "r28_x_meta_no_turn_flush_restart" => {
                    if scenario.contains("_flush") {
                        harness.inner.lock().await.fail_next_spawned_observe = 1;
                    }
                    bridge.on_thread_signal(failed("second failed")).await;
                    let mut rows = if scenario.starts_with("r28_x_meta_no_turn") {
                        live_rows.clone()
                    } else {
                        three.clone()
                    };
                    let meta_start = if scenario.starts_with("r28_x_meta_no_turn") {
                        7u64
                    } else {
                        10u64
                    };
                    for seq in meta_start..=220 {
                        rows.push(serde_json::json!({
                            "seq": seq,
                            "createdAt": seq + 200,
                            "type": "thread/contextWindowUsage/updated",
                            "data": {}
                        }));
                    }
                    publish(&rows);
                    fail_backscan.store(
                        !scenario.ends_with("control"),
                        std::sync::atomic::Ordering::SeqCst,
                    );
                    if scenario.contains("_flush") {
                        harness.inner.lock().await.fail_next_turns_suppressed = 2;
                    }
                    bridge.on_thread_signal(failed("third failed")).await;
                    assert!(!fail_backscan.load(std::sync::atomic::Ordering::SeqCst));
                    if scenario.contains("_flush") {
                        assert_eq!(harness.inner.lock().await.fail_next_turns_suppressed, 0);
                    }
                    if scenario == "r28_x_meta_no_turn_duplicate" {
                        fail_backscan.store(true, std::sync::atomic::Ordering::SeqCst);
                        bridge.on_thread_signal(failed("third failed")).await;
                        assert!(!fail_backscan.load(std::sync::atomic::Ordering::SeqCst));
                    } else if scenario == "r28_x_meta_no_turn_duplicate_rpc_err" {
                        fail_page();
                        bridge.on_thread_signal(failed("third failed")).await;
                        assert!(!fail_events_page_once.load(std::sync::atomic::Ordering::SeqCst));
                    }
                    if scenario.starts_with("r28_x_meta_no_turn") {
                        for (i, row) in three[6..].iter().enumerate() {
                            let mut row = row.clone();
                            row["seq"] = serde_json::json!(221 + i);
                            row["createdAt"] = serde_json::json!(421 + i);
                            if i == 1 {
                                row["data"]["item"]["text"] =
                                    serde_json::json!("clean fourth reply");
                            }
                            rows.push(row);
                        }
                        publish(&rows);
                    }
                    if scenario == "r28_x_meta_no_turn_flush_restart" {
                        let _ = shutdown_tx.send(true);
                        let _ = bridge_runner.await;
                        let cold = BbBridge::with_data_dir(
                            BridgeConfig {
                                url: format!("ws://{addr}/bridge"),
                                token: token.into(),
                            },
                            None,
                        );
                        let fresh = LoopbackHarness {
                            bridge: cold.clone(),
                            ..harness.clone()
                        };
                        let history = harness.inner.lock().await.entries
                            [&StreamId::Wave { wave: wave.clone() }]
                            .clone();
                        for env in history {
                            if let Event::Wave(ev) = env.event {
                                cold.observe_wave_event(wave.clone(), ev);
                            }
                        }
                        let (stop, go) = watch::channel(false);
                        let (tx, rx) = oneshot::channel();
                        cold.owner
                            .send(OwnerMsg::WaitConnected { reply: tx })
                            .unwrap();
                        let running = tokio::spawn(cold.clone().run_until(fresh, go));
                        tokio::time::timeout(Duration::from_secs(5), rx)
                            .await
                            .unwrap()
                            .unwrap();
                        cold.on_thread_signal(idle()).await;
                        let _ = stop.send(true);
                        let _ = running.await;
                        server_task.abort();
                        let page = owner
                            .call(Read::stream(
                                StreamId::Room { room },
                                Seq::ORIGIN,
                                Some(100),
                            ))
                            .await
                            .unwrap();
                        let bodies = page
                            .entries
                            .iter()
                            .filter_map(|e| match &e.event {
                                Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                                _ => None,
                            })
                            .collect::<Vec<_>>();
                        assert_eq!(
                            bodies,
                            vec!["Earlier completed reply", "clean fourth reply"],
                            "{scenario}"
                        );
                        return;
                    }
                    bridge.on_thread_signal(idle()).await;
                }
                "r28_x_prev"
                | "r28_x_prev_control"
                | "r28_x_prev_flush"
                | "r28_x_prev_flush_restart" => {
                    if scenario.contains("_flush") {
                        harness.inner.lock().await.fail_next_spawned_observe = 1;
                    }
                    publish(&live_rows[..3]);
                    fail_page();
                    bridge.on_thread_signal(failed("second failed")).await;
                    bridge.on_thread_signal(active()).await;
                    let mut rows = three.clone();
                    for seq in 10..=222 {
                        rows.push(serde_json::json!({
                            "seq": seq,
                            "createdAt": seq + 200,
                            "type": if seq == 10 { "turn/started" } else { "item/started" },
                            "data": {}
                        }));
                    }
                    let mut text = three[7].clone();
                    text["seq"] = serde_json::json!(223);
                    text["createdAt"] = serde_json::json!(423);
                    text["data"]["item"]["text"] = serde_json::json!("fourth partial");
                    rows.push(text);
                    publish(&rows);
                    fail_backscan.store(true, std::sync::atomic::Ordering::SeqCst);
                    if scenario.contains("_flush") {
                        harness.inner.lock().await.fail_next_turns_suppressed = 2;
                    } else if !scenario.ends_with("control") {
                        harness.inner.lock().await.fail_next_spawned_observe = 1;
                    }
                    bridge.on_thread_signal(failed("fourth failed")).await;
                    assert_eq!(harness.inner.lock().await.fail_next_turns_suppressed, 0);
                    assert!(!fail_backscan.load(std::sync::atomic::Ordering::SeqCst));
                    assert_eq!(harness.inner.lock().await.fail_next_spawned_observe, 0);
                    let mut end = three[8].clone();
                    end["seq"] = serde_json::json!(224);
                    end["createdAt"] = serde_json::json!(424);
                    rows.push(end);
                    publish(&rows);
                    if scenario == "r28_x_prev_flush_restart" {
                        let _ = shutdown_tx.send(true);
                        let _ = bridge_runner.await;
                        let cold = BbBridge::with_data_dir(
                            BridgeConfig {
                                url: format!("ws://{addr}/bridge"),
                                token: token.into(),
                            },
                            None,
                        );
                        let fresh = LoopbackHarness {
                            bridge: cold.clone(),
                            ..harness.clone()
                        };
                        let history = harness.inner.lock().await.entries
                            [&StreamId::Wave { wave: wave.clone() }]
                            .clone();
                        for env in history {
                            if let Event::Wave(ev) = env.event {
                                cold.observe_wave_event(wave.clone(), ev);
                            }
                        }
                        let (stop, go) = watch::channel(false);
                        let (tx, rx) = oneshot::channel();
                        cold.owner
                            .send(OwnerMsg::WaitConnected { reply: tx })
                            .unwrap();
                        let running = tokio::spawn(cold.clone().run_until(fresh, go));
                        tokio::time::timeout(Duration::from_secs(5), rx)
                            .await
                            .unwrap()
                            .unwrap();
                        cold.on_thread_signal(idle()).await;
                        let _ = stop.send(true);
                        let _ = running.await;
                        server_task.abort();
                        let page = owner
                            .call(Read::stream(
                                StreamId::Room { room },
                                Seq::ORIGIN,
                                Some(100),
                            ))
                            .await
                            .unwrap();
                        let bodies = page
                            .entries
                            .iter()
                            .filter_map(|e| match &e.event {
                                Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                                _ => None,
                            })
                            .collect::<Vec<_>>();
                        assert_eq!(
                            bodies,
                            vec!["Earlier completed reply", "third reply"],
                            "{scenario}"
                        );
                        return;
                    }
                    bridge.on_thread_signal(idle()).await;
                }
                "r28_x_dirty_hydration" | "r28_x_dirty_hydration_control" => {
                    let error = Activity::Errored {
                        error: "duplicate failure".into(),
                    };
                    let old_key = if scenario.ends_with("control") {
                        "ft:1:3:0:220"
                    } else {
                        "ft:1:3"
                    };
                    let old_ticket = vec![
                        old_key.into(),
                        format_bb_failure_outcome_key("t1", &error).unwrap(),
                    ];
                    sys.call(WaveObserve {
                        wave: wave.clone(),
                        role: role_cursor.clone(),
                        observation: Observation::activity_with_bounds(
                            error.clone(),
                            t.clone(),
                            Some(3),
                            old_ticket,
                        ),
                    })
                    .await
                    .unwrap();
                    let make_cold = || async {
                        let cold = BbBridge::with_data_dir(
                            BridgeConfig {
                                url: format!("ws://{addr}/bridge"),
                                token: token.into(),
                            },
                            None,
                        );
                        let fresh = LoopbackHarness {
                            bridge: cold.clone(),
                            ..harness.clone()
                        };
                        assert!(cold.backend.set(Arc::new(fresh)).is_ok());
                        for env in harness.inner.lock().await.entries
                            [&StreamId::Wave { wave: wave.clone() }]
                            .clone()
                        {
                            if let Event::Wave(ev) = env.event {
                                cold.observe_wave_event(wave.clone(), ev);
                            }
                        }
                        cold
                    };
                    let cold = make_cold().await;
                    let metadata = (4u64..=220)
                        .map(|i| {
                            serde_json::json!({
                                "seq": i,
                                "createdAt": 200 + i,
                                "type": "thread/contextWindowUsage/updated",
                                "data": {}
                            })
                        })
                        .collect::<Vec<_>>();
                    harness.inner.lock().await.fail_next_spawned_observe = 1;
                    cold.handle_terminal_failure_signal(
                        (wave.clone(), role_cursor.clone(), 1, t.clone()),
                        error,
                        None,
                        Ok((metadata[17..].to_vec(), true)),
                        (None, None),
                        false,
                    )
                    .await;
                    let get = |b: Arc<BbBridge>| {
                        let (tx, rx) = oneshot::channel();
                        b.owner
                            .send(OwnerMsg::PendingUnsavedSuppressions {
                                wave: wave.clone(),
                                role: role_cursor.clone(),
                                thread: t.clone(),
                                reply: tx,
                            })
                            .unwrap();
                        rx
                    };
                    let dirty = get(cold.clone()).await.unwrap();
                    assert!(!dirty.hydrated);
                    assert_eq!(dirty.open_tickets[0].max_first_seq, Some(220));
                    assert_eq!(
                        dirty.open_tickets[0].saved_in_journal,
                        scenario.ends_with("control")
                    );
                    let flushed = cold
                        .flush_and_hydrate_bb_suppressions(&wave, &role_cursor, &t)
                        .await
                        .unwrap();
                    assert_eq!(flushed.open_tickets[0].max_first_seq, Some(220));
                    let restarted = make_cold().await;
                    let mut durable = restarted
                        .flush_and_hydrate_bb_suppressions(&wave, &role_cursor, &t)
                        .await
                        .unwrap();
                    let mut rows = live_rows[..3].to_vec();
                    rows.extend(metadata);
                    for (i, src) in live_rows[..3].iter().enumerate() {
                        let mut row = src.clone();
                        row["seq"] = serde_json::json!(221 + i);
                        row["createdAt"] = serde_json::json!(421 + i);
                        if i == 1 {
                            row["data"]["item"]["text"] =
                                serde_json::json!("clean reply after metadata");
                        }
                        rows.push(row);
                    }
                    let replayed_bound = durable.open_tickets[0].max_first_seq;
                    assert!(
                        restarted
                            .resolve_unanchored_failures_in_rows(
                                &wave,
                                &role_cursor,
                                &t,
                                &rows,
                                &mut durable
                            )
                            .await
                            .is_some()
                    );
                    assert!(
                        restarted
                            .mirror_outstanding_turns_from_tail(&wave, &role_cursor, &t, &rows)
                            .await
                    );
                    let _ = shutdown_tx.send(true);
                    let _ = bridge_runner.await;
                    server_task.abort();
                    let page = owner
                        .call(Read::stream(
                            StreamId::Room { room },
                            Seq::ORIGIN,
                            Some(100),
                        ))
                        .await
                        .unwrap();
                    let posts = page
                        .entries
                        .iter()
                        .filter_map(|e| match &e.event {
                            Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                            _ => None,
                        })
                        .collect::<Vec<_>>();
                    assert!(
                        posts.contains(&"clean reply after metadata"),
                        "before flush {:?}, after restart {:?}, posts {posts:?}",
                        dirty.open_tickets[0].max_first_seq,
                        replayed_bound
                    );
                    return;
                }
                "r28_x_pre_spawn" | "r28_x_pre_spawn_control" => {
                    let log = harness.inner.lock().await.entries
                        [&StreamId::Wave { wave: wave.clone() }]
                        .clone();
                    let suppressed = log
                        .iter()
                        .position(|e| {
                            matches!(
                                &e.event,
                                Event::Wave(WaveEvent::WorkerObserved {
                                    role,
                                    observation: Observation::TurnsSuppressed {
                                        thread,
                                        keys,
                                        ..
                                    }
                                }) if role == &role_cursor
                                    && thread == &tid_cursor
                                    && keys == &vec!["s1".to_string(), "e3".to_string()]
                            )
                        })
                        .unwrap();
                    let spawned = log
                        .iter()
                        .position(|e| {
                            matches!(
                                &e.event,
                                Event::Wave(WaveEvent::WorkerObserved {
                                    role,
                                    observation: Observation::Spawned { thread, .. }
                                }) if role == &role_cursor && thread == &tid_cursor
                            )
                        })
                        .unwrap();
                    assert_eq!(suppressed < spawned, !scenario.ends_with("control"));
                    let _ = shutdown_tx.send(true);
                    let _ = bridge_runner.await;
                    server_task.abort();
                    let page = owner
                        .call(Read::stream(
                            StreamId::Room { room },
                            Seq::ORIGIN,
                            Some(100),
                        ))
                        .await
                        .unwrap();
                    let posts = page
                        .entries
                        .iter()
                        .filter_map(|e| match &e.event {
                            Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                            _ => None,
                        })
                        .collect::<Vec<_>>();
                    assert!(
                        posts.is_empty(),
                        "pre-Spawned suppression keys are durable but BB mirrored {posts:?}"
                    );
                    return;
                }
                "r28_x_cross_stale_active"
                | "r28_x_cross_stale_active_control"
                | "r28_x_cross_stale_archive_fault"
                | "r28_x_cross_stale_archive_control" => {
                    sys.call(WaveObserve {
                        wave: wave.clone(),
                        role: role_cursor.clone(),
                        observation: Observation::activity_with_bounds(
                            Activity::Idle,
                            t3_current.clone(),
                            None,
                            vec![],
                        ),
                    })
                    .await
                    .unwrap();
                    if scenario != "r28_x_cross_stale_active_control" {
                        assert!(
                            bridge
                                .try_wave_observe(
                                    wave.clone(),
                                    role_cursor.clone(),
                                    Observation::Spawned {
                                        attempt: 1,
                                        thread: tid_cursor.clone(),
                                    },
                                )
                                .await
                        );
                    }
                    let before = owner.call(WaveView { wave: wave.clone() }).await.unwrap();
                    assert!(before.workers.iter().any(|(r, _, ph)| {
                        r == &role_cursor
                            && matches!(
                                ph,
                                WorkerPhase::Live {
                                    thread,
                                    activity: Activity::Idle
                                } if thread == &t3_current
                            )
                    }));
                    if scenario.starts_with("r28_x_cross_stale_active") {
                        let mut stale_active = active();
                        if let protocol::Up::Thread { ref mut meta, .. } = stale_active {
                            *meta = Some(protocol::WaveMeta {
                                wave_id: wave.to_string(),
                                role: role_cursor.to_string(),
                                attempt: 1,
                                room_id: String::new(),
                                run_stamp: None,
                                output_dir: None,
                                writes: Vec::new(),
                                account: None,
                            });
                        }
                        bridge.on_thread_signal(stale_active).await;
                    } else {
                        if scenario.ends_with("fault") {
                            harness.inner.lock().await.fail_next_wave_views = 1;
                        }
                        let mut archived = idle();
                        if let protocol::Up::Thread {
                            ref mut signal,
                            ref mut meta,
                            ..
                        } = archived
                        {
                            *signal = protocol::ThreadSignal::Archived;
                            *meta = Some(protocol::WaveMeta {
                                wave_id: wave.to_string(),
                                role: role_cursor.to_string(),
                                attempt: 1,
                                room_id: String::new(),
                                run_stamp: None,
                                output_dir: None,
                                writes: Vec::new(),
                                account: None,
                            });
                        }
                        bridge.on_thread_signal(archived).await;
                        bridge.reconcile_live_workers().await;
                        assert_eq!(harness.inner.lock().await.fail_next_wave_views, 0);
                    }
                    let after = owner.call(WaveView { wave: wave.clone() }).await.unwrap();
                    let phase = &after
                        .workers
                        .iter()
                        .find(|(r, _, _)| r == &role_cursor)
                        .unwrap()
                        .2;
                    assert!(
                        matches!(
                            phase,
                            WorkerPhase::Live {
                                thread,
                                activity: Activity::Idle
                            } if thread == &t3_current
                        ),
                        "{scenario} expected Live T3 Idle, got {phase:?}"
                    );
                    let _ = shutdown_tx.send(true);
                    let _ = bridge_runner.await;
                    server_task.abort();
                    return;
                }
                "r28_x_live_archive_fault" => {
                    harness.inner.lock().await.fail_next_wave_views = 1;
                    let mut archived = idle();
                    if let protocol::Up::Thread { ref mut signal, .. } = archived {
                        *signal = protocol::ThreadSignal::Archived;
                    }
                    bridge.on_thread_signal(archived).await;
                    assert_eq!(harness.inner.lock().await.fail_next_wave_views, 0);
                    let mid = owner.call(WaveView { wave: wave.clone() }).await.unwrap();
                    assert!(mid.workers.iter().any(|(r, _, ph)| {
                        r == &role_cursor
                            && matches!(ph, WorkerPhase::Live { thread, .. } if thread == &tid_cursor)
                    }));
                    bridge.reconcile_live_workers().await;
                    let after = owner.call(WaveView { wave: wave.clone() }).await.unwrap();
                    assert!(after.workers.iter().any(|(r, _, ph)| {
                        r == &role_cursor
                            && matches!(
                                ph,
                                WorkerPhase::Retired {
                                    thread: Some(thread),
                                    ..
                                } if thread == &tid_cursor
                            )
                    }));
                    let _ = shutdown_tx.send(true);
                    let _ = bridge_runner.await;
                    server_task.abort();
                    return;
                }
                "r28_x_cross_stale" => {
                    assert!(
                        !bridge
                            .is_current_live_thread(&wave, &role_cursor, &tid_cursor)
                            .await
                    );
                    let view = owner.call(WaveView { wave: wave.clone() }).await.unwrap();
                    assert!(view.workers.iter().any(|(r, _, ph)| {
                        r == &role_cursor
                            && matches!(ph, WorkerPhase::Live { thread, .. } if thread == &t3_current)
                    }));
                    assert!(
                        bridge
                            .try_wave_observe(
                                wave.clone(),
                                role_cursor.clone(),
                                Observation::activity_with_bounds(
                                    Activity::Idle,
                                    tid_cursor.clone(),
                                    Some(42),
                                    vec![],
                                ),
                            )
                            .await
                    );
                    let erroneously_live = bridge
                        .is_current_live_thread(&wave, &role_cursor, &tid_cursor)
                        .await;
                    let mut archived = idle();
                    if let protocol::Up::Thread { ref mut signal, .. } = archived {
                        *signal = protocol::ThreadSignal::Archived;
                    }
                    bridge.on_thread_signal(archived).await;
                    let view = owner.call(WaveView { wave: wave.clone() }).await.unwrap();
                    let phase = &view
                        .workers
                        .iter()
                        .find(|(r, _, _)| r == &role_cursor)
                        .unwrap()
                        .2;
                    assert!(
                        matches!(phase, WorkerPhase::Live { thread, .. } if thread == &t3_current),
                        "{phase:?}"
                    );
                    assert!(!erroneously_live);
                    let _ = shutdown_tx.send(true);
                    let _ = bridge_runner.await;
                    server_task.abort();
                    return;
                }
                "r28_x_stale" | "r28_x_stale_control" => {
                    if !scenario.ends_with("control") {
                        assert!(
                            bridge
                                .try_wave_observe(
                                    wave.clone(),
                                    role_cursor.clone(),
                                    Observation::activity_with_bounds(
                                        Activity::Idle,
                                        BbThreadId::parse("th_stale_old").unwrap(),
                                        Some(42),
                                        vec![]
                                    )
                                )
                                .await
                        );
                    }
                    bridge.on_thread_signal(failed("second failed")).await;
                    bridge.on_thread_signal(idle()).await;
                }
                "r28_x_repeat"
                | "r28_x_repeat_control"
                | "r28_ind_open"
                | "r28_ind_open_control"
                | "r28_ind_dup"
                | "r28_ind_dup_control" => {
                    let mut rows = three[..7].to_vec();
                    rows[4]["data"]["item"]["text"] = serde_json::json!("clean second reply");
                    for seq in 8..=218 {
                        rows.push(serde_json::json!({
                            "seq": seq,
                            "createdAt": seq + 120,
                            "type": "item/started",
                            "data": {}
                        }));
                    }
                    let mut tail = three[7..].to_vec();
                    for (i, row) in tail.iter_mut().enumerate() {
                        row["seq"] = serde_json::json!(219 + i);
                        row["createdAt"] = serde_json::json!(339 + i);
                    }
                    if scenario.contains("_dup") {
                        rows.extend_from_slice(&tail);
                        publish(&rows);
                        bridge.on_thread_signal(failed("third turn failed")).await;
                        rows.push(serde_json::json!({
                            "seq": 221,
                            "createdAt": 341,
                            "type": "thread/contextWindowUsage/updated",
                            "data": {}
                        }));
                    } else {
                        rows.push(tail[0].clone());
                    }
                    publish(&rows);
                    if scenario == "r28_x_repeat" {
                        fail_page();
                        bridge.on_thread_signal(failed("third turn failed")).await;
                    }
                    fail_backscan.store(
                        scenario.starts_with("r28_x_repeat") || !scenario.ends_with("control"),
                        std::sync::atomic::Ordering::SeqCst,
                    );
                    bridge.on_thread_signal(failed("third turn failed")).await;
                    assert!(!fail_backscan.load(std::sync::atomic::Ordering::SeqCst));
                    if scenario.contains("_dup") {
                        for (i, row) in three[6..].iter().enumerate() {
                            let mut row = row.clone();
                            row["seq"] = serde_json::json!(222 + i);
                            row["createdAt"] = serde_json::json!(342 + i);
                            if i == 1 {
                                row["data"]["item"]["text"] =
                                    serde_json::json!("clean fourth reply");
                            }
                            rows.push(row);
                        }
                    } else {
                        rows.push(tail[1].clone());
                    }
                    publish(&rows);
                    bridge.on_thread_signal(idle()).await;
                }
                "r28_x_cold" | "r28_x_cold_control" | "r28_x_cold_four" => {
                    harness.inner.lock().await.fail_next_spawned_observe = 1;
                    bridge.on_thread_signal(failed("second failed")).await;
                    assert_eq!(harness.inner.lock().await.fail_next_spawned_observe, 0);
                    fail_page();
                    if !scenario.ends_with("control") {
                        harness.inner.lock().await.fail_next_turns_suppressed =
                            if scenario.ends_with("four") { 4 } else { 2 };
                    }
                    bridge.on_thread_signal(idle()).await;
                    assert_eq!(harness.inner.lock().await.fail_next_turns_suppressed, 0);
                    let _ = shutdown_tx.send(true);
                    let _ = bridge_runner.await;
                    let cold = BbBridge::with_data_dir(
                        BridgeConfig {
                            url: format!("ws://{addr}/bridge"),
                            token: token.into(),
                        },
                        None,
                    );
                    let fresh = LoopbackHarness {
                        bridge: cold.clone(),
                        ..harness.clone()
                    };
                    let history = harness.inner.lock().await.entries
                        [&StreamId::Wave { wave: wave.clone() }]
                        .clone();
                    for env in history {
                        if let Event::Wave(ev) = env.event {
                            cold.observe_wave_event(wave.clone(), ev);
                        }
                    }
                    let (stop, go) = watch::channel(false);
                    let (tx, rx) = oneshot::channel();
                    cold.owner
                        .send(OwnerMsg::WaitConnected { reply: tx })
                        .unwrap();
                    let running = tokio::spawn(cold.clone().run_until(fresh, go));
                    tokio::time::timeout(Duration::from_secs(5), rx)
                        .await
                        .unwrap()
                        .unwrap();
                    cold.reconcile_live_workers().await;
                    cold.flush_signal_queue().await;
                    cold.on_thread_signal(idle()).await;
                    let _ = stop.send(true);
                    let _ = running.await;
                    server_task.abort();
                    let page = owner
                        .call(Read::stream(
                            StreamId::Room { room },
                            Seq::ORIGIN,
                            Some(100),
                        ))
                        .await
                        .unwrap();
                    let bodies = page
                        .entries
                        .iter()
                        .filter_map(|e| match &e.event {
                            Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                            _ => None,
                        })
                        .collect::<Vec<_>>();
                    assert_eq!(bodies, vec!["Earlier completed reply"], "{scenario}");
                    return;
                }
                "r28_ind_idle_order" | "r28_ind_idle_order_control" => {
                    publish(&live_rows[..3]);
                    if !scenario.ends_with("control") {
                        harness.inner.lock().await.fail_next_spawned_observe = 1;
                    }
                    fail_page();
                    bridge.on_thread_signal(failed("second failed")).await;
                    fail_page();
                    bridge.on_thread_signal(idle()).await;
                    bridge.reconcile_live_workers().await;
                    let _ = shutdown_tx.send(true);
                    let _ = bridge_runner.await;
                    let cold = BbBridge::with_data_dir(
                        BridgeConfig {
                            url: format!("ws://{addr}/bridge"),
                            token: token.into(),
                        },
                        None,
                    );
                    let fresh = LoopbackHarness {
                        bridge: cold.clone(),
                        ..harness.clone()
                    };
                    let history = harness.inner.lock().await.entries
                        [&StreamId::Wave { wave: wave.clone() }]
                        .clone();
                    for env in history {
                        if let Event::Wave(ev) = env.event {
                            cold.observe_wave_event(wave.clone(), ev);
                        }
                    }
                    let (stop, go) = watch::channel(false);
                    let (tx, rx) = oneshot::channel();
                    cold.owner
                        .send(OwnerMsg::WaitConnected { reply: tx })
                        .unwrap();
                    let running = tokio::spawn(cold.clone().run_until(fresh, go));
                    tokio::time::timeout(Duration::from_secs(5), rx)
                        .await
                        .unwrap()
                        .unwrap();
                    cold.reconcile_live_workers().await;
                    cold.flush_signal_queue().await;
                    fail_page();
                    cold.on_thread_signal(failed("third failed")).await;
                    publish(&three);
                    cold.on_thread_signal(idle()).await;
                    let _ = stop.send(true);
                    let _ = running.await;
                    server_task.abort();
                    let page = owner
                        .call(Read::stream(
                            StreamId::Room { room },
                            Seq::ORIGIN,
                            Some(100),
                        ))
                        .await
                        .unwrap();
                    let bodies = page
                        .entries
                        .iter()
                        .filter_map(|e| match &e.event {
                            Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                            _ => None,
                        })
                        .collect::<Vec<_>>();
                    assert_eq!(bodies, vec!["Earlier completed reply"], "{scenario}");
                    return;
                }
                "r28_ind_stale" => {
                    bridge
                        .on_thread_signal(failed("real current failure"))
                        .await;
                    let finish_cmd = || rex_wave_api::wave::WaveFinish {
                        wave: wave.clone(),
                        outcome: rex_wave_api::wave::WaveOutcome::Completed {
                            summary: Body::parse("done").unwrap(),
                        },
                        allow_incomplete: false,
                    };
                    assert!(
                        owner.call(finish_cmd()).await.is_err(),
                        "precondition: current failure blocks completion"
                    );
                    sys.call(WaveObserve {
                        wave: wave.clone(),
                        role: role_cursor.clone(),
                        observation: Observation::activity_with_bounds(
                            Activity::Idle,
                            BbThreadId::parse("th_old").unwrap(),
                            Some(42),
                            vec![],
                        ),
                    })
                    .await
                    .unwrap();
                    let finish = owner.call(finish_cmd()).await;
                    assert!(finish.is_err(), "stale Idle allowed completion: {finish:?}");
                    let _ = shutdown_tx.send(true);
                    let _ = bridge_runner.await;
                    server_task.abort();
                    return;
                }
                "r28_ind_sidebar" | "r28_x_retiring" => {
                    bridge
                        .on_thread_signal(failed("real current failure"))
                        .await;
                    bridge.on_thread_signal(active()).await;
                    if scenario == "r28_x_retiring" {
                        owner
                            .call(rex_wave_api::wave::WaveRetireWorker {
                                wave: wave.clone(),
                                role: role_cursor.clone(),
                                reason: None,
                            })
                            .await
                            .unwrap();
                    } else {
                        sys.call(WaveObserve {
                            wave: wave.clone(),
                            role: role_cursor.clone(),
                            observation: Observation::archived(),
                        })
                        .await
                        .unwrap();
                    }
                    let snap = owner.call(WaveView { wave: wave.clone() }).await.unwrap();
                    let canonical = &snap
                        .workers
                        .iter()
                        .find(|(r, _, _)| r == &role_cursor)
                        .unwrap()
                        .2;
                    if scenario == "r28_x_retiring" {
                        assert!(matches!(canonical, WorkerPhase::Retiring { .. }));
                    }
                    assert_eq!(canonical.error(), Some("real current failure"));
                    let history = harness.inner.lock().await.entries
                        [&StreamId::Wave { wave: wave.clone() }]
                        .clone();
                    let journal = rex_wave_store::Journal::in_memory().unwrap();
                    let mut writer = journal
                        .claim(StreamId::Wave { wave: wave.clone() })
                        .unwrap();
                    for env in history {
                        writer
                            .append(&env.by, env.at, None, vec![env.event])
                            .unwrap();
                    }
                    let sidebar = rex_wave_runtime::SidebarProjection::spawn(
                        journal,
                        rex_wave_runtime::Hub::new(32),
                    );
                    let tree = sidebar.snapshot(&Principal::Operator {
                        seat: SeatName::parse("owner").unwrap(),
                    });
                    let phase = &tree
                        .projects
                        .iter()
                        .flat_map(|p| &p.waves)
                        .find(|w| w.wave == wave)
                        .unwrap()
                        .workers
                        .iter()
                        .find(|w| w.role == role_cursor)
                        .unwrap()
                        .phase;
                    assert_eq!(phase, canonical, "SidebarProjection vs WaveView");
                    let _ = shutdown_tx.send(true);
                    let _ = bridge_runner.await;
                    server_task.abort();
                    return;
                }
                "r28_review_idle_fault" | "r28_review_idle_control" => {
                    bridge.on_thread_signal(failed("second turn failed")).await;
                    if scenario == "r28_review_idle_fault" {
                        fail_page();
                    }
                    bridge.on_thread_signal(idle()).await;
                    assert!(!fail_events_page_once.load(std::sync::atomic::Ordering::SeqCst));
                    fail_page();
                    bridge.on_thread_signal(failed("third turn failed")).await;
                    publish(&three);
                    bridge.on_thread_signal(idle()).await;
                }
                "r28_review_open_idle" | "r28_review_open_active" => {
                    publish(&live_rows[..3]);
                    fail_page();
                    bridge.on_thread_signal(failed("second turn failed")).await;
                    if scenario == "r28_review_open_active" {
                        bridge.on_thread_signal(active()).await;
                    } else {
                        bridge.on_thread_signal(idle()).await;
                    }
                    fail_page();
                    bridge.on_thread_signal(failed("third turn failed")).await;
                    publish(&three);
                    bridge.on_thread_signal(idle()).await;
                }
                "r28_review_long_fault" | "r28_review_long_control" => {
                    let mut rows = three[..7].to_vec();
                    rows[4]["data"]["item"]["text"] = serde_json::json!("clean second reply");
                    for seq in 8..=218 {
                        rows.push(serde_json::json!({
                            "seq": seq,
                            "createdAt": seq + 120,
                            "type": "item/started",
                            "data": {}
                        }));
                    }
                    for (n, r) in three[7..].iter().enumerate() {
                        let mut r = r.clone();
                        r["seq"] = serde_json::json!(219 + n);
                        r["createdAt"] = serde_json::json!(339 + n);
                        rows.push(r);
                    }
                    publish(&rows);
                    fail_backscan.store(
                        scenario == "r28_review_long_fault",
                        std::sync::atomic::Ordering::SeqCst,
                    );
                    bridge.on_thread_signal(failed("third turn failed")).await;
                    assert!(!fail_backscan.load(std::sync::atomic::Ordering::SeqCst));
                    bridge.on_thread_signal(idle()).await;
                }
                "r28_review_archived" | "r28_review_archived_control" => {
                    fail_page();
                    harness.inner.lock().await.fail_next_error_activity =
                        scenario == "r28_review_archived";
                    bridge.on_thread_signal(failed("second turn failed")).await;
                    assert!(!harness.inner.lock().await.fail_next_error_activity);
                    let finish = || rex_wave_api::wave::WaveFinish {
                        wave: wave.clone(),
                        outcome: rex_wave_api::wave::WaveOutcome::Completed {
                            summary: Body::parse("done").unwrap(),
                        },
                        allow_incomplete: false,
                    };
                    assert!(
                        owner.call(finish()).await.is_err(),
                        "gate must already reject"
                    );
                    sys.call(WaveObserve {
                        wave: wave.clone(),
                        role: role_cursor.clone(),
                        observation: Observation::archived(),
                    })
                    .await
                    .unwrap();
                    let finished = owner.call(finish()).await;
                    assert!(finished.is_err(), "after archive: {finished:?}");
                    let _ = shutdown_tx.send(true);
                    let _ = bridge_runner.await;
                    server_task.abort();
                    return;
                }
                "r28_review_flush_restart"
                | "r28_review_flush_restart_control"
                | "r28_review_resolve_crash"
                | "r28_review_resolve_crash_control"
                | "r28_review_refusal_upgrade"
                | "r28_review_refusal_upgrade_control"
                | "r28_review_active_crash"
                | "r28_review_active_crash_control" => {
                    let resolved = scenario.contains("resolve_crash");
                    let refusal = scenario.contains("refusal_upgrade");
                    let active_crash = scenario.contains("active_crash");
                    if refusal {
                        fail_page();
                        bridge.on_thread_signal(failed("turn failed")).await;
                        let mut up = failed("request declined");
                        if let protocol::Up::Thread {
                            ref mut stop_reason,
                            ..
                        } = up
                        {
                            *stop_reason = Some("refusal".to_owned());
                        }
                        harness.inner.lock().await.fail_next_error_activity =
                            !scenario.ends_with("_control");
                        fail_page();
                        bridge.on_thread_signal(up).await;
                        assert!(!harness.inner.lock().await.fail_next_error_activity);
                    } else if active_crash {
                        publish(&live_rows[..3]);
                        bridge.on_thread_signal(active()).await;
                        fail_page();
                        harness.inner.lock().await.fail_next_error_activity =
                            !scenario.ends_with("_control");
                        bridge.on_thread_signal(failed("second turn failed")).await;
                        assert!(!harness.inner.lock().await.fail_next_error_activity);
                        bridge.on_thread_signal(active()).await;
                    } else if resolved {
                        fail_page();
                        harness.inner.lock().await.fail_next_error_activity = true;
                        bridge.on_thread_signal(failed("second turn failed")).await;
                        assert!(!harness.inner.lock().await.fail_next_error_activity);
                        harness.inner.lock().await.fail_next_error_activity =
                            !scenario.ends_with("_control");
                        bridge.reconcile_live_workers().await;
                        assert!(!harness.inner.lock().await.fail_next_error_activity);
                    } else {
                        bridge.on_thread_signal(failed("second turn failed")).await;
                        bridge.on_thread_signal(active()).await;
                        publish(&three);
                        harness.inner.lock().await.fail_next_spawned_observe =
                            u32::from(!scenario.ends_with("_control")) as _;
                        bridge.on_thread_signal(failed("third turn failed")).await;
                        assert_eq!(harness.inner.lock().await.fail_next_spawned_observe, 0);
                        bridge.reconcile_live_workers().await;
                    }
                    let _ = shutdown_tx.send(true);
                    let _ = bridge_runner.await;
                    if !resolved && !refusal && !active_crash {
                        let mut four = three.clone();
                        for (i, src) in three[6..].iter().enumerate() {
                            let mut r = src.clone();
                            r["seq"] = serde_json::json!(10 + i);
                            r["createdAt"] = serde_json::json!(130 + i);
                            if i == 1 {
                                r["data"]["item"]["text"] = serde_json::json!("fourth clean");
                            }
                            four.push(r);
                        }
                        publish(&four);
                    }
                    let cold = BbBridge::with_data_dir(
                        BridgeConfig {
                            url: format!("ws://{addr}/bridge"),
                            token: token.into(),
                        },
                        None,
                    );
                    let fresh = LoopbackHarness {
                        bridge: cold.clone(),
                        ..harness.clone()
                    };
                    let history = harness.inner.lock().await.entries
                        [&StreamId::Wave { wave: wave.clone() }]
                        .clone();
                    for env in history {
                        if let Event::Wave(ev) = env.event {
                            cold.observe_wave_event(wave.clone(), ev);
                        }
                    }
                    let (stop, go) = watch::channel(false);
                    let (tx, rx) = oneshot::channel();
                    cold.owner
                        .send(OwnerMsg::WaitConnected { reply: tx })
                        .unwrap();
                    let running = tokio::spawn(cold.clone().run_until(fresh, go));
                    tokio::time::timeout(Duration::from_secs(5), rx)
                        .await
                        .unwrap()
                        .unwrap();
                    cold.reconcile_live_workers().await;
                    cold.flush_signal_queue().await;
                    if active_crash {
                        fail_page();
                        cold.on_thread_signal(failed("third turn failed")).await;
                        publish(&three);
                        cold.on_thread_signal(idle()).await;
                    }
                    let _ = stop.send(true);
                    let _ = running.await;
                    server_task.abort();
                    let page = owner
                        .call(Read::stream(
                            StreamId::Room { room },
                            Seq::ORIGIN,
                            Some(100),
                        ))
                        .await
                        .unwrap();
                    let bodies = page
                        .entries
                        .iter()
                        .filter_map(|e| match &e.event {
                            Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                            _ => None,
                        })
                        .collect::<Vec<_>>();
                    let snap = owner.call(WaveView { wave: wave.clone() }).await.unwrap();
                    let phase = &snap
                        .workers
                        .iter()
                        .find(|(r, _, _)| r == &role_cursor)
                        .unwrap()
                        .2;
                    if active_crash {
                        assert_eq!(bodies, vec!["Earlier completed reply"], "{scenario}");
                    } else if refusal {
                        assert!(
                            phase.refusal().is_some(),
                            "{scenario} cold phase: {phase:?}"
                        );
                    } else if resolved {
                        let gate = owner
                            .call(rex_wave_api::wave::WaveFinish {
                                wave: wave.clone(),
                                outcome: rex_wave_api::wave::WaveOutcome::Completed {
                                    summary: Body::parse("done").unwrap(),
                                },
                                allow_incomplete: false,
                            })
                            .await;
                        assert!(gate.is_err(), "{scenario} finish gate: {gate:?}");
                        assert_eq!(bodies, vec!["Earlier completed reply"], "{scenario}");
                        assert!(
                            phase.error() == Some("second turn failed"),
                            "{scenario} cold phase: {phase:?}"
                        );
                    } else {
                        assert_eq!(
                            bodies,
                            vec!["Earlier completed reply", "fourth clean"],
                            "{scenario} cold phase: {phase:?}"
                        );
                    }
                    return;
                }
                "r28_probe_new_failure_stale" => {
                    bridge.on_thread_signal(failed("second turn failed")).await;
                    bridge.on_thread_signal(active()).await;
                    bridge.on_thread_signal(failed("third turn failed")).await;
                    publish(&three);
                    bridge.on_thread_signal(idle()).await;
                }
                "r28_probe_duplicate_extension" => {
                    publish(&live_rows[..5]);
                    bridge.on_thread_signal(failed("turn.failed")).await;
                    publish(&live_rows);
                    bridge.on_thread_signal(failed("thread.failed")).await;
                    publish(&three);
                    bridge.on_thread_signal(idle()).await;
                }
                "r28_probe_tail_after_settlement" => {
                    fail_page();
                    bridge.on_thread_signal(failed("second turn failed")).await;
                    let mut rows = three.clone();
                    for row in &mut rows[3..] {
                        row["seq"] = serde_json::json!(row["seq"].as_u64().unwrap() + 1);
                    }
                    rows.insert(
                        3,
                        serde_json::json!({
                            "type": "thread/contextWindowUsage/updated",
                            "seq": 4,
                            "createdAt": 104,
                            "data": {}
                        }),
                    );
                    publish(&rows);
                    bridge.on_thread_signal(idle()).await;
                }
                "r28_probe_open_failure_successor" => {
                    publish(&live_rows[..5]);
                    bridge
                        .on_thread_signal(failed("second turn failed before a completion row"))
                        .await;
                    let mut rows = three.clone();
                    rows.remove(5);
                    for row in &mut rows[5..] {
                        row["seq"] = serde_json::json!(row["seq"].as_u64().unwrap() - 1);
                    }
                    publish(&rows);
                    bridge.on_thread_signal(active()).await;
                    bridge.on_thread_signal(idle()).await;
                }
                "r28_probe_long_successor" => {
                    fail_page();
                    bridge.on_thread_signal(failed("second turn failed")).await;
                    let mut rows = three[..7].to_vec();
                    for n in 8..=218 {
                        rows.push(serde_json::json!({
                            "type": "item/started",
                            "seq": n,
                            "createdAt": n + 120,
                            "data": {}
                        }));
                    }
                    for (n, r) in three[7..].iter().enumerate() {
                        let mut r = r.clone();
                        r["seq"] = serde_json::json!(219 + n);
                        r["createdAt"] = serde_json::json!(339 + n);
                        rows.push(r);
                    }
                    publish(&rows);
                    bridge.on_thread_signal(failed("third turn failed")).await;
                    bridge.on_thread_signal(idle()).await;
                }
                "r28_pending_write" => {
                    fail_page();
                    bridge.on_thread_signal(failed("second turn failed")).await;
                    harness.inner.lock().await.fail_next_turns_suppressed = 2;
                    bridge.on_thread_signal(idle()).await;
                    assert_eq!(harness.inner.lock().await.fail_next_turns_suppressed, 0);
                    publish(&three);
                    bridge.on_thread_signal(idle()).await;
                }
                "r28_successor_failed" => {
                    fail_page();
                    bridge.on_thread_signal(failed("second turn failed")).await;
                    publish(&three);
                    bridge.on_thread_signal(failed("third turn failed")).await;
                }
                "r28_duplicate_failure" => {
                    for msg in ["turn failed", "thread failed"] {
                        fail_page();
                        bridge.on_thread_signal(failed(msg)).await;
                    }
                    publish(&three);
                    bridge.on_thread_signal(idle()).await;
                }
                "r28_control" => {
                    bridge.on_thread_signal(failed("second turn failed")).await;
                    publish(&three);
                    bridge.on_thread_signal(idle()).await;
                }
                "r28_two_start_markers" => {
                    fail_page();
                    bridge.on_thread_signal(failed("second turn failed")).await;
                    let mut rows = live_rows[..4].to_vec();
                    rows[3]["type"] = serde_json::json!("client/turn/start");
                    publish(&rows);
                    bridge.reconcile_live_workers().await;
                    for item in &live_rows[3..6] {
                        let mut row = item.clone();
                        row["seq"] = serde_json::json!(row["seq"].as_u64().unwrap() + 1);
                        rows.push(row);
                    }
                    publish(&rows);
                    bridge.reconcile_live_workers().await;
                }
                "r28_restart"
                | "r28_restart_write_fault"
                | "r28_probe_historical_restart"
                | "r28_r31_ticket_activity_crash"
                | "r28_r31_ticket_activity_crash_control"
                | "r28_r31_idle_restart"
                | "r28_r30_empty_restart"
                | "r28_r30_long_id_restart"
                | "r28_r30_anchor_write_restart"
                | "r28_r30_second_ticket_lost"
                | "r28_probe_first_restart" => {
                    if matches!(
                        scenario,
                        "r28_restart_write_fault"
                            | "r28_probe_historical_restart"
                            | "r28_r30_long_id_restart"
                            | "r28_r30_empty_restart"
                            | "r28_r30_anchor_write_restart"
                            | "r28_probe_first_restart"
                    ) {
                        harness.inner.lock().await.fail_next_turns_suppressed = 2;
                    }
                    if scenario == "r28_r31_ticket_activity_crash" {
                        harness.inner.lock().await.fail_next_error_activity = true;
                    }
                    if !matches!(
                        scenario,
                        "r28_r30_anchor_write_restart" | "r28_r31_idle_restart"
                    ) {
                        fail_page();
                    }
                    bridge.on_thread_signal(failed("second turn failed")).await;
                    if scenario == "r28_r30_second_ticket_lost" {
                        bridge.on_thread_signal(active()).await;
                        harness.inner.lock().await.fail_next_turns_suppressed = 2;
                        fail_page();
                        bridge.on_thread_signal(failed("third turn failed")).await;
                    }
                    if scenario == "r28_r31_idle_restart" {
                        bridge.on_thread_signal(idle()).await;
                    }
                    let _ = shutdown_tx.send(true);
                    let _ = bridge_runner.await;
                    if !matches!(
                        scenario,
                        "r28_r31_idle_restart"
                            | "r28_r31_ticket_activity_crash"
                            | "r28_r31_ticket_activity_crash_control"
                    ) {
                        publish(&three);
                    }
                    let cold = BbBridge::with_data_dir(
                        BridgeConfig {
                            url: format!("ws://{addr}/bridge"),
                            token: token.into(),
                        },
                        None,
                    );
                    let fresh = LoopbackHarness {
                        bridge: cold.clone(),
                        ..harness.clone()
                    };
                    let history = harness.inner.lock().await.entries
                        [&StreamId::Wave { wave: wave.clone() }]
                        .clone();
                    for env in history {
                        if let Event::Wave(ev) = env.event {
                            cold.observe_wave_event(wave.clone(), ev);
                        }
                    }
                    let (stop, go) = watch::channel(false);
                    let (tx, rx) = oneshot::channel();
                    cold.owner
                        .send(OwnerMsg::WaitConnected { reply: tx })
                        .unwrap();
                    let running = tokio::spawn(cold.clone().run_until(fresh, go));
                    tokio::time::timeout(Duration::from_secs(5), rx)
                        .await
                        .unwrap()
                        .unwrap();
                    cold.reconcile_live_workers().await;
                    cold.flush_signal_queue().await;
                    if scenario == "r28_r31_idle_restart" {
                        fail_page();
                        cold.on_thread_signal(failed("third turn failed")).await;
                        publish(&three);
                        cold.on_thread_signal(idle()).await;
                    }
                    let _ = stop.send(true);
                    let _ = running.await;
                    server_task.abort();
                    let page = owner
                        .call(Read::stream(
                            StreamId::Room { room },
                            Seq::ORIGIN,
                            Some(100),
                        ))
                        .await
                        .unwrap();
                    let bodies: Vec<_> = page
                        .entries
                        .iter()
                        .filter_map(|e| match &e.event {
                            Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                            _ => None,
                        })
                        .collect();
                    let snap = owner.call(WaveView { wave: wave.clone() }).await.unwrap();
                    let phase = &snap
                        .workers
                        .iter()
                        .find(|(r, _, _)| r == &role_cursor)
                        .unwrap()
                        .2;
                    assert_eq!(
                        bodies,
                        if matches!(
                            scenario,
                            "r28_probe_first_restart" | "r28_r30_empty_restart"
                        ) {
                            vec!["third reply"]
                        } else if matches!(
                            scenario,
                            "r28_r31_ticket_activity_crash_control"
                                | "r28_r31_ticket_activity_crash"
                                | "r28_r31_idle_restart"
                                | "r28_r30_second_ticket_lost"
                        ) {
                            vec!["Earlier completed reply"]
                        } else {
                            vec!["Earlier completed reply", "third reply"]
                        },
                        "{scenario}"
                    );
                    if matches!(
                        scenario,
                        "r28_r31_ticket_activity_crash_control" | "r28_r31_ticket_activity_crash"
                    ) {
                        assert!(!harness.inner.lock().await.fail_next_error_activity);
                        let finish = owner
                            .call(rex_wave_api::wave::WaveFinish {
                                wave: wave.clone(),
                                outcome: rex_wave_api::wave::WaveOutcome::Completed {
                                    summary: Body::parse("done").unwrap(),
                                },
                                allow_incomplete: false,
                            })
                            .await;
                        assert!(
                            finish.is_err(),
                            "wave accepted Completed after failed turn: {finish:?}; phase {phase:?}"
                        );
                    }
                    if matches!(
                        scenario,
                        "r28_r31_ticket_activity_crash_control"
                            | "r28_r31_ticket_activity_crash"
                            | "r28_r31_idle_restart"
                            | "r28_r30_second_ticket_lost"
                    ) {
                        assert!(phase.error().is_some(), "{scenario}: {phase:?}");
                    } else {
                        assert!(
                            matches!(
                                phase,
                                WorkerPhase::Live {
                                    activity: Activity::Idle,
                                    ..
                                }
                            ),
                            "{scenario}: {phase:?}"
                        );
                    }
                    return;
                }
                "r28_post_fetch_guard" => {
                    harness.inner.lock().await.on_next_room_read =
                        Some(failed("second turn failed"));
                    bridge.handle_up(protocol::Up::Hello {
                        plugin_version: "0.1.0".into(),
                        sdk_version: "0.6.132".into(),
                    });
                    bridge.flush_signal_queue().await;
                    bridge.flush_signal_queue().await;
                    assert!(harness.inner.lock().await.on_next_room_read.is_none());
                }
                "r28_idle_queued" => {
                    bridge.handle_up(idle());
                    bridge.handle_up(failed("second turn failed"));
                    bridge.flush_signal_queue().await;
                }
                "r28_successful_stale_read" => {
                    bridge.on_thread_signal(failed("second turn failed")).await;
                    publish(&live_rows);
                    bridge.reconcile_live_workers().await;
                }
                _ => unreachable!(),
            }
            bridge.reconcile_live_workers().await;
            let page = owner
                .call(Read::stream(
                    StreamId::Room { room },
                    Seq::ORIGIN,
                    Some(100),
                ))
                .await
                .unwrap();
            let bodies: Vec<_> = page
                .entries
                .iter()
                .filter_map(|e| match &e.event {
                    Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                    _ => None,
                })
                .collect();
            let snap = owner.call(WaveView { wave: wave.clone() }).await.unwrap();
            let phase = &snap
                .workers
                .iter()
                .find(|(r, _, _)| r == &role_cursor)
                .unwrap()
                .2;
            let expect_recovered = matches!(
                scenario,
                "r28_control"
                    | "r28_pending_write"
                    | "r28_duplicate_failure"
                    | "r28_probe_tail_after_settlement"
                    | "r28_probe_duplicate_extension"
                    | "r28_r30_duplicate_rpc_error"
                    | "r28_probe_open_failure_successor"
            );
            let expected = if scenario.starts_with("r28_x_prev") {
                vec!["Earlier completed reply", "third reply"]
            } else if scenario.starts_with("r28_x_meta_no_turn") {
                vec!["Earlier completed reply", "clean fourth reply"]
            } else if scenario.starts_with("r28_ind_dup") {
                vec![
                    "Earlier completed reply",
                    "clean second reply",
                    "clean fourth reply",
                ]
            } else if scenario.starts_with("r28_x_repeat")
                || scenario.starts_with("r28_ind_open")
                || scenario.starts_with("r28_review_long")
            {
                vec!["Earlier completed reply", "clean second reply"]
            } else if scenario == "r28_probe_single_active" {
                vec!["third reply"]
            } else if expect_recovered {
                vec!["Earlier completed reply", "third reply"]
            } else {
                vec!["Earlier completed reply"]
            };
            assert_eq!(bodies, expected, "{scenario}");
            if expect_recovered
                || scenario == "r28_probe_single_active"
                || scenario.starts_with("r28_ind_dup")
                || scenario.starts_with("r28_x_meta_no_turn")
            {
                assert!(
                    matches!(
                        phase,
                        WorkerPhase::Live {
                            activity: Activity::Idle,
                            ..
                        }
                    ),
                    "{scenario}: {phase:?}"
                );
            } else {
                assert!(phase.error().is_some(), "{scenario}: {phase:?}");
            }
            let _ = shutdown_tx.send(true);
            let _ = bridge_runner.await;
            server_task.abort();
            return;
        }

        server_rows
            .lock()
            .unwrap()
            .insert(tid_live.to_string(), live_rows.clone());
        harness.inner.lock().await.fail_next_turns_suppressed = 2;
        let failed_live = protocol::Up::Thread {
            signal: protocol::ThreadSignal::Failed,
            thread_id: tid_live.to_string(),
            project_id: proj.to_string(),
            meta: None,
            error: Some("upstream timeout".into()),
            stop_reason: None,
            model: None,
            account: None,
            sequence: None,
            turn_id: None,
            request_id: None,
            input_accepted: None,
        };
        if scenario == "hello-first" || scenario == "failed-first" {
            let hello = protocol::Up::Hello {
                plugin_version: "0.1.0".into(),
                sdk_version: "0.6.132".into(),
            };
            if scenario == "hello-first" {
                bridge.handle_up(hello);
                bridge.handle_up(failed_live);
            } else {
                bridge.handle_up(failed_live);
                bridge.handle_up(hello);
            }
            bridge.flush_signal_queue().await;
        } else if scenario == "concurrent-join" {
            tokio::join!(
                bridge.on_thread_signal(failed_live),
                bridge.reconcile_live_workers(),
            );
        } else {
            bridge.on_thread_signal(failed_live).await;
            bridge.reconcile_live_workers().await;
        }
        bridge.reconcile_live_workers().await;

        server_rows
            .lock()
            .unwrap()
            .insert(tid_cursor.to_string(), live_rows[..3].to_vec());
        bridge.reconcile_live_workers().await;
        if scenario != "stale-retry" {
            server_rows
                .lock()
                .unwrap()
                .insert(tid_cursor.to_string(), live_rows.clone());
        }
        fail_events_page_once.store(
            scenario != "spawn-only",
            std::sync::atomic::Ordering::SeqCst,
        );
        harness.inner.lock().await.fail_next_spawned_observe = 1;
        bridge
            .on_thread_signal(protocol::Up::Thread {
                signal: protocol::ThreadSignal::Failed,
                thread_id: tid_cursor.to_string(),
                project_id: proj.to_string(),
                meta: None,
                error: Some("upstream timeout".into()),
                stop_reason: None,
                model: None,
                account: None,
                sequence: None,
                turn_id: None,
                request_id: None,
                input_accepted: None,
            })
            .await;
        if scenario == "stale-retry" {
            bridge.reconcile_live_workers().await;
            server_rows
                .lock()
                .unwrap()
                .insert(tid_cursor.to_string(), live_rows.clone());
            harness.inner.lock().await.fail_next_turns_suppressed = 1;
            bridge.reconcile_live_workers().await;
        } else if scenario == "two-turn-retry" {
            let mut more = live_rows.clone();
            for (i, v) in live_rows[..3].iter().enumerate() {
                let mut row = v.clone();
                row["seq"] = serde_json::json!(i as u64 + 7);
                row["createdAt"] = serde_json::json!(i as u64 + 120);
                if i == 1 {
                    row["data"]["item"]["text"] = serde_json::json!("Clean third reply");
                }
                more.push(row);
            }
            server_rows
                .lock()
                .unwrap()
                .insert(tid_cursor.to_string(), more);
        }
        bridge.reconcile_live_workers().await;

        server_rows
            .lock()
            .unwrap()
            .insert(tid_same_idle.to_string(), live_rows.clone());
        harness.inner.lock().await.fail_next_turns_suppressed = 2;
        bridge
            .on_thread_signal(protocol::Up::Thread {
                signal: protocol::ThreadSignal::Failed,
                thread_id: tid_same_idle.to_string(),
                project_id: proj.to_string(),
                meta: None,
                error: Some("upstream timeout".into()),
                stop_reason: (scenario == "refusal").then(|| "refusal".to_owned()),
                model: None,
                account: None,
                sequence: None,
                turn_id: None,
                request_id: None,
                input_accepted: None,
            })
            .await;
        bridge
            .on_thread_signal(protocol::Up::Thread {
                signal: protocol::ThreadSignal::Idle,
                thread_id: tid_same_idle.to_string(),
                project_id: proj.to_string(),
                meta: None,
                error: None,
                stop_reason: None,
                model: None,
                account: None,
                sequence: None,
                turn_id: None,
                request_id: None,
                input_accepted: None,
            })
            .await;
        bridge.reconcile_live_workers().await;
        bridge
            .on_thread_signal(protocol::Up::Thread {
                signal: protocol::ThreadSignal::Idle,
                thread_id: tid_same_idle.to_string(),
                project_id: proj.to_string(),
                meta: None,
                error: None,
                stop_reason: None,
                model: None,
                account: None,
                sequence: None,
                turn_id: None,
                request_id: None,
                input_accepted: None,
            })
            .await;

        let snap_mid = owner.call(WaveView { wave: wave.clone() }).await.unwrap();
        if scenario == "refusal" {
            assert!(snap_mid.workers.iter().any(|(r, _, p)| {
                r == &role_same_idle
                    && matches!(
                        p,
                        WorkerPhase::Live {
                            activity: Activity::Refused { .. },
                            ..
                        }
                    )
            }));
        } else {
            let same_idle_errored = snap_mid
                .workers
                .iter()
                .find(|(r, _, _)| r == &role_same_idle)
                .is_some_and(|(_, _, phase)| phase.error().is_some());
            assert!(same_idle_errored, "scenario={scenario}");
        }

        let mut recovered_rows = live_rows.clone();
        recovered_rows.extend([
            serde_json::json!({ "seq": 7u64, "createdAt": 120u64, "type": "turn/started", "data": {} }),
            serde_json::json!({
                "seq": 8u64,
                "createdAt": 121u64,
                "type": "item/completed",
                "data": { "item": { "type": "agentMessage", "text": "Recovered third reply" } }
            }),
            serde_json::json!({
                "seq": 9u64,
                "createdAt": 122u64,
                "type": "turn/completed",
                "data": { "status": "completed" }
            }),
        ]);
        if scenario == "second-failure" {
            recovered_rows[7]["data"]["item"]["text"] = serde_json::json!("failed third draft");
        }
        server_rows
            .lock()
            .unwrap()
            .insert(tid_same_idle.to_string(), recovered_rows);
        if scenario == "second-failure" {
            fail_events_page_once.store(true, std::sync::atomic::Ordering::SeqCst);
            bridge
                .on_thread_signal(protocol::Up::Thread {
                    signal: protocol::ThreadSignal::Failed,
                    thread_id: tid_same_idle.to_string(),
                    project_id: proj.to_string(),
                    meta: None,
                    error: Some("second failure".into()),
                    stop_reason: None,
                    model: None,
                    account: None,
                    sequence: None,
                    turn_id: None,
                    request_id: None,
                    input_accepted: None,
                })
                .await;
        }
        bridge
            .on_thread_signal(protocol::Up::Thread {
                signal: protocol::ThreadSignal::Idle,
                thread_id: tid_same_idle.to_string(),
                project_id: proj.to_string(),
                meta: None,
                error: None,
                stop_reason: None,
                model: None,
                account: None,
                sequence: None,
                turn_id: None,
                request_id: None,
                input_accepted: None,
            })
            .await;

        let cold_bridge = BbBridge::with_data_dir(
            BridgeConfig {
                url: "ws://127.0.0.1:9/unused".into(),
                token: String::new(),
            },
            None,
        );
        let _ = cold_bridge.backend.set(Arc::new(harness.clone()));
        harness.inner.lock().await.fail_next_wave_reads = 1;
        assert!(
            !cold_bridge
                .mirror_outstanding_turns_from_tail(&wave, &role_cold, &tid_cold, &cold_rows)
                .await
        );
        assert!(
            cold_bridge
                .mirror_outstanding_turns_from_tail(&wave, &role_cold, &tid_cold, &cold_rows)
                .await
        );

        let read_page = owner
            .call(Read::stream(
                StreamId::Room { room },
                Seq::ORIGIN,
                Some(100),
            ))
            .await
            .unwrap();
        let snap = owner.call(WaveView { wave: wave.clone() }).await.unwrap();

        let bodies_for = |r: &RoleName| -> Vec<&str> {
            let p = Principal::Worker {
                wave: wave.clone(),
                role: r.clone(),
            };
            read_page
                .entries
                .iter()
                .filter(|e| e.by == p)
                .filter_map(|e| match &e.event {
                    Event::Room(RoomEvent::Posted { body, .. }) => Some(body.as_str()),
                    _ => None,
                })
                .collect()
        };
        assert_eq!(
            bodies_for(&role_live),
            vec!["Earlier completed reply"],
            "scenario={scenario}"
        );
        if scenario == "two-turn-retry" {
            assert_eq!(
                bodies_for(&role_cursor),
                vec!["Earlier completed reply", "Clean third reply"],
                "scenario={scenario}"
            );
        } else {
            assert_eq!(
                bodies_for(&role_cursor),
                vec!["Earlier completed reply"],
                "scenario={scenario}"
            );
        }
        if scenario == "second-failure" {
            assert_eq!(
                bodies_for(&role_same_idle),
                vec!["Earlier completed reply"],
                "scenario={scenario}"
            );
        } else {
            assert_eq!(
                bodies_for(&role_same_idle),
                vec!["Earlier completed reply", "Recovered third reply"],
                "scenario={scenario}"
            );
        }
        assert_eq!(
            bodies_for(&role_cold),
            vec!["Clean cold reply"],
            "scenario={scenario}"
        );

        let live_errored = snap
            .workers
            .iter()
            .find(|(r, _, _)| r == &role_live)
            .is_some_and(|(_, _, phase)| phase.error().is_some());
        assert!(live_errored, "scenario={scenario}");

        if scenario == "two-turn-retry" {
            let cursor_recovered = snap
                .workers
                .iter()
                .find(|(r, _, _)| r == &role_cursor)
                .is_some_and(|(_, _, phase)| {
                    matches!(
                        phase,
                        WorkerPhase::Live {
                            activity: Activity::Idle,
                            ..
                        }
                    )
                });
            assert!(cursor_recovered, "scenario={scenario}");
        } else {
            let cursor_errored = snap
                .workers
                .iter()
                .find(|(r, _, _)| r == &role_cursor)
                .is_some_and(|(_, _, phase)| phase.error().is_some());
            assert!(cursor_errored, "scenario={scenario}");
        }

        if scenario == "second-failure" {
            let same_idle_err = snap
                .workers
                .iter()
                .find(|(r, _, _)| r == &role_same_idle)
                .and_then(|(_, _, phase)| phase.error());
            assert_eq!(same_idle_err, Some("second failure"), "scenario={scenario}");
        } else {
            let same_idle_recovered = snap
                .workers
                .iter()
                .find(|(r, _, _)| r == &role_same_idle)
                .is_some_and(|(_, _, phase)| {
                    matches!(
                        phase,
                        WorkerPhase::Live {
                            activity: Activity::Idle,
                            ..
                        }
                    )
                });
            assert!(same_idle_recovered, "scenario={scenario}");
        }

        let _ = shutdown_tx.send(true);
        let _ = bridge_runner.await;
        server_task.abort();
    }

    async fn run_bb_suppression_fault_matrix_batch(scenarios: &[&str]) {
        for scenario in scenarios {
            run_bb_suppression_fault_matrix_case(scenario).await;
        }
    }

    #[tokio::test]
    async fn bb_suppression_fault_matrix_part_1_core_and_r28_base() {
        run_bb_suppression_fault_matrix_batch(&[
            "concurrent-join",
            "hello-first",
            "failed-first",
            "spawn-only",
            "refusal",
            "stale-retry",
            "two-turn-retry",
            "second-failure",
            "r28_control",
            "r28_pending_write",
            "r28_successor_failed",
            "r28_duplicate_failure",
            "r28_two_start_markers",
        ])
        .await;
    }

    #[tokio::test]
    async fn bb_suppression_fault_matrix_part_2_r28_probes() {
        run_bb_suppression_fault_matrix_batch(&[
            "r28_restart",
            "r28_restart_write_fault",
            "r28_post_fetch_guard",
            "r28_idle_queued",
            "r28_successful_stale_read",
            "r28_probe_single_active",
            "r28_probe_first_restart",
            "r28_probe_historical_restart",
            "r28_probe_new_failure_stale",
            "r28_probe_duplicate_extension",
            "r28_probe_tail_after_settlement",
            "r28_probe_open_failure_successor",
            "r28_probe_long_successor",
        ])
        .await;
    }

    #[tokio::test]
    async fn bb_suppression_fault_matrix_part_3_r30_and_r31_early() {
        run_bb_suppression_fault_matrix_batch(&[
            "r28_r30_long_id_restart",
            "r28_r30_legacy_double_start",
            "r28_r30_duplicate_rpc_error",
            "r28_r30_reconcile_between",
            "r28_r30_empty_restart",
            "r28_r30_second_ticket_lost",
            "r28_r30_anchor_write_restart",
            "r28_r31_ticket_resolve_between",
            "r28_r31_ticket_resolve_between_control",
            "r28_r31_partial_backscan",
            "r28_r31_partial_backscan_control",
            "r28_r31_idle_restart",
            "r28_r31_idle_restart_control",
        ])
        .await;
    }

    #[tokio::test]
    async fn bb_suppression_fault_matrix_part_4_r31_and_review_early() {
        run_bb_suppression_fault_matrix_batch(&[
            "r28_r31_extended_anchor",
            "r28_r31_extended_anchor_control",
            "r28_r31_failed_resolution",
            "r28_r31_failed_resolution_control",
            "r28_r31_ticket_activity_crash",
            "r28_r31_ticket_activity_crash_control",
            "r28_review_idle_fault",
            "r28_review_idle_control",
            "r28_review_long_fault",
            "r28_review_long_control",
            "r28_review_archived",
            "r28_review_archived_control",
        ])
        .await;
    }

    #[tokio::test]
    async fn bb_suppression_fault_matrix_part_5_review_and_ind() {
        run_bb_suppression_fault_matrix_batch(&[
            "r28_review_open_idle",
            "r28_review_open_active",
            "r28_review_flush_restart",
            "r28_review_flush_restart_control",
            "r28_review_resolve_crash",
            "r28_review_resolve_crash_control",
            "r28_review_refusal_upgrade",
            "r28_review_refusal_upgrade_control",
            "r28_review_active_crash",
            "r28_review_active_crash_control",
            "r28_ind_open",
            "r28_ind_open_control",
        ])
        .await;
    }

    #[tokio::test]
    async fn bb_suppression_fault_matrix_part_6_ind_and_x_meta() {
        run_bb_suppression_fault_matrix_batch(&[
            "r28_ind_dup",
            "r28_ind_dup_control",
            "r28_ind_idle_order",
            "r28_ind_idle_order_control",
            "r28_ind_stale",
            "r28_ind_sidebar",
            "r28_x_meta",
            "r28_x_meta_control",
            "r28_x_meta_no_turn",
            "r28_x_meta_no_turn_duplicate",
            "r28_x_meta_no_turn_duplicate_rpc_err",
            "r28_x_meta_no_turn_flush",
        ])
        .await;
    }

    #[tokio::test]
    async fn bb_suppression_fault_matrix_part_7_x_prev_and_cold() {
        run_bb_suppression_fault_matrix_batch(&[
            "r28_x_meta_no_turn_flush_restart",
            "r28_x_prev",
            "r28_x_prev_control",
            "r28_x_prev_flush",
            "r28_x_prev_flush_restart",
            "r28_x_cross_stale",
            "r28_x_stale",
            "r28_x_stale_control",
            "r28_x_repeat",
            "r28_x_repeat_control",
            "r28_x_cold",
            "r28_x_cold_control",
        ])
        .await;
    }

    #[tokio::test]
    async fn bb_suppression_fault_matrix_part_8_x_tail() {
        run_bb_suppression_fault_matrix_batch(&[
            "r28_x_cold_four",
            "r28_x_retiring",
            "r28_x_dirty_hydration",
            "r28_x_dirty_hydration_control",
            "r28_x_pre_spawn",
            "r28_x_pre_spawn_control",
            "r28_x_cross_stale_active",
            "r28_x_cross_stale_active_control",
            "r28_x_cross_stale_archive_fault",
            "r28_x_cross_stale_archive_control",
            "r28_x_live_archive_fault",
        ])
        .await;
    }

    #[test]
    fn positive_r34_reversed_ticket_idle() {
        for keys in [["fi:t1", "ft:1:3:19"], ["ft:1:3:19", "fi:t1"]] {
            let mut worker = TrackedWorker::new_empty(
                1,
                Some(BbThreadId::parse("th_s").unwrap()),
                true,
                Activity::Working,
            );
            for key in keys {
                worker.fold_suppression_key(key);
            }
            assert_eq!(worker.open_tickets.len(), 1);
            let t = &worker.open_tickets[0];
            assert_eq!(
                (t.id, t.baseline_seq, t.min_match_seq, t.turns_started_after),
                (1, 3, 19, 1)
            );
            let ((id, ..), ..) = worker.allocate_or_merge_ticket(
                (Some(3), 25, None),
                Activity::Errored {
                    error: "later".into(),
                },
                None,
                true,
            );
            assert_eq!(id, 2);
        }
    }

    #[tokio::test]
    async fn bb_bridge_sequence_fencing_and_pending_archive_regressions() {
        let journal = rex_wave_store::Journal::in_memory().unwrap();
        let hub = rex_wave_runtime::Hub::new(256);
        let sidebar = rex_wave_runtime::SidebarProjection::spawn(journal.clone(), hub.clone());
        let router = Arc::new(Router {
            wave: rex_wave_runtime::Registry::<rex_wave_waves::Waves>::new(
                journal.clone(),
                hub.clone(),
            ),
            ..Router::unavailable_with(Arc::new(rex_wave_runtime::ReadSide {
                journal: journal.clone(),
                hub: hub.clone(),
                sidebar,
                agents: Arc::new(rex_wave_runtime::NoAgentFeed),
            }))
        });

        let op = LocalClient::new(
            router.clone(),
            Principal::Operator {
                seat: SeatName::parse("owner").unwrap(),
            },
        );
        let sys = LocalClient::new(
            router.clone(),
            Principal::System {
                part: SystemPart::BbBridge,
            },
        );

        let wave = WaveSlug::parse("w-r1-fencing").unwrap();
        let role_seq = RoleName::parse("seqw").unwrap();
        let role_late = RoleName::parse("latew").unwrap();
        let default_agent = AgentSpec {
            provider: ProviderId::parse("codex").unwrap(),
            model: None,
            account: None,
            reasoning: None,
            service_tier: None,
            permission: rex_wave_api::wave::PermissionMode::AcceptEdits,
            workspace: rex_wave_api::wave::Workspace::ProjectDefault,
        };
        let started = op
            .call(rex_wave_api::wave::WaveStart {
                spec: rex_wave_api::wave::WaveSpec {
                    slug: wave.clone(),
                    project: BbProjectId::parse("proj_r1").unwrap(),
                    goal: rex_wave_api::room::Body::parse("fencing").unwrap(),
                    defaults: default_agent,
                    output_dir: None,
                    workers: vec![
                        rex_wave_api::wave::WorkerSpec {
                            role: role_seq.clone(),
                            brief: rex_wave_api::room::Body::parse("seq worker").unwrap(),
                            agent: None,
                            output_dir: None,
                            writes: Vec::new(),
                            return_schema: None,
                        },
                        rex_wave_api::wave::WorkerSpec {
                            role: role_late.clone(),
                            brief: rex_wave_api::room::Body::parse("late worker").unwrap(),
                            agent: None,
                            output_dir: None,
                            writes: Vec::new(),
                            return_schema: None,
                        },
                    ],
                },
                idem: None,
                config_defaults: Default::default(),
            })
            .await
            .unwrap();
        let room_str = format!("{:?}", started.room);
        let mk_meta = |w: &WaveSlug, r: &RoleName, attempt: u32| {
            Some(protocol::WaveMeta {
                wave_id: w.to_string(),
                role: r.to_string(),
                attempt,
                room_id: room_str.clone(),
                run_stamp: None,
                output_dir: None,
                writes: Vec::new(),
                account: None,
            })
        };
        let mk_sig = |signal: protocol::ThreadSignal,
                      tid: &BbThreadId,
                      meta: Option<protocol::WaveMeta>,
                      error: Option<&str>,
                      sequence: Option<u64>,
                      input_accepted: Option<bool>| {
            protocol::Up::Thread {
                signal,
                thread_id: tid.to_string(),
                project_id: "proj_r1".into(),
                meta,
                error: error.map(str::to_owned),
                stop_reason: None,
                model: None,
                account: None,
                sequence,
                turn_id: None,
                request_id: None,
                input_accepted,
            }
        };

        let bridge = BbBridge::with_data_dir(
            BridgeConfig {
                url: "ws://127.0.0.1:1/disabled".into(),
                token: "tok".into(),
            },
            None,
        );
        let _ = bridge.backend.set(Arc::new(router.clone()));

        let th_seq = BbThreadId::parse("th_r1_seq").unwrap();
        let meta_seq = mk_meta(&wave, &role_seq, 1);

        bridge
            .on_thread_signal(mk_sig(
                protocol::ThreadSignal::Active,
                &th_seq,
                meta_seq.clone(),
                None,
                Some(22),
                None,
            ))
            .await;
        bridge
            .on_thread_signal(mk_sig(
                protocol::ThreadSignal::Failed,
                &th_seq,
                meta_seq.clone(),
                Some("stale turn-1 failure"),
                Some(21),
                None,
            ))
            .await;
        bridge
            .on_thread_signal(mk_sig(
                protocol::ThreadSignal::Failed,
                &th_seq,
                meta_seq.clone(),
                Some("stale rejected input"),
                Some(20),
                Some(false),
            ))
            .await;

        let snap_after_s1 = op.call(WaveView { wave: wave.clone() }).await.unwrap();
        let seq_phase = &snap_after_s1
            .workers
            .iter()
            .find(|(r, _, _)| r == &role_seq)
            .unwrap()
            .2;
        assert_eq!(
            seq_phase,
            &WorkerPhase::Live {
                thread: th_seq.clone(),
                activity: Activity::Working,
            },
            "delayed Failed(21)/Failed(20, input_accepted=false) after Active(22) must not clobber Working"
        );

        // Fresh input_accepted=false failure at sequence 25 DOES apply!
        bridge
            .on_thread_signal(mk_sig(
                protocol::ThreadSignal::Failed,
                &th_seq,
                meta_seq.clone(),
                Some("queue rejected"),
                Some(25),
                Some(false),
            ))
            .await;
        let snap_after_25 = op.call(WaveView { wave: wave.clone() }).await.unwrap();
        assert!(matches!(
            snap_after_25
                .workers
                .iter()
                .find(|(r, _, _)| r == &role_seq)
                .unwrap()
                .2,
            WorkerPhase::Live {
                activity: Activity::Errored { .. },
                ..
            }
        ));

        sys.call(WaveObserve {
            wave: wave.clone(),
            role: role_seq.clone(),
            observation: Observation::activity_with_seq_and_bounds(
                Activity::Idle,
                th_seq.clone(),
                Some(100),
                Some(10),
                Vec::new(),
            ),
        })
        .await
        .unwrap();
        bridge.observe_wave_event(
            wave.clone(),
            WaveEvent::WorkerObserved {
                role: role_seq.clone(),
                observation: Observation::activity_with_seq_and_bounds(
                    Activity::Idle,
                    th_seq.clone(),
                    Some(100),
                    Some(10),
                    Vec::new(),
                ),
            },
        );
        bridge
            .on_thread_signal(mk_sig(
                protocol::ThreadSignal::Active,
                &th_seq,
                meta_seq.clone(),
                None,
                Some(90),
                None,
            ))
            .await;
        let snap_after_s6 = op.call(WaveView { wave: wave.clone() }).await.unwrap();
        assert_eq!(
            snap_after_s6
                .workers
                .iter()
                .find(|(r, _, _)| r == &role_seq)
                .unwrap()
                .2,
            WorkerPhase::Live {
                thread: th_seq.clone(),
                activity: Activity::Idle,
            }
        );
        let tracked = bridge.lookup_worker(&wave, &role_seq).await.unwrap();
        assert_eq!(
            tracked.activity,
            Activity::Idle,
            "rejected Working(90) must not flip local BbBridge state away from Idle(100)"
        );

        op.call(rex_wave_api::wave::WaveRetireWorker {
            wave: wave.clone(),
            role: role_late.clone(),
            reason: Some("cancel early".into()),
        })
        .await
        .unwrap();
        let th_late = BbThreadId::parse("th_r1_late").unwrap();
        bridge
            .on_thread_signal(mk_sig(
                protocol::ThreadSignal::Created,
                &th_late,
                mk_meta(&wave, &role_late, 1),
                None,
                Some(1),
                None,
            ))
            .await;
        let snap_late = op.call(WaveView { wave: wave.clone() }).await.unwrap();
        assert_eq!(
            snap_late
                .workers
                .iter()
                .find(|(r, _, _)| r == &role_late)
                .unwrap()
                .2,
            WorkerPhase::Retiring {
                thread: th_late,
                errored: None,
                refused: None,
            },
            "late Created on Retired(thread: None) must transition worker to Retiring(thread)"
        );

        bridge
            .handle_thread_archived(
                WaveSlug::parse("nonexistent-wave").unwrap(),
                role_seq.clone(),
                BbThreadId::parse("th_ghost").unwrap(),
                1,
            )
            .await;
        assert!(
            bridge.pending_archives.lock().unwrap().is_empty(),
            "NotFound wave archive must not stay queued in pending_archives"
        );

        struct FaultTwiceBackend {
            inner: Arc<Router>,
            faults: std::sync::atomic::AtomicUsize,
        }
        impl ErasedBackend for FaultTwiceBackend {
            fn call_as(
                &self,
                me: Principal,
                cmd: WireCommand,
            ) -> BoxFut<'_, Result<WireReply, ApiError>> {
                let inner = self.inner.clone();
                let fail = matches!(cmd, WireCommand::WaveView(_))
                    && self
                        .faults
                        .fetch_update(
                            std::sync::atomic::Ordering::SeqCst,
                            std::sync::atomic::Ordering::SeqCst,
                            |n| (n > 0).then(|| n - 1),
                        )
                        .is_ok();
                Box::pin(async move {
                    if fail {
                        Err(ApiError::Internal("transient WaveView fault".into()))
                    } else {
                        inner.dispatch(&me, cmd).await
                    }
                })
            }
            fn call_worker(
                &self,
                me: Principal,
                thread: Option<BbThreadId>,
                cmd: WireCommand,
            ) -> BoxFut<'_, Result<WireReply, ApiError>> {
                let client = self.inner.worker_client(me, thread);
                Box::pin(async move { client.call_wire(cmd).await })
            }
            fn handles_worker_wait_parking(&self) -> bool {
                false
            }
            fn parked_scope(
                &self,
                _worker: &Principal,
                _wait: &rex_wave_api::read::Wait,
            ) -> Option<(Option<RoomId>, Seq)> {
                None
            }
        }

        let wave2 = WaveSlug::parse("w-r1-arch").unwrap();
        let role_a = RoleName::parse("archw").unwrap();
        op.call(rex_wave_api::wave::WaveStart {
            spec: rex_wave_api::wave::WaveSpec {
                slug: wave2.clone(),
                project: BbProjectId::parse("proj_r1").unwrap(),
                goal: rex_wave_api::room::Body::parse("arch").unwrap(),
                defaults: AgentSpec {
                    provider: ProviderId::parse("codex").unwrap(),
                    model: None,
                    account: None,
                    reasoning: None,
                    service_tier: None,
                    permission: rex_wave_api::wave::PermissionMode::AcceptEdits,
                    workspace: rex_wave_api::wave::Workspace::ProjectDefault,
                },
                output_dir: None,
                workers: vec![rex_wave_api::wave::WorkerSpec {
                    role: role_a.clone(),
                    brief: rex_wave_api::room::Body::parse("arch worker").unwrap(),
                    agent: None,
                    output_dir: None,
                    writes: Vec::new(),
                    return_schema: None,
                }],
            },
            idem: None,
            config_defaults: Default::default(),
        })
        .await
        .unwrap();
        sys.call(WaveObserve {
            wave: wave2.clone(),
            role: role_a.clone(),
            observation: Observation::SpawnFailed {
                attempt: 1,
                error: "first failed".into(),
            },
        })
        .await
        .unwrap();
        let th_a1 = BbThreadId::parse("th_a1_stale").unwrap();
        let th_a2 = BbThreadId::parse("th_a2_live").unwrap();
        sys.call(WaveObserve {
            wave: wave2.clone(),
            role: role_a.clone(),
            observation: Observation::Spawned {
                attempt: 2,
                thread: th_a2.clone(),
            },
        })
        .await
        .unwrap();

        let bridge2 = BbBridge::with_data_dir(
            BridgeConfig {
                url: "ws://127.0.0.1:1/disabled".into(),
                token: "tok".into(),
            },
            None,
        );
        let _ = bridge2.backend.set(Arc::new(FaultTwiceBackend {
            inner: router.clone(),
            faults: std::sync::atomic::AtomicUsize::new(10),
        }));

        // Attempt-2 archive and delayed attempt-1 archive survive >8 transient WaveView faults.
        bridge2
            .on_thread_signal(mk_sig(
                protocol::ThreadSignal::Archived,
                &th_a2,
                mk_meta(&wave2, &role_a, 2),
                None,
                None,
                None,
            ))
            .await;
        bridge2
            .on_thread_signal(mk_sig(
                protocol::ThreadSignal::Archived,
                &th_a1,
                mk_meta(&wave2, &role_a, 1),
                None,
                None,
                None,
            ))
            .await;
        for _ in 0..4 {
            bridge2.drain_pending_archives().await;
        }
        assert_eq!(bridge2.pending_archives.lock().unwrap().len(), 2);

        bridge2.drain_pending_archives().await;
        assert!(bridge2.pending_archives.lock().unwrap().is_empty());
        let snap_arch = op.call(WaveView { wave: wave2 }).await.unwrap();
        assert_eq!(
            snap_arch.workers[0].2,
            WorkerPhase::Retired {
                thread: Some(th_a2),
                errored: None,
                refused: None,
            },
            "attempt-2 archive must survive >8 read faults alongside delayed attempt-1 archive"
        );

        // Stale sequenced Up::Interaction (seq 95 < Idle 100) must not reopen Blocked.
        bridge
            .on_thread_signal(protocol::Up::Interaction {
                thread_id: th_seq.to_string(),
                meta: meta_seq.clone(),
                interaction: serde_json::json!({
                    "id": "int_stale_95",
                    "payload": { "kind": "approval", "reason": "stale approval" }
                }),
                sequence: Some(95),
            })
            .await;
        let snap_after_stale_int = op.call(WaveView { wave: wave.clone() }).await.unwrap();
        assert_eq!(
            snap_after_stale_int
                .workers
                .iter()
                .find(|(r, _, _)| r == &role_seq)
                .unwrap()
                .2,
            WorkerPhase::Live {
                thread: th_seq.clone(),
                activity: Activity::Idle,
            },
            "stale Up::Interaction(95) after Idle(100) must not reopen Blocked"
        );

        // Cold journal hydration after Idle(100) + delayed TurnsSuppressed(90, ft+fe)
        // must preserve host_seq=90 and never mark needs_activity_commit=true.
        sys.call(WaveObserve {
            wave: wave.clone(),
            role: role_seq.clone(),
            observation: Observation::turns_suppressed_with_seq(
                th_seq.clone(),
                Some(90),
                vec!["ft:1:0:1".into(), "fe:t1:stale_err".into()],
            ),
        })
        .await
        .unwrap();
        let cold_bridge = BbBridge::with_data_dir(
            BridgeConfig {
                url: "ws://127.0.0.1:1/disabled".into(),
                token: "tok".into(),
            },
            None,
        );
        let _ = cold_bridge.backend.set(Arc::new(router.clone()));
        cold_bridge.observe_wave_event(
            wave.clone(),
            WaveEvent::WorkerObserved {
                role: role_seq.clone(),
                observation: Observation::Spawned {
                    attempt: 1,
                    thread: th_seq.clone(),
                },
            },
        );
        // Hydrate BEFORE the journal watcher folds Idle(100): hydration must sync
        // cold_tracked.activity to Idle alongside last_activity_host_seq=100.
        let _ = cold_bridge
            .ensure_bb_journal_suppressions_hydrated(&wave, &role_seq, &th_seq)
            .await;
        let cold_tracked = cold_bridge.lookup_worker(&wave, &role_seq).await.unwrap();
        assert_eq!(
            cold_tracked.activity,
            Activity::Idle,
            "cold hydration advancing last_activity_host_seq to 100 must also sync activity to Idle"
        );
        assert!(
            cold_tracked
                .open_tickets
                .iter()
                .all(|t| !t.needs_activity_commit),
            "hydrated stale failure ticket (seq 90 <= Idle 100) must not arm needs_activity_commit"
        );
        assert!(cold_tracked.unsaved_failure.is_none());

        // Pending late-spawn queue survives both transient WaveView read faults and
        // transient WaveObserve(Spawned) write faults, while ignoring stale-attempt metadata.
        let wave_late = WaveSlug::parse("w-r3-latespawn").unwrap();
        let role_late = RoleName::parse("latesp").unwrap();
        op.call(rex_wave_api::wave::WaveStart {
            spec: rex_wave_api::wave::WaveSpec {
                slug: wave_late.clone(),
                project: BbProjectId::parse("proj_r1").unwrap(),
                goal: rex_wave_api::room::Body::parse("late spawn").unwrap(),
                defaults: AgentSpec {
                    provider: ProviderId::parse("codex").unwrap(),
                    model: None,
                    account: None,
                    reasoning: None,
                    service_tier: None,
                    permission: rex_wave_api::wave::PermissionMode::AcceptEdits,
                    workspace: rex_wave_api::wave::Workspace::ProjectDefault,
                },
                output_dir: None,
                workers: vec![rex_wave_api::wave::WorkerSpec {
                    role: role_late.clone(),
                    brief: rex_wave_api::room::Body::parse("late worker").unwrap(),
                    agent: None,
                    output_dir: None,
                    writes: Vec::new(),
                    return_schema: None,
                }],
            },
            idem: None,
            config_defaults: Default::default(),
        })
        .await
        .unwrap();
        sys.call(WaveObserve {
            wave: wave_late.clone(),
            role: role_late.clone(),
            observation: Observation::SpawnFailed {
                attempt: 1,
                error: "retry".into(),
            },
        })
        .await
        .unwrap();
        op.call(rex_wave_api::wave::WaveRetireWorker {
            wave: wave_late.clone(),
            role: role_late.clone(),
            reason: Some("cancel before spawn".into()),
        })
        .await
        .unwrap();

        struct FaultReadAndWriteBackend {
            inner: Arc<Router>,
            read_faults: std::sync::atomic::AtomicUsize,
            write_faults: std::sync::atomic::AtomicUsize,
        }
        impl crate::ErasedBackend for FaultReadAndWriteBackend {
            fn call_as<'a>(
                &'a self,
                me: Principal,
                cmd: WireCommand,
            ) -> BoxFut<'a, Result<WireReply, ApiError>> {
                if matches!(cmd, WireCommand::WaveView(_))
                    && self
                        .read_faults
                        .fetch_update(
                            std::sync::atomic::Ordering::SeqCst,
                            std::sync::atomic::Ordering::SeqCst,
                            |n| n.checked_sub(1),
                        )
                        .is_ok()
                {
                    return Box::pin(async { Err(ApiError::Internal("read fault".into())) });
                }
                if matches!(cmd, WireCommand::WaveObserve(_))
                    && self
                        .write_faults
                        .fetch_update(
                            std::sync::atomic::Ordering::SeqCst,
                            std::sync::atomic::Ordering::SeqCst,
                            |n| n.checked_sub(1),
                        )
                        .is_ok()
                {
                    return Box::pin(async { Err(ApiError::Internal("write fault".into())) });
                }
                let client = rex_wave_runtime::LocalClient::new(self.inner.clone(), me);
                Box::pin(async move { client.call_wire(cmd).await })
            }
            fn call_worker<'a>(
                &'a self,
                me: Principal,
                thread: Option<BbThreadId>,
                cmd: WireCommand,
            ) -> BoxFut<'a, Result<WireReply, ApiError>> {
                let client = self.inner.worker_client(me, thread);
                Box::pin(async move { client.call_wire(cmd).await })
            }
            fn handles_worker_wait_parking(&self) -> bool {
                false
            }
            fn parked_scope(
                &self,
                _worker: &Principal,
                _wait: &rex_wave_api::read::Wait,
            ) -> Option<(Option<RoomId>, Seq)> {
                None
            }
        }

        let late_bridge = BbBridge::with_data_dir(
            BridgeConfig {
                url: "ws://127.0.0.1:1/disabled".into(),
                token: "tok".into(),
            },
            None,
        );
        let _ = late_bridge.backend.set(Arc::new(FaultReadAndWriteBackend {
            inner: router.clone(),
            read_faults: std::sync::atomic::AtomicUsize::new(2),
            write_faults: std::sync::atomic::AtomicUsize::new(1),
        }));
        let th_late_stale = BbThreadId::parse("th_late_a1").unwrap();
        let th_late_real = BbThreadId::parse("th_late_a2").unwrap();

        // Both signals hit transient WaveView read faults on arrival and queue in pending_late_spawns.
        late_bridge
            .on_thread_signal(mk_sig(
                protocol::ThreadSignal::Created,
                &th_late_stale,
                mk_meta(&wave_late, &role_late, 1),
                None,
                Some(1),
                None,
            ))
            .await;
        late_bridge
            .on_thread_signal(mk_sig(
                protocol::ThreadSignal::Created,
                &th_late_real,
                mk_meta(&wave_late, &role_late, 2),
                None,
                Some(2),
                None,
            ))
            .await;
        assert_eq!(late_bridge.pending_late_spawns.lock().unwrap().len(), 2);

        // First drain: stale attempt-1 is dropped on WaveView check; attempt-2 hits the 1 write fault and stays queued.
        late_bridge.drain_pending_archives().await;
        assert_eq!(late_bridge.pending_late_spawns.lock().unwrap().len(), 1);

        // Second drain: attempt-2 WaveObserve(Spawned) succeeds, transitioning Retired{None} -> Retiring{th_late_a2}.
        late_bridge.drain_pending_archives().await;
        assert!(late_bridge.pending_late_spawns.lock().unwrap().is_empty());
        let snap_late = op.call(WaveView { wave: wave_late }).await.unwrap();
        assert_eq!(
            snap_late.workers[0].2,
            WorkerPhase::Retiring {
                thread: th_late_real,
                errored: None,
                refused: None,
            }
        );
    }
}
