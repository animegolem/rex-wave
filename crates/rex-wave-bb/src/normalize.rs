//! Pure BB payload codecs and event/activity normalization.

use crate::protocol;
use rex_wave_api::read::{
    AgentEvent, AgentEventKind, ContextCategory, ContextCategoryKind, ThreadContextUsage,
};
use rex_wave_api::wave::{
    Activity, BaseBranch, InteractionKind, InteractionResolution, Observation, PendingInteraction,
    PermissionMode, Question, SteerDeliveryMode, Workspace,
};
use rex_wave_api::*;
use rex_wave_waves::SpawnRequest;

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

pub(crate) fn parse_categories(val: Option<&serde_json::Value>) -> Vec<ContextCategory> {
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

pub(crate) fn extract_user_content(content: Option<&serde_json::Value>) -> String {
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

pub(crate) fn extract_row_error_message(data: &serde_json::Value) -> Option<&str> {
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

pub(crate) fn is_retrying_provider_error(row: &serde_json::Value) -> bool {
    row.get("type").and_then(|v| v.as_str()) == Some("provider/error")
        && row
            .get("data")
            .and_then(|d| d.get("willRetry"))
            .and_then(|v| v.as_bool())
            == Some(true)
}

pub(crate) fn extract_refusal_from_row(row: &serde_json::Value) -> Option<String> {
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
pub(crate) fn extract_runtime_meta_from_row(
    row: &serde_json::Value,
) -> (Option<ModelId>, Option<String>) {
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

pub(crate) fn extract_runtime_meta_from_rows(
    rows: &[serde_json::Value],
) -> (Option<ModelId>, Option<String>) {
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

pub(crate) fn activity_from_row(row: &serde_json::Value) -> Option<Activity> {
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
pub(crate) fn derive_latest_turn_activity(rows: &[serde_json::Value]) -> Option<Activity> {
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

pub(crate) fn refusal_from_latest_turn(rows: &[serde_json::Value]) -> Option<String> {
    match derive_latest_turn_activity(rows) {
        Some(Activity::Refused { reason }) => Some(reason),
        _ => None,
    }
}

pub(crate) fn classify_missing_or_archived_thread(msg: &str) -> Option<Observation> {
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
