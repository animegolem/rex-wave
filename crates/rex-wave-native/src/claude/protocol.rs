//! Pure Claude Code `stream-json` protocol framing, usage parsing, control
//! response encoding, and result classification (zero IO).

use super::*;

pub fn claude_thread_id(
    wave: &WaveSlug,
    role: &RoleName,
    attempt: u32,
) -> Result<HostThreadId, HostError> {
    format_thread_id(CLAUDE_THREAD_PREFIX, wave, role, attempt)
}

pub fn parse_claude_thread_id(thread: &HostThreadId) -> Option<(WaveSlug, RoleName, u32)> {
    parse_prefixed_thread_id(CLAUDE_THREAD_PREFIX, thread)
}

pub fn claude_permission_mode(mode: PermissionMode) -> &'static str {
    match mode {
        PermissionMode::AcceptEdits => "acceptEdits",
        PermissionMode::Auto => "auto",
        PermissionMode::Full => "bypassPermissions",
    }
}

pub(super) fn resolved_mcp_config(cfg: &ClaudeRunnerConfig) -> Option<String> {
    if let Some(ref explicit) = cfg.mcp_config
        && !explicit.trim().is_empty()
    {
        return Some(explicit.clone());
    }
    let (Some(bin), Some(sock)) = (&cfg.rex_wave_bin, &cfg.socket_path) else {
        return None;
    };
    let payload = json!({
        "mcpServers": {
            "rex-wave": {
                "command": bin.to_string_lossy(),
                "args": ["--socket", sock.to_string_lossy(), "mcp", "--stdio"],
            }
        }
    });
    serde_json::to_string(&payload).ok()
}

pub fn build_claude_args(
    cfg: &ClaudeRunnerConfig,
    req: &SpawnRequest,
    resume_session_id: Option<&str>,
) -> Vec<String> {
    let mut args = vec![
        "-p".to_owned(),
        "--input-format".to_owned(),
        "stream-json".to_owned(),
        "--output-format".to_owned(),
        "stream-json".to_owned(),
        "--verbose".to_owned(),
    ];

    if let Some(sid) = resume_session_id.map(str::trim).filter(|s| !s.is_empty()) {
        args.push("--resume".to_owned());
        args.push(sid.to_owned());
    }

    if let Some(ref model) = req.agent.model {
        args.push("--model".to_owned());
        args.push(model.as_str().to_owned());
    }

    if let Some(reasoning) = req.agent.reasoning.as_deref().map(str::trim)
        && !reasoning.is_empty()
    {
        args.push("--effort".to_owned());
        args.push(reasoning.to_owned());
    }

    args.push("--permission-mode".to_owned());
    args.push(claude_permission_mode(req.agent.permission).to_owned());

    if req.agent.permission != PermissionMode::Full {
        args.push("--permission-prompt-tool".to_owned());
        args.push("stdio".to_owned());
    }

    if let Some(mcp_cfg) = resolved_mcp_config(cfg) {
        args.push("--mcp-config".to_owned());
        args.push(mcp_cfg);
    }

    args.extend(cfg.extra_args.iter().cloned());
    args
}

pub fn encode_claude_user_turn(text: &str) -> String {
    json!({
        "type": "user",
        "message": {
            "role": "user",
            "content": [
                { "type": "text", "text": text }
            ]
        }
    })
    .to_string()
}

pub(super) fn encode_claude_interrupt_request(seq: u64) -> String {
    json!({
        "type": "control_request",
        "request_id": format!("rex-int-{seq}"),
        "request": {
            "subtype": "interrupt",
        }
    })
    .to_string()
}

pub(super) fn is_explicit_session_suggestion(entry: &Value) -> bool {
    entry.is_object()
        && entry
            .get("destination")
            .and_then(Value::as_str)
            .is_some_and(|d| d.trim() == "session")
}

pub(super) fn filter_session_permission_suggestions(
    permission_suggestions: Option<&Value>,
) -> Vec<Value> {
    let Some(arr) = permission_suggestions.and_then(Value::as_array) else {
        return Vec::new();
    };
    arr.iter()
        .filter(|entry| is_explicit_session_suggestion(entry))
        .cloned()
        .collect()
}

pub(super) fn validate_claude_request_answer(value: &Value) -> Result<Value, HostError> {
    let Some(obj) = value.as_object() else {
        return Err(HostError::Rejected(
            "Claude stream-json RequestAnswer payload must be a JSON object".into(),
        ));
    };
    let Some(behavior) = obj.get("behavior").and_then(Value::as_str) else {
        return Err(HostError::Rejected(
            "Claude stream-json RequestAnswer requires string field 'behavior' ('allow' or 'deny')"
                .into(),
        ));
    };
    match behavior {
        "allow" => {
            if !obj.get("updatedInput").is_some_and(Value::is_object) {
                return Err(HostError::Rejected(
                    "Claude stream-json allow RequestAnswer requires object field 'updatedInput'"
                        .into(),
                ));
            }
            if let Some(up) = obj.get("updatedPermissions") {
                let Some(arr) = up.as_array() else {
                    return Err(HostError::Rejected(
                        "Claude stream-json RequestAnswer 'updatedPermissions' must be an array"
                            .into(),
                    ));
                };
                if arr
                    .iter()
                    .any(|entry| !is_explicit_session_suggestion(entry))
                {
                    return Err(HostError::Rejected(
                        "Claude stream-json RequestAnswer 'updatedPermissions' entries must explicitly target destination 'session'"
                            .into(),
                    ));
                }
            }
            Ok(value.clone())
        }
        "deny" => {
            if obj
                .get("message")
                .and_then(Value::as_str)
                .is_none_or(|m| m.trim().is_empty())
            {
                return Err(HostError::Rejected(
                    "Claude stream-json deny RequestAnswer requires non-empty string field 'message'"
                        .into(),
                ));
            }
            Ok(value.clone())
        }
        other => Err(HostError::Rejected(format!(
            "unsupported Claude stream-json RequestAnswer behavior '{other}'"
        ))),
    }
}

pub fn encode_claude_control_response(
    request_id: &str,
    resolution: &InteractionResolution,
    orig_input: &Value,
    permission_suggestions: Option<&Value>,
) -> Result<String, HostError> {
    let inner = match resolution {
        InteractionResolution::AllowOnce {
            granted_permissions,
        } => {
            reject_non_empty_granted_permissions(
                granted_permissions.as_ref(),
                "Claude stream-json",
            )?;
            let input_obj = if orig_input.is_object() {
                orig_input.clone()
            } else {
                json!({})
            };
            json!({
                "behavior": "allow",
                "updatedInput": input_obj,
            })
        }
        InteractionResolution::AllowForSession {
            granted_permissions,
        } => {
            reject_non_empty_granted_permissions(
                granted_permissions.as_ref(),
                "Claude stream-json",
            )?;
            let session_suggestions = filter_session_permission_suggestions(permission_suggestions);
            if session_suggestions.is_empty() {
                return Err(HostError::Rejected(
                    "Claude control_request did not offer session-scoped permission_suggestions; use AllowOnce or Deny"
                        .into(),
                ));
            }
            let input_obj = if orig_input.is_object() {
                orig_input.clone()
            } else {
                json!({})
            };
            let mut obj = Map::new();
            obj.insert("behavior".into(), Value::String("allow".into()));
            obj.insert("updatedInput".into(), input_obj);
            obj.insert(
                "updatedPermissions".into(),
                Value::Array(session_suggestions),
            );
            Value::Object(obj)
        }
        InteractionResolution::Deny => json!({
            "behavior": "deny",
            "message": "Denied by operator",
        }),
        InteractionResolution::RequestAnswer { value } => validate_claude_request_answer(value)?,
        InteractionResolution::UserAnswer { .. }
        | InteractionResolution::PluginSubmitted { .. } => {
            return Err(HostError::Rejected(
                "Claude stream-json control_response supports AllowOnce, AllowForSession, Deny, or RequestAnswer"
                    .into(),
            ));
        }
    };

    Ok(json!({
        "type": "control_response",
        "response": {
            "subtype": "success",
            "request_id": request_id,
            "response": inner,
        }
    })
    .to_string())
}

pub(super) fn encode_claude_control_error(request_id: &str, message: &str) -> String {
    json!({
        "type": "control_response",
        "response": {
            "subtype": "error",
            "request_id": request_id,
            "error": message,
        }
    })
    .to_string()
}

fn select_claude_model_usage_entry<'a>(
    val: &'a Value,
    preferred_model: Option<&str>,
) -> Option<(&'a str, &'a Map<String, Value>)> {
    let map = val.get("modelUsage")?.as_object()?;
    if let Some(pref) = preferred_model.map(str::trim).filter(|s| !s.is_empty()) {
        if let Some((k, v)) = map.get_key_value(pref)
            && let Some(obj) = v.as_object()
        {
            return Some((k.as_str(), obj));
        }
        if let Some((k, v)) = map
            .iter()
            .find(|(k, _)| k.starts_with(pref) || pref.starts_with(k.as_str()))
            && let Some(obj) = v.as_object()
        {
            return Some((k.as_str(), obj));
        }
    }
    map.iter()
        .filter_map(|(k, v)| v.as_object().map(|obj| (k.as_str(), obj)))
        .max_by_key(|(_, obj)| {
            let ctx = obj
                .get("contextWindow")
                .or_else(|| obj.get("context_window"))
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let tok = obj
                .get("inputTokens")
                .or_else(|| obj.get("input_tokens"))
                .and_then(Value::as_u64)
                .unwrap_or(0)
                .saturating_add(
                    obj.get("outputTokens")
                        .or_else(|| obj.get("output_tokens"))
                        .and_then(Value::as_u64)
                        .unwrap_or(0),
                );
            (ctx, tok)
        })
}

pub fn parse_claude_usage(val: &Value) -> Option<ThreadContextUsage> {
    parse_claude_usage_for_model(val, None)
}

pub fn parse_claude_usage_for_model(
    val: &Value,
    preferred_model: Option<&str>,
) -> Option<ThreadContextUsage> {
    let usage_obj = val.get("usage").and_then(|v| v.as_object());
    let model_usage_entry = select_claude_model_usage_entry(val, preferred_model).map(|(_, o)| o);

    if usage_obj.is_none() && model_usage_entry.is_none() {
        return None;
    }

    let get_u64 = |snake: &str, camel: &str| -> u64 {
        usage_obj
            .and_then(|u| u.get(snake).or_else(|| u.get(camel)))
            .or_else(|| model_usage_entry.and_then(|u| u.get(camel).or_else(|| u.get(snake))))
            .and_then(|v| v.as_u64())
            .unwrap_or(0)
    };

    let input = get_u64("input_tokens", "inputTokens");
    let cache_read = get_u64("cache_read_input_tokens", "cacheReadInputTokens");
    let cache_write = get_u64("cache_creation_input_tokens", "cacheCreationInputTokens");
    let output = get_u64("output_tokens", "outputTokens");

    let used_tokens = input
        .saturating_add(cache_read)
        .saturating_add(cache_write)
        .saturating_add(output);

    let model_context_window = model_usage_entry
        .and_then(|u| {
            u.get("contextWindow")
                .or_else(|| u.get("context_window"))
                .and_then(|v| v.as_u64())
        })
        .or_else(|| {
            val.get("context_window")
                .or_else(|| val.get("model_context_window"))
                .and_then(|v| v.as_u64())
        })
        .unwrap_or(0);

    let cost_usd = val
        .get("total_cost_usd")
        .or_else(|| val.get("cost_usd"))
        .and_then(|v| v.as_f64())
        .or_else(|| {
            model_usage_entry.and_then(|u| {
                u.get("costUSD")
                    .or_else(|| u.get("cost_usd"))
                    .and_then(|v| v.as_f64())
            })
        });

    let mut categories = Vec::new();
    if input > 0 {
        categories.push(ContextCategory {
            id: "input".into(),
            label: "Input".into(),
            kind: ContextCategoryKind::Used,
            tokens: input,
        });
    }
    if cache_read > 0 {
        categories.push(ContextCategory {
            id: "cache_read".into(),
            label: "Cache read".into(),
            kind: ContextCategoryKind::Reserved,
            tokens: cache_read,
        });
    }
    if cache_write > 0 {
        categories.push(ContextCategory {
            id: "cache_write".into(),
            label: "Cache write".into(),
            kind: ContextCategoryKind::Used,
            tokens: cache_write,
        });
    }
    if output > 0 {
        categories.push(ContextCategory {
            id: "output".into(),
            label: "Output".into(),
            kind: ContextCategoryKind::Used,
            tokens: output,
        });
    }
    if model_context_window > used_tokens {
        categories.push(ContextCategory {
            id: "free".into(),
            label: "Free".into(),
            kind: ContextCategoryKind::Free,
            tokens: model_context_window - used_tokens,
        });
    }

    Some(ThreadContextUsage {
        used_tokens,
        model_context_window,
        estimated: false,
        auto_compact_at_tokens: None,
        cost_usd,
        categories,
    })
}

pub(super) fn merge_assistant_and_result_usage(
    mut occupancy: ThreadContextUsage,
    result_usage: &ThreadContextUsage,
) -> ThreadContextUsage {
    if result_usage.cost_usd.is_some() {
        occupancy.cost_usd = result_usage.cost_usd;
    }
    if occupancy.model_context_window == 0 && result_usage.model_context_window > 0 {
        occupancy.model_context_window = result_usage.model_context_window;
        occupancy.categories.retain(|c| c.id != "free");
        if occupancy.model_context_window > occupancy.used_tokens {
            occupancy.categories.push(ContextCategory {
                id: "free".into(),
                label: "Free".into(),
                kind: ContextCategoryKind::Free,
                tokens: occupancy.model_context_window - occupancy.used_tokens,
            });
        }
    }
    occupancy
}

pub fn extract_claude_runtime_meta(val: &Value) -> (Option<ModelId>, Option<String>) {
    extract_claude_runtime_meta_with_hint(val, None, true)
}

pub(super) fn extract_claude_runtime_meta_with_hint(
    val: &Value,
    preferred_model: Option<&str>,
    allow_model_usage_fallback: bool,
) -> (Option<ModelId>, Option<String>) {
    let msg = val.get("message");
    let explicit_model = val
        .get("model")
        .and_then(|v| v.as_str())
        .or_else(|| msg.and_then(|m| m.get("model")).and_then(|v| v.as_str()))
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let model_raw = explicit_model.or_else(|| {
        allow_model_usage_fallback
            .then(|| select_claude_model_usage_entry(val, preferred_model).map(|(k, _)| k))
            .flatten()
    });
    let model = model_raw.and_then(|s| ModelId::parse(s).ok());

    let account = val
        .get("actual_account")
        .or_else(|| val.get("actualAccount"))
        .or_else(|| val.get("account_email"))
        .or_else(|| val.get("accountEmail"))
        .or_else(|| val.get("account"))
        .or_else(|| val.get("billing_account"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    (model, account)
}

pub fn classify_claude_result(val: &Value, prior_refusal: Option<&str>) -> Activity {
    let stop_reason = val
        .get("stop_reason")
        .or_else(|| val.get("stopReason"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let subtype = val
        .get("subtype")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let is_error = val
        .get("is_error")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);

    let text_msg = val
        .get("error")
        .and_then(|v| v.as_str())
        .or_else(|| {
            val.get("errors")
                .and_then(|v| v.as_array())
                .and_then(|arr| arr.first())
                .and_then(|v| v.as_str())
        })
        .or_else(|| val.get("result").and_then(|v| v.as_str()))
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let refusal_reason = stop_reason
        .filter(|sr| is_refusal_stop_reason(sr))
        .or_else(|| subtype.filter(|st| is_refusal_stop_reason(st)))
        .or(prior_refusal);

    if let Some(sr) = refusal_reason {
        let reason = match text_msg {
            Some(m) if !m.to_ascii_lowercase().contains(&sr.to_ascii_lowercase()) => {
                format!("{sr}: {m}")
            }
            Some(m) => m.to_owned(),
            None => sr.to_owned(),
        };
        return Activity::Refused { reason };
    }

    if let Some(msg) = text_msg
        && (is_error || subtype.is_some_and(|s| s.starts_with("error")))
        && is_refusal_error_text(msg)
    {
        return Activity::Refused {
            reason: msg.to_owned(),
        };
    }

    if is_error || subtype.is_some_and(|s| s.starts_with("error")) {
        let error = text_msg
            .or(subtype)
            .unwrap_or("Claude turn failed")
            .to_owned();
        return Activity::Errored { error };
    }

    Activity::Idle
}

pub(super) fn extract_tool_result_summary(content: Option<&Value>) -> String {
    let Some(val) = content else {
        return String::new();
    };
    if let Some(s) = val.as_str() {
        return truncate_summary(s, 240);
    }
    if let Some(arr) = val.as_array() {
        let mut parts = Vec::new();
        for item in arr {
            if let Some(t) = item.get("text").and_then(|v| v.as_str()) {
                parts.push(t);
            } else if let Some(s) = item.as_str() {
                parts.push(s);
            }
        }
        if !parts.is_empty() {
            return truncate_summary(&parts.join("\n"), 240);
        }
    }
    truncate_summary(&val.to_string(), 240)
}
