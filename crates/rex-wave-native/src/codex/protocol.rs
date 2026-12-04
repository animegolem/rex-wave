//! Pure Codex `app-server` protocol framing, token-usage parsing, permission
//! subset validation, approval encoding, and turn classification (zero IO).

use super::*;

pub fn build_codex_args(cfg: &CodexRunnerConfig) -> Vec<String> {
    let mut args = vec!["app-server".to_owned()];
    if let (Some(bin), Some(sock)) = (&cfg.rex_wave_bin, &cfg.socket_path)
        && let (Ok(cmd_lit), Ok(sock_lit)) = (
            serde_json::to_string(&bin.to_string_lossy()),
            serde_json::to_string(&sock.to_string_lossy()),
        )
    {
        args.push("-c".to_owned());
        args.push(format!("mcp_servers.rex-wave.command={cmd_lit}"));
        args.push("-c".to_owned());
        args.push(format!(
            "mcp_servers.rex-wave.args=[\"--socket\", {sock_lit}, \"mcp\", \"--stdio\"]"
        ));
        args.push("-c".to_owned());
        args.push(format!(
            "mcp_servers.rex-wave.env_vars=[\"REX_WAVE_TOKEN\", \"REX_WAVE_SOCKET\", \"{WORKER_THREAD_ENV}\", \"BELL_GUARD\"]"
        ));
    }
    args.extend(cfg.extra_args.iter().cloned());
    args
}

pub fn codex_thread_id(
    wave: &WaveSlug,
    role: &RoleName,
    attempt: u32,
) -> Result<HostThreadId, HostError> {
    format_thread_id(CODEX_THREAD_PREFIX, wave, role, attempt)
}

pub fn parse_codex_thread_id(thread: &HostThreadId) -> Option<(WaveSlug, RoleName, u32)> {
    parse_prefixed_thread_id(CODEX_THREAD_PREFIX, thread)
}

pub fn codex_approval_and_sandbox(mode: PermissionMode) -> (&'static str, &'static str) {
    match mode {
        PermissionMode::AcceptEdits => ("on-request", "workspace-write"),
        PermissionMode::Auto => ("on-request", "workspace-write"),
        PermissionMode::Full => ("never", "danger-full-access"),
    }
}

pub(super) fn is_codex_policy_error_info(raw: &str) -> bool {
    let lower = raw.trim().to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "cyberpolicy"
            | "biopolicy"
            | "misalignmentpolicyviolation"
            | "inferencehookdenied"
            | "policycapacityunavailable"
    ) || is_refusal_stop_reason(&lower)
}

pub fn extract_codex_account_identity(account_read_res: &Value) -> Option<String> {
    let acct = account_read_res.get("account")?;
    if let Some(obj) = acct.as_object() {
        let acct_type = obj.get("type").and_then(Value::as_str).unwrap_or("");
        if acct_type == "chatgpt" {
            if let Some(email) = obj
                .get("email")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return Some(email.to_owned());
            }
            if let Some(ws) = obj
                .get("workspaceName")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return Some(ws.to_owned());
            }
        }
        return None;
    }
    None
}

/// Parses `ThreadTokenUsage` preferring `last` (current context window occupancy)
/// over cumulative `total`, and splits `cachedInputTokens` / `reasoningOutputTokens`
/// out of `inputTokens` / `outputTokens` so categories never double-count.
pub fn parse_codex_token_usage(params: &Value) -> Option<ThreadContextUsage> {
    let tu = params.get("tokenUsage").unwrap_or(params);
    if !tu.is_object() {
        return None;
    }
    let breakdown = tu
        .get("last")
        .or_else(|| tu.get("total"))
        .filter(|v| v.is_object())
        .unwrap_or(tu);

    let input = breakdown
        .get("inputTokens")
        .or_else(|| breakdown.get("input_tokens"))
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let cached = breakdown
        .get("cachedInputTokens")
        .or_else(|| breakdown.get("cached_input_tokens"))
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let output = breakdown
        .get("outputTokens")
        .or_else(|| breakdown.get("output_tokens"))
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let reasoning = breakdown
        .get("reasoningOutputTokens")
        .or_else(|| breakdown.get("reasoning_output_tokens"))
        .and_then(|v| v.as_u64())
        .unwrap_or(0);

    let uncached_input = input.saturating_sub(cached);
    let visible_output = output.saturating_sub(reasoning);
    let total = breakdown
        .get("totalTokens")
        .or_else(|| breakdown.get("total_tokens"))
        .and_then(|v| v.as_u64())
        .unwrap_or_else(|| {
            uncached_input
                .saturating_add(cached)
                .saturating_add(visible_output)
                .saturating_add(reasoning)
        });

    let model_context_window = tu
        .get("modelContextWindow")
        .or_else(|| tu.get("model_context_window"))
        .and_then(|v| v.as_u64())
        .unwrap_or(0);

    let mut categories = Vec::new();
    if uncached_input > 0 {
        categories.push(ContextCategory {
            id: "input".into(),
            label: "Input".into(),
            kind: ContextCategoryKind::Used,
            tokens: uncached_input,
        });
    }
    if cached > 0 {
        categories.push(ContextCategory {
            id: "cached_input".into(),
            label: "Cached input".into(),
            kind: ContextCategoryKind::Reserved,
            tokens: cached,
        });
    }
    if visible_output > 0 {
        categories.push(ContextCategory {
            id: "output".into(),
            label: "Output".into(),
            kind: ContextCategoryKind::Used,
            tokens: visible_output,
        });
    }
    if reasoning > 0 {
        categories.push(ContextCategory {
            id: "reasoning".into(),
            label: "Reasoning".into(),
            kind: ContextCategoryKind::Used,
            tokens: reasoning,
        });
    }
    if model_context_window > total {
        categories.push(ContextCategory {
            id: "free".into(),
            label: "Free".into(),
            kind: ContextCategoryKind::Free,
            tokens: model_context_window - total,
        });
    }

    Some(ThreadContextUsage {
        used_tokens: total,
        model_context_window,
        estimated: false,
        auto_compact_at_tokens: None,
        cost_usd: None,
        categories,
    })
}

pub fn parse_codex_approval_request(
    rpc_id: &Value,
    method: &str,
    params: &Value,
) -> Option<PendingInteraction> {
    let fallback_id = match rpc_id {
        Value::String(s) => format!("rpc-{s}"),
        Value::Number(n) => format!("rpc-{n}"),
        _ => "rpc-req".to_owned(),
    };
    let raw_id = params
        .get("approvalId")
        .or_else(|| params.get("itemId"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or(fallback_id);
    let id = HostInteractionId::parse(raw_id).ok()?;

    match method {
        "item/commandExecution/requestApproval" => {
            let cmd = params
                .get("command")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let reason = params
                .get("reason")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let summary = match (cmd, reason) {
                (Some(c), Some(r)) => format!("command `{}` ({})", truncate_summary(c, 120), r),
                (Some(c), None) => format!("command `{}`", truncate_summary(c, 160)),
                (None, Some(r)) => r.to_owned(),
                (None, None) => "Approve command execution".to_owned(),
            };
            Some(PendingInteraction {
                id,
                kind: InteractionKind::Permission,
                summary,
            })
        }
        "item/fileChange/requestApproval" => {
            let reason = params
                .get("reason")
                .or_else(|| params.get("grantRoot"))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("Approve file changes")
                .to_owned();
            Some(PendingInteraction {
                id,
                kind: InteractionKind::Permission,
                summary: reason,
            })
        }
        "item/permissions/requestApproval" => {
            let reason = params
                .get("reason")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("Approve permission request")
                .to_owned();
            Some(PendingInteraction {
                id,
                kind: InteractionKind::Permission,
                summary: reason,
            })
        }
        "item/tool/requestUserInput" => {
            let mut questions = Vec::new();
            if let Some(arr) = params.get("questions").and_then(|v| v.as_array()) {
                for q in arr {
                    let Some(qid) = q.get("id").and_then(|v| v.as_str()) else {
                        continue;
                    };
                    let prompt = q
                        .get("question")
                        .or_else(|| q.get("prompt"))
                        .or_else(|| q.get("header"))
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
                            } else if let Some(label) = o
                                .get("value")
                                .or_else(|| o.get("label"))
                                .and_then(|v| v.as_str())
                                .filter(|s| !s.is_empty())
                            {
                                options.push(label.to_owned());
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
                .unwrap_or_else(|| "Question from Codex worker".to_owned());
            Some(PendingInteraction {
                id,
                kind: InteractionKind::Question { questions },
                summary,
            })
        }
        _ => None,
    }
}

pub(super) fn encode_codex_granted_profile(gp: &GrantedPermissions) -> Value {
    let mut out = Map::new();
    if let Some(ref fs) = gp.file_system
        && (!fs.read.is_empty() || !fs.write.is_empty())
    {
        out.insert(
            "fileSystem".into(),
            json!({
                "read": fs.read,
                "write": fs.write,
            }),
        );
    }
    if let Some(ref net) = gp.network
        && let Some(enabled) = net.enabled
    {
        out.insert("network".into(), json!({ "enabled": enabled }));
    }
    Value::Object(out)
}

pub(super) fn collect_offered_fs_paths(fs_obj: &Map<String, Value>, mode: &str) -> HashSet<String> {
    let mut allowed = HashSet::new();
    if let Some(arr) = fs_obj.get(mode).and_then(Value::as_array) {
        for item in arr.iter().filter_map(Value::as_str) {
            allowed.insert(item.to_owned());
        }
    }
    if let Some(entries) = fs_obj.get("entries").and_then(Value::as_array) {
        for entry in entries {
            let access = entry.get("access").and_then(Value::as_str).unwrap_or("");
            let covers = (mode == "read" && matches!(access, "read" | "write" | "readWrite"))
                || (mode == "write" && matches!(access, "write" | "readWrite"));
            if covers
                && let Some(path_val) = entry.get("path")
                && let Some(s) = path_val
                    .as_str()
                    .or_else(|| path_val.get("path").and_then(Value::as_str))
            {
                allowed.insert(s.to_owned());
            }
        }
    }
    allowed
}

pub(super) fn collect_requested_deny_paths(fs_obj: &Map<String, Value>) -> Vec<Value> {
    let mut denies = Vec::new();
    if let Some(entries) = fs_obj.get("entries").and_then(Value::as_array) {
        for entry in entries {
            if entry.get("access").and_then(Value::as_str) == Some("deny")
                && let Some(p) = entry.get("path")
            {
                denies.push(p.clone());
            }
        }
    }
    denies
}

pub(super) fn validate_codex_grant_subset(
    gp: &GrantedPermissions,
    requested_permissions: Option<&Value>,
) -> Result<(), HostError> {
    let Some(req_obj) = requested_permissions.and_then(Value::as_object) else {
        return Ok(());
    };
    if let Some(ref net) = gp.network
        && net.enabled == Some(true)
    {
        let req_net_enabled = req_obj
            .get("network")
            .and_then(Value::as_object)
            .and_then(|n| n.get("enabled"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if !req_net_enabled {
            return Err(HostError::Rejected(
                "granted_permissions enables network access that was not requested by Codex".into(),
            ));
        }
    }
    if let Some(ref fs) = gp.file_system
        && (!fs.read.is_empty() || !fs.write.is_empty())
    {
        let Some(req_fs) = req_obj.get("fileSystem").and_then(Value::as_object) else {
            return Err(HostError::Rejected(
                "granted_permissions grants filesystem paths when Codex requested none".into(),
            ));
        };
        if !collect_requested_deny_paths(req_fs).is_empty() {
            return Err(HostError::Rejected(
                "Codex permission request contains fileSystem deny restrictions that cannot be preserved by GrantedPermissions; use RequestAnswer with explicit deny entries".into(),
            ));
        }
        let offered_read = collect_offered_fs_paths(req_fs, "read");
        let offered_write = collect_offered_fs_paths(req_fs, "write");
        for r in &fs.read {
            if !offered_read.contains(r) && !offered_write.contains(r) {
                return Err(HostError::Rejected(format!(
                    "granted_permissions read path '{r}' was not requested by Codex"
                )));
            }
        }
        for w in &fs.write {
            if !offered_write.contains(w) {
                return Err(HostError::Rejected(format!(
                    "granted_permissions write path '{w}' was not requested by Codex"
                )));
            }
        }
    }
    Ok(())
}

pub(super) fn validate_codex_fs_path_entry(path_val: &Value) -> Result<Option<String>, HostError> {
    let Some(pobj) = path_val.as_object() else {
        return Err(HostError::Rejected(
            "Codex fileSystem.entries[].path must be a JSON object".into(),
        ));
    };
    match pobj.get("type").and_then(Value::as_str) {
        Some("path") => {
            if pobj.keys().any(|k| !matches!(k.as_str(), "type" | "path")) {
                return Err(HostError::Rejected(
                    "Codex fileSystem path entry contains unknown fields".into(),
                ));
            }
            let Some(p) = pobj.get("path").and_then(Value::as_str) else {
                return Err(HostError::Rejected(
                    "Codex fileSystem path entry requires string field 'path'".into(),
                ));
            };
            Ok(Some(p.to_owned()))
        }
        Some("glob_pattern") => {
            if pobj
                .keys()
                .any(|k| !matches!(k.as_str(), "type" | "pattern"))
            {
                return Err(HostError::Rejected(
                    "Codex fileSystem glob_pattern entry contains unknown fields".into(),
                ));
            }
            if !pobj.get("pattern").is_some_and(Value::is_string) {
                return Err(HostError::Rejected(
                    "Codex fileSystem glob_pattern entry requires string field 'pattern'".into(),
                ));
            }
            Ok(None)
        }
        Some("special") => {
            if pobj.keys().any(|k| !matches!(k.as_str(), "type" | "value")) {
                return Err(HostError::Rejected(
                    "Codex fileSystem special entry contains unknown fields".into(),
                ));
            }
            let Some(vobj) = pobj.get("value").and_then(Value::as_object) else {
                return Err(HostError::Rejected(
                    "Codex fileSystem special entry requires object field 'value'".into(),
                ));
            };
            let kind = vobj.get("kind").and_then(Value::as_str).unwrap_or("");
            match kind {
                "root" | "minimal" | "tmpdir" | "slash_tmp" => {
                    if vobj.keys().any(|k| k != "kind") {
                        return Err(HostError::Rejected(format!(
                            "Codex fileSystem special '{kind}' entry allows only 'kind'"
                        )));
                    }
                }
                "project_roots" => {
                    if vobj
                        .keys()
                        .any(|k| !matches!(k.as_str(), "kind" | "subpath"))
                    {
                        return Err(HostError::Rejected(
                            "Codex fileSystem project_roots entry contains unknown fields".into(),
                        ));
                    }
                    if let Some(sp) = vobj.get("subpath")
                        && !sp.is_null()
                        && !sp.is_string()
                    {
                        return Err(HostError::Rejected(
                            "Codex fileSystem project_roots 'subpath' must be a string or null"
                                .into(),
                        ));
                    }
                }
                "unknown" => {
                    if vobj
                        .keys()
                        .any(|k| !matches!(k.as_str(), "kind" | "path" | "subpath"))
                    {
                        return Err(HostError::Rejected(
                            "Codex fileSystem unknown special entry contains unknown fields".into(),
                        ));
                    }
                    if !vobj.get("path").is_some_and(Value::is_string) {
                        return Err(HostError::Rejected(
                            "Codex fileSystem unknown special entry requires string 'path'".into(),
                        ));
                    }
                    if let Some(sp) = vobj.get("subpath")
                        && !sp.is_null()
                        && !sp.is_string()
                    {
                        return Err(HostError::Rejected(
                            "Codex fileSystem unknown special 'subpath' must be a string or null"
                                .into(),
                        ));
                    }
                }
                _ => {
                    return Err(HostError::Rejected(
                        "Codex fileSystem special entry has invalid 'kind'".into(),
                    ));
                }
            }
            Ok(None)
        }
        _ => Err(HostError::Rejected(
            "Codex fileSystem.entries[].path requires 'type' in path|glob_pattern|special".into(),
        )),
    }
}

pub(super) fn validate_codex_raw_permissions_profile(
    perms_obj: &Map<String, Value>,
    requested_permissions: Option<&Value>,
) -> Result<(), HostError> {
    for k in perms_obj.keys() {
        if !matches!(k.as_str(), "fileSystem" | "network") {
            return Err(HostError::Rejected(format!(
                "unknown field '{k}' in Codex GrantedPermissionProfile"
            )));
        }
    }

    let mut granted_net_enabled = false;
    if let Some(net_val) = perms_obj.get("network")
        && !net_val.is_null()
    {
        let Some(net_obj) = net_val.as_object() else {
            return Err(HostError::Rejected(
                "Codex permissions.network must be an object or null".into(),
            ));
        };
        for k in net_obj.keys() {
            if k != "enabled" {
                return Err(HostError::Rejected(format!(
                    "unknown field '{k}' in Codex permissions.network"
                )));
            }
        }
        if let Some(en) = net_obj.get("enabled")
            && !en.is_null()
        {
            let Some(b) = en.as_bool() else {
                return Err(HostError::Rejected(
                    "Codex permissions.network.enabled must be a boolean or null".into(),
                ));
            };
            granted_net_enabled = b;
        }
    }

    let mut granted_read_paths: Vec<String> = Vec::new();
    let mut granted_write_paths: Vec<String> = Vec::new();
    let mut granted_deny_paths: Vec<Value> = Vec::new();
    let mut granted_structured_entries: Vec<(String, Value)> = Vec::new();
    let mut granted_glob_depth: Option<u64> = None;

    if let Some(fs_val) = perms_obj.get("fileSystem")
        && !fs_val.is_null()
    {
        let Some(fs_obj) = fs_val.as_object() else {
            return Err(HostError::Rejected(
                "Codex permissions.fileSystem must be an object or null".into(),
            ));
        };
        for k in fs_obj.keys() {
            if !matches!(
                k.as_str(),
                "read" | "write" | "entries" | "globScanMaxDepth"
            ) {
                return Err(HostError::Rejected(format!(
                    "unknown field '{k}' in Codex permissions.fileSystem"
                )));
            }
        }
        if let Some(depth_val) = fs_obj.get("globScanMaxDepth")
            && !depth_val.is_null()
        {
            let Some(d) = depth_val.as_u64().filter(|&n| n >= 1) else {
                return Err(HostError::Rejected(
                    "Codex permissions.fileSystem.globScanMaxDepth must be an integer >= 1".into(),
                ));
            };
            granted_glob_depth = Some(d);
        }
        for (key, target) in [
            ("read", &mut granted_read_paths),
            ("write", &mut granted_write_paths),
        ] {
            if let Some(arr_val) = fs_obj.get(key)
                && !arr_val.is_null()
            {
                let Some(arr) = arr_val.as_array() else {
                    return Err(HostError::Rejected(format!(
                        "Codex permissions.fileSystem.{key} must be a string array or null"
                    )));
                };
                for item in arr {
                    let Some(s) = item.as_str() else {
                        return Err(HostError::Rejected(format!(
                            "Codex permissions.fileSystem.{key} entries must be strings"
                        )));
                    };
                    target.push(s.to_owned());
                }
            }
        }
        if let Some(entries_val) = fs_obj.get("entries")
            && !entries_val.is_null()
        {
            let Some(entries) = entries_val.as_array() else {
                return Err(HostError::Rejected(
                    "Codex permissions.fileSystem.entries must be an array or null".into(),
                ));
            };
            for entry in entries {
                let Some(eobj) = entry.as_object() else {
                    return Err(HostError::Rejected(
                        "Codex permissions.fileSystem.entries items must be objects".into(),
                    ));
                };
                if eobj
                    .keys()
                    .any(|k| !matches!(k.as_str(), "access" | "path"))
                {
                    return Err(HostError::Rejected(
                        "Codex permissions.fileSystem.entries item contains unknown fields".into(),
                    ));
                }
                let Some(access) = eobj.get("access").and_then(Value::as_str) else {
                    return Err(HostError::Rejected(
                        "Codex permissions.fileSystem.entries item requires string 'access'".into(),
                    ));
                };
                if !matches!(access, "read" | "write" | "deny") {
                    return Err(HostError::Rejected(
                        "Codex permissions.fileSystem.entries access must be read|write|deny"
                            .into(),
                    ));
                }
                let Some(path_val) = eobj.get("path") else {
                    return Err(HostError::Rejected(
                        "Codex permissions.fileSystem.entries item requires 'path'".into(),
                    ));
                };
                let maybe_lit = validate_codex_fs_path_entry(path_val)?;
                match (access, maybe_lit) {
                    ("read", Some(p)) => granted_read_paths.push(p),
                    ("write", Some(p)) => granted_write_paths.push(p),
                    ("deny", _) => granted_deny_paths.push(path_val.clone()),
                    (_, None) => {
                        granted_structured_entries.push((access.to_owned(), path_val.clone()))
                    }
                    _ => {}
                }
            }
        }
    }

    let has_any_grant = granted_net_enabled
        || !granted_read_paths.is_empty()
        || !granted_write_paths.is_empty()
        || !granted_structured_entries.is_empty()
        || granted_glob_depth.is_some();

    if !has_any_grant {
        return Ok(());
    }

    let Some(req_obj) = requested_permissions.and_then(Value::as_object) else {
        return Err(HostError::Rejected(
            "Codex RequestAnswer grants permissions when no permission profile was requested"
                .into(),
        ));
    };

    if granted_net_enabled {
        let req_net = req_obj
            .get("network")
            .and_then(Value::as_object)
            .and_then(|n| n.get("enabled"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if !req_net {
            return Err(HostError::Rejected(
                "Codex RequestAnswer enables network access that was not requested".into(),
            ));
        }
    }

    if !granted_read_paths.is_empty()
        || !granted_write_paths.is_empty()
        || !granted_structured_entries.is_empty()
        || granted_glob_depth.is_some()
    {
        let Some(req_fs) = req_obj.get("fileSystem").and_then(Value::as_object) else {
            return Err(HostError::Rejected(
                "Codex RequestAnswer grants fileSystem permissions when none were requested".into(),
            ));
        };
        for req_deny in collect_requested_deny_paths(req_fs) {
            if !granted_deny_paths.contains(&req_deny) {
                return Err(HostError::Rejected(
                    "Codex RequestAnswer omits a requested fileSystem deny restriction".into(),
                ));
            }
        }
        if let Some(depth) = granted_glob_depth {
            let req_depth = req_fs.get("globScanMaxDepth").and_then(Value::as_u64);
            if req_depth.is_none_or(|rd| depth > rd) {
                return Err(HostError::Rejected(
                    "Codex RequestAnswer globScanMaxDepth exceeds requested depth".into(),
                ));
            }
        }
        let offered_read = collect_offered_fs_paths(req_fs, "read");
        let offered_write = collect_offered_fs_paths(req_fs, "write");
        for r in &granted_read_paths {
            if !offered_read.contains(r) && !offered_write.contains(r) {
                return Err(HostError::Rejected(format!(
                    "Codex RequestAnswer read path '{r}' was not requested"
                )));
            }
        }
        for w in &granted_write_paths {
            if !offered_write.contains(w) {
                return Err(HostError::Rejected(format!(
                    "Codex RequestAnswer write path '{w}' was not requested"
                )));
            }
        }
        if !granted_structured_entries.is_empty() {
            let req_entries = req_fs
                .get("entries")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            for (acc, pval) in &granted_structured_entries {
                let covered = req_entries.iter().any(|re| {
                    let racc = re.get("access").and_then(Value::as_str).unwrap_or("");
                    let acc_ok = (acc == "read" && matches!(racc, "read" | "write" | "readWrite"))
                        || (acc == "write" && matches!(racc, "write" | "readWrite"));
                    acc_ok && re.get("path") == Some(pval)
                });
                if !covered {
                    return Err(HostError::Rejected(
                        "Codex RequestAnswer structured fileSystem entry was not requested".into(),
                    ));
                }
            }
        }
    }

    Ok(())
}

pub(super) fn validate_codex_request_answer(
    method: &str,
    value: &Value,
    requested_permissions: Option<&Value>,
    question_ids: Option<&HashSet<String>>,
) -> Result<Value, HostError> {
    let Some(obj) = value.as_object() else {
        return Err(HostError::Rejected(format!(
            "Codex {method} RequestAnswer must be a JSON object"
        )));
    };
    match method {
        "item/commandExecution/requestApproval" => {
            if obj.len() != 1 || !obj.contains_key("decision") {
                return Err(HostError::Rejected(
                    "Codex item/commandExecution/requestApproval RequestAnswer must contain only 'decision'"
                        .into(),
                ));
            }
            let dec = &obj["decision"];
            let valid = if let Some(s) = dec.as_str() {
                matches!(s, "accept" | "acceptForSession" | "decline" | "cancel")
            } else if let Some(d) = dec.as_object() {
                if d.len() != 1 {
                    false
                } else if let Some(amend) = d.get("acceptWithExecpolicyAmendment") {
                    amend.as_object().is_some_and(|inner| {
                        inner.len() == 1
                            && inner
                                .get("execpolicy_amendment")
                                .and_then(Value::as_array)
                                .is_some_and(|arr| arr.iter().all(Value::is_string))
                    })
                } else if let Some(net) = d.get("applyNetworkPolicyAmendment") {
                    net.as_object().is_some_and(|inner| {
                        inner.len() == 1
                            && inner
                                .get("network_policy_amendment")
                                .and_then(Value::as_object)
                                .is_some_and(|npa| {
                                    npa.len() == 2
                                        && npa
                                            .get("action")
                                            .and_then(Value::as_str)
                                            .is_some_and(|a| matches!(a, "allow" | "deny"))
                                        && npa
                                            .get("host")
                                            .and_then(Value::as_str)
                                            .is_some_and(|h| !h.trim().is_empty())
                                })
                    })
                } else {
                    false
                }
            } else {
                false
            };
            if !valid {
                return Err(HostError::Rejected(
                    "invalid 'decision' in Codex item/commandExecution/requestApproval RequestAnswer"
                        .into(),
                ));
            }
            Ok(value.clone())
        }
        "item/fileChange/requestApproval" => {
            let valid = obj.len() == 1
                && obj
                    .get("decision")
                    .and_then(Value::as_str)
                    .is_some_and(|s| {
                        matches!(s, "accept" | "acceptForSession" | "decline" | "cancel")
                    });
            if !valid {
                return Err(HostError::Rejected(
                    "Codex item/fileChange/requestApproval RequestAnswer requires only 'decision' in accept|acceptForSession|decline|cancel"
                        .into(),
                ));
            }
            Ok(value.clone())
        }
        "item/permissions/requestApproval" => {
            for k in obj.keys() {
                if !matches!(k.as_str(), "permissions" | "scope" | "strictAutoReview") {
                    return Err(HostError::Rejected(format!(
                        "unknown field '{k}' in Codex PermissionsRequestApprovalResponse"
                    )));
                }
            }
            let Some(perms_obj) = obj.get("permissions").and_then(Value::as_object) else {
                return Err(HostError::Rejected(
                    "Codex item/permissions/requestApproval RequestAnswer requires object field 'permissions'"
                        .into(),
                ));
            };
            if let Some(scope) = obj.get("scope")
                && !scope
                    .as_str()
                    .is_some_and(|s| matches!(s, "turn" | "session"))
            {
                return Err(HostError::Rejected(
                    "Codex item/permissions/requestApproval RequestAnswer 'scope' must be 'turn' or 'session'"
                        .into(),
                ));
            }
            if let Some(strict) = obj.get("strictAutoReview")
                && !strict.is_null()
                && !strict.is_boolean()
            {
                return Err(HostError::Rejected(
                    "Codex item/permissions/requestApproval RequestAnswer 'strictAutoReview' must be boolean or null"
                        .into(),
                ));
            }
            validate_codex_raw_permissions_profile(perms_obj, requested_permissions)?;
            Ok(value.clone())
        }
        "item/tool/requestUserInput" => {
            if obj.len() != 1 || !obj.contains_key("answers") {
                return Err(HostError::Rejected(
                    "Codex item/tool/requestUserInput RequestAnswer must contain only 'answers'"
                        .into(),
                ));
            }
            let Some(answers) = obj.get("answers").and_then(Value::as_object) else {
                return Err(HostError::Rejected(
                    "Codex item/tool/requestUserInput RequestAnswer requires object field 'answers'"
                        .into(),
                ));
            };
            for (qid, v) in answers {
                if let Some(allowed_qids) = question_ids
                    && !allowed_qids.contains(qid)
                {
                    return Err(HostError::Rejected(format!(
                        "unknown question id '{qid}' in Codex item/tool/requestUserInput RequestAnswer"
                    )));
                }
                let valid = v.as_object().is_some_and(|eobj| {
                    eobj.len() == 1
                        && eobj
                            .get("answers")
                            .and_then(Value::as_array)
                            .is_some_and(|arr| arr.iter().all(Value::is_string))
                });
                if !valid {
                    return Err(HostError::Rejected(
                        "Codex item/tool/requestUserInput RequestAnswer entries must be {\"answers\": [string, ...]}"
                            .into(),
                    ));
                }
            }
            Ok(value.clone())
        }
        other => Err(HostError::Rejected(format!(
            "unsupported Codex approval method {other}"
        ))),
    }
}

pub fn encode_codex_approval_result(
    method: &str,
    resolution: &InteractionResolution,
) -> Result<Value, HostError> {
    encode_codex_approval_result_full(method, resolution, None, None)
}

pub fn encode_codex_approval_result_with_request(
    method: &str,
    resolution: &InteractionResolution,
    requested_permissions: Option<&Value>,
) -> Result<Value, HostError> {
    encode_codex_approval_result_full(method, resolution, requested_permissions, None)
}

pub(super) fn encode_codex_approval_result_full(
    method: &str,
    resolution: &InteractionResolution,
    requested_permissions: Option<&Value>,
    question_ids: Option<&HashSet<String>>,
) -> Result<Value, HostError> {
    match method {
        "item/commandExecution/requestApproval" | "item/fileChange/requestApproval" => {
            match resolution {
                InteractionResolution::AllowOnce {
                    granted_permissions,
                } => {
                    reject_non_empty_granted_permissions(granted_permissions.as_ref(), method)?;
                    Ok(json!({ "decision": "accept" }))
                }
                InteractionResolution::AllowForSession {
                    granted_permissions,
                } => {
                    reject_non_empty_granted_permissions(granted_permissions.as_ref(), method)?;
                    Ok(json!({ "decision": "acceptForSession" }))
                }
                InteractionResolution::Deny => Ok(json!({ "decision": "decline" })),
                InteractionResolution::RequestAnswer { value } => {
                    validate_codex_request_answer(method, value, requested_permissions, question_ids)
                }
                _ => Err(HostError::Rejected(format!(
                    "Codex {method} supports AllowOnce, AllowForSession, Deny, or RequestAnswer"
                ))),
            }
        }
        "item/permissions/requestApproval" => match resolution {
            InteractionResolution::AllowOnce {
                granted_permissions,
            } => {
                let perms = match granted_permissions {
                    Some(gp) => {
                        validate_codex_grant_subset(gp, requested_permissions)?;
                        encode_codex_granted_profile(gp)
                    }
                    None => requested_permissions
                        .filter(|v| v.is_object())
                        .cloned()
                        .ok_or_else(|| {
                            HostError::Rejected(
                                "Codex item/permissions/requestApproval requires granted_permissions or an offered permission profile"
                                    .into(),
                            )
                        })?,
                };
                Ok(json!({
                    "permissions": perms,
                    "scope": "turn",
                }))
            }
            InteractionResolution::AllowForSession {
                granted_permissions,
            } => {
                let perms = match granted_permissions {
                    Some(gp) => {
                        validate_codex_grant_subset(gp, requested_permissions)?;
                        encode_codex_granted_profile(gp)
                    }
                    None => requested_permissions
                        .filter(|v| v.is_object())
                        .cloned()
                        .ok_or_else(|| {
                            HostError::Rejected(
                                "Codex item/permissions/requestApproval requires granted_permissions or an offered permission profile"
                                    .into(),
                            )
                        })?,
                };
                Ok(json!({
                    "permissions": perms,
                    "scope": "session",
                }))
            }
            InteractionResolution::Deny => Ok(json!({ "permissions": {} })),
            InteractionResolution::RequestAnswer { value } => {
                validate_codex_request_answer(method, value, requested_permissions, question_ids)
            }
            _ => Err(HostError::Rejected(
                "Codex item/permissions/requestApproval supports AllowOnce, AllowForSession, Deny, or RequestAnswer"
                    .into(),
            )),
        },
        "item/tool/requestUserInput" => match resolution {
            InteractionResolution::UserAnswer { answers } => {
                let mut map = Map::new();
                for (qid, ans) in answers {
                    if let Some(allowed_qids) = question_ids
                        && !allowed_qids.contains(qid)
                    {
                        return Err(HostError::Rejected(format!(
                            "unknown question id '{qid}' in Codex item/tool/requestUserInput UserAnswer"
                        )));
                    }
                    let mut list = ans.selected.clone();
                    if let Some(ft) = ans
                        .free_text
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        list.push(ft.to_owned());
                    }
                    map.insert(qid.clone(), json!({ "answers": list }));
                }
                Ok(json!({ "answers": Value::Object(map) }))
            }
            InteractionResolution::RequestAnswer { value } => {
                validate_codex_request_answer(method, value, requested_permissions, question_ids)
            }
            _ => Err(HostError::Rejected(
                "Codex item/tool/requestUserInput requires UserAnswer or RequestAnswer".into(),
            )),
        },
        other => Err(HostError::Rejected(format!(
            "unsupported Codex approval method {other}"
        ))),
    }
}

pub fn classify_codex_turn(params: &Value, prior_error: Option<&Value>) -> Activity {
    let turn = params.get("turn").unwrap_or(params);
    let status = turn
        .get("status")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .unwrap_or("completed");

    let err_obj = turn.get("error").filter(|v| !v.is_null()).or(prior_error);

    let err_msg = err_obj
        .and_then(|e| {
            e.get("message")
                .and_then(|v| v.as_str())
                .or_else(|| e.get("additionalDetails").and_then(|v| v.as_str()))
                .or_else(|| e.as_str())
        })
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let extra_details = err_obj
        .and_then(|e| e.get("additionalDetails"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let err_info_str = err_obj
        .and_then(|e| e.get("codexErrorInfo"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let has_misalignment = err_obj
        .and_then(|e| e.get("misalignment"))
        .is_some_and(|v| !v.is_null());

    if is_refusal_stop_reason(status)
        || has_misalignment
        || err_info_str.is_some_and(is_codex_policy_error_info)
        || err_msg.is_some_and(is_refusal_error_text)
        || extra_details.is_some_and(is_refusal_error_text)
    {
        let reason = match (err_info_str, err_msg) {
            (Some(code), Some(msg))
                if !msg
                    .to_ascii_lowercase()
                    .contains(&code.to_ascii_lowercase()) =>
            {
                format!("{code}: {msg}")
            }
            (_, Some(msg)) => msg.to_owned(),
            (Some(code), None) => code.to_owned(),
            (None, None) => status.to_owned(),
        };
        return Activity::Refused { reason };
    }

    if status == "failed" {
        let error = err_msg.unwrap_or("Codex turn failed").to_owned();
        return Activity::Errored { error };
    }

    Activity::Idle
}
