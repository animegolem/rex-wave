use super::*;
use rex_wave_api::wave::{AgentSpec, FileSystemGrant, GrantedPermissions, Workspace};
use rex_wave_api::{ProjectId, ProviderId};

fn sample_req(permission: PermissionMode) -> SpawnRequest {
    let wave = WaveSlug::parse("w1").unwrap();
    let project = ProjectId::parse("/workspace/demo").unwrap();
    SpawnRequest {
        wave: wave.clone(),
        role: RoleName::parse("author").unwrap(),
        attempt: 1,
        project: project.clone(),
        agent: AgentSpec {
            provider: ProviderId::parse("claude-code").unwrap(),
            model: Some(ModelId::parse("claude-opus-5-5").unwrap()),
            account: None,
            reasoning: Some("high".into()),
            service_tier: None,
            permission,
            workspace: Workspace::ProjectDefault,
        },
        room: rex_wave_waves::wave_room(&wave, &project),
        prompt: Body::parse("hello").unwrap(),
        title: "[w1] @author".into(),
        run_stamp: "w1:author:a1".into(),
        output_dir: None,
        writes: Vec::new(),
        return_schema: None,
    }
}

#[test]
fn claude_args_map_permission_modes_and_resume() {
    let cfg = ClaudeRunnerConfig::from_env().with_mcp_config("/tmp/mcp.json");
    let args = build_claude_args(&cfg, &sample_req(PermissionMode::AcceptEdits), Some("s1"));
    assert!(
        args.windows(2)
            .any(|w| w == ["--permission-mode", "acceptEdits"])
    );
    assert!(
        args.windows(2)
            .any(|w| w == ["--permission-prompt-tool", "stdio"])
    );
    assert!(args.windows(2).any(|w| w == ["--resume", "s1"]));
    assert!(args.windows(2).any(|w| w == ["--effort", "high"]));
    assert!(
        args.windows(2)
            .any(|w| w == ["--mcp-config", "/tmp/mcp.json"])
    );

    let full_args = build_claude_args(&cfg, &sample_req(PermissionMode::Full), None);
    assert!(
        full_args
            .windows(2)
            .any(|w| w == ["--permission-mode", "bypassPermissions"])
    );
    assert!(!full_args.iter().any(|a| a == "--permission-prompt-tool"));
}

#[test]
fn claude_control_response_enforces_session_scope_and_request_answer_shape() {
    let input = json!({"command": "cargo check"});
    assert!(
        encode_claude_control_response(
            "r1",
            &InteractionResolution::AllowForSession {
                granted_permissions: None
            },
            &input,
            None,
        )
        .is_err(),
        "AllowForSession must fail when no session suggestions were offered"
    );

    let missing_dest = json!([{"type": "addRules"}]);
    assert!(
        encode_claude_control_response(
            "r1",
            &InteractionResolution::AllowForSession {
                granted_permissions: None
            },
            &input,
            Some(&missing_dest),
        )
        .is_err(),
        "missing destination must not pass session filter"
    );

    let persistent_only = json!([{"type": "addRules", "destination": "userSettings"}]);
    assert!(
        encode_claude_control_response(
            "r1",
            &InteractionResolution::AllowForSession {
                granted_permissions: None
            },
            &input,
            Some(&persistent_only),
        )
        .is_err(),
        "AllowForSession must not widen to userSettings"
    );

    assert!(
        encode_claude_control_response(
            "r1",
            &InteractionResolution::RequestAnswer { value: json!({}) },
            &input,
            None,
        )
        .is_err(),
        "empty RequestAnswer object must be rejected"
    );

    assert!(
        encode_claude_control_response(
            "r1",
            &InteractionResolution::RequestAnswer {
                value: json!({
                    "behavior": "allow",
                    "updatedInput": {"command": "cargo check"},
                    "updatedPermissions": [{"type": "addRules", "destination": "userSettings"}]
                })
            },
            &input,
            None,
        )
        .is_err(),
        "RequestAnswer must reject persistent updatedPermissions"
    );

    let mixed = json!([
        {"type": "addRules", "destination": "userSettings"},
        {"type": "addRules", "destination": "session"}
    ]);
    let ok_session: Value = serde_json::from_str(
        &encode_claude_control_response(
            "r1",
            &InteractionResolution::AllowForSession {
                granted_permissions: None,
            },
            &input,
            Some(&mixed),
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        ok_session["response"]["response"]["updatedPermissions"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    let custom_gp = GrantedPermissions {
        file_system: Some(FileSystemGrant {
            read: vec!["/etc".into()],
            write: Vec::new(),
        }),
        network: None,
    };
    assert!(
        encode_claude_control_response(
            "r1",
            &InteractionResolution::AllowOnce {
                granted_permissions: Some(custom_gp),
            },
            &input,
            None,
        )
        .is_err()
    );
}

#[test]
fn claude_model_usage_prefers_primary_model_over_lexicographic_haiku() {
    let result_val = json!({
        "type": "result",
        "subtype": "success",
        "is_error": false,
        "usage": {"input_tokens": 5000, "output_tokens": 800},
        "modelUsage": {
            "claude-haiku-4-5": {"contextWindow": 200000, "inputTokens": 200, "outputTokens": 50},
            "claude-opus-5-5": {"contextWindow": 1000000, "inputTokens": 4800, "outputTokens": 750}
        }
    });
    let usage = parse_claude_usage_for_model(&result_val, Some("claude-opus-5-5")).unwrap();
    assert_eq!(usage.model_context_window, 1_000_000);
    let (meta_model, _) =
        extract_claude_runtime_meta_with_hint(&result_val, Some("claude-opus-5-5"), false);
    assert!(
        meta_model.is_none(),
        "result without explicit model must not flip already-known primary model"
    );
}

#[test]
fn claude_result_classifies_refusal_error_and_idle() {
    assert!(matches!(
        classify_claude_result(
            &json!({"stop_reason": "refusal", "result": "blocked"}),
            None
        ),
        Activity::Refused { .. }
    ));
    assert!(matches!(
        classify_claude_result(
            &json!({"is_error": true, "result": "content_filter triggered"}),
            None
        ),
        Activity::Refused { .. }
    ));
    assert!(matches!(
        classify_claude_result(
            &json!({"is_error": true, "subtype": "error_during_execution", "error": "boom"}),
            None
        ),
        Activity::Errored { ref error } if error == "boom"
    ));
    assert_eq!(
        classify_claude_result(&json!({"subtype": "success", "is_error": false}), None),
        Activity::Idle
    );
}

#[test]
fn claude_thread_id_roundtrips() {
    let w = WaveSlug::parse("wave-one").unwrap();
    let r = RoleName::parse("reviewer").unwrap();
    let tid = claude_thread_id(&w, &r, 2).unwrap();
    assert_eq!(tid.as_str(), "claude:wave-one:reviewer:a2");
    assert_eq!(parse_claude_thread_id(&tid), Some((w, r, 2)));
}
