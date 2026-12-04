use super::*;
use rex_wave_api::wave::{FileSystemGrant, NetworkGrant};

#[test]
fn codex_approval_and_turn_classification_match_schema() {
    assert_eq!(
        codex_approval_and_sandbox(PermissionMode::AcceptEdits),
        ("on-request", "workspace-write")
    );
    assert_eq!(
        codex_approval_and_sandbox(PermissionMode::Full),
        ("never", "danger-full-access")
    );

    let cmd_req = parse_codex_approval_request(
        &json!(7),
        "item/commandExecution/requestApproval",
        &json!({"itemId": "it_1", "command": "cargo check"}),
    )
    .unwrap();
    assert_eq!(cmd_req.id.as_str(), "it_1");
    assert!(matches!(cmd_req.kind, InteractionKind::Permission));

    assert_eq!(
        encode_codex_approval_result(
            "item/commandExecution/requestApproval",
            &InteractionResolution::AllowOnce {
                granted_permissions: None,
            },
        )
        .unwrap(),
        json!({"decision": "accept"})
    );
    assert!(
        encode_codex_approval_result(
            "item/commandExecution/requestApproval",
            &InteractionResolution::RequestAnswer { value: json!({}) },
        )
        .is_err(),
        "empty RequestAnswer object must be rejected"
    );
    assert!(
        encode_codex_approval_result(
            "item/commandExecution/requestApproval",
            &InteractionResolution::RequestAnswer {
                value: json!({"decision": {"acceptWithExecpolicyAmendment": null}})
            },
        )
        .is_err(),
        "null acceptWithExecpolicyAmendment payload must be rejected"
    );
    assert!(
        encode_codex_approval_result(
            "item/commandExecution/requestApproval",
            &InteractionResolution::RequestAnswer {
                value: json!({"decision": {"acceptWithExecpolicyAmendment": {"execpolicy_amendment": ["cargo", "test"]}}})
            },
        )
        .is_ok(),
        "valid acceptWithExecpolicyAmendment string array must pass"
    );
    assert!(
        encode_codex_approval_result_with_request(
            "item/permissions/requestApproval",
            &InteractionResolution::RequestAnswer {
                value: json!({"permissions": {"network": {"enabled": true}}, "scope": "turn"})
            },
            Some(&json!({"network": {"enabled": false}})),
        )
        .is_err(),
        "raw RequestAnswer granting unrequested network must be rejected"
    );
    assert!(
        encode_codex_approval_result_with_request(
            "item/permissions/requestApproval",
            &InteractionResolution::RequestAnswer {
                value: json!({
                    "permissions": {
                        "fileSystem": {
                            "entries": [{
                                "access": "deny",
                                "path": {"type": "special", "value": {"kind": "project_roots", "subpath": 123}}
                            }]
                        }
                    }
                })
            },
            Some(&json!({})),
        )
        .is_err(),
        "deny-only project_roots entry with numeric subpath must be rejected"
    );
    assert!(
        encode_codex_approval_result_with_request(
            "item/permissions/requestApproval",
            &InteractionResolution::RequestAnswer {
                value: json!({
                    "permissions": {
                        "fileSystem": {"write": ["/repo"]}
                    }
                })
            },
            Some(&json!({
                "fileSystem": {
                    "write": ["/repo"],
                    "entries": [{"access": "deny", "path": {"type": "path", "path": "/repo/.env"}}]
                }
            })),
        )
        .is_err(),
        "enclosing grant omitting requested deny restriction must be rejected"
    );
    assert_eq!(
        encode_codex_approval_result(
            "item/fileChange/requestApproval",
            &InteractionResolution::Deny,
        )
        .unwrap(),
        json!({"decision": "decline"})
    );

    let offered_perms = json!({"network": {"enabled": true}});
    assert_eq!(
        encode_codex_approval_result_with_request(
            "item/permissions/requestApproval",
            &InteractionResolution::AllowForSession {
                granted_permissions: None,
            },
            Some(&offered_perms),
        )
        .unwrap(),
        json!({"permissions": {"network": {"enabled": true}}, "scope": "session"})
    );
    // Explicitly empty granted_permissions must NOT widen back to offered_perms.
    assert_eq!(
        encode_codex_approval_result_with_request(
            "item/permissions/requestApproval",
            &InteractionResolution::AllowOnce {
                granted_permissions: Some(GrantedPermissions {
                    file_system: Some(FileSystemGrant {
                        read: Vec::new(),
                        write: Vec::new(),
                    }),
                    network: None,
                }),
            },
            Some(&offered_perms),
        )
        .unwrap(),
        json!({"permissions": {}, "scope": "turn"})
    );
    // Granting unrequested network permission must be rejected.
    assert!(
        encode_codex_approval_result_with_request(
            "item/permissions/requestApproval",
            &InteractionResolution::AllowOnce {
                granted_permissions: Some(GrantedPermissions {
                    file_system: None,
                    network: Some(NetworkGrant {
                        enabled: Some(true),
                    }),
                }),
            },
            Some(&json!({"network": {"enabled": false}})),
        )
        .is_err()
    );
    assert_eq!(
        encode_codex_approval_result_with_request(
            "item/permissions/requestApproval",
            &InteractionResolution::Deny,
            Some(&offered_perms),
        )
        .unwrap(),
        json!({"permissions": {}})
    );

    let cfg = CodexRunnerConfig::from_env()
        .with_socket_path("/tmp/rw.sock")
        .with_rex_wave_bin("/usr/local/bin/rex-wave");
    let args = build_codex_args(&cfg);
    assert_eq!(args.first().map(String::as_str), Some("app-server"));
    assert!(
        args.iter()
            .any(|a| a.starts_with("mcp_servers.rex-wave.command="))
    );
    assert!(
        args.iter().any(
            |a| a.starts_with("mcp_servers.rex-wave.env_vars=") && a.contains("REX_WAVE_TOKEN")
        )
    );

    // Token usage prefers `last` occupancy over cumulative `total` and avoids double-counting.
    let usage = parse_codex_token_usage(&json!({
        "tokenUsage": {
            "modelContextWindow": 200000,
            "total": {
                "inputTokens": 250000,
                "cachedInputTokens": 100000,
                "outputTokens": 50000,
                "reasoningOutputTokens": 10000,
                "totalTokens": 300000
            },
            "last": {
                "inputTokens": 10000,
                "cachedInputTokens": 4000,
                "outputTokens": 2000,
                "reasoningOutputTokens": 500,
                "totalTokens": 12000
            }
        }
    }))
    .unwrap();
    assert_eq!(usage.used_tokens, 12_000);
    let cat_sum: u64 = usage
        .categories
        .iter()
        .filter(|c| c.id != "free")
        .map(|c| c.tokens)
        .sum();
    assert_eq!(cat_sum, 12_000);

    assert_eq!(
        extract_codex_account_identity(&json!({
            "account": {"type": "chatgpt", "email": "dev@example.com", "planType": "pro"},
            "requiresOpenaiAuth": true
        })),
        Some("dev@example.com".into())
    );
    assert_eq!(
        extract_codex_account_identity(&json!({
            "account": {"type": "apiKey"},
            "requiresOpenaiAuth": true
        })),
        None
    );

    assert!(matches!(
        classify_codex_turn(
            &json!({"turn": {"status": "failed", "error": {"message": "denied", "codexErrorInfo": "cyberPolicy"}}}),
            None
        ),
        Activity::Refused { .. }
    ));
    assert!(matches!(
        classify_codex_turn(
            &json!({"turn": {"status": "failed", "error": {"message": "timeout", "codexErrorInfo": "internalServerError"}}}),
            None
        ),
        Activity::Errored { ref error } if error == "timeout"
    ));
    assert_eq!(
        classify_codex_turn(&json!({"turn": {"status": "completed"}}), None),
        Activity::Idle
    );
}

#[test]
fn codex_thread_id_roundtrips() {
    let w = WaveSlug::parse("wave-two").unwrap();
    let r = RoleName::parse("author").unwrap();
    let tid = codex_thread_id(&w, &r, 3).unwrap();
    assert_eq!(tid.as_str(), "codex:wave-two:author:a3");
    assert_eq!(parse_codex_thread_id(&tid), Some((w, r, 3)));
}
