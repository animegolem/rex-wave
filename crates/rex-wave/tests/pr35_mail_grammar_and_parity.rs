//! Hermetic CLI coverage for journal-only reads and read-only source diagnostics.
#![allow(clippy::disallowed_methods)]

#[path = "integration/common/mod.rs"]
mod common;

use common::{fresh_dir, rex_wave};
use rex_wave::daemon::mint_seat_token;
use rex_wave_api::{SeatName, StreamId};
use rex_wave_mailbridge::{MailBridge, Protection, SandboxRoot};
use rex_wave_runtime::{Hub, NoAgentFeed, ReadSide, Router, SidebarProjection};
use rex_wave_store::Journal;
use rex_wave_transport::{StateDirAuthenticator, bind_unix, serve_listener};
use serde_json::{Value, json};
use std::fs;
use std::process::Output;
use std::sync::Arc;

fn parse_json(output: &Output, code: i32) -> Value {
    assert_eq!(output.status.code(), Some(code), "{output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}

#[tokio::test]
async fn mail_read_cli_uses_full_digests_and_recipient_credentials_without_exports() {
    let dir = fresh_dir("mail-read");
    let socket = dir.0.join("daemon.sock");
    let mirror = dir.0.join("mirror");
    fs::create_dir(&mirror).unwrap();
    fs::write(mirror.join(".rex-wave-sandbox"), "test").unwrap();
    let sandbox = SandboxRoot::verify_with(&mirror, &Protection::default()).unwrap();
    let journal = Journal::open(&dir.0.join("journal.sqlite3")).unwrap();
    let hub = Hub::new(64);
    let sidebar = SidebarProjection::spawn(journal.clone(), hub.clone());
    let writer = journal.claim(StreamId::Mail).unwrap();
    let bridge = Arc::new(MailBridge::open(sandbox, journal.clone(), writer).unwrap());
    bridge.set_export_enabled(false);
    let router = Arc::new(Router {
        mail: bridge.clone(),
        ..Router::unavailable_with(Arc::new(ReadSide {
            journal,
            hub,
            sidebar,
            agents: Arc::new(NoAgentFeed),
        }))
    });
    let (listener, uid) = bind_unix(&socket).unwrap();
    let auth =
        StateDirAuthenticator::from_state_dir(SeatName::parse("owner").unwrap(), Some(uid), &dir.0);
    let server = tokio::spawn(serve_listener(listener, router, Arc::new(auth)));

    let root = dir.0.clone();
    let received = tokio::task::spawn_blocking(move || {
        let token = |name: &str| mint_seat_token(&socket, &SeatName::parse(name).unwrap()).unwrap();
        let (alice, versioned, bob, prefix) = (
            token("alice"),
            token("agent-6.2-alpha"),
            token("bob"),
            token("agent-6"),
        );
        let call = |token: &str, args: &[&str]| {
            rex_wave(&root)
                .arg("--socket")
                .arg(&socket)
                .args(["--token", token, "mail"])
                .args(args)
                .output()
                .unwrap()
        };
        let body = "abc🙂".repeat(990);
        let sent = parse_json(
            &call(
                &alice,
                &[
                    "send",
                    "--json",
                    "--to",
                    "@agent-6.2-alpha",
                    "--cc",
                    "bob",
                    "--body",
                    &body,
                    "--subject",
                    "Export disabled",
                ],
            ),
            0,
        );
        assert_eq!(sent["value"]["exported"], false);
        let sha = sent["value"]["sha256"].as_str().unwrap();
        let first = parse_json(
            &call(&versioned, &["read", "--json", &sha.to_uppercase()]),
            0,
        );
        assert_eq!(first["reply"], "mail_read");
        let page = &first["value"];
        assert_eq!(page["sha256"], sha);
        assert_eq!(page["seat"], "agent-6.2-alpha");
        assert_eq!(page["offset"], 0);
        assert_eq!(page["base64"], false);
        let offset = page["next_offset"].as_u64().unwrap().to_string();
        let last = call(&bob, &["read", sha, "--offset", &offset]);
        assert_eq!(last.status.code(), Some(0), "{last:?}");
        assert!(String::from_utf8_lossy(&last.stderr).contains("next_offset=end"));
        let full = format!(
            "{}{}",
            page["chunk"].as_str().unwrap(),
            String::from_utf8(last.stdout).unwrap()
        );
        assert_eq!(full.len() as u64, page["total_bytes"].as_u64().unwrap());
        assert!(full.ends_with(&format!("{body}\n")));
        for denied in [&alice, &prefix] {
            let out = call(denied, &["read", sha]);
            assert_eq!(out.status.code(), Some(2));
            assert!(out.stdout.is_empty());
        }
        for invalid in [&sha[..16], "mail/mutable.md"] {
            assert_eq!(call(&bob, &["read", invalid]).status.code(), Some(2));
        }
        assert_eq!(
            call(&bob, &["read", sha, "--offset", "4294967295"])
                .status
                .code(),
            Some(2)
        );
        let view = parse_json(&call(&bob, &["check", "--json"]), 0);
        assert_eq!(view["value"]["unread_count"], 1);
        let send = ["send", "--json", "--subject", "Copy", "--body", "copy"];
        assert_eq!(call(&alice, &send).status.code(), Some(2));
        for args in [["--to", "bad.name"], ["--cc", "1/2"]] {
            let out = call(&alice, &[send.as_slice(), &args].concat());
            assert_eq!(out.status.code(), Some(2));
        }
        let copy = parse_json(
            &call(&alice, &[send.as_slice(), &["--cc", "bob"]].concat()),
            0,
        );
        assert_eq!(copy["value"]["to"], json!([]));
        assert_eq!(copy["value"]["cc"], json!(["bob"]));
        full
    })
    .await
    .unwrap();
    let state = bridge.mail_state_snapshot().await;
    assert_eq!(state.messages.len(), 2);
    assert!(
        state
            .messages
            .values()
            .any(|e| e.message.raw_markdown == received)
    );
    assert!(state.acked.is_empty());
    assert!(!mirror.join("objects").exists());
    server.abort();
}

#[test]
fn offline_cli_shows_unseated_tokens_and_returns_failure_despite_identical_rebuild() {
    let dir = fresh_dir("mail-parity");
    let source = dir.0.join("source");
    let work = dir.0.join("work");
    let out = dir.0.join("shadow.jsonl");
    fs::create_dir_all(source.join("mail")).unwrap();
    fs::create_dir_all(source.join("state")).unwrap();
    let raw = "---\nfrom: alice\nto: [agent-6.2-alpha, notes.md]\ncc: bob, a.b\n---\nbody";
    fs::write(source.join("mail/letter.md"), raw).unwrap();
    let ledger = format!(
        "{}\ninvalid json\n",
        json!({"acked_by":"bad.name","sha256":"1".repeat(64)})
    );
    fs::write(source.join("state/acks.jsonl"), &ledger).unwrap();
    let shadow = rex_wave(&dir.0)
        .args([
            "mail",
            "shadow",
            "--offline",
            "--once",
            "--json",
            "--interchange",
        ])
        .arg(&source)
        .arg("--out")
        .arg(&out)
        .output()
        .unwrap();
    let summary = parse_json(&shadow, 0);
    assert_eq!(summary["unseated_addressees"], 2);
    assert_eq!(
        summary["unseated_recipients"],
        json!({"a.b":1,"notes.md":1})
    );
    let decisions = fs::read_to_string(out).unwrap();
    assert!(decisions.contains("agent-6.2-alpha") && decisions.contains("bob"));
    let verify = |as_json| {
        let mut cmd = rex_wave(&dir.0);
        cmd.args(["mail", "migrate-verify", "--interchange"])
            .arg(&source)
            .arg("--work-dir")
            .arg(&work);
        if as_json {
            cmd.arg("--json");
        }
        cmd.output().unwrap()
    };
    let report = parse_json(&verify(true), 1);
    for key in [
        "db_parity",
        "ack_parity",
        "flagged_parity",
        "dm_room_parity",
    ] {
        assert_eq!(report[key], true);
    }
    assert_eq!(report["parity_ok"], false);
    assert_eq!(report["unaccounted_ack_rows"], 0);
    assert_eq!(report["ack_reason_counts"]["unseated_acker"], 1);
    assert_eq!(report["ack_reason_counts"]["malformed_json"], 1);
    assert_eq!(report["unseated_recipient_tokens"], 2);
    assert_eq!(
        report["unseated_recipients"],
        summary["unseated_recipients"]
    );
    let text = verify(false);
    assert_eq!(text.status.code(), Some(1));
    let stdout = String::from_utf8(text.stdout).unwrap();
    for expected in [
        "ack_reason_counts=",
        "unseated_acker",
        "malformed_json",
        "unaccounted_ack_rows=0",
        "unseated_recipient_tokens=2",
        "notes.md",
        "parity_ok=false",
    ] {
        assert!(stdout.contains(expected), "missing {expected} in {stdout}");
    }
    assert_eq!(
        fs::read_to_string(source.join("state/acks.jsonl")).unwrap(),
        ledger
    );
    assert_eq!(
        fs::read_to_string(source.join("mail/letter.md")).unwrap(),
        raw
    );
}
