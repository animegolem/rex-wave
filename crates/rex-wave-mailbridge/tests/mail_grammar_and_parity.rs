//! Source accounting, durable delivery notices and export-independent mailbox reads.
#![allow(clippy::disallowed_methods)]

use base64::Engine as _;
use rex_wave_api::config::RexConfig;
use rex_wave_api::mail::*;
use rex_wave_api::*;
use rex_wave_mailbridge::{
    AliasMap, IncarnationAffinity, MailBridge, MailState, PresenceState, Protection,
    ReadOnlyInterchange, RetryState, RingPolicy, SandboxRoot, message_raw_bytes,
    migrate_verify_interchange, parse_mail_message_from_bytes, rebuild_mail_from_mirror,
    run_shadow_pass,
};
use rex_wave_runtime::{DecideCtx, Service};
use rex_wave_store::Journal;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::fs;
use std::path::Path;

fn seat(name: &str) -> SeatName {
    SeatName::parse(name).unwrap()
}

fn member(name: &str) -> Principal {
    Principal::Seat { seat: seat(name) }
}

fn digest(raw: &[u8]) -> Sha256Hex {
    Sha256Hex::parse(format!("{:x}", Sha256::digest(raw))).unwrap()
}

fn mailbox(root: &Path, export: bool) -> MailBridge {
    let mirror = root.join("mirror");
    let drop_dir = root.join("drop");
    fs::create_dir_all(mirror.join("mail")).unwrap();
    fs::create_dir_all(&drop_dir).unwrap();
    fs::write(mirror.join(".rex-wave-sandbox"), b"test\n").unwrap();
    let sandbox = SandboxRoot::verify_with(&mirror, &Protection::default()).unwrap();
    let mut config = RexConfig::default();
    config.mail.hub_owner_seat = seat("ops-lead");
    config.mail.drop_dir = Some(drop_dir);
    config.mail.export_enabled = export;
    let (_, config_rx) = tokio::sync::watch::channel(config);
    let journal = Journal::open(&root.join("journal.sqlite3")).unwrap();
    let writer = journal.claim(StreamId::Mail).unwrap();
    MailBridge::open(sandbox, journal, writer)
        .unwrap()
        .with_config_watch(config_rx)
}

async fn check(bridge: &MailBridge, name: &str) -> MailCheckView {
    let reply = bridge
        .dispatch(
            MailCommand::MailCheck(MailCheck::default()),
            DecideCtx::for_test(member(name), UnixMs(100)),
        )
        .await
        .unwrap();
    MailCheck::reply_from_wire(reply).unwrap()
}

async fn read(
    bridge: &MailBridge,
    by: Principal,
    sha: &Sha256Hex,
    offset: u32,
) -> Result<MailReadPage, ApiError> {
    let reply = bridge
        .dispatch(
            MailCommand::MailRead(MailRead {
                sha256: sha.clone(),
                offset,
            }),
            DecideCtx::for_test(by, UnixMs(100)),
        )
        .await?;
    MailRead::reply_from_wire(reply)
}

#[tokio::test]
async fn drop_banks_every_byte_delivers_valid_addresses_and_reports_each_bad_token_once() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let raw = b"---\r\nfrom: alice\r\nto: [agent-6.2-alpha, notes.md, '', agent-6.2-alpha]\r\ncc: bob (review), a.b; notes.md\r\n---\r\nbody\xff\r\n";
    let sha = digest(raw);
    let drop_path = root.join("drop/letter.md");
    let bridge = mailbox(root, true);
    fs::write(&drop_path, raw).unwrap();
    let first = bridge.reconcile().await.unwrap();
    assert_eq!((first.files_ingested, first.drop_files_consumed), (1, 1));
    assert!(!drop_path.exists());
    assert_eq!(
        fs::read(root.join(format!("mirror/objects/{sha}.md"))).unwrap(),
        raw
    );
    assert_eq!(fs::read(root.join("mirror/mail/letter.md")).unwrap(), raw);
    for recipient in ["agent-6.2-alpha", "bob"] {
        let inbox = check(&bridge, recipient).await;
        assert_eq!(inbox.unread_count, 1);
        assert_eq!(inbox.messages[0].sha256, sha);
        assert!(inbox.delivery_notices.is_empty());
    }
    assert_eq!(check(&bridge, "agent-6").await.unread_count, 0);

    // Redrop the identical file and restart with the same journal.
    fs::write(&drop_path, raw).unwrap();
    assert_eq!(bridge.reconcile().await.unwrap().files_ingested, 0);
    drop(bridge);
    let bridge = mailbox(root, true);
    assert_eq!(bridge.reconcile().await.unwrap().files_ingested, 0);
    let state = bridge.mail_state_snapshot().await;
    assert_eq!(state.messages.len(), 1);
    let message = &state.messages[&sha].message;
    assert_eq!(message_raw_bytes(message).unwrap(), raw);
    assert_eq!(message.to, [seat("agent-6.2-alpha")]);
    assert_eq!(message.cc, [seat("bob")]);
    assert_eq!(message.unseated_recipients, ["notes.md", "a.b", "notes.md"]);
    assert_eq!(state.delivery_failures.len(), 2);
    assert_eq!(state.unreconciled_failures.len(), 2);
    assert!(state.failed_keys.is_empty());
    assert!(state.rung_keys.is_empty());
    for target in ["alice", "ops-lead"] {
        let notices: Vec<_> = check(&bridge, target)
            .await
            .delivery_notices
            .into_iter()
            .filter(|n| n.status == "unseated_recipient")
            .collect();
        assert_eq!(notices.len(), 2);
        for token in ["a.b", "notes.md"] {
            assert!(
                notices
                    .iter()
                    .any(|n| n.notice.contains(token) && n.notice.contains(sha.as_str()))
            );
        }
    }
    assert!(
        check(&bridge, "postmaster")
            .await
            .delivery_notices
            .is_empty()
    );

    let rebuilt = root.join("rebuilt.sqlite3");
    rebuild_mail_from_mirror(
        &root.join("mirror"),
        &rebuilt,
        &AliasMap::empty(),
        &Protection::default(),
    )
    .unwrap();
    let rebuilt_state = MailState::from_journal(&Journal::open(&rebuilt).unwrap()).unwrap();
    assert_eq!(
        rebuilt_state.messages[&sha].message.unseated_recipients,
        message.unseated_recipients
    );
}

#[tokio::test]
async fn long_invalid_addresses_remain_distinct_and_whole_in_the_journal() {
    let dir = tempfile::tempdir().unwrap();
    let bridge = mailbox(dir.path(), false);
    let prefix = "é".repeat(3000);
    let (first, second) = (format!("{prefix}a"), format!("{prefix}b"));
    let raw = format!("---\nfrom: alice\nto: {first}, {second}, bob\n---\nbody");
    let sha = digest(raw.as_bytes());
    fs::write(dir.path().join("drop/long.md"), &raw).unwrap();
    assert_eq!(bridge.reconcile().await.unwrap().files_ingested, 1);
    let state = bridge.mail_state_snapshot().await;
    let msg = &state.messages[&sha].message;
    assert_eq!(msg.unseated_recipients, [first, second]);
    assert_eq!(msg.raw_markdown, raw);
    assert_eq!(msg.to, [seat("bob")]);
    let notices: Vec<_> = check(&bridge, "alice")
        .await
        .delivery_notices
        .into_iter()
        .filter(|n| n.status == "unseated_recipient")
        .collect();
    assert_eq!(notices.len(), 2);
    assert_ne!(notices[0].notice, notices[1].notice);
    for notice in notices {
        assert!(notice.notice.contains("[truncated:") && notice.notice.contains(sha.as_str()));
        assert!(notice.notice.len() < prefix.len());
    }
}

#[tokio::test]
async fn wholly_unseated_drop_without_a_seated_sender_still_banks_and_notifies_owner() {
    let dir = tempfile::tempdir().unwrap();
    let bridge = mailbox(dir.path(), false);
    for (name, from) in [("missing", ""), ("invalid", "from: a.b\n")] {
        let raw = format!("---\n{from}to: bad.name\n---\n{name}");
        fs::write(dir.path().join(format!("drop/{name}.md")), raw.as_bytes()).unwrap();
    }
    assert_eq!(bridge.reconcile().await.unwrap().files_ingested, 2);
    assert_eq!(bridge.reconcile().await.unwrap().files_ingested, 0);
    let state = bridge.mail_state_snapshot().await;
    assert_eq!(state.messages.len(), 2);
    assert!(
        state
            .messages
            .values()
            .all(|e| e.message.to.is_empty() && e.message.cc.is_empty())
    );
    assert_eq!(state.delivery_failures.len(), 2);
    assert!(
        state
            .delivery_failures
            .iter()
            .all(|f| f.sender_seat.is_none() && f.hub_owner_seat == seat("ops-lead"))
    );
    assert_eq!(check(&bridge, "ops-lead").await.delivery_notices.len(), 2);
    assert!(check(&bridge, "unknown").await.delivery_notices.is_empty());
}

#[tokio::test]
async fn send_requires_one_seated_recipient_across_to_and_cc() {
    let dir = tempfile::tempdir().unwrap();
    let bridge = mailbox(dir.path(), false);
    let req: MailSend =
        serde_json::from_value(json!({"to":[], "subject":"no recipients", "body":"body"})).unwrap();
    let rejected = bridge
        .dispatch(
            MailCommand::MailSend(req),
            DecideCtx::for_test(member("alice"), UnixMs(123)),
        )
        .await;
    assert!(matches!(rejected, Err(ApiError::Invalid(_))));
    assert!(bridge.mail_state_snapshot().await.messages.is_empty());
    let req: MailSend =
        serde_json::from_value(json!({"to":[], "cc":["bob"], "subject":"copy", "body":"body"}))
            .unwrap();
    let reply = bridge
        .dispatch(
            MailCommand::MailSend(req),
            DecideCtx::for_test(member("alice"), UnixMs(124)),
        )
        .await
        .unwrap();
    let sent = MailSend::reply_from_wire(reply).unwrap();
    assert!(sent.to.is_empty());
    assert_eq!(sent.cc, [seat("bob")]);
    assert_eq!(check(&bridge, "bob").await.messages[0].sha256, sent.sha256);
}

#[test]
fn recipient_annotations_do_not_create_addresses_or_unseated_tokens() {
    let dir = tempfile::tempdir().unwrap();
    let raw = br#"---
from: carol
to: alice (review, urgent), bob
cc: [dave (reviewer's note (one, two); "right ) here, too"), 'last, first']
---
body"#;
    let aliases = AliasMap::from_pairs([("last, first", "erin")]);
    let msg = parse_mail_message_from_bytes(
        "mail/test.md",
        raw,
        None,
        &[],
        None,
        &aliases,
        MailOrigin::Drop,
    );
    assert_eq!(msg.to, [seat("alice"), seat("bob")]);
    assert_eq!(msg.cc, [seat("dave"), seat("erin")]);
    assert!(msg.unseated_recipients.is_empty());

    fs::write(dir.path().join("test.md"), raw).unwrap();
    let ro = ReadOnlyInterchange::open(dir.path()).unwrap();
    let scanned = ro.scan_letters(&aliases).unwrap();
    assert_eq!(
        scanned[0].recipients,
        [seat("alice"), seat("bob"), seat("dave"), seat("erin")]
    );
    assert!(scanned[0].unseated_recipients.is_empty());
}

#[test]
fn shadow_and_ingest_share_explicit_address_diagnostics_and_alias_rules() {
    let dir = tempfile::tempdir().unwrap();
    let raw = b"---\nfrom: alice\nto: [agent-6.2-alpha, agent-6.x, ops.alias, operator, '', ' ']\ncc: bob (review), 1/2, bad..seat, @BOB\n---\nbody";
    let aliases = AliasMap::from_pairs([("ops.alias", "ops-lead")]);
    let msg = parse_mail_message_from_bytes(
        "mail/test.md",
        raw,
        None,
        &[],
        None,
        &aliases,
        MailOrigin::Drop,
    );
    assert_eq!(
        msg.to,
        [seat("agent-6.2-alpha"), seat("ops-lead"), seat("operator")]
    );
    assert_eq!(msg.cc, [seat("bob")]);
    assert_eq!(msg.unseated_recipients, ["agent-6.x", "1/2", "bad..seat"]);
    let mut old_wire = serde_json::to_value(&msg).unwrap();
    old_wire
        .as_object_mut()
        .unwrap()
        .remove("unseated_recipients");
    let old_msg: MailMessage = serde_json::from_value(old_wire.clone()).unwrap();
    assert!(old_msg.unseated_recipients.is_empty());
    assert_eq!(serde_json::to_value(&old_msg).unwrap(), old_wire);

    fs::write(dir.path().join("test.md"), raw).unwrap();
    let ro = ReadOnlyInterchange::open(dir.path()).unwrap();
    let scanned = ro.scan_letters(&aliases).unwrap();
    assert_eq!(scanned[0].unseated_recipients, msg.unseated_recipients);
    let pass = run_shadow_pass(
        &ro,
        &PresenceState::default(),
        &IncarnationAffinity::new(),
        &RetryState::new(),
        &RingPolicy::default(),
        &aliases,
        UnixMs(300),
    )
    .unwrap();
    assert_eq!(pass.unseated_addressees, 3);
    assert_eq!(pass.unseated_recipients["1/2"], 1);
    assert_eq!(pass.decisions.len(), 4);
    let lines = pass.to_jsonl();
    for name in ["agent-6.2-alpha", "ops-lead", "operator", "bob"] {
        assert!(lines.contains(&format!(r#""seat":"{name}""#)));
    }
    assert!(lines.contains("skip_operator_surface"));
}

#[tokio::test]
async fn journal_read_paginates_utf8_without_export_ack_or_an_existence_oracle() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let bridge = mailbox(root, false);
    let path = root.join("drop/unicode.md");
    let mut text = "---\nfrom: alice\nto: agent-6.2-alpha\ncc: bob\n---\n".to_owned();
    text.push_str(&"x".repeat(4095 - text.len()));
    text.push('🙂');
    text.push_str(&"é".repeat(3100));
    let sha = digest(text.as_bytes());
    fs::write(&path, &text).unwrap();
    bridge.reconcile().await.unwrap();
    assert!(!root.join(format!("mirror/objects/{sha}.md")).exists());
    fs::write(&path, "different mutable content").unwrap();
    drop(bridge);
    let bridge = mailbox(root, false);
    let request: MailRead = serde_json::from_value(json!({"sha256":sha})).unwrap();
    assert_eq!(request.offset, 0);
    let tool = TOOLS.iter().find(|m| m.name == "mail_read").unwrap();
    assert_eq!(
        (tool.family, tool.audience, tool.mutates),
        (Family::Mail, Audience::Member, false)
    );

    let mut received = String::new();
    let mut offset = 0;
    loop {
        let page = read(&bridge, member("agent-6.2-alpha"), &sha, offset)
            .await
            .unwrap();
        assert_eq!(page.sha256, sha);
        assert_eq!(page.seat, seat("agent-6.2-alpha"));
        assert_eq!(page.offset as usize, received.len());
        assert_eq!(page.total_bytes as usize, text.len());
        assert!(!page.base64 && !page.receipt_only && !page.mutated_after_ack);
        assert!((1..=4096).contains(&page.chunk.len()));
        received.push_str(&page.chunk);
        if offset == 0 {
            assert_eq!(page.next_offset, Some(4095));
        }
        let Some(next) = page.next_offset else { break };
        assert_eq!(next as usize, received.len());
        offset = next;
    }
    assert_eq!(received, text);
    let end = read(&bridge, member("bob"), &sha, text.len() as u32)
        .await
        .unwrap();
    assert!(end.chunk.is_empty() && end.next_offset.is_none());
    let op = Principal::Operator { seat: seat("bob") };
    assert_eq!(
        read(&bridge, op, &sha, 4095).await.unwrap().chunk,
        text[4095..8191]
    );
    for offset in [4096, 4097, text.len() as u32 + 1, u32::MAX] {
        assert!(matches!(
            read(&bridge, member("bob"), &sha, offset).await,
            Err(ApiError::Invalid(_))
        ));
    }
    for caller in [
        member("alice"),
        member("agent-6"),
        member("agent-6.3-alpha"),
        Principal::Operator {
            seat: seat("owner"),
        },
        Principal::Worker {
            wave: WaveSlug::parse("demo").unwrap(),
            role: RoleName::parse("bob").unwrap(),
        },
        Principal::System {
            part: SystemPart::MailBridge,
        },
    ] {
        for offset in [0, u32::MAX] {
            assert!(matches!(
                read(&bridge, caller.clone(), &sha, offset).await,
                Err(ApiError::Denied { .. })
            ));
        }
    }
    assert!(matches!(
        read(&bridge, member("bob"), &digest(b"absent"), 0).await,
        Err(ApiError::Denied { .. })
    ));
    assert_eq!(check(&bridge, "bob").await.unread_count, 1);
    assert!(bridge.mail_state_snapshot().await.ack_records.is_empty());
    assert_eq!(
        fs::read_to_string(path).unwrap(),
        "different mutable content"
    );
}

#[tokio::test]
async fn journal_read_paginates_encoded_bytes_on_quartets_and_preserves_receipt_only() {
    let dir = tempfile::tempdir().unwrap();
    let bridge = mailbox(dir.path(), false);
    let mut raw = b"---\nfrom: alice\nto: bob\nreceipt_only: true\n---\n".to_vec();
    raw.extend([0xff; 6200]);
    let sha = digest(&raw);
    let path = dir.path().join("drop/binary.md");
    fs::write(&path, &raw).unwrap();
    bridge.reconcile().await.unwrap();
    fs::remove_file(&path).unwrap();
    let encoded = base64::engine::general_purpose::STANDARD.encode(&raw);
    let mut recovered = Vec::new();
    let mut offset = 0;
    loop {
        let page = read(&bridge, member("bob"), &sha, offset).await.unwrap();
        assert!(page.base64 && page.receipt_only && !page.mutated_after_ack);
        assert_eq!(page.offset, offset);
        assert_eq!(page.total_bytes as usize, encoded.len());
        assert_eq!(page.chunk.len() % 4, 0);
        recovered.extend(
            base64::engine::general_purpose::STANDARD
                .decode(&page.chunk)
                .unwrap(),
        );
        let Some(next) = page.next_offset else { break };
        assert_eq!(next, offset + 4096);
        offset = next;
    }
    assert_eq!(recovered, raw);
    for offset in [1, 2, 3, 4097, u32::MAX] {
        assert!(matches!(
            read(&bridge, member("bob"), &sha, offset).await,
            Err(ApiError::Invalid(_))
        ));
    }
    assert!(bridge.mail_state_snapshot().await.acked.is_empty());
}

#[tokio::test]
async fn journal_read_exposes_edit_flag_but_does_not_ack_the_revision() {
    let dir = tempfile::tempdir().unwrap();
    let bridge = mailbox(dir.path(), true);
    let path = dir.path().join("mirror/mail/edit.md");
    let raw = "---\nfrom: alice\nto: bob\n---\noriginal";
    fs::write(&path, raw).unwrap();
    bridge.reconcile().await.unwrap();
    let original = digest(raw.as_bytes());
    bridge
        .dispatch(
            MailCommand::MailAck(MailAck {
                sha256: Some(original.clone()),
                ..MailAck::default()
            }),
            DecideCtx::for_test(member("bob"), UnixMs(100)),
        )
        .await
        .unwrap();
    let edited = format!("{raw} with changes");
    fs::write(&path, &edited).unwrap();
    bridge.reconcile().await.unwrap();
    let revision = digest(edited.as_bytes());
    let page = read(&bridge, member("bob"), &revision, 0).await.unwrap();
    assert!(page.mutated_after_ack);
    assert_eq!(page.chunk, edited);
    let old = read(&bridge, member("bob"), &original, 0).await.unwrap();
    assert!(!old.mutated_after_ack);
    assert_eq!(old.chunk, raw);
    assert_eq!(
        bridge
            .mail_state_snapshot()
            .await
            .acked
            .into_iter()
            .collect::<Vec<_>>(),
        [(seat("bob"), original)]
    );
}

#[test]
fn migrate_accounts_for_every_line_and_batch_item_without_fabricating_receipts() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    let work = dir.path().join("work");
    fs::create_dir_all(source.join("mail")).unwrap();
    fs::create_dir_all(source.join("state")).unwrap();
    let raw = b"---\nfrom: alice\nto: [bob, agent-6.2-alpha]\n---\nsource bytes";
    fs::write(source.join("mail/letter.md"), raw).unwrap();
    let sha = digest(raw);
    let short = &sha.as_str()[..16];
    let aliases = AliasMap::from_pairs([("bob-old", "bob"), ("legacy.alias", "agent-6.2-alpha")]);
    let lines = [
        json!({"acked_by":"bob", "letter":"mail/letter.md", "sha256":sha, "note":"original", "at_ms":135}).to_string(),
        json!({"acked_by":"@Bob-Old", "letters":[
            {"sha16":short, "note":"duplicate"},
            {"acked_by":"legacy.alias", "sha256":&short[..10]},
            {"letter":"mail/letter.md", "sha256":"no-digest"},
            {"letter":format!("other.md (sha256 {short})")},
            {"acked_by":" ", "sha256":sha},
            null
        ]}).to_string(),
        json!({"acked_by":"operator","sha256_full":sha}).to_string(),
        json!({"acked_by":"alice", "sha256":"bad-digest"}).to_string(),
        json!({"letter":"mail/letter.md","sha256":sha}).to_string(),
        json!({"seat":"alice","sha256_16":"0000000000000000"}).to_string(),
        json!({"by":"bob","letter":format!("letter.md (sha256 {short}0)")}).to_string(),
        json!({"by":"alice","letter":format!("letter.md (sha256 {short})"),"sha256":"invalid"}).to_string(),
        "  ".into(),
        json!({"kind":"note"}).to_string(),
        "true".into(),
        "broken JSON".into(),
    ];
    let ledger = format!("{}\n", lines.join("\n"));
    let ledger_path = source.join("state/acks.jsonl");
    fs::write(&ledger_path, &ledger).unwrap();
    let report =
        migrate_verify_interchange(&source, &work, &aliases, &Protection::default()).unwrap();
    assert!(report.parity_ok, "{report:#?}");
    assert_eq!(report.source_ack_lines_total, lines.len());
    assert_eq!(report.source_ack_lines_parsed, 8);
    assert_eq!(report.source_ack_lines_skipped, 1);
    assert_eq!(report.source_ack_records, 13);
    assert_eq!(report.unaccounted_ack_rows, 0);
    assert_eq!((report.imported_acks, report.rebuilt_acks), (3, 3));
    assert_eq!(
        report.ack_reason_counts.values().sum::<usize>(),
        lines.len() + 5
    );
    assert_eq!(
        json!(report.ack_reason_counts),
        json!({
            "imported":3, "duplicate":1, "unseated_acker":0, "operator_surface":0,
            "legacy_inline_sha16":2, "unresolved_short_sha":1, "missing_or_invalid_digest":4,
            "missing_acker":2, "malformed_json":1, "blank_line":1, "non_ack_row":2
        })
    );
    assert_eq!(fs::read_to_string(ledger_path).unwrap(), ledger);
    assert_eq!(fs::read(source.join("mail/letter.md")).unwrap(), raw);
    assert_eq!(fs::read_dir(work).unwrap().count(), 0);

    let mut old = json!(report);
    for key in [
        "ack_reason_counts",
        "unaccounted_ack_rows",
        "unseated_recipient_tokens",
        "unseated_recipients",
        "source_ack_lines_total",
        "source_ack_records",
    ] {
        old.as_object_mut().unwrap().remove(key);
    }
    let legacy: MailMigrateVerifyReport = serde_json::from_value(old).unwrap();
    assert!(legacy.ack_reason_counts.is_empty() && legacy.unseated_recipients.is_empty());
}

#[test]
fn parity_fails_independently_for_unseated_ackers_and_each_scanned_recipient_token() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    let work = dir.path().join("work");
    fs::create_dir_all(source.join("mail")).unwrap();
    fs::create_dir_all(source.join("state")).unwrap();
    let raw = b"---\nfrom: alice\nto: bob\n---\nvalid";
    fs::write(source.join("mail/letter.md"), raw).unwrap();
    let ledger_path = source.join("state/acks.jsonl");
    let ledger = json!({"items":[
        {"acked_by":"alice.invalid","sha256":digest(raw)},
        {"acked_by":"@","sha256":"invalid"},
        {"acked_by":"bob","sha256":digest(raw)}
    ]});
    fs::write(&ledger_path, ledger.to_string()).unwrap();
    let verify = || {
        migrate_verify_interchange(&source, &work, &AliasMap::empty(), &Protection::default())
            .unwrap()
    };
    let acks = verify();
    assert!(acks.db_parity && acks.ack_parity && acks.dm_room_parity && acks.flagged_parity);
    assert_eq!(acks.ack_reason_counts["unseated_acker"], 2);
    assert_eq!(acks.unseated_recipient_tokens, 0);
    assert_eq!(acks.unaccounted_ack_rows, 0);
    assert!(!acks.parity_ok);

    fs::remove_file(ledger_path).unwrap();
    assert!(verify().parity_ok);
    let bad =
        b"---\nfrom: alice\nto: [notes.md, bob, notes.md]\ncc: agent-6.x, operator\n---\nbody";
    for path in ["mail/a.md", "mail/b.md"] {
        fs::write(source.join(path), bad).unwrap();
    }
    let recipients = verify();
    assert!(
        recipients.db_parity
            && recipients.ack_parity
            && recipients.dm_room_parity
            && recipients.flagged_parity
    );
    assert_eq!(recipients.duplicate_content_copies, 1);
    assert_eq!(recipients.ack_reason_counts["unseated_acker"], 0);
    assert_eq!(recipients.unseated_recipient_tokens, 6);
    assert_eq!(
        json!(recipients.unseated_recipients),
        json!({"notes.md":4,"agent-6.x":2})
    );
    assert!(!recipients.parity_ok);
}
