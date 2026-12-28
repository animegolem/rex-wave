//! Lossless mirror rebuild and read-only interchange migration verification.

use super::*;
use crate::acks::{AliasMap, normalize_letter_path};
use crate::shadow::ReadOnlyInterchange;
use crate::{MAX_LETTER_BYTES, SANDBOX_FILE_MODE, sha256_bytes, sha256_short16};
use rex_wave_api::mail::*;
use rex_wave_api::room::{RoomEvent, RoomId};
use rex_wave_api::*;
use rex_wave_fs::{OutsidePath, ProtectedRootsGuard, Protection, SandboxError};
use rex_wave_store::{Appended, Journal};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::Ordering;

/// Report returned by [`rebuild_mail_from_mirror`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MailRebuildReport {
    pub mirror_dir: PathBuf,
    pub journal_path: PathBuf,
    pub messages_rebuilt: usize,
    pub acks_rebuilt: usize,
    pub mutated_after_ack_flagged: usize,
    pub dm_rooms_projected: usize,
    pub thread_channels_projected: usize,
    pub fts_indexed: usize,
}

fn verify_journal_parent_outside_protected(
    journal_path: &Path,
    protection: &Protection,
) -> Result<PathBuf, SandboxError> {
    if journal_path
        .components()
        .any(|c| matches!(c, Component::ParentDir))
    {
        return Err(SandboxError::Io(format!(
            "journal path {} must not contain '..'",
            journal_path.display()
        )));
    }
    let guard = ProtectedRootsGuard::resolve(protection)?;
    let lex = rex_wave_fs::lexical_normalize(journal_path)?;
    guard.check(&lex, journal_path)?;
    let canon_prefix = rex_wave_fs::canonicalize_existing_prefix(&lex)?;
    guard.check(&canon_prefix, journal_path)?;
    if let Some(parent) = lex.parent() {
        verify_or_create_dir_outside(&guard, parent)?;
    }
    Ok(lex)
}

/// Rebuilds a complete `journal.sqlite3` (including `StreamId::Mail`, SQLite FTS5,
/// `mutated_after_ack` flags, and `RoomId::Direct`/multi-seat channel projections)
/// from `<mirror>` (`objects/*.md` + working tree + `state/acks.jsonl`) alone.
pub fn rebuild_mail_from_mirror(
    mirror_dir: &Path,
    journal_path: &Path,
    aliases: &AliasMap,
    protection: &Protection,
) -> Result<MailRebuildReport, SandboxError> {
    let ro = ReadOnlyInterchange::open(mirror_dir)?;
    let verified_journal = verify_journal_parent_outside_protected(journal_path, protection)?;

    let acks_report = ro.read_acks(aliases)?;
    let index_records = match rex_wave_fs::read_regular_bounded(
        &ro.root().join("state").join("mail-index.jsonl"),
        MAX_INDEX_FILE_BYTES,
    ) {
        Ok(bytes) => {
            let text = std::str::from_utf8(&bytes).map_err(|_| {
                SandboxError::Io("corrupt non-UTF-8 content in state/mail-index.jsonl".into())
            })?;
            parse_mail_index_jsonl_strict(text)?
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(SandboxError::Io(format!("read mail-index.jsonl: {e}"))),
    };
    let mut index_by_sha: BTreeMap<Sha256Hex, MirrorIndexRecord> = BTreeMap::new();
    let mut first_ord_by_sha: BTreeMap<Sha256Hex, usize> = BTreeMap::new();
    let mut idem_records_by_sha: BTreeMap<Sha256Hex, Vec<MirrorIndexRecord>> = BTreeMap::new();
    let mut audiences_by_sha: BTreeMap<Sha256Hex, Vec<(Vec<SeatName>, Vec<SeatName>)>> =
        BTreeMap::new();
    let mut seen_idem_keys: HashSet<IdemKey> = HashSet::new();
    for (ord, rec) in index_records.into_iter().enumerate() {
        first_ord_by_sha.entry(rec.sha256.clone()).or_insert(ord);
        if let Some(ref sidem) = rec.send_idem
            && seen_idem_keys.insert(sidem.clone())
        {
            idem_records_by_sha
                .entry(rec.sha256.clone())
                .or_default()
                .push(rec.clone());
        }
        let aud_list = audiences_by_sha.entry(rec.sha256.clone()).or_default();
        let aud_pair = (rec.to.clone(), rec.cc.clone());
        if !aud_list.contains(&aud_pair) {
            aud_list.push(aud_pair);
        }
        index_by_sha
            .entry(rec.sha256.clone())
            .and_modify(|existing| merge_index_record(existing, &rec))
            .or_insert(rec);
    }

    let working = scan_working_tree_dir(ro.root(), aliases, false)
        .map_err(|e| SandboxError::Io(e.to_string()))?;
    let blobs = scan_object_blobs(ro.root()).map_err(|e| SandboxError::Io(e.to_string()))?;

    let mut on_disk_working_heads: BTreeMap<String, Sha256Hex> = BTreeMap::new();
    for f in &working {
        if let Some(norm) = normalize_letter_path(&f.rel_path) {
            on_disk_working_heads.insert(norm.canonical, f.sha256.clone());
        }
    }

    // Collect all unique sha256 content blobs from working tree + objects/.
    struct RebuiltCandidate {
        rel_path: String,
        box_seat: Option<SeatName>,
        extra_recipients: Vec<SeatName>,
        raw_bytes: Vec<u8>,
        mtime_ms: Option<UnixMs>,
    }

    let mut by_sha: BTreeMap<Sha256Hex, RebuiltCandidate> = BTreeMap::new();
    for f in working {
        by_sha
            .entry(f.sha256.clone())
            .and_modify(|existing| {
                let prefer_new =
                    f.rel_path.starts_with("mail/") && !existing.rel_path.starts_with("mail/");
                if prefer_new {
                    if let Some(prev_seat) = existing.box_seat.take()
                        && !existing.extra_recipients.contains(&prev_seat)
                    {
                        existing.extra_recipients.push(prev_seat);
                    }
                    existing.rel_path = f.rel_path.clone();
                    existing.box_seat = f.box_seat.clone();
                }
                if let Some(ref seat) = f.box_seat
                    && !existing.extra_recipients.contains(seat)
                {
                    existing.extra_recipients.push(seat.clone());
                }
            })
            .or_insert_with(|| RebuiltCandidate {
                rel_path: f.rel_path,
                box_seat: f.box_seat,
                extra_recipients: Vec::new(),
                raw_bytes: f.raw_bytes,
                mtime_ms: f.mtime_ms,
            });
    }

    // Build sha16 lookup for resolving 16-hex ack records against discovered messages.
    let sha16_map = build_sha16_index(by_sha.keys().chain(blobs.iter().map(|(s, _, _)| s)));

    // Resolve all ack records from state/acks.jsonl into canonical (seat, sha256, path, ts, note).
    let mut resolved_acks: BTreeMap<(SeatName, Sha256Hex), (String, UnixMs, Option<String>)> =
        BTreeMap::new();
    let mut ack_path_by_sha: BTreeMap<Sha256Hex, String> = BTreeMap::new();
    for rec in &acks_report.records {
        let Ok((seat, sha, rel, ack_at, note)) = resolve_ack_record(
            rec,
            |s| sha16_map.get(s).and_then(Clone::clone),
            |sha| {
                index_by_sha
                    .get(sha)
                    .map(|i| i.path.clone())
                    .or_else(|| by_sha.get(sha).map(|c| c.rel_path.clone()))
            },
            UnixMs(0),
        ) else {
            continue;
        };
        ack_path_by_sha
            .entry(sha.clone())
            .or_insert_with(|| rel.clone());
        resolved_acks
            .entry((seat, sha))
            .or_insert((rel, ack_at, note));
    }

    // Merge blobs that are no longer at their working-tree path (e.g. pre-edit historical blobs).
    for (sha, raw_bytes, mtime_ms) in blobs {
        by_sha.entry(sha.clone()).or_insert_with(|| {
            let rel_path = index_by_sha
                .get(&sha)
                .map(|i| i.path.clone())
                .or_else(|| ack_path_by_sha.get(&sha).cloned())
                .unwrap_or_else(|| infer_blob_fallback_path(&sha, &raw_bytes));
            RebuiltCandidate {
                rel_path,
                box_seat: None,
                extra_recipients: Vec::new(),
                raw_bytes,
                mtime_ms,
            }
        });
    }

    // Strictly verify that EVERY indexed sha256 in `state/mail-index.jsonl` has
    // content bytes present in either the working tree or `objects/<sha256>.md`.
    for indexed_sha in index_by_sha.keys() {
        if !by_sha.contains_key(indexed_sha) {
            return Err(SandboxError::Io(format!(
                "incomplete mirror: missing working-tree and object bytes for indexed sha256 {indexed_sha}"
            )));
        }
    }

    let (canonical_ack_index, acked_shas) = build_canonical_ack_index(&resolved_acks);

    struct RebuiltMessageRow {
        final_msg: MailMessage,
        first_ord: usize,
        mutated_after_ack: bool,
        prior_ack_sha: Option<String>,
        idem_bindings: Vec<MirrorIndexRecord>,
        historical_audiences: Vec<(Vec<SeatName>, Vec<SeatName>)>,
        default_send_by: Option<Principal>,
    }

    let mut parsed_messages: Vec<RebuiltMessageRow> = Vec::with_capacity(by_sha.len());
    let mut send_authors: BTreeMap<Sha256Hex, Principal> = BTreeMap::new();

    for (cand_sha, cand) in by_sha {
        let idx_rec = index_by_sha.get(&cand_sha);
        let eff_path = idx_rec
            .map(|r| r.path.as_str())
            .unwrap_or(cand.rel_path.as_str());
        let mut msg = parse_mail_message_from_bytes(
            eff_path,
            &cand.raw_bytes,
            cand.box_seat.as_ref(),
            &cand.extra_recipients,
            cand.mtime_ms,
            aliases,
            MailOrigin::Mirror,
        );
        if let Some(r) = idx_rec {
            apply_index_provenance(&mut msg, r);
            for s in &cand.extra_recipients {
                if !msg.to.contains(s) && !msg.cc.contains(s) {
                    msg.to.push(s.clone());
                }
            }
            if let Some(ref bs) = cand.box_seat
                && !msg.to.contains(bs)
                && !msg.cc.contains(bs)
            {
                msg.to.push(bs.clone());
            }
            msg.room = derive_mail_room(
                &msg.from,
                &msg.to,
                &msg.cc,
                msg.topic.as_deref(),
                &msg.subject,
                &msg.sha256,
            );
            if let Some(ref author) = r.send_by {
                send_authors.insert(msg.sha256.clone(), author.clone());
            }
        }
        let (mutated_after_ack, prior_ack_sha) = match idx_rec {
            Some(r) => (r.mutated_after_ack, r.prior_ack_sha.clone()),
            None => {
                let prior = if acked_shas.contains(&msg.sha256) {
                    None
                } else {
                    canonical_ack_index.mutated_after_ack("", eff_path, &msg.sha256, aliases)
                };
                (prior.is_some(), prior)
            }
        };
        let idem_bindings = idem_records_by_sha.remove(&cand_sha).unwrap_or_default();
        let mut historical_audiences = audiences_by_sha.remove(&cand_sha).unwrap_or_default();
        let final_aud = (msg.to.clone(), msg.cc.clone());
        if !historical_audiences.contains(&final_aud) {
            historical_audiences.push(final_aud);
        }
        parsed_messages.push(RebuiltMessageRow {
            first_ord: first_ord_by_sha
                .get(&cand_sha)
                .copied()
                .unwrap_or(usize::MAX),
            final_msg: msg,
            mutated_after_ack,
            prior_ack_sha,
            idem_bindings,
            historical_audiences,
            default_send_by: idx_rec.and_then(|r| r.send_by.clone()),
        });
    }
    let parsed_messages = order_items_parent_first(
        parsed_messages,
        |r| &r.final_msg,
        |r| {
            (
                r.final_msg.created_at,
                r.first_ord,
                r.final_msg.sha256.clone(),
            )
        },
    );

    let journal = Journal::open(&verified_journal).map_err(|e| SandboxError::Io(e.to_string()))?;
    let mut mail_writer = journal
        .claim(StreamId::Mail)
        .map_err(|e| SandboxError::Io(e.to_string()))?;
    let sys_by = Principal::System {
        part: SystemPart::MailBridge,
    };

    let mut last_committed_by_path: BTreeMap<String, Sha256Hex> = BTreeMap::new();
    let mut messages_rebuilt = 0usize;
    let mut mutated_after_ack_flagged = 0usize;
    let mut non_flagged_for_rooms = Vec::new();
    let mut seen_room_projections: HashSet<(RoomId, Sha256Hex)> = HashSet::new();

    for row in &parsed_messages {
        let mut committed_to: Vec<SeatName>;
        let committed_cc: Vec<SeatName>;

        if !row.idem_bindings.is_empty() {
            let first_b = &row.idem_bindings[0];
            committed_to = first_b.to.clone();
            committed_cc = first_b.cc.clone();
            for (b_idx, b_rec) in row.idem_bindings.iter().enumerate() {
                let Some(ref sidem) = b_rec.send_idem else {
                    continue;
                };
                let mut bound_msg = row.final_msg.clone();
                bound_msg.to = b_rec.to.clone();
                bound_msg.cc = b_rec.cc.clone();
                bound_msg.room = derive_mail_room(
                    &bound_msg.from,
                    &bound_msg.to,
                    &bound_msg.cc,
                    bound_msg.topic.as_deref(),
                    &bound_msg.subject,
                    &bound_msg.sha256,
                );
                let by = b_rec
                    .send_by
                    .as_ref()
                    .or(row.default_send_by.as_ref())
                    .unwrap_or(&sys_by);
                let appended = mail_writer
                    .append(
                        by,
                        bound_msg.created_at,
                        Some(sidem),
                        vec![Event::Mail(MailEvent::MessageCommitted {
                            message: Box::new(bound_msg),
                            mutated_after_ack: row.mutated_after_ack,
                            prior_ack_sha: row.prior_ack_sha.clone(),
                            send_idem: Some(sidem.clone()),
                        })],
                    )
                    .map_err(|e| SandboxError::Io(e.to_string()))?;
                if b_idx == 0 && matches!(appended, Appended::Fresh(_)) {
                    messages_rebuilt += 1;
                    if row.mutated_after_ack {
                        mutated_after_ack_flagged += 1;
                    }
                }
                if !row.final_msg.path.starts_with("objects")
                    && let Some(norm) = normalize_letter_path(&row.final_msg.path.to_string_lossy())
                {
                    last_committed_by_path.insert(norm.canonical, row.final_msg.sha256.clone());
                }
            }
        } else {
            let (init_to, init_cc) = row
                .historical_audiences
                .first()
                .cloned()
                .unwrap_or_else(|| (row.final_msg.to.clone(), row.final_msg.cc.clone()));
            committed_to = init_to.clone();
            committed_cc = init_cc.clone();
            let mut init_msg = row.final_msg.clone();
            init_msg.to = init_to;
            init_msg.cc = init_cc;
            init_msg.room = derive_mail_room(
                &init_msg.from,
                &init_msg.to,
                &init_msg.cc,
                init_msg.topic.as_deref(),
                &init_msg.subject,
                &init_msg.sha256,
            );
            let idem = IdemKey::parse(format!("mail_msg:{}", init_msg.sha256))
                .map_err(|e| SandboxError::Io(e.to_string()))?;
            let by = row.default_send_by.as_ref().unwrap_or(&sys_by);
            let appended = mail_writer
                .append(
                    by,
                    init_msg.created_at,
                    Some(&idem),
                    vec![Event::Mail(MailEvent::MessageCommitted {
                        message: Box::new(init_msg),
                        mutated_after_ack: row.mutated_after_ack,
                        prior_ack_sha: row.prior_ack_sha.clone(),
                        send_idem: None,
                    })],
                )
                .map_err(|e| SandboxError::Io(e.to_string()))?;
            if matches!(appended, Appended::Fresh(_)) {
                messages_rebuilt += 1;
                if row.mutated_after_ack {
                    mutated_after_ack_flagged += 1;
                }
                if !row.final_msg.path.starts_with("objects")
                    && let Some(norm) = normalize_letter_path(&row.final_msg.path.to_string_lossy())
                {
                    last_committed_by_path.insert(norm.canonical, row.final_msg.sha256.clone());
                }
            }
        }

        // Replay audience expansion steps so `MailState::from_journal` reproduces
        // both the final `to` list and every intermediate `historical_audiences` step.
        for (aud_to, _) in &row.historical_audiences {
            let step_add: Vec<SeatName> = aud_to
                .iter()
                .filter(|s| !committed_to.contains(s) && !committed_cc.contains(s))
                .cloned()
                .collect();
            if !step_add.is_empty() {
                for s in &step_add {
                    committed_to.push(s.clone());
                }
                mail_writer
                    .append(
                        &sys_by,
                        row.final_msg.created_at,
                        None,
                        vec![Event::Mail(MailEvent::RecipientsAdded {
                            sha256: row.final_msg.sha256.clone(),
                            to: step_add,
                        })],
                    )
                    .map_err(|e| SandboxError::Io(e.to_string()))?;
            }
        }

        if !row.mutated_after_ack {
            for (aud_to, aud_cc) in &row.historical_audiences {
                let mut msg_for_room = row.final_msg.clone();
                msg_for_room.to = aud_to.clone();
                msg_for_room.cc = aud_cc.clone();
                msg_for_room.room = derive_mail_room(
                    &msg_for_room.from,
                    &msg_for_room.to,
                    &msg_for_room.cc,
                    msg_for_room.topic.as_deref(),
                    &msg_for_room.subject,
                    &msg_for_room.sha256,
                );
                if let Some(ref r) = msg_for_room.room
                    && seen_room_projections.insert((r.clone(), msg_for_room.sha256.clone()))
                {
                    non_flagged_for_rooms.push(msg_for_room);
                }
            }
        }
    }

    // Restore exact on-disk working-tree head per path (`A -> B -> A` restoration).
    for (canon_path, on_disk_sha) in &on_disk_working_heads {
        if last_committed_by_path.get(canon_path) != Some(on_disk_sha) {
            mail_writer
                .append(
                    &sys_by,
                    UnixMs(0),
                    None,
                    vec![Event::Mail(MailEvent::PathHeadUpdated {
                        path: PathBuf::from(canon_path),
                        sha256: on_disk_sha.clone(),
                    })],
                )
                .map_err(|e| SandboxError::Io(e.to_string()))?;
        }
    }

    let mut acks_rebuilt = 0usize;
    for ((seat, sha), (rel, ack_at, note)) in &resolved_acks {
        let idem_hash = sha256_short16(&format!("ack/2\n{seat}\n{sha}"));
        let idem = IdemKey::parse(format!("ack:{idem_hash}"))
            .map_err(|e| SandboxError::Io(e.to_string()))?;
        let appended = mail_writer
            .append(
                &sys_by,
                *ack_at,
                Some(&idem),
                vec![Event::Mail(MailEvent::Acked {
                    path: PathBuf::from(rel),
                    sha256: sha.clone(),
                    seat: Some(seat.clone()),
                    note: note.clone(),
                })],
            )
            .map_err(|e| SandboxError::Io(e.to_string()))?;
        if matches!(appended, Appended::Fresh(_)) {
            acks_rebuilt += 1;
        }
    }
    drop(mail_writer);

    let (dm_rooms_projected, thread_channels_projected) =
        project_messages_to_journal_rooms_with_authors(
            &journal,
            &non_flagged_for_rooms,
            &send_authors,
        )
        .map_err(|e| SandboxError::Io(e.to_string()))?;
    let fts_backfilled = journal
        .backfill_mail_fts()
        .map_err(|e| SandboxError::Io(e.to_string()))?;

    Ok(MailRebuildReport {
        mirror_dir: ro.root().to_path_buf(),
        journal_path: verified_journal,
        messages_rebuilt,
        acks_rebuilt,
        mutated_after_ack_flagged,
        dm_rooms_projected,
        thread_channels_projected,
        fts_indexed: messages_rebuilt.max(fts_backfilled),
    })
}

fn create_exclusive_verify_subdir(base: &Path) -> Result<PathBuf, SandboxError> {
    use std::os::unix::fs::DirBuilderExt as _;
    for attempt in 0u64..128 {
        let nonce = DROP_CLAIM_NONCE.fetch_add(1, Ordering::Relaxed);
        let candidate = base.join(format!(
            "verify-{}-{nonce:08x}-{attempt}",
            std::process::id()
        ));
        match fs::DirBuilder::new().mode(0o700).create(&candidate) {
            Ok(()) => return Ok(candidate),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(SandboxError::Io(e.to_string())),
        }
    }
    Err(SandboxError::Io(
        "exhausted exclusive migrate-verify run directory names".into(),
    ))
}

struct ExclusiveDirGuard(PathBuf);

impl Drop for ExclusiveDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CanonicalMailProjection {
    id: String,
    from: String,
    to: Vec<SeatName>,
    cc: Vec<SeatName>,
    unseated_recipients: Vec<String>,
    subject: String,
    body: String,
    path: PathBuf,
    priority: LetterPriority,
    topic: Option<String>,
    in_reply_to: Option<String>,
    refs: Vec<String>,
    created_at: UnixMs,
    receipt_only: bool,
    room: Option<RoomId>,
    mutated_after_ack: bool,
    prior_ack_sha: Option<String>,
}

fn canonical_mail_projections(state: &MailState) -> BTreeMap<Sha256Hex, CanonicalMailProjection> {
    state
        .messages
        .iter()
        .map(|(sha, e)| {
            let m = &e.message;
            (
                sha.clone(),
                CanonicalMailProjection {
                    id: m.id.clone(),
                    from: m.from.clone(),
                    to: m.to.clone(),
                    cc: m.cc.clone(),
                    unseated_recipients: m.unseated_recipients.clone(),
                    subject: m.subject.clone(),
                    body: m.body.clone(),
                    path: m.path.clone(),
                    priority: m.priority,
                    topic: m.topic.clone(),
                    in_reply_to: m.in_reply_to.clone(),
                    refs: m.refs.clone(),
                    created_at: m.created_at,
                    receipt_only: m.receipt_only,
                    room: m.room.clone(),
                    mutated_after_ack: e.mutated_after_ack,
                    prior_ack_sha: e.prior_ack_sha.clone(),
                },
            )
        })
        .collect()
}

type CanonicalAckSnapshot = BTreeMap<(SeatName, Sha256Hex), (PathBuf, Option<String>, UnixMs)>;

fn canonical_ack_snapshot(state: &MailState) -> CanonicalAckSnapshot {
    state
        .ack_records
        .iter()
        .map(|(k, rec)| (k.clone(), (rec.path.clone(), rec.note.clone(), rec.at)))
        .collect()
}

type RoomPostSnapshot = BTreeMap<
    RoomId,
    (
        BTreeSet<Principal>,
        Vec<(Principal, String, Option<Seq>, Vec<Label>)>,
    ),
>;

fn snapshot_all_rooms(journal: &Journal) -> Result<RoomPostSnapshot, SandboxError> {
    let mut out = BTreeMap::new();
    for (stream, _) in journal
        .streams()
        .map_err(|e| SandboxError::Io(e.to_string()))?
    {
        let StreamId::Room { room } = stream.clone() else {
            continue;
        };
        let mut members = BTreeSet::new();
        let mut posts = Vec::new();
        let mut after = Seq::ORIGIN;
        loop {
            let page = journal
                .read(&stream, after, 512)
                .map_err(|e| SandboxError::Io(e.to_string()))?;
            if page.is_empty() {
                break;
            }
            for env in page {
                after = env.seq;
                match env.event {
                    Event::Room(RoomEvent::MemberJoined { member, .. }) => {
                        members.insert(member);
                    }
                    Event::Room(RoomEvent::MemberLeft { member }) => {
                        members.remove(&member);
                    }
                    Event::Room(RoomEvent::Posted {
                        body, re, labels, ..
                    }) => {
                        posts.push((env.by, body.as_str().to_owned(), re, labels));
                    }
                    _ => {}
                }
            }
        }
        out.insert(room, (members, posts));
    }
    Ok(out)
}

fn unique_source_digest(index: &BTreeMap<&str, &Sha256Hex>, prefix: &str) -> Option<Sha256Hex> {
    let mut matches = index
        .range(prefix..)
        .take_while(|(key, _)| key.starts_with(prefix));
    let (_, sha) = matches.next()?;
    matches.next().is_none().then(|| (*sha).clone())
}

/// Runs the strictly read-only migration + delete-journal + lossless-rebuild
/// verification gate over `interchange_dir`, writing ONLY inside an exclusive
/// scratch subdirectory beneath `work_dir` (verified outside `protected-roots`
/// AND outside `interchange_dir` BEFORE creating any directory).
pub fn migrate_verify_interchange(
    interchange_dir: &Path,
    work_dir: &Path,
    aliases: &AliasMap,
    protection: &Protection,
) -> Result<MailMigrateVerifyReport, SandboxError> {
    let ro = ReadOnlyInterchange::open(interchange_dir)?;

    // Strictly verify work_dir is outside BOTH protected-roots AND interchange_dir BEFORE mkdir!
    let guard = ProtectedRootsGuard::resolve(protection)?;
    let lex_work = rex_wave_fs::lexical_normalize(work_dir)?;
    guard.check(&lex_work, work_dir)?;
    let existing_prefix = rex_wave_fs::canonicalize_existing_prefix(&lex_work)?;
    guard.check(&existing_prefix, work_dir)?;
    let resolved_work = rex_wave_fs::resolve_path_preserving_symlinks(&lex_work)
        .unwrap_or_else(|_| lex_work.clone());
    if resolved_work.starts_with(ro.root())
        || ro.root().starts_with(&resolved_work)
        || lex_work.starts_with(ro.root())
        || ro.root().starts_with(&lex_work)
    {
        return Err(SandboxError::Production(work_dir.to_path_buf()));
    }

    let verified_work = verify_or_create_dir_outside(&guard, work_dir)?;
    OutsidePath::verify(&verified_work.join("probe"), ro.root())
        .map_err(|e| SandboxError::Production(PathBuf::from(e.to_string())))?;

    // Create an exclusively owned per-run scratch directory so pre-existing files
    // in `--work-dir` (such as an existing `journal.sqlite3`) are never touched or unlinked.
    let run_dir = create_exclusive_verify_subdir(&verified_work)?;
    let _run_cleanup = ExclusiveDirGuard(run_dir.clone());

    let mirror_dir = run_dir.join("mirror");
    let journal1_path = run_dir.join("journal.sqlite3");
    let journal2_path = run_dir.join("journal-rebuilt.sqlite3");

    let mirror = MirrorTarget::open_verified(&mirror_dir, None, protection)?;
    rex_wave_fs::write_atomic_path(
        &mirror.path().join(crate::MARKER_FILE),
        b"rex-wave migrate-verify sandbox\n",
        SANDBOX_FILE_MODE,
        false,
    )
    .map_err(|e| SandboxError::Io(e.to_string()))?;

    // 1. Read source interchange strictly read-only.
    let acks_report = ro.read_acks(aliases)?;
    let scanned_raw = ro.scan_letters_raw(aliases)?;
    let source_files_scanned = scanned_raw.len();

    struct SourceEntry {
        rel_path: String,
        all_paths: Vec<String>,
        box_seat: Option<SeatName>,
        extra_recipients: Vec<SeatName>,
        raw_bytes: Vec<u8>,
        seen_at: UnixMs,
    }
    let mut by_sha: BTreeMap<Sha256Hex, SourceEntry> = BTreeMap::new();
    let mut unseated_recipients = BTreeMap::new();
    for (letter, raw_bytes) in scanned_raw {
        for token in letter.unseated_recipients {
            *unseated_recipients.entry(token).or_insert(0usize) += 1;
        }
        let box_seat = letter.rel_path.split_once('/').and_then(|(first, _)| {
            if first == "mail" || first == "to-desktop" {
                None
            } else {
                first
                    .strip_prefix("to-")
                    .and_then(|raw| aliases.canonical_seat_name(raw))
            }
        });
        by_sha
            .entry(letter.sha256.clone())
            .and_modify(|existing| {
                if !existing.all_paths.contains(&letter.rel_path) {
                    existing.all_paths.push(letter.rel_path.clone());
                }
                let prefer_new =
                    letter.rel_path.starts_with("mail/") && !existing.rel_path.starts_with("mail/");
                if prefer_new {
                    if let Some(prev_seat) = existing.box_seat.take()
                        && !existing.extra_recipients.contains(&prev_seat)
                    {
                        existing.extra_recipients.push(prev_seat);
                    }
                    existing.rel_path = letter.rel_path.clone();
                    existing.box_seat = box_seat.clone();
                } else if let Some(ref seat) = box_seat
                    && !existing.extra_recipients.contains(seat)
                {
                    existing.extra_recipients.push(seat.clone());
                }
                for r in &letter.recipients {
                    if !existing.extra_recipients.contains(r) {
                        existing.extra_recipients.push(r.clone());
                    }
                }
            })
            .or_insert_with(|| SourceEntry {
                all_paths: vec![letter.rel_path.clone()],
                rel_path: letter.rel_path,
                box_seat,
                extra_recipients: letter.recipients,
                raw_bytes,
                seen_at: letter.seen_at,
            });
    }
    let unique_sha256_count = by_sha.len();
    let duplicate_content_copies = source_files_scanned.saturating_sub(unique_sha256_count);

    let unseated_recipient_tokens = unseated_recipients.values().sum();
    let digest_index: BTreeMap<_, _> = by_sha.keys().map(|sha| (sha.as_str(), sha)).collect();
    let mut ack_reason_counts: BTreeMap<String, usize> = [
        "imported",
        "duplicate",
        "unseated_acker",
        "operator_surface",
        "legacy_inline_sha16",
        "unresolved_short_sha",
        "missing_or_invalid_digest",
        "missing_acker",
    ]
    .into_iter()
    .map(|key| (key.to_owned(), 0))
    .collect();
    ack_reason_counts.insert("malformed_json".into(), acks_report.skipped_lines.len());
    if acks_report.blank_lines != 0 {
        ack_reason_counts.insert("blank_line".into(), acks_report.blank_lines);
    }
    if acks_report.non_ack_rows != 0 {
        ack_reason_counts.insert("non_ack_row".into(), acks_report.non_ack_rows);
    }
    let mut resolved_acks: BTreeMap<(SeatName, Sha256Hex), (String, UnixMs, Option<String>)> =
        BTreeMap::new();
    for rec in &acks_report.records {
        let reason = match resolve_ack_record(
            rec,
            |prefix| unique_source_digest(&digest_index, prefix),
            |sha| by_sha.get(sha).map(|c| c.rel_path.clone()),
            UnixMs(0),
        ) {
            Ok((seat, sha, rel, ack_at, note)) => {
                if let std::collections::btree_map::Entry::Vacant(slot) =
                    resolved_acks.entry((seat, sha))
                {
                    slot.insert((rel, ack_at, note));
                    "imported"
                } else {
                    "duplicate"
                }
            }
            Err("unseated_acker")
                if rec
                    .raw_seat
                    .as_deref()
                    .is_some_and(|s| aliases.is_operator_surface(s)) =>
            {
                "operator_surface"
            }
            Err(reason) => reason,
        };
        *ack_reason_counts.entry(reason.to_owned()).or_default() += 1;
    }
    let unaccounted_ack_rows = acks_report
        .expanded_rows
        .abs_diff(ack_reason_counts.values().sum());

    let (canonical_ack_index, acked_shas) = build_canonical_ack_index(&resolved_acks);

    // 2. Import into temporary journal1 + export to temporary mirror.
    let journal1 = Journal::open(&journal1_path).map_err(|e| SandboxError::Io(e.to_string()))?;
    let mut writer1 = journal1
        .claim(StreamId::Mail)
        .map_err(|e| SandboxError::Io(e.to_string()))?;
    let sys_by = Principal::System {
        part: SystemPart::MailBridge,
    };

    let mut imported_msgs_for_rooms: Vec<MailMessage> = Vec::with_capacity(by_sha.len());
    let mut expected_working_paths: Vec<(PathBuf, Sha256Hex)> = Vec::with_capacity(by_sha.len());
    let mut index_jsonl_buf = String::new();
    let mut sample_query_word: Option<String> = None;

    for src in by_sha.values() {
        let msg = parse_mail_message_from_bytes(
            &src.rel_path,
            &src.raw_bytes,
            src.box_seat.as_ref(),
            &src.extra_recipients,
            Some(src.seen_at),
            aliases,
            MailOrigin::Import,
        );
        if sample_query_word.is_none() {
            sample_query_word = msg
                .subject
                .split(|c: char| !c.is_ascii_alphanumeric())
                .find(|w| w.len() >= 5)
                .map(str::to_owned);
        }
        let prior_ack_sha = if acked_shas.contains(&msg.sha256) {
            None
        } else {
            canonical_ack_index.mutated_after_ack("", &src.rel_path, &msg.sha256, aliases)
        };
        let mutated_after_ack = prior_ack_sha.is_some();

        let idem = IdemKey::parse(format!("mail_msg:{}", msg.sha256))
            .map_err(|e| SandboxError::Io(e.to_string()))?;
        writer1
            .append(
                &sys_by,
                msg.created_at,
                Some(&idem),
                vec![Event::Mail(MailEvent::MessageCommitted {
                    message: Box::new(msg.clone()),
                    mutated_after_ack,
                    prior_ack_sha: prior_ack_sha.clone(),
                    send_idem: None,
                })],
            )
            .map_err(|e| SandboxError::Io(e.to_string()))?;

        // Export immutable blob + canonical working-tree file + any additional box paths.
        mirror
            .export_blob_if_absent(&msg.sha256, &src.raw_bytes)
            .map_err(|e| SandboxError::Io(e.to_string()))?;
        let canon_main = normalize_letter_path(&msg.path.to_string_lossy()).map(|n| n.canonical);
        let wt_created = mirror
            .export_working_tree_if_absent(&msg.path, &src.raw_bytes)
            .map_err(|e| SandboxError::Io(e.to_string()))?;
        if wt_created {
            expected_working_paths.push((msg.path.clone(), msg.sha256.clone()));
        }
        for extra_p in &src.all_paths {
            let canon_extra = normalize_letter_path(extra_p).map(|n| n.canonical);
            if extra_p != &src.rel_path && canon_extra != canon_main {
                let extra_created = mirror
                    .export_working_tree_if_absent(Path::new(extra_p), &src.raw_bytes)
                    .map_err(|e| SandboxError::Io(e.to_string()))?;
                if extra_created {
                    expected_working_paths.push((PathBuf::from(extra_p), msg.sha256.clone()));
                }
            }
        }

        let norm_path = normalize_letter_path(&msg.path.to_string_lossy())
            .map(|n| n.canonical)
            .unwrap_or_else(|| msg.path.to_string_lossy().into_owned());
        let idx_rec = MirrorIndexRecord {
            schema: 1,
            sha256: msg.sha256.clone(),
            path: norm_path,
            to: msg.to.clone(),
            cc: msg.cc.clone(),
            created_at_ms: msg.created_at.0,
            mutated_after_ack,
            prior_ack_sha,
            origin: msg.origin,
            send_idem: None,
            send_by: None,
        };
        let idx_line =
            serde_json::to_string(&idx_rec).map_err(|e| SandboxError::Io(e.to_string()))?;
        index_jsonl_buf.push_str(&idx_line);
        index_jsonl_buf.push('\n');

        if !mutated_after_ack {
            imported_msgs_for_rooms.push(msg);
        }
    }

    let mut acks_jsonl_buf = String::new();
    for ((seat, sha), (rel, ack_at, note)) in &resolved_acks {
        let idem_hash = sha256_short16(&format!("ack/2\n{seat}\n{sha}"));
        let idem = IdemKey::parse(format!("ack:{idem_hash}"))
            .map_err(|e| SandboxError::Io(e.to_string()))?;
        writer1
            .append(
                &sys_by,
                *ack_at,
                Some(&idem),
                vec![Event::Mail(MailEvent::Acked {
                    path: PathBuf::from(rel),
                    sha256: sha.clone(),
                    seat: Some(seat.clone()),
                    note: note.clone(),
                })],
            )
            .map_err(|e| SandboxError::Io(e.to_string()))?;
        let line = format_ack_jsonl_value(seat, sha, rel, *ack_at, note.as_deref());
        acks_jsonl_buf.push_str(&line.to_string());
        acks_jsonl_buf.push('\n');
    }
    drop(writer1);

    let state_dir = mirror
        .ensure_subdir_segments(&["state"])
        .map_err(|e| SandboxError::Io(e.to_string()))?;
    rex_wave_fs::write_atomic_path(
        &state_dir.join("acks.jsonl"),
        acks_jsonl_buf.as_bytes(),
        SANDBOX_FILE_MODE,
        true,
    )
    .map_err(|e| SandboxError::Io(e.to_string()))?;
    rex_wave_fs::write_atomic_path(
        &state_dir.join("mail-index.jsonl"),
        index_jsonl_buf.as_bytes(),
        SANDBOX_FILE_MODE,
        true,
    )
    .map_err(|e| SandboxError::Io(e.to_string()))?;

    let (imported_dm_rooms, imported_thread_channels) =
        project_messages_to_journal_rooms(&journal1, &imported_msgs_for_rooms)
            .map_err(|e| SandboxError::Io(e.to_string()))?;

    // Verify 100% on-disk blob & non-colliding working-tree sha256 parity.
    let mut blob_parity_count = 0usize;
    for sha in by_sha.keys() {
        let blob_path = mirror
            .path()
            .join("objects")
            .join(format!("{}.md", sha.as_str()));
        let bytes = rex_wave_fs::read_regular_bounded(&blob_path, MAX_LETTER_BYTES)
            .map_err(|e| SandboxError::Io(e.to_string()))?;
        if &sha256_bytes(&bytes) == sha {
            blob_parity_count += 1;
        }
    }
    let mut working_tree_parity_count = 0usize;
    for (rel, expected_sha) in &expected_working_paths {
        let wt_path = mirror.path().join(rel);
        let bytes = rex_wave_fs::read_regular_bounded(&wt_path, MAX_LETTER_BYTES)
            .map_err(|e| SandboxError::Io(e.to_string()))?;
        if &sha256_bytes(&bytes) == expected_sha {
            working_tree_parity_count += 1;
        }
    }

    // Snapshot full per-message projections, ack records, flags, and all room streams BEFORE deleting journal1.
    let state1 = MailState::from_journal(&journal1).map_err(|e| SandboxError::Io(e.to_string()))?;
    let db1 = state1.db_set();
    let proj1 = canonical_mail_projections(&state1);
    let acks1 = canonical_ack_snapshot(&state1);
    let flagged1 = state1.flagged_shas.clone();
    let rooms1 = snapshot_all_rooms(&journal1)?;
    drop(journal1);

    // 3. Delete journal1 (and WAL/SHM sidecars inside the exclusive run_dir), then rebuild from mirror alone!
    for suffix in ["", "-wal", "-shm"] {
        let mut p = journal1_path.as_os_str().to_os_string();
        p.push(suffix);
        let _ = fs::remove_file(PathBuf::from(p));
    }

    let rebuilt = rebuild_mail_from_mirror(mirror.path(), &journal2_path, aliases, protection)?;
    let journal2 = Journal::open(&journal2_path).map_err(|e| SandboxError::Io(e.to_string()))?;
    let state2 = MailState::from_journal(&journal2).map_err(|e| SandboxError::Io(e.to_string()))?;
    let db2 = state2.db_set();
    let proj2 = canonical_mail_projections(&state2);
    let acks2 = canonical_ack_snapshot(&state2);
    let flagged2 = state2.flagged_shas.clone();
    let rooms2 = snapshot_all_rooms(&journal2)?;

    let fts_sample_query_hits = match sample_query_word {
        Some(ref w) => journal2
            .search_mail(w, None, 20)
            .map_err(|e| SandboxError::Io(e.to_string()))?
            .len(),
        None => 0,
    };

    let source_shas: BTreeSet<Sha256Hex> = by_sha.keys().cloned().collect();
    let db_parity = db1 == source_shas
        && db1 == db2
        && proj1 == proj2
        && blob_parity_count == unique_sha256_count
        && working_tree_parity_count == expected_working_paths.len();
    let ack_parity = acks1 == acks2
        && acks1.len() == ack_reason_counts["imported"]
        && resolved_acks.iter().all(|(key, (path, at, note))| {
            acks1
                .get(key)
                .is_some_and(|(stored_path, stored_note, stored_at)| {
                    stored_path == Path::new(path) && stored_note == note && stored_at == at
                })
        });
    let flagged_parity = flagged1 == flagged2;
    let dm_room_parity = rooms1 == rooms2
        && imported_dm_rooms == rebuilt.dm_rooms_projected
        && imported_thread_channels == rebuilt.thread_channels_projected;
    let parity_ok = db_parity
        && ack_parity
        && flagged_parity
        && dm_room_parity
        && unaccounted_ack_rows == 0
        && ack_reason_counts["unseated_acker"] == 0
        && unseated_recipient_tokens == 0;

    Ok(MailMigrateVerifyReport {
        interchange_dir: ro.root().to_path_buf(),
        work_dir: verified_work,
        source_files_scanned,
        unique_sha256_count,
        duplicate_content_copies,
        source_ack_lines_parsed: acks_report.total_lines
            - acks_report.blank_lines
            - acks_report.non_ack_rows
            - acks_report.skipped_lines.len(),
        source_ack_lines_skipped: acks_report.skipped_lines.len(),
        source_ack_lines_total: acks_report.total_lines,
        source_ack_records: acks_report.records.len(),
        ack_reason_counts,
        unaccounted_ack_rows,
        unseated_recipient_tokens,
        unseated_recipients,
        imported_messages: db1.len(),
        imported_acks: acks1.len(),
        imported_mutated_after_ack: flagged1.len(),
        imported_dm_rooms,
        imported_thread_channels,
        rebuilt_messages: rebuilt.messages_rebuilt,
        rebuilt_acks: rebuilt.acks_rebuilt,
        rebuilt_mutated_after_ack: rebuilt.mutated_after_ack_flagged,
        rebuilt_dm_rooms: rebuilt.dm_rooms_projected,
        rebuilt_thread_channels: rebuilt.thread_channels_projected,
        blob_parity_count,
        working_tree_parity_count,
        expected_working_tree_count: expected_working_paths.len(),
        fts_sample_query_hits,
        db_parity,
        ack_parity,
        flagged_parity,
        dm_room_parity,
        parity_ok,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_prefix_must_identify_exactly_one_distinct_blob() {
        let a = Sha256Hex::parse("a".repeat(64)).unwrap();
        let b = Sha256Hex::parse(format!("{}b", "a".repeat(63))).unwrap();
        let index = BTreeMap::from([(a.as_str(), &a), (b.as_str(), &b)]);
        assert_eq!(unique_source_digest(&index, &a.as_str()[..16]), None);
        assert_eq!(unique_source_digest(&index, "ffff"), None);
        let single = BTreeMap::from([(b.as_str(), &b)]);
        assert_eq!(unique_source_digest(&single, &b.as_str()[..16]), Some(b));
    }
}
