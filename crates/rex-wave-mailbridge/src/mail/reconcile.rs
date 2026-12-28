//! Startup and periodic reconciliation between SQLite `StreamId::Mail` and disk mirrors.

use super::*;
use crate::acks::{AckIndex, AckRecord, AliasMap, normalize_letter_path};
use crate::sha256_short16;
use rex_wave_api::mail::*;
use rex_wave_api::room::RoomId;
use rex_wave_api::*;
use rex_wave_runtime::{DecideCtx, Hub, Service};
use rex_wave_store::{Appended, StreamWriter};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::PathBuf;

pub(super) fn apply_index_provenance(msg: &mut MailMessage, rec: &MirrorIndexRecord) {
    msg.path = PathBuf::from(&rec.path);
    msg.to = rec.to.clone();
    msg.cc = rec.cc.clone();
    msg.created_at = UnixMs(rec.created_at_ms);
    msg.created_at_iso = msg.created_at.to_rfc3339_sec();
    msg.origin = rec.origin;
    msg.room = derive_mail_room(
        &msg.from,
        &msg.to,
        &msg.cc,
        msg.topic.as_deref(),
        &msg.subject,
        &msg.sha256,
    );
}

pub(super) fn merge_index_record(existing: &mut MirrorIndexRecord, newer: &MirrorIndexRecord) {
    for seat in &newer.to {
        if !existing.to.contains(seat) && !existing.cc.contains(seat) {
            existing.to.push(seat.clone());
        }
    }
    for seat in &newer.cc {
        if !existing.to.contains(seat) && !existing.cc.contains(seat) {
            existing.cc.push(seat.clone());
        }
    }
    if existing.send_idem.is_none() && newer.send_idem.is_some() {
        existing.send_idem = newer.send_idem.clone();
    }
    if existing.send_by.is_none() && newer.send_by.is_some() {
        existing.send_by = newer.send_by.clone();
    }
    if !existing.mutated_after_ack && newer.mutated_after_ack {
        existing.mutated_after_ack = true;
        existing.prior_ack_sha = newer.prior_ack_sha.clone();
    }
}

/// Builds an unambiguous 16-hex prefix -> full `Sha256Hex` lookup table (`None`
/// marks an ambiguous collision prefix).
pub(super) fn build_sha16_index<'a>(
    shas: impl IntoIterator<Item = &'a Sha256Hex>,
) -> BTreeMap<String, Option<Sha256Hex>> {
    let mut map: BTreeMap<String, Option<Sha256Hex>> = BTreeMap::new();
    for sha in shas {
        let short = sha.as_str()[..16].to_owned();
        map.entry(short)
            .and_modify(|slot| {
                if slot.as_ref() != Some(sha) {
                    *slot = None;
                }
            })
            .or_insert_with(|| Some(sha.clone()));
    }
    map
}

pub(super) type ResolvedAck = (SeatName, Sha256Hex, String, UnixMs, Option<String>);

/// Resolve one receipt, preserving the reason for any exclusion. Live callers
/// only resolve historical 16-hex prefixes. Migration has a complete blob index.
pub(super) fn resolve_ack_record(
    rec: &AckRecord,
    resolve_prefix: impl FnOnce(&str) -> Option<Sha256Hex>,
    fallback_path: impl FnOnce(&Sha256Hex) -> Option<String>,
    default_at: UnixMs,
) -> Result<ResolvedAck, &'static str> {
    let raw_seat = rec.seat.as_ref().ok_or("missing_acker")?;
    let seat = SeatName::parse(raw_seat).map_err(|_| "unseated_acker")?;
    let sha = if let Some(full) = &rec.sha256_full {
        full.clone()
    } else if let Some(prefix) = rec.sha16.as_deref().or(rec.short_prefix.as_deref()) {
        resolve_prefix(prefix).ok_or("unresolved_short_sha")?
    } else if rec.legacy_inline_sha16 {
        return Err("legacy_inline_sha16");
    } else {
        return Err("missing_or_invalid_digest");
    };
    let rel = rec
        .path
        .as_ref()
        .map(|p| p.canonical.clone())
        .or_else(|| fallback_path(&sha))
        .unwrap_or_else(|| format!("objects/{}.md", sha.as_str()));
    let ack_at = rec
        .at_ms
        .or_else(|| {
            rec.ts
                .as_deref()
                .and_then(crate::shadow::parse_recorded_datetime_ms)
        })
        .unwrap_or(default_at);
    Ok((seat, sha, rel, ack_at, rec.note.clone()))
}

/// Converts resolved `(seat, sha256) -> (path, at_ms, note)` tuples into a
/// canonical [`AckIndex`] plus the set of all ACKed content hashes.
pub(super) fn build_canonical_ack_index(
    resolved_acks: &BTreeMap<(SeatName, Sha256Hex), (String, UnixMs, Option<String>)>,
) -> (AckIndex, BTreeSet<Sha256Hex>) {
    let records: Vec<AckRecord> = resolved_acks
        .iter()
        .enumerate()
        .map(|(i, ((seat, sha), (rel, at_ms, note)))| AckRecord {
            line_number: i + 1,
            seat: Some(seat.as_str().to_owned()),
            raw_seat: Some(seat.as_str().to_owned()),
            path: normalize_letter_path(rel),
            sha256_full: Some(sha.clone()),
            sha16: Some(sha.as_str()[..16].to_owned()),
            short_prefix: None,
            legacy_inline_sha16: false,
            ts: None,
            at_ms: Some(*at_ms),
            note: note.clone(),
        })
        .collect();
    let acked_shas = resolved_acks.keys().map(|(_, sha)| sha.clone()).collect();
    (AckIndex::from_records(records), acked_shas)
}

/// Bank the complete message and its notices in the same idempotent append.
/// A header error must never suppress a real seat's delivery or expire a route.
fn ingest_events(
    message: MailMessage,
    mutated_after_ack: bool,
    prior_ack_sha: Option<String>,
    send_idem: Option<IdemKey>,
    hub_owner_seat: &SeatName,
) -> Vec<Event> {
    let mut events = Vec::new();
    let mut seen = BTreeSet::new();
    for (index, token) in message.unseated_recipients.iter().enumerate() {
        if !seen.insert(token) {
            continue;
        }
        // An address can span nearly the entire input file. Keep the complete
        // token on the message, and bound the escalation so it too can be sent.
        // Its position distinguishes even tokens with identical long prefixes.
        let display = truncate_with_notice(&format!("{token:?}"), 4096);
        let sender_seat = SeatName::parse(&message.from)
            .ok()
            .filter(|s| s.as_str() != "unknown" && !presence::is_non_seat_target(s.as_str()));
        events.push(Event::Mail(MailEvent::DeliveryFailed {
            kind: DeliveryFailureKind::UnseatedRecipient,
            courier: "ingest".into(),
            seat: SeatName::parse("unregistered-addressee").expect("reserved non-seat"),
            incarnation_id: None,
            expected_epoch: None,
            is_canary: false,
            sha256s: vec![message.sha256.clone()],
            sender_seat,
            hub_owner_seat: hub_owner_seat.clone(),
            reason: "unseated recipient".into(),
            detail: Some(format!(
                "#{} {display} in letter {}",
                index + 1,
                message.sha256
            )),
        }));
    }
    events.insert(
        0,
        Event::Mail(MailEvent::MessageCommitted {
            message: Box::new(message),
            mutated_after_ack,
            prior_ack_sha,
            send_idem,
        }),
    );
    events
}

#[allow(clippy::too_many_arguments)]
fn ingest_disk_message(
    state: &mut MailState,
    writer: &mut StreamWriter,
    hub: Option<&Hub>,
    hub_owner_seat: &SeatName,
    report: &mut MailReconcileReport,
    fresh_envelopes: &mut Vec<Envelope>,
    sys_by: &Principal,
    sha: &Sha256Hex,
    eff_path: &str,
    raw_bytes: &[u8],
    box_seat: Option<&SeatName>,
    extra_seats: &[SeatName],
    mtime_ms: Option<UnixMs>,
    aliases: &AliasMap,
    idx_rec: Option<&MirrorIndexRecord>,
    first_idem: Option<&MirrorIndexRecord>,
    index_audiences: Option<&[(Vec<SeatName>, Vec<SeatName>)]>,
) -> Result<(), ApiError> {
    let (mutated_after_ack, prior_ack_sha) = match idx_rec {
        Some(r) => (r.mutated_after_ack, r.prior_ack_sha.clone()),
        None => {
            let prior = state.is_edit_after_ack(eff_path, sha);
            (prior.is_some(), prior)
        }
    };
    let mut msg = parse_mail_message_from_bytes(
        eff_path,
        raw_bytes,
        box_seat,
        extra_seats,
        mtime_ms,
        aliases,
        MailOrigin::Mirror,
    );
    if let Some(r) = idx_rec {
        apply_index_provenance(&mut msg, r);
        for s in extra_seats {
            if !msg.to.contains(s) && !msg.cc.contains(s) {
                msg.to.push(s.clone());
            }
        }
    }
    let final_to = msg.to.clone();
    if let Some(orig) = first_idem {
        msg.to = orig.to.clone();
        msg.cc = orig.cc.clone();
    } else if let Some((first_to, first_cc)) = index_audiences.and_then(|a| a.first()) {
        msg.to = first_to.clone();
        msg.cc = first_cc.clone();
    }
    msg.room = derive_mail_room(
        &msg.from,
        &msg.to,
        &msg.cc,
        msg.topic.as_deref(),
        &msg.subject,
        &msg.sha256,
    );
    let send_idem = first_idem.and_then(|r| r.send_idem.clone());
    let by = first_idem
        .and_then(|r| r.send_by.as_ref())
        .or_else(|| idx_rec.and_then(|r| r.send_by.as_ref()))
        .unwrap_or(sys_by);
    let idem = match &send_idem {
        Some(k) => k.clone(),
        None => IdemKey::parse(format!("mail_msg:{}", msg.sha256))?,
    };
    let msg_sha = msg.sha256.clone();
    let msg_at = msg.created_at;
    let appended = writer
        .append(
            by,
            msg_at,
            Some(&idem),
            ingest_events(
                msg,
                mutated_after_ack,
                prior_ack_sha,
                send_idem,
                hub_owner_seat,
            ),
        )
        .map_err(|e| ApiError::Internal(e.to_string()))?;
    if let Appended::Fresh(envs) = appended {
        report.files_ingested += 1;
        if mutated_after_ack {
            report.mutated_after_ack_flagged += 1;
        }
        for e in &envs {
            state.apply(e);
        }
        fresh_envelopes.extend_from_slice(&envs);
        if let Some(h) = hub {
            h.publish(&envs);
        }
    }
    let mut append_missing_recipients = |candidate_to: &[SeatName]| -> Result<(), ApiError> {
        if let Some(cur) = state.messages.get(&msg_sha) {
            let missing: Vec<SeatName> = candidate_to
                .iter()
                .filter(|s| !cur.message.to.contains(s) && !cur.message.cc.contains(s))
                .cloned()
                .collect();
            if !missing.is_empty() {
                let app_add = writer
                    .append(
                        sys_by,
                        msg_at,
                        None,
                        vec![Event::Mail(MailEvent::RecipientsAdded {
                            sha256: msg_sha.clone(),
                            to: missing,
                        })],
                    )
                    .map_err(|e| ApiError::Internal(e.to_string()))?;
                if let Appended::Fresh(envs) = app_add {
                    for e in &envs {
                        state.apply(e);
                    }
                    fresh_envelopes.extend_from_slice(&envs);
                    if let Some(h) = hub {
                        h.publish(&envs);
                    }
                }
            }
        }
        Ok(())
    };
    if let Some(auds) = index_audiences {
        for (aud_to, _) in auds {
            append_missing_recipients(aud_to)?;
        }
    }
    append_missing_recipients(&final_to)?;
    Ok(())
}

/// Pre-scanned disk snapshot collected outside `MailBridge`'s writer mutex.
pub struct DiskReconcileInputs {
    pub disk_acks: Vec<AckRecord>,
    pub disk_index: Vec<MirrorIndexRecord>,
    pub index_had_malformed_lines: bool,
    pub disk_blobs: Vec<(Sha256Hex, Vec<u8>, Option<UnixMs>)>,
    pub present_blob_shas: HashSet<Sha256Hex>,
    pub disk_working: Vec<DiskMailFile>,
    pub present_working_paths: HashSet<String>,
    pub current_working_sha_by_path: BTreeMap<String, Sha256Hex>,
    pub working_box_seats_by_sha: BTreeMap<Sha256Hex, Vec<SeatName>>,
    pub drop_files: Vec<DiskMailFile>,
}

impl DiskReconcileInputs {
    pub fn collect(
        mirror: &MirrorTarget,
        aliases: &AliasMap,
        known_shas: &HashSet<Sha256Hex>,
        export_enabled: bool,
        drop_quiet_ms: u64,
        now: UnixMs,
        cache: &mut DiskScanCache,
    ) -> Result<Self, ApiError> {
        let disk_acks = mirror.read_acks(aliases)?;
        let (disk_index, index_had_malformed_lines) = mirror.read_mail_index_checked()?;
        let (disk_blobs, present_blob_shas) = scan_object_blobs_cached(
            mirror.path(),
            Some(mirror.guard()),
            known_shas,
            false,
            cache,
        )?;
        let (
            disk_working,
            present_working_paths,
            current_working_sha_by_path,
            working_box_seats_by_sha,
        ) = scan_working_tree_cached(mirror.path(), aliases, known_shas, cache)?;
        let drop_files = scan_and_claim_drop_dir(
            mirror.drop_dir(),
            Some(mirror.guard()),
            aliases,
            export_enabled,
            drop_quiet_ms,
            now,
            &mut cache.pending_drops,
        )?;
        Ok(Self {
            disk_acks,
            disk_index,
            index_had_malformed_lines,
            disk_blobs,
            present_blob_shas,
            disk_working,
            present_working_paths,
            current_working_sha_by_path,
            working_box_seats_by_sha,
            drop_files,
        })
    }
}

/// Pending side effects (room projections + mirror exports) returned after the
/// fast SQLite commit phase so the writer mutex is never held across room actors
/// or filesystem exports.
pub struct PendingReconcileWork {
    pub report: MailReconcileReport,
    pub fresh_envelopes: Vec<Envelope>,
    pub missing_room_msgs: Vec<(MailMessage, Option<Principal>)>,
    pub blobs_to_export: Vec<(Sha256Hex, Vec<u8>)>,
    pub wt_to_export: Vec<(PathBuf, Vec<u8>)>,
    pub index_to_export: Vec<MirrorIndexRecord>,
    pub repair_malformed_index: bool,
    pub acks_to_export: Vec<CommittedAckRecord>,
    pub drop_files_to_finish: Vec<(DiskMailFile, MailMessage, Vec<MirrorIndexRecord>, bool)>,
}

/// Commits all disk ingests into `StreamId::Mail` and computes missing room
/// projections and mirror exports. Publishes each `Appended::Fresh` batch onto
/// `hub` immediately on SQLite commit so subsequent export errors never drop
/// live notifications for already-committed rows.
pub fn reconcile_commit_phase(
    state: &mut MailState,
    writer: &mut StreamWriter,
    inputs: DiskReconcileInputs,
    aliases: &AliasMap,
    export_enabled: bool,
    now: UnixMs,
    hub: Option<&Hub>,
) -> Result<PendingReconcileWork, ApiError> {
    reconcile_commit_phase_with_owner(
        state,
        writer,
        inputs,
        aliases,
        export_enabled,
        now,
        hub,
        &config::MailConfig::default().hub_owner_seat,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn reconcile_commit_phase_with_owner(
    state: &mut MailState,
    writer: &mut StreamWriter,
    inputs: DiskReconcileInputs,
    aliases: &AliasMap,
    export_enabled: bool,
    now: UnixMs,
    hub: Option<&Hub>,
    hub_owner_seat: &SeatName,
) -> Result<PendingReconcileWork, ApiError> {
    let mut report = MailReconcileReport::default();
    let mut fresh_envelopes = Vec::new();
    let sys_by = Principal::System {
        part: SystemPart::MailBridge,
    };
    let publish_batch = |envs: &[Envelope], acc: &mut Vec<Envelope>| {
        acc.extend_from_slice(envs);
        if let Some(h) = hub {
            h.publish(envs);
        }
    };

    let mut index_by_sha: BTreeMap<Sha256Hex, MirrorIndexRecord> = BTreeMap::new();
    let mut first_idem_by_sha: BTreeMap<Sha256Hex, MirrorIndexRecord> = BTreeMap::new();
    let mut index_audiences_by_sha: BTreeMap<Sha256Hex, Vec<(Vec<SeatName>, Vec<SeatName>)>> =
        BTreeMap::new();
    let mut disk_index_keys: HashSet<IndexRowKey> = HashSet::new();
    let mut disk_idem_bindings: Vec<MirrorIndexRecord> = Vec::new();
    for rec in inputs.disk_index {
        disk_index_keys.insert(index_row_key(&rec));
        if rec.send_idem.is_some() {
            first_idem_by_sha
                .entry(rec.sha256.clone())
                .or_insert_with(|| rec.clone());
            disk_idem_bindings.push(rec.clone());
        }
        let aud_list = index_audiences_by_sha
            .entry(rec.sha256.clone())
            .or_default();
        let aud_pair = (rec.to.clone(), rec.cc.clone());
        if !aud_list.contains(&aud_pair) {
            aud_list.push(aud_pair);
        }
        index_by_sha
            .entry(rec.sha256.clone())
            .and_modify(|existing| merge_index_record(existing, &rec))
            .or_insert(rec);
    }

    let sha16_index = build_sha16_index(
        state
            .messages
            .keys()
            .chain(inputs.present_blob_shas.iter())
            .chain(inputs.disk_blobs.iter().map(|(sha, _, _)| sha))
            .chain(
                inputs
                    .disk_working
                    .iter()
                    .chain(inputs.drop_files.iter())
                    .map(|f| &f.sha256),
            ),
    );

    // 1. Ingest mirror state/acks.jsonl -> SQLite (preserving at_ms and note).
    let mut disk_ack_keys: HashSet<(SeatName, Sha256Hex)> = HashSet::new();
    let mut path_hint_by_sha: BTreeMap<Sha256Hex, String> = BTreeMap::new();
    for rec in &inputs.disk_acks {
        let Ok((seat, sha, rel_path, ack_at, note)) = resolve_ack_record(
            rec,
            |s| sha16_index.get(s).and_then(Clone::clone),
            |sha| {
                index_by_sha.get(sha).map(|i| i.path.clone()).or_else(|| {
                    state
                        .messages
                        .get(sha)
                        .map(|m| m.message.path.to_string_lossy().into_owned())
                })
            },
            now,
        ) else {
            continue;
        };
        disk_ack_keys.insert((seat.clone(), sha.clone()));
        path_hint_by_sha
            .entry(sha.clone())
            .or_insert_with(|| rel_path.clone());
        if state.acked.contains(&(seat.clone(), sha.clone())) {
            continue;
        }
        let idem_hash = sha256_short16(&format!("ack/2\n{seat}\n{sha}"));
        let idem = IdemKey::parse(format!("ack:{idem_hash}"))?;
        let appended = writer
            .append(
                &sys_by,
                ack_at,
                Some(&idem),
                vec![Event::Mail(MailEvent::Acked {
                    path: PathBuf::from(&rel_path),
                    sha256: sha,
                    seat: Some(seat),
                    note,
                })],
            )
            .map_err(|e| ApiError::Internal(e.to_string()))?;
        if let Appended::Fresh(envs) = appended {
            report.acks_ingested += 1;
            for e in &envs {
                state.apply(e);
            }
            publish_batch(&envs, &mut fresh_envelopes);
        }
    }

    // 2. Ingest unindexed working-tree files from <mirror>, unioning multi-box seats per sha256.
    let mut working_extra_by_sha: BTreeMap<Sha256Hex, Vec<SeatName>> = BTreeMap::new();
    for f in &inputs.disk_working {
        if let Some(ref seat) = f.box_seat {
            let list = working_extra_by_sha.entry(f.sha256.clone()).or_default();
            if !list.contains(seat) {
                list.push(seat.clone());
            }
        }
    }
    for f in &inputs.disk_working {
        if state.messages.contains_key(&f.sha256) {
            continue;
        }
        let idx_rec = index_by_sha.get(&f.sha256);
        let eff_path = idx_rec
            .map(|r| r.path.as_str())
            .unwrap_or(f.rel_path.as_str());
        let extra_seats = working_extra_by_sha
            .get(&f.sha256)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        ingest_disk_message(
            state,
            writer,
            hub,
            hub_owner_seat,
            &mut report,
            &mut fresh_envelopes,
            &sys_by,
            &f.sha256,
            eff_path,
            &f.raw_bytes,
            f.box_seat.as_ref(),
            extra_seats,
            f.mtime_ms,
            aliases,
            idx_rec,
            first_idem_by_sha.get(&f.sha256),
            index_audiences_by_sha.get(&f.sha256).map(Vec::as_slice),
        )?;
    }

    // 2b. Ensure any new `to-<seat>/` copies in working tree for already-known sha256s add their recipient.
    for (sha, seats) in &inputs.working_box_seats_by_sha {
        if let Some(existing) = state.messages.get(sha) {
            let missing: Vec<SeatName> = seats
                .iter()
                .filter(|s| !existing.message.to.contains(s) && !existing.message.cc.contains(s))
                .cloned()
                .collect();
            if !missing.is_empty() {
                let appended = writer
                    .append(
                        &sys_by,
                        now,
                        None,
                        vec![Event::Mail(MailEvent::RecipientsAdded {
                            sha256: sha.clone(),
                            to: missing,
                        })],
                    )
                    .map_err(|e| ApiError::Internal(e.to_string()))?;
                if let Appended::Fresh(envs) = appended {
                    for e in &envs {
                        state.apply(e);
                    }
                    publish_batch(&envs, &mut fresh_envelopes);
                }
            }
        }
    }

    // 3. Ingest unindexed immutable blobs from <mirror>/objects/<sha256>.md.
    for (sha, raw_bytes, mtime_ms) in &inputs.disk_blobs {
        if state.messages.contains_key(sha) {
            continue;
        }
        let idx_rec = index_by_sha.get(sha);
        let hinted_path = idx_rec
            .map(|r| r.path.clone())
            .or_else(|| path_hint_by_sha.get(sha).cloned())
            .unwrap_or_else(|| infer_blob_fallback_path(sha, raw_bytes));
        ingest_disk_message(
            state,
            writer,
            hub,
            hub_owner_seat,
            &mut report,
            &mut fresh_envelopes,
            &sys_by,
            sha,
            &hinted_path,
            raw_bytes,
            None,
            &[],
            *mtime_ms,
            aliases,
            idx_rec,
            first_idem_by_sha.get(sha),
            index_audiences_by_sha.get(sha).map(Vec::as_slice),
        )?;
    }

    // 3b. Restore any additional `--id` send bindings recorded in `mail-index.jsonl`
    // with their ORIGINAL `to`/`cc` request fields!
    for rec in &disk_idem_bindings {
        if let Some(ref sidem) = rec.send_idem
            && !state.by_send_idem.contains_key(sidem)
            && let Some(existing) = state.messages.get(&rec.sha256).cloned()
        {
            let mut bound_msg = existing.message;
            bound_msg.to = rec.to.clone();
            bound_msg.cc = rec.cc.clone();
            bound_msg.room = derive_mail_room(
                &bound_msg.from,
                &bound_msg.to,
                &bound_msg.cc,
                bound_msg.topic.as_deref(),
                &bound_msg.subject,
                &bound_msg.sha256,
            );
            let by = rec.send_by.as_ref().unwrap_or(&sys_by);
            let appended = writer
                .append(
                    by,
                    bound_msg.created_at,
                    Some(sidem),
                    vec![Event::Mail(MailEvent::MessageCommitted {
                        message: Box::new(bound_msg),
                        mutated_after_ack: existing.mutated_after_ack,
                        prior_ack_sha: existing.prior_ack_sha,
                        send_idem: Some(sidem.clone()),
                    })],
                )
                .map_err(|e| ApiError::Internal(e.to_string()))?;
            if let Appended::Fresh(envs) = appended {
                for e in &envs {
                    state.apply(e);
                }
                publish_batch(&envs, &mut fresh_envelopes);
            }
        }
    }

    // 4. Ingest files from separate <drop_dir> -> commit to SQLite FIRST, preserving
    //    every `to-<seat>/` box recipient across both same-pass and multi-pass drops!
    let mut drop_extra_by_sha: BTreeMap<Sha256Hex, Vec<SeatName>> = BTreeMap::new();
    for f in &inputs.drop_files {
        if let Some(ref seat) = f.box_seat {
            let list = drop_extra_by_sha.entry(f.sha256.clone()).or_default();
            if !list.contains(seat) {
                list.push(seat.clone());
            }
        }
    }
    let mut raw_drop_files = Vec::new();
    for f in inputs.drop_files {
        let msg = if let Some(existing) = state.messages.get(&f.sha256).cloned() {
            if let Some(ref seat) = f.box_seat
                && !existing.message.to.contains(seat)
                && !existing.message.cc.contains(seat)
            {
                let appended = writer
                    .append(
                        &sys_by,
                        now,
                        None,
                        vec![Event::Mail(MailEvent::RecipientsAdded {
                            sha256: f.sha256.clone(),
                            to: vec![seat.clone()],
                        })],
                    )
                    .map_err(|e| ApiError::Internal(e.to_string()))?;
                if let Appended::Fresh(envs) = appended {
                    for e in &envs {
                        state.apply(e);
                    }
                    publish_batch(&envs, &mut fresh_envelopes);
                }
            }
            state.messages[&f.sha256].message.clone()
        } else {
            let prior_ack_sha = state.is_edit_after_ack(&f.rel_path, &f.sha256);
            let mutated_after_ack = prior_ack_sha.is_some();
            let extra_seats = drop_extra_by_sha
                .get(&f.sha256)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let parsed = parse_mail_message_from_bytes(
                &f.rel_path,
                &f.raw_bytes,
                f.box_seat.as_ref(),
                extra_seats,
                f.mtime_ms,
                aliases,
                MailOrigin::Drop,
            );
            let idem = IdemKey::parse(format!("mail_msg:{}", parsed.sha256))?;
            let appended = writer
                .append(
                    &sys_by,
                    parsed.created_at,
                    Some(&idem),
                    ingest_events(
                        parsed.clone(),
                        mutated_after_ack,
                        prior_ack_sha,
                        None,
                        hub_owner_seat,
                    ),
                )
                .map_err(|e| ApiError::Internal(e.to_string()))?;
            if let Appended::Fresh(envs) = appended {
                report.files_ingested += 1;
                if mutated_after_ack {
                    report.mutated_after_ack_flagged += 1;
                }
                for e in &envs {
                    state.apply(e);
                }
                publish_batch(&envs, &mut fresh_envelopes);
            }
            parsed
        };
        if export_enabled {
            raw_drop_files.push((f, msg));
        }
    }
    let mut drop_files_to_finish = Vec::with_capacity(raw_drop_files.len());
    for (f, _initial_msg) in raw_drop_files {
        let final_entry = &state.messages[&f.sha256];
        let is_current_head = normalize_letter_path(&final_entry.message.path.to_string_lossy())
            .is_some_and(|n| state.current_by_path.get(&n.canonical) == Some(&f.sha256));
        drop_files_to_finish.push((
            f,
            final_entry.message.clone(),
            final_entry.mirror_index_records(),
            is_current_head,
        ));
    }

    // 4b. Track current working-tree path heads (`A -> B -> A` restoration at the same path).
    for (canon_path, disk_sha) in &inputs.current_working_sha_by_path {
        if state.messages.contains_key(disk_sha)
            && state.current_by_path.get(canon_path) != Some(disk_sha)
        {
            let appended = writer
                .append(
                    &sys_by,
                    now,
                    None,
                    vec![Event::Mail(MailEvent::PathHeadUpdated {
                        path: PathBuf::from(canon_path),
                        sha256: disk_sha.clone(),
                    })],
                )
                .map_err(|e| ApiError::Internal(e.to_string()))?;
            if let Appended::Fresh(envs) = appended {
                for e in &envs {
                    state.apply(e);
                }
                publish_batch(&envs, &mut fresh_envelopes);
            }
        }
    }

    // 5. Collect ALL committed non-flagged messages (across every historical audience room!)
    // missing a durable room post, ordered parent-first so equal-timestamp replies resolve `re`.
    let mut raw_missing_room_msgs: Vec<(Seq, MailMessage, Option<Principal>)> = Vec::new();
    let mut seen_missing_keys: HashSet<(RoomId, Sha256Hex)> = HashSet::new();
    for entry in state.messages.values() {
        if entry.mutated_after_ack {
            continue;
        }
        let auth = if entry.message.origin == MailOrigin::Send || !entry.send_bindings.is_empty() {
            Some(entry.committed_by.clone())
        } else {
            None
        };
        let mut all_audiences = entry.historical_audiences.clone();
        let cur_aud = (entry.message.to.clone(), entry.message.cc.clone());
        if !all_audiences.contains(&cur_aud) {
            all_audiences.push(cur_aud);
        }
        for (aud_to, aud_cc) in all_audiences {
            let Some(room) = derive_mail_room(
                &entry.message.from,
                &aud_to,
                &aud_cc,
                entry.message.topic.as_deref(),
                &entry.message.subject,
                &entry.message.sha256,
            ) else {
                continue;
            };
            let key = (room.clone(), entry.message.sha256.clone());
            if state.room_post_seqs.contains_key(&key)
                || state.failed_room_projections.contains(&key)
                || !seen_missing_keys.insert(key)
            {
                continue;
            }
            let mut msg_for_room = entry.message.clone();
            msg_for_room.to = aud_to;
            msg_for_room.cc = aud_cc;
            msg_for_room.room = Some(room);
            raw_missing_room_msgs.push((entry.seq, msg_for_room, auth.clone()));
        }
    }
    let ordered_missing = order_items_parent_first(
        raw_missing_room_msgs,
        |(_, m, _)| m,
        |(seq, m, _)| (m.created_at, *seq, m.sha256.clone()),
    );
    let missing_room_msgs: Vec<(MailMessage, Option<Principal>)> = ordered_missing
        .into_iter()
        .map(|(_, m, auth)| (m, auth))
        .collect();

    let mut blobs_to_export = Vec::new();
    let mut wt_to_export = Vec::new();
    let mut index_to_export = Vec::new();
    let mut acks_to_export = Vec::new();

    if export_enabled {
        let mut present_blobs = inputs.present_blob_shas;
        let mut present_wt = inputs.present_working_paths;
        for entry in state.messages.values() {
            let msg = &entry.message;
            if present_blobs.insert(msg.sha256.clone()) {
                let raw = message_raw_bytes(msg)?;
                blobs_to_export.push((msg.sha256.clone(), raw));
            }
            for idx_rec in entry.mirror_index_records() {
                if !disk_index_keys.contains(&index_row_key(&idx_rec)) {
                    index_to_export.push(idx_rec);
                }
            }
        }
        // Export missing working-tree files strictly from `state.current_by_path` so an
        // older revision in SHA order can never overwrite or claim a newer path head!
        for (canon_path, head_sha) in &state.current_by_path {
            if !canon_path.starts_with("objects/")
                && present_wt.insert(canon_path.clone())
                && let Some(head_entry) = state.messages.get(head_sha)
            {
                let raw = message_raw_bytes(&head_entry.message)?;
                wt_to_export.push((PathBuf::from(canon_path), raw));
            }
        }
        for ack in state.ack_records.values() {
            if !disk_ack_keys.contains(&(ack.seat.clone(), ack.sha256.clone())) {
                acks_to_export.push(ack.clone());
            }
        }
    }

    Ok(PendingReconcileWork {
        report,
        fresh_envelopes,
        missing_room_msgs,
        blobs_to_export,
        wt_to_export,
        index_to_export,
        repair_malformed_index: inputs.index_had_malformed_lines,
        acks_to_export,
        drop_files_to_finish,
    })
}

/// Executes pending mirror exports and drop-file completions outside the writer mutex.
pub fn execute_reconcile_exports(
    mirror: &MirrorTarget,
    work: &mut PendingReconcileWork,
) -> Result<(), ApiError> {
    for (sha, raw) in &work.blobs_to_export {
        if mirror.export_blob_if_absent(sha, raw)? {
            work.report.blobs_exported += 1;
        }
    }
    for (path, raw) in &work.wt_to_export {
        if mirror.export_working_tree_if_absent(path, raw)? {
            work.report.working_tree_exported += 1;
        }
    }
    if !work.index_to_export.is_empty() || work.repair_malformed_index {
        mirror.sync_index_batch(&work.index_to_export, work.repair_malformed_index)?;
    }
    if !work.acks_to_export.is_empty() {
        match mirror.append_acks_batch_if_absent(&work.acks_to_export) {
            Ok(n) => work.report.acks_exported += n,
            Err(e @ ApiError::Denied { .. }) => return Err(e),
            Err(e) => {
                eprintln!("rex-wave mail: acks.jsonl export warning during reconcile: {e}");
            }
        }
    }
    for (drop_file, msg, idx_rows, export_wt) in &work.drop_files_to_finish {
        if mirror.export_blob_if_absent(&msg.sha256, &drop_file.raw_bytes)? {
            work.report.blobs_exported += 1;
        }
        if *export_wt && mirror.export_working_tree_if_absent(&msg.path, &drop_file.raw_bytes)? {
            work.report.working_tree_exported += 1;
        }
        if !idx_rows.is_empty() {
            mirror.append_index_batch_if_absent(idx_rows)?;
        }
        if finish_claimed_drop_file(drop_file, Some(mirror.guard())) {
            work.report.drop_files_consumed += 1;
        }
    }
    Ok(())
}

/// Runs a complete `MailStore.tla` `Reconciled` pass between `journal`/`state`
/// and `mirror` (+ optional `drop_dir`).
#[allow(clippy::too_many_arguments)]
pub async fn reconcile_mail_store(
    state: &mut MailState,
    writer: &mut StreamWriter,
    mirror: &MirrorTarget,
    aliases: &AliasMap,
    room_svc: Option<&dyn Service<RoomCommand>>,
    export_enabled: bool,
    now: UnixMs,
) -> Result<(MailReconcileReport, Vec<Envelope>), ApiError> {
    let known_shas: HashSet<Sha256Hex> = state.messages.keys().cloned().collect();
    let mut cache = DiskScanCache::default();
    let inputs = DiskReconcileInputs::collect(
        mirror,
        aliases,
        &known_shas,
        export_enabled,
        0,
        now,
        &mut cache,
    )?;
    let mut work =
        reconcile_commit_phase(state, writer, inputs, aliases, export_enabled, now, None)?;
    if let Some(rsvc) = room_svc {
        for (msg, auth_by) in &work.missing_room_msgs {
            if let Some(ref room) = msg.room {
                let parent_seq = msg
                    .in_reply_to
                    .as_deref()
                    .and_then(|p| state.resolve_parent_room_seq(room, p));
                let caller_ctx = auth_by
                    .as_ref()
                    .map(|p| DecideCtx::for_internal_replay(p.clone(), msg.created_at));
                match project_message_to_room_service_checked(
                    rsvc,
                    msg,
                    parent_seq,
                    caller_ctx.as_ref(),
                )
                .await
                {
                    RoomProjectionOutcome::Posted(seq) => {
                        state
                            .room_post_seqs
                            .insert((room.clone(), msg.sha256.clone()), seq);
                    }
                    RoomProjectionOutcome::PermanentCollision => {
                        state
                            .failed_room_projections
                            .insert((room.clone(), msg.sha256.clone()));
                    }
                    RoomProjectionOutcome::TransientFailure => {}
                }
            }
        }
    }
    if export_enabled {
        execute_reconcile_exports(mirror, &mut work)?;
    }
    Ok((work.report, work.fresh_envelopes))
}
