//! Dissolved mail message synthesis, parsing, room derivation, and formatting.

use crate::acks::{AliasMap, normalize_seat_token};
use crate::frontmatter::{
    FrontmatterDoc, is_receipt_only_entry, parse_addressee_list, parse_recipient_list,
    resolve_addressees, unquote_yaml, yaml_quote_if_needed, yaml_quote_inline,
};
use crate::shadow::extract_letter_timestamp_detailed;
use crate::{MAX_LETTER_BYTES, sanitize_topic_for_file, sha256_bytes};
use base64::Engine as _;
use rex_wave_api::mail::*;
use rex_wave_api::room::{Body, PrincipalPair, RoomId, RoomScope};
use rex_wave_api::*;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

const MAX_ROOM_BODY_BYTES: usize = 64 * 1024;

/// True when `name` is an Emacs lock symlink (`.#*`) or autosave file (`#*#`).
pub fn is_emacs_lock_or_autosave(name: &str) -> bool {
    rex_wave_fs::is_emacs_lock_or_autosave(name)
}

/// True when an Emacs `.#<filename>` lock symlink exists alongside `target`.
pub fn has_emacs_lock(target: &Path) -> bool {
    rex_wave_fs::has_emacs_lock(target)
}

pub(super) fn is_ignored_md_filename(name: &str) -> bool {
    name.starts_with('.')
        || name.ends_with('~')
        || is_emacs_lock_or_autosave(name)
        || !name.ends_with(".md")
        || name.to_ascii_lowercase().starts_with("readme")
        || name.eq_ignore_ascii_case("chatter.md")
}

/// Fallback working-tree path inferred from frontmatter `id:` or `objects/<sha256>.md`
/// when a blob has no recorded index or ACK path hint.
pub(super) fn infer_blob_fallback_path(sha: &Sha256Hex, raw_bytes: &[u8]) -> String {
    let text = String::from_utf8_lossy(raw_bytes);
    let doc = FrontmatterDoc::parse(&text);
    if let Some(id_val) = doc.get("id")
        && !id_val.is_empty()
        && !id_val.contains('/')
        && !id_val.contains('\\')
        && !id_val.contains("..")
    {
        let file = if id_val.ends_with(".md") {
            id_val.to_owned()
        } else {
            format!("{id_val}.md")
        };
        return format!("mail/{file}");
    }
    format!("objects/{}.md", sha.as_str())
}

/// Formats one canonical `state/acks.jsonl` JSON line value.
pub(super) fn format_ack_jsonl_value(
    seat: &SeatName,
    sha: &Sha256Hex,
    path_str: &str,
    at: UnixMs,
    note: Option<&str>,
) -> serde_json::Value {
    let mut obj = serde_json::json!({
        "schema": 1,
        "ts": at.to_rfc3339_sec(),
        "at_ms": at.0,
        "letter": path_str,
        "path": path_str,
        "sha256": sha.as_str(),
        "sha256_full": sha.as_str(),
        "acked_by": seat.as_str(),
        "seat": seat.as_str(),
    });
    if let Some(n) = note.filter(|n| !n.is_empty())
        && let Some(map) = obj.as_object_mut()
    {
        map.insert("note".into(), serde_json::Value::String(n.to_owned()));
    }
    obj
}

/// Exact raw bytes of a committed [`MailMessage`], preserving byte-for-byte
/// `sha256` fidelity even for non-UTF-8 historical files.
pub fn message_raw_bytes(msg: &MailMessage) -> Result<Vec<u8>, ApiError> {
    if let Some(ref b64) = msg.raw_bytes_b64 {
        base64::engine::general_purpose::STANDARD
            .decode(b64)
            .map_err(|e| ApiError::Internal(format!("decode mail raw_bytes_b64: {e}")))
    } else {
        Ok(msg.raw_markdown.as_bytes().to_vec())
    }
}

fn sanitize_channel_slug(raw: &str, max_len: usize) -> String {
    let mut out = String::new();
    let mut prev_dash = false;
    for ch in raw.chars() {
        let lower = ch.to_ascii_lowercase();
        if lower.is_ascii_lowercase() || lower.is_ascii_digit() || lower == '_' {
            out.push(lower);
            prev_dash = false;
        } else if (lower == '-' || lower.is_whitespace() || matches!(lower, '/' | '.' | ':'))
            && !prev_dash
            && !out.is_empty()
        {
            out.push('-');
            prev_dash = true;
        }
        if out.len() >= max_len {
            break;
        }
    }
    while out.ends_with('-') {
        out.pop();
    }
    while out.starts_with('-') {
        out.remove(0);
    }
    out
}

fn strip_reply_prefixes(mut subject: &str) -> &str {
    loop {
        let trimmed = subject.trim();
        let lower = trimmed.to_ascii_lowercase();
        if let Some(rest) = lower
            .strip_prefix("re:")
            .or_else(|| lower.strip_prefix("fwd:"))
            .or_else(|| lower.strip_prefix("fw:"))
        {
            let offset = trimmed.len() - rest.len();
            subject = &trimmed[offset..];
        } else {
            return trimmed;
        }
    }
}

/// Derives the projected [`RoomId`] for a dissolved mail message:
/// - 1:1 mail between two distinct seats (`to.len() == 1 && cc.is_empty() && from != to[0]`):
///   `RoomId::Direct` so it appears directly under `▾ Direct Messages` in `SidebarProjection` / TUI!
/// - Multi-seat mail (`>= 2` distinct participants across `from`, `to`, `cc` when not 1:1 DM):
///   global channel `RoomId::Channel { scope: Global, name: "mail-<slug>" }`.
/// - Self-mail or recipient-less historical notes: `None`.
pub fn derive_mail_room(
    from: &str,
    to: &[SeatName],
    cc: &[SeatName],
    topic: Option<&str>,
    subject: &str,
    sha256: &Sha256Hex,
) -> Option<RoomId> {
    let from_seat = SeatName::parse(normalize_seat_token(from)).ok();
    let mut all_recips: Vec<SeatName> = Vec::new();
    for s in to.iter().chain(cc.iter()) {
        if !all_recips.contains(s) {
            all_recips.push(s.clone());
        }
    }
    if let Some(ref fs) = from_seat
        && to.len() == 1
        && cc.is_empty()
        && &to[0] != fs
    {
        let pair = PrincipalPair::new(
            Principal::Seat { seat: fs.clone() },
            Principal::Seat {
                seat: to[0].clone(),
            },
        )
        .ok()?;
        return Some(RoomId::Direct { pair });
    }

    let mut distinct_seats = BTreeSet::new();
    if let Some(ref fs) = from_seat {
        distinct_seats.insert(fs.clone());
    }
    for s in &all_recips {
        distinct_seats.insert(s.clone());
    }
    if distinct_seats.len() < 2 {
        return None;
    }

    let mut participants_hasher = Sha256::new();
    participants_hasher.update(b"mail-participants/1\n");
    for s in &distinct_seats {
        participants_hasher.update(s.as_str().as_bytes());
        participants_hasher.update(b"\n");
    }
    let participants_hash16: String = participants_hasher
        .finalize()
        .iter()
        .take(8)
        .map(|b| format!("{b:02x}"))
        .collect();

    let base_slug = topic
        .map(|t| sanitize_channel_slug(t, 42))
        .filter(|s| !s.is_empty())
        .or_else(|| {
            let clean_subj = strip_reply_prefixes(subject);
            let s = sanitize_channel_slug(clean_subj, 42);
            (!s.is_empty()).then_some(s)
        })
        .unwrap_or_else(|| sha256.as_str()[..12].to_owned());
    let chan_name = format!("mail-{base_slug}-{participants_hash16}");
    let truncated = if chan_name.len() > 64 {
        chan_name[..64].trim_end_matches('-').to_owned()
    } else {
        chan_name
    };
    ChannelName::parse(truncated)
        .ok()
        .map(|name| RoomId::Channel {
            scope: RoomScope::Global,
            name,
        })
}

/// Canonical participant set (`Principal::Seat` for sender + `to` + `cc`) of a mail message.
pub fn mail_room_participants(msg: &MailMessage) -> BTreeSet<Principal> {
    let mut set = BTreeSet::new();
    if let Ok(sender_seat) = SeatName::parse(normalize_seat_token(&msg.from)) {
        set.insert(Principal::Seat { seat: sender_seat });
    }
    for seat in msg.to.iter().chain(msg.cc.iter()) {
        set.insert(Principal::Seat { seat: seat.clone() });
    }
    set
}

fn format_yaml_seat_list(seats: &[SeatName]) -> String {
    if seats.len() == 1 {
        seats[0].as_str().to_owned()
    } else {
        let joined: Vec<&str> = seats.iter().map(SeatName::as_str).collect();
        format!("[{}]", joined.join(", "))
    }
}

fn format_yaml_string_list(items: &[String]) -> String {
    let joined: Vec<String> = items
        .iter()
        .map(|s| yaml_quote_if_needed(s.trim()))
        .collect();
    format!("[{}]", joined.join(", "))
}

fn sanitize_slug_segment(raw: &str, max_len: usize) -> String {
    let mut out: String = raw
        .trim()
        .chars()
        .filter_map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '_' | '-') {
                Some(c.to_ascii_lowercase())
            } else if c.is_whitespace() || c == '/' || c == '.' {
                Some('-')
            } else {
                None
            }
        })
        .collect();
    while out.starts_with('-') {
        out.remove(0);
    }
    while out.ends_with('-') {
        out.pop();
    }
    if out.len() > max_len {
        out.truncate(max_len);
        while out.ends_with('-') {
            out.pop();
        }
    }
    if out.is_empty() {
        out.push_str("seat");
    }
    out
}

/// Synthesizes a canonical deterministic Markdown [`MailMessage`] from a
/// [`MailSend`] request, computing the exact `sha256` of the rendered bytes.
#[allow(clippy::too_many_arguments)]
pub fn synthesize_mail_message(
    from: &str,
    to: Vec<SeatName>,
    cc: Vec<SeatName>,
    subject: &str,
    body: &str,
    priority: LetterPriority,
    topic: Option<&str>,
    in_reply_to: Option<&str>,
    refs: &[String],
    created_at: UnixMs,
) -> Result<MailMessage, ApiError> {
    if to.is_empty() && cc.is_empty() {
        return Err(ApiError::Invalid(InvalidId {
            what: "to".into(),
            reason: "at least one recipient seat is required".into(),
        }));
    }
    let subject_clean: String = subject
        .trim()
        .chars()
        .map(|c| if c == '\n' || c == '\r' { ' ' } else { c })
        .filter(|c| !c.is_control())
        .collect();
    if subject_clean.is_empty() {
        return Err(ApiError::Invalid(InvalidId {
            what: "subject".into(),
            reason: "must be non-empty without control characters".into(),
        }));
    }
    if body.is_empty() || body.len() as u64 > MAX_LETTER_BYTES {
        return Err(ApiError::Invalid(InvalidId {
            what: "body".into(),
            reason: format!("body must be 1..={MAX_LETTER_BYTES} bytes"),
        }));
    }

    let mut unique_to = Vec::with_capacity(to.len());
    for seat in to {
        if !unique_to.contains(&seat) {
            unique_to.push(seat);
        }
    }
    let mut unique_cc = Vec::with_capacity(cc.len());
    for seat in cc {
        if !unique_to.contains(&seat) && !unique_cc.contains(&seat) {
            unique_cc.push(seat);
        }
    }

    let topic_clean = topic
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(sanitize_topic_for_file);
    let in_reply_to_clean = in_reply_to
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    if let Some(ref r) = in_reply_to_clean
        && r.chars().any(char::is_control)
    {
        return Err(ApiError::Invalid(InvalidId {
            what: "in_reply_to".into(),
            reason: "must not contain control characters".into(),
        }));
    }
    let mut clean_refs = Vec::new();
    for r in refs {
        let trimmed = r.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.chars().any(char::is_control) {
            return Err(ApiError::Invalid(InvalidId {
                what: "refs".into(),
                reason: "must not contain control characters".into(),
            }));
        }
        if !clean_refs.iter().any(|existing| existing == trimmed) {
            clean_refs.push(trimmed.to_owned());
        }
    }

    let from_norm = normalize_seat_token(from);
    let from_clean = if from_norm.is_empty() {
        "unknown".to_owned()
    } else {
        from_norm
    };
    let body_normalized = if body.ends_with('\n') {
        body.to_owned()
    } else {
        format!("{body}\n")
    };

    let mut fingerprint = Sha256::new();
    fingerprint.update(from_clean.as_bytes());
    fingerprint.update(b"\n");
    for s in &unique_to {
        fingerprint.update(s.as_str().as_bytes());
        fingerprint.update(b",");
    }
    fingerprint.update(b"\n");
    for s in &unique_cc {
        fingerprint.update(s.as_str().as_bytes());
        fingerprint.update(b",");
    }
    fingerprint.update(b"\n");
    fingerprint.update(subject_clean.as_bytes());
    fingerprint.update(b"\n");
    fingerprint.update(priority.as_str().as_bytes());
    fingerprint.update(b"\n");
    if let Some(ref t) = topic_clean {
        fingerprint.update(t.as_bytes());
    }
    fingerprint.update(b"\n");
    if let Some(ref r) = in_reply_to_clean {
        fingerprint.update(r.as_bytes());
    }
    fingerprint.update(b"\n");
    for r in &clean_refs {
        fingerprint.update(r.as_bytes());
        fingerprint.update(b",");
    }
    fingerprint.update(b"\n");
    fingerprint.update(body_normalized.as_bytes());
    let fp_hex: String = fingerprint
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let short8 = &fp_hex[..8];

    let from_slug = sanitize_slug_segment(&from_clean, 24);
    let first_recipient = unique_to
        .first()
        .or_else(|| unique_cc.first())
        .expect("non-empty recipients");
    let to_slug = sanitize_slug_segment(first_recipient.as_str(), 24);
    let mut id = match &topic_clean {
        Some(t) => format!(
            "{}-{}-to-{}-{}-{short8}",
            created_at.0,
            from_slug,
            to_slug,
            sanitize_slug_segment(t, 32)
        ),
        None => format!("{}-{}-to-{}-{short8}", created_at.0, from_slug, to_slug),
    };
    if id.len() > 110 {
        id.truncate(110);
        while id.ends_with('-') {
            id.pop();
        }
    }
    let path = PathBuf::from(format!("mail/{id}.md"));
    let created_at_iso = created_at.to_rfc3339_sec();

    let mut raw = String::new();
    raw.push_str("---\n");
    raw.push_str(&format!("id: {id}\n"));
    raw.push_str(&format!("from: {from_clean}\n"));
    raw.push_str(&format!("to: {}\n", format_yaml_seat_list(&unique_to)));
    if !unique_cc.is_empty() {
        raw.push_str(&format!("cc: {}\n", format_yaml_seat_list(&unique_cc)));
    }
    raw.push_str(&format!("subject: {}\n", yaml_quote_inline(&subject_clean)));
    raw.push_str(&format!("priority: {}\n", priority.as_str()));
    if let Some(ref t) = topic_clean {
        raw.push_str(&format!("topic: {t}\n"));
    }
    raw.push_str(&format!("created_at: {created_at_iso}\n"));
    if let Some(ref parent) = in_reply_to_clean {
        raw.push_str(&format!("in_reply_to: {}\n", yaml_quote_if_needed(parent)));
    }
    if !clean_refs.is_empty() {
        raw.push_str(&format!("refs: {}\n", format_yaml_string_list(&clean_refs)));
    }
    raw.push_str("---\n\n");
    raw.push_str(&body_normalized);

    if raw.len() as u64 > MAX_LETTER_BYTES {
        return Err(ApiError::Invalid(InvalidId {
            what: "body".into(),
            reason: format!("rendered letter exceeds {MAX_LETTER_BYTES} bytes"),
        }));
    }

    let sha256 = sha256_bytes(raw.as_bytes());
    let room = derive_mail_room(
        &from_clean,
        &unique_to,
        &unique_cc,
        topic_clean.as_deref(),
        &subject_clean,
        &sha256,
    );

    Ok(MailMessage {
        sha256,
        id,
        from: from_clean,
        to: unique_to,
        cc: unique_cc,
        unseated_recipients: Vec::new(),
        subject: subject_clean,
        body: body_normalized,
        path,
        priority,
        topic: topic_clean,
        in_reply_to: in_reply_to_clean,
        refs: clean_refs,
        created_at,
        created_at_iso,
        receipt_only: false,
        room,
        raw_markdown: raw,
        raw_bytes_b64: None,
        origin: MailOrigin::Send,
    })
}

fn parse_yaml_string_list(val: &str) -> Vec<String> {
    let trimmed = val.trim();
    let inner = trimmed
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(trimmed);
    let mut raw_items = Vec::new();
    let mut cur = String::new();
    let mut chars = inner.chars().peekable();
    let mut in_single = false;
    let mut in_double = false;
    while let Some(ch) = chars.next() {
        if in_single {
            cur.push(ch);
            if ch == '\'' {
                if chars.peek() == Some(&'\'') {
                    if let Some(esc) = chars.next() {
                        cur.push(esc);
                    }
                } else {
                    in_single = false;
                }
            }
        } else if in_double {
            cur.push(ch);
            if ch == '\\' {
                if let Some(esc) = chars.next() {
                    cur.push(esc);
                }
            } else if ch == '"' {
                in_double = false;
            }
        } else {
            match ch {
                '\'' if cur.trim().is_empty() => {
                    in_single = true;
                    cur.push(ch);
                }
                '"' if cur.trim().is_empty() => {
                    in_double = true;
                    cur.push(ch);
                }
                ',' => {
                    raw_items.push(std::mem::take(&mut cur));
                }
                _ => cur.push(ch),
            }
        }
    }
    raw_items.push(cur);

    let mut out = Vec::new();
    for item in raw_items {
        let cleaned = unquote_yaml(item.trim()).trim().to_owned();
        if !cleaned.is_empty() && !out.contains(&cleaned) {
            out.push(cleaned);
        }
    }
    out
}

fn parse_priority_str(raw: &str) -> LetterPriority {
    match raw.trim().to_ascii_lowercase().as_str() {
        "low" => LetterPriority::Low,
        "high" => LetterPriority::High,
        "blocking" | "urgent" | "critical" => LetterPriority::Blocking,
        _ => LetterPriority::Normal,
    }
}

fn fallback_subject_from_body_or_path(body: &str, rel_path: &str) -> String {
    for line in body.lines().take(20) {
        let trimmed = line.trim();
        if let Some(heading) = trimmed.strip_prefix("# ") {
            let clean = heading.trim();
            if !clean.is_empty() {
                return clean.chars().take(160).collect();
            }
        }
    }
    let basename = rel_path.rsplit('/').next().unwrap_or(rel_path);
    basename.strip_suffix(".md").unwrap_or(basename).to_owned()
}

/// Parses raw on-disk Markdown bytes into a [`MailMessage`], preserving exact
/// raw-byte `sha256` without mutating or re-rendering the bytes.
pub fn parse_mail_message_from_bytes(
    rel_path: &str,
    raw_bytes: &[u8],
    box_seat: Option<&SeatName>,
    extra_recipients: &[SeatName],
    mtime_ms: Option<UnixMs>,
    aliases: &AliasMap,
    origin: MailOrigin,
) -> MailMessage {
    let sha256 = sha256_bytes(raw_bytes);
    let (parse_markdown, raw_markdown, raw_bytes_b64) = match std::str::from_utf8(raw_bytes) {
        Ok(s) => (s.to_owned(), s.to_owned(), None),
        Err(_) => (
            String::from_utf8_lossy(raw_bytes).into_owned(),
            String::new(),
            Some(base64::engine::general_purpose::STANDARD.encode(raw_bytes)),
        ),
    };

    let doc = FrontmatterDoc::parse(&parse_markdown);
    let entries = if doc.has_frontmatter {
        doc.entries.clone()
    } else {
        FrontmatterDoc::parse_headers_lenient(&parse_markdown)
    };

    let mut from_raw: Option<String> = None;
    let mut authors = Vec::new();
    let mut to_cands = Vec::new();
    let mut cc_cands = Vec::new();
    let mut subject: Option<String> = None;
    let mut id_field: Option<String> = None;
    let mut date_ms: Option<String> = None;
    let mut date_field: Option<String> = None;
    let mut created_at_field: Option<String> = None;
    let mut ts_field: Option<String> = None;
    let mut in_reply_to: Option<String> = None;
    let mut topic: Option<String> = None;
    let mut priority = LetterPriority::Normal;
    let mut refs: Vec<String> = Vec::new();
    let mut receipt_only = false;

    for entry in entries {
        let key = entry.key.to_ascii_lowercase();
        let raw_val = entry.raw_value;
        let val = entry.value;
        if val.is_empty() && raw_val.is_empty() {
            continue;
        }
        match key.as_str() {
            "from" | "author" => {
                authors.extend(parse_recipient_list(&val));
                if from_raw.is_none() || key == "from" {
                    from_raw = Some(val);
                }
            }
            "to" => to_cands.extend(parse_addressee_list(&raw_val)),
            "cc" => cc_cands.extend(parse_addressee_list(&raw_val)),
            "subject" => subject = Some(val),
            "id" => id_field = Some(val),
            "date_ms" => date_ms = Some(val),
            "date" => date_field = Some(val),
            "created_at" => created_at_field = Some(val),
            "ts" => ts_field = Some(val),
            "in_reply_to" => in_reply_to = Some(val),
            "topic" => topic = Some(val),
            "priority" => priority = parse_priority_str(&val),
            "refs" => {
                let src = if raw_val.is_empty() { &val } else { &raw_val };
                for r in parse_yaml_string_list(src) {
                    if !refs.contains(&r) {
                        refs.push(r);
                    }
                }
            }
            other if is_receipt_only_entry(other, &val) => {
                receipt_only = true;
            }
            _ => {}
        }
    }

    let parsed_time = extract_letter_timestamp_detailed(
        rel_path,
        id_field.as_deref(),
        date_ms.as_deref(),
        date_field.as_deref().or(created_at_field.as_deref()),
        ts_field.as_deref(),
        in_reply_to.as_deref(),
        mtime_ms,
    );

    let from = from_raw
        .as_deref()
        .map(|s| {
            let canon = aliases.canonicalize(s);
            if canon.is_empty() {
                s.trim().to_owned()
            } else {
                canon
            }
        })
        .unwrap_or_else(|| "unknown".to_owned());

    let mut author_seats = BTreeSet::new();
    for cand in &authors {
        if let Some(seat) = aliases.canonical_seat_name(&cand.raw) {
            author_seats.insert(seat);
        }
    }

    let mut to_seats: Vec<SeatName> = Vec::new();
    let mut cc_seats: Vec<SeatName> = Vec::new();
    if let Some(seat) = box_seat {
        to_seats.push(seat.clone());
    }
    let mut unseated_recipients = Vec::new();
    for seat in resolve_addressees(&to_cands, aliases, &mut unseated_recipients) {
        if !to_seats.contains(&seat) {
            to_seats.push(seat);
        }
    }
    for seat in resolve_addressees(&cc_cands, aliases, &mut unseated_recipients) {
        if !to_seats.contains(&seat) && !cc_seats.contains(&seat) {
            cc_seats.push(seat);
        }
    }
    for seat in extra_recipients {
        if !to_seats.contains(seat) && !cc_seats.contains(seat) {
            to_seats.push(seat.clone());
        }
    }
    if !doc.has_frontmatter && box_seat.is_none() && to_seats.len() + cc_seats.len() > 1 {
        to_seats.retain(|s| !author_seats.contains(s));
        cc_seats.retain(|s| !author_seats.contains(s));
    }

    let body = doc
        .body
        .strip_prefix("\r\n")
        .or_else(|| doc.body.strip_prefix('\n'))
        .unwrap_or(&doc.body)
        .to_owned();
    let basename = rel_path.rsplit('/').next().unwrap_or(rel_path);
    let id =
        id_field.unwrap_or_else(|| basename.strip_suffix(".md").unwrap_or(basename).to_owned());
    let subject = subject.unwrap_or_else(|| fallback_subject_from_body_or_path(&body, rel_path));
    let created_at = parsed_time.ts;
    let created_at_iso = created_at.to_rfc3339_sec();
    let room = derive_mail_room(
        &from,
        &to_seats,
        &cc_seats,
        topic.as_deref(),
        &subject,
        &sha256,
    );

    MailMessage {
        sha256,
        id,
        from,
        to: to_seats,
        cc: cc_seats,
        unseated_recipients,
        subject,
        body,
        path: PathBuf::from(rel_path),
        priority,
        topic,
        in_reply_to,
        refs,
        created_at,
        created_at_iso,
        receipt_only,
        room,
        raw_markdown,
        raw_bytes_b64,
        origin,
    }
}

/// Formats a dissolved [`MailMessage`] into a bounded room [`Body`] for
/// projection into `RoomId::Direct` or a multi-seat mail channel.
pub fn format_mail_room_body(msg: &MailMessage) -> Body {
    let sha16 = &msg.sha256.as_str()[..16];
    let to_list: Vec<&str> = msg.to.iter().map(SeatName::as_str).collect();
    let mut text = format!(
        "**{}**\n`mail` · `from:@{}` · `to:{}` · `sha256:{sha16}` · `{}`\n\n{}",
        msg.subject,
        msg.from,
        to_list.join(","),
        msg.path.display(),
        msg.body.trim_end()
    );
    if text.len() > MAX_ROOM_BODY_BYTES {
        text = truncate_with_notice(&text, MAX_ROOM_BODY_BYTES);
    }
    if text.is_empty() {
        text = format!("(empty mail {sha16})");
    }
    Body::parse(text).expect("bounded non-empty mail room body")
}

/// Canonical room labels attached to a projected mail message.
pub fn mail_room_labels(msg: &MailMessage) -> Vec<Label> {
    let mut labels = Vec::new();
    if let Ok(l) = Label::parse("kind=mail") {
        labels.push(l);
    }
    if let Ok(l) = Label::parse(format!("sha16={}", &msg.sha256.as_str()[..16])) {
        labels.push(l);
    }
    if msg.origin == MailOrigin::Drop
        && let Ok(l) = Label::parse("origin=drop")
    {
        labels.push(l);
    }
    if msg.priority != LetterPriority::Normal
        && let Ok(l) = Label::parse(format!("priority={}", msg.priority.as_str()))
    {
        labels.push(l);
    }
    labels
}
