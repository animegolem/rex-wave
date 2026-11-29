//! Sandboxed canon mail root (`SandboxRoot`), `mailbox.item.schema.json` v1
//! projection (`project`, `wake_id`, `bell_meta`), `MailPromote` rendering, and
//! scheduled wake-bell delivery (`BellCourier`, `serve_wake_bell_sink`).

use crate::acks;
use crate::bridge::bell_digest16;
use crate::frontmatter::{FrontmatterDoc, unquote_yaml, yaml_quote_inline};
use crate::shadow;
use crate::{
    MARKER_FILE, MAX_ACK_LINE_BYTES, MAX_BELL_FILE_BYTES, MAX_HTTP_BODY, MAX_HTTP_HEADER,
    MAX_LETTER_BYTES, MAX_SINK_CONNS, SANDBOX_DIR_MODE, SANDBOX_FILE_MODE, TimeBasis,
};
use rex_wave_api::http_guard::is_loopback_host;
use rex_wave_api::mail::*;
use rex_wave_api::*;
use rex_wave_fs::{
    ConfinedDir, EntryKind, ProtectedRootsGuard, Protection, RelPath, SafeName, SandboxError,
    load_protected_roots,
};
use rex_wave_runtime::{LocalClient, Reactor};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

#[derive(Clone, Debug)]
pub struct SandboxRoot {
    pub(crate) dir: ConfinedDir,
    pub(crate) guard: ProtectedRootsGuard,
}

impl SandboxRoot {
    /// Verify `path` against what this deployment's protected-roots file lists.
    pub fn verify(path: &Path) -> Result<Self, SandboxError> {
        Self::verify_with(path, &load_protected_roots()?)
    }

    /// Verify `path` against an explicit `Protection`.
    pub fn verify_with(path: &Path, protection: &Protection) -> Result<Self, SandboxError> {
        let guard = ProtectedRootsGuard::resolve(protection)?;
        let canon = guard.verify_dir(path)?;
        if rex_wave_fs::entry_kind(&canon.join(MARKER_FILE)).ok() != Some(EntryKind::File) {
            return Err(SandboxError::Unmarked(canon));
        }
        let dir = ConfinedDir::open(&canon).map_err(|e| SandboxError::Io(e.to_string()))?;
        Ok(SandboxRoot { dir, guard })
    }

    pub fn path(&self) -> &Path {
        self.dir.path()
    }

    pub(crate) fn ensure_dir(&self, segments: &[&str]) -> Result<PathBuf, ApiError> {
        let names = segments
            .iter()
            .map(|seg| SafeName::parse(seg))
            .collect::<Result<Vec<_>, _>>()
            .and_then(RelPath::from_names)
            .map_err(|e| {
                ApiError::Invalid(InvalidId {
                    what: "sandbox directory".into(),
                    reason: format!("invalid directory segment: {e}"),
                })
            })?;
        let dir = self
            .dir
            .ensure_subdir(&names, SANDBOX_DIR_MODE)
            .map_err(|e| match e.kind() {
                std::io::ErrorKind::InvalidInput => ApiError::Denied {
                    principal: "mailbridge".into(),
                    action: format!("write through symlink: {e}"),
                },
                std::io::ErrorKind::NotADirectory => ApiError::conflict(e.to_string()),
                _ => ApiError::Internal(format!("mkdir {names}: {e}")),
            })?;
        if self.guard.check(&dir, &dir).is_err() {
            return Err(ApiError::Denied {
                principal: "mailbridge".into(),
                action: format!("escape sandbox via {}", dir.display()),
            });
        }
        Ok(dir)
    }

    pub(crate) fn confine(&self, raw: &Path) -> Result<(PathBuf, String, bool), SandboxError> {
        self.guard.confine(self.dir.path(), raw)
    }

    fn read_state_string(&self, rel: &str, max_bytes: u64) -> Option<String> {
        let rel = RelPath::parse(rel).ok()?;
        self.dir.read_string(&rel, max_bytes).ok()
    }

    fn read_bell_prompt(&self, digest16: &str) -> Option<String> {
        let raw =
            self.read_state_string(&format!("state/bells/{digest16}.json"), MAX_BELL_FILE_BYTES)?;
        let val: serde_json::Value = serde_json::from_str(&raw).ok()?;
        val.get("prompt")
            .and_then(|v| v.as_str())
            .map(str::to_owned)
    }
}

pub(crate) fn read_letter(path: &Path) -> Result<Vec<u8>, ApiError> {
    rex_wave_fs::read_regular_bounded(path, MAX_LETTER_BYTES).map_err(|e| {
        if e.kind() == std::io::ErrorKind::InvalidInput {
            ApiError::Denied {
                principal: "mailbridge".into(),
                action: format!("read {}: {e}", path.display()),
            }
        } else {
            ApiError::Internal(format!("read {}: {e}", path.display()))
        }
    })
}

pub(crate) fn sha256_bytes(bytes: &[u8]) -> Sha256Hex {
    let mut h = Sha256::new();
    h.update(bytes);
    let hex: String = h.finalize().iter().map(|b| format!("{b:02x}")).collect();
    Sha256Hex::parse(hex).expect("64 lower-hex sha256")
}

pub(crate) fn sha256_short16(input: &str) -> String {
    let mut h = Sha256::new();
    h.update(input.as_bytes());
    let hex: String = h.finalize().iter().map(|b| format!("{b:02x}")).collect();
    hex[..16].to_owned()
}

pub fn wake_id(seat: &SeatName, mailbox: &str, file: &str, full_sha256: &Sha256Hex) -> WakeId {
    let mut h = Sha256::new();
    h.update(format!("wake/1\n{seat}\n{mailbox}/{file}\n{full_sha256}").as_bytes());
    let hex: String = h.finalize().iter().map(|b| format!("{b:02x}")).collect();
    WakeId(hex[..16].to_owned())
}

fn is_valid_address_segment(seg: &str) -> bool {
    let bytes = seg.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 40
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes.iter().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-')
        })
}

fn is_valid_address(s: &str) -> bool {
    let mut count = 0usize;
    for seg in s.split('/') {
        count += 1;
        if count > 3 || !is_valid_address_segment(seg) {
            return false;
        }
    }
    count >= 1
}

pub(crate) fn is_valid_token(s: &str) -> bool {
    let bytes = s.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 64
        && bytes[0].is_ascii_alphanumeric()
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn is_valid_kind(s: &str) -> bool {
    let bytes = s.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 24
        && bytes[0].is_ascii_lowercase()
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
}

fn is_valid_bell_from(s: &str) -> bool {
    is_valid_address_segment(s)
}

fn is_valid_box(s: &str) -> bool {
    let Some(rest) = s.strip_prefix("to-") else {
        return false;
    };
    !rest.is_empty()
        && rest.len() <= 40
        && rest
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn is_valid_md_file(s: &str) -> bool {
    let Some(stem) = s.strip_suffix(".md") else {
        return false;
    };
    let bytes = stem.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 116
        && bytes[0].is_ascii_alphanumeric()
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn is_valid_ts(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() == 20
        && b[4] == b'-'
        && b[7] == b'-'
        && b[10] == b'T'
        && b[13] == b':'
        && b[16] == b':'
        && b[19] == b'Z'
        && b.iter()
            .enumerate()
            .all(|(i, c)| matches!(i, 4 | 7 | 10 | 13 | 16 | 19) || c.is_ascii_digit())
}

pub fn bell_meta(wake: &WakeRecord) -> BTreeMap<String, String> {
    let mut meta = BTreeMap::new();
    meta.insert("schema".into(), "1".into());
    let event = match wake.event.as_str() {
        "letter" | "changed" | "batch" | "backlog" | "selftest" | "wake" => wake.event.as_str(),
        _ => "wake",
    };
    meta.insert("event".into(), event.into());
    meta.insert(
        "ts".into(),
        if is_valid_ts(&wake.ts) {
            wake.ts.clone()
        } else {
            "1970-01-01T00:00:00Z".into()
        },
    );

    if matches!(event, "letter" | "changed") {
        if wake.wake_id.0.len() == 16
            && wake
                .wake_id
                .0
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            meta.insert("wake_id".into(), wake.wake_id.0.clone());
        }
        if is_valid_kind(&wake.item.kind) {
            meta.insert("kind".into(), wake.item.kind.clone());
        }
        let from_tok = wake.item.from.to_ascii_lowercase();
        meta.insert(
            "from".into(),
            if is_valid_bell_from(&from_tok) {
                from_tok
            } else {
                "?".into()
            },
        );

        let path_str = wake.item.reference.path.to_string_lossy();
        if let Some((box_part, file_part)) = path_str.rsplit_once('/') {
            let box_only = box_part.rsplit('/').next().unwrap_or(box_part);
            if is_valid_box(box_only) {
                meta.insert("box".into(), box_only.to_owned());
            }
            if is_valid_md_file(file_part) {
                meta.insert("file".into(), file_part.to_owned());
            }
        }
        meta.insert(
            "sha16".into(),
            wake.item.reference.sha256.as_str()[..16].to_owned(),
        );
        meta.insert(
            "topic".into(),
            match &wake.item.topic {
                Some(t) if is_valid_token(t) => t.clone(),
                _ => "?".into(),
            },
        );
        meta.insert(
            "round".into(),
            match wake.item.round {
                Some(r) if r <= 9_999 => r.to_string(),
                _ => "?".into(),
            },
        );
    } else if matches!(event, "batch" | "backlog") {
        meta.insert("count".into(), wake.count.max(1).to_string());
        if event == "backlog" {
            meta.insert("unknown".into(), wake.unknown.to_string());
        }
    }

    meta
}

fn principal_mail_address(p: &Principal) -> String {
    match p {
        Principal::Operator { seat } | Principal::Seat { seat } => seat.as_str().to_owned(),
        Principal::Worker { wave, role } => format!("{wave}/{role}"),
        Principal::System { part } => match part {
            SystemPart::WaveConductor => "system/wave_conductor".into(),
            SystemPart::Herald => "system/herald".into(),
            SystemPart::BbBridge => "system/bb_bridge".into(),
            SystemPart::T3Bridge => "system/t3_bridge".into(),
            SystemPart::MailBridge => "system/mail_bridge".into(),
            SystemPart::CourierHub => "system/courier_hub".into(),
            SystemPart::WakeBell => "system/wake_bell".into(),
            SystemPart::PresenceMonitor => "system/presence_monitor".into(),
            SystemPart::ConfigSync => "system/config_sync".into(),
        },
    }
}

fn priority_word(p: LetterPriority) -> &'static str {
    match p {
        LetterPriority::Low => "low",
        LetterPriority::Normal => "normal",
        LetterPriority::High => "high",
        LetterPriority::Blocking => "blocking",
    }
}

pub(crate) fn sanitize_topic_for_file(raw: &str) -> String {
    let mut out: String = raw
        .trim()
        .chars()
        .filter_map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                Some(c)
            } else if c.is_whitespace() {
                Some('-')
            } else {
                None
            }
        })
        .collect();
    while out.starts_with('.') || out.starts_with('-') {
        out.remove(0);
    }
    if out.is_empty() {
        out.push_str("letter");
    }
    out.truncate(64);
    out
}

fn room_provenance(room: &room::RoomId) -> String {
    match room {
        room::RoomId::Channel {
            scope: room::RoomScope::Global,
            name,
        } => format!("#{name}"),
        room::RoomId::Channel {
            scope: room::RoomScope::Project { project },
            name,
        } => format!("#{project}/{name}"),
        room::RoomId::Direct { pair } => {
            let (a, b): (Principal, Principal) = pair.clone().into();
            format!("dm:{a}<->{b}")
        }
    }
}

pub fn render_letter(req: &MailPromote, by: &Principal, entries: &[Envelope]) -> (String, Vec<u8>) {
    let topic = sanitize_topic_for_file(&req.topic);
    let round = 1u32;
    let file_name = format!("{topic}-r{round}.md");

    let from = principal_mail_address(by);
    let to_yaml = if req.to.len() == 1 {
        req.to[0].as_str().to_owned()
    } else {
        let joined: Vec<&str> = req.to.iter().map(SeatName::as_str).collect();
        format!("[{}]", joined.join(", "))
    };
    let room_label = room_provenance(&req.room);
    let subject_clean: String = req
        .subject
        .chars()
        .map(|c| if c == '\n' || c == '\r' { ' ' } else { c })
        .filter(|c| !c.is_control())
        .collect();

    let mut sorted: Vec<&Envelope> = entries.iter().collect();
    sorted.sort_by_key(|e| e.seq);

    let mut out = String::new();
    out.push_str("---\n");
    out.push_str(&format!("from: {from}\n"));
    out.push_str(&format!("to: {to_yaml}\n"));
    out.push_str(&format!(
        "subject: {}\n",
        yaml_quote_inline(subject_clean.trim())
    ));
    out.push_str(&format!("topic: {topic}\n"));
    out.push_str(&format!("round: {round}\n"));
    out.push_str(&format!("priority: {}\n", priority_word(req.priority)));
    out.push_str(&format!("room: {}\n", yaml_quote_inline(&room_label)));
    out.push_str(&format!(
        "range: [{}, {}]\n",
        req.range.first().0,
        req.range.last().0
    ));
    out.push_str("---\n\n");
    out.push_str(&format!("# {}\n\n", subject_clean.trim()));
    out.push_str(&format!(
        "Promoted from `{room_label}` (`seq {}..={}`).\n",
        req.range.first().0,
        req.range.last().0
    ));

    for env in sorted {
        if let Event::Room(room::RoomEvent::Posted { body, re, .. }) = &env.event {
            out.push('\n');
            match re {
                Some(r) => {
                    out.push_str(&format!("> **[#{} -> #{}] {}**:\n", env.seq.0, r.0, env.by))
                }
                None => out.push_str(&format!("> **[#{}] {}**:\n", env.seq.0, env.by)),
            }
            for line in body.as_str().lines() {
                if line.is_empty() {
                    out.push_str(">\n");
                } else {
                    out.push_str(&format!("> {line}\n"));
                }
            }
        }
    }

    (file_name, out.into_bytes())
}

#[derive(Default)]
struct Frontmatter {
    from: Option<String>,
    to: Option<String>,
    subject: Option<String>,
    topic: Option<String>,
    round: Option<u32>,
    priority: Option<String>,
    id: Option<String>,
    date_ms: Option<String>,
    date: Option<String>,
    ts: Option<String>,
    in_reply_to: Option<String>,
}

fn parse_frontmatter(text: &str) -> Frontmatter {
    let mut fm = Frontmatter::default();
    let entries = FrontmatterDoc::parse_headers_lenient(text);
    if entries.is_empty() {
        return fm;
    }

    for entry in entries {
        let key = entry.key.to_ascii_lowercase();
        let val = entry.value;
        if val.is_empty() {
            continue;
        }
        match key.as_str() {
            "from" | "author" => {
                if fm.from.is_none() || key == "from" {
                    fm.from = Some(val);
                }
            }
            "to" => {
                let first = val
                    .trim_start_matches('[')
                    .trim_end_matches(']')
                    .split(',')
                    .next()
                    .unwrap_or("")
                    .trim();
                if !first.is_empty() {
                    fm.to = Some(unquote_yaml(first));
                }
            }
            "subject" => fm.subject = Some(val),
            "topic" => fm.topic = Some(val),
            "round" => fm.round = val.parse::<u32>().ok(),
            "priority" => fm.priority = Some(val.to_ascii_lowercase()),
            "id" => fm.id = Some(val),
            "date_ms" => fm.date_ms = Some(val),
            "date" => fm.date = Some(val),
            "ts" => fm.ts = Some(val),
            "in_reply_to" => fm.in_reply_to = Some(val),
            _ => {}
        }
    }
    fm
}

fn truncate_label(raw: &str, max_chars: usize) -> String {
    let mut out = String::new();
    for (idx, ch) in raw.chars().filter(|c| !c.is_control()).enumerate() {
        if idx >= max_chars {
            break;
        }
        out.push(ch);
    }
    out
}

fn read_bounded_line<R: std::io::BufRead>(
    reader: &mut R,
    buf: &mut Vec<u8>,
    max_bytes: usize,
) -> std::io::Result<Option<bool>> {
    buf.clear();
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            return Ok((!buf.is_empty()).then_some(false));
        }
        if let Some(nl) = available.iter().position(|&b| b == b'\n') {
            if buf.len().saturating_add(nl) > max_bytes {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("acks.jsonl line exceeds {max_bytes} bytes"),
                ));
            }
            buf.extend_from_slice(&available[..nl]);
            reader.consume(nl + 1);
            return Ok(Some(true));
        }
        if buf.len().saturating_add(available.len()) > max_bytes {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("acks.jsonl line exceeds {max_bytes} bytes"),
            ));
        }
        buf.extend_from_slice(available);
        let n = available.len();
        reader.consume(n);
    }
}

pub(crate) fn scan_sandbox_acks(
    root: &SandboxRoot,
    to_seat: &str,
    rel_path: &str,
    sha256: &Sha256Hex,
    strict_lines: bool,
) -> Result<bool, ApiError> {
    let rel = RelPath::parse("state/acks.jsonl")
        .map_err(|e| ApiError::Internal(format!("invalid acks relpath: {e}")))?;
    let (file, _) = match root.dir.open_regular(&rel) {
        Ok(pair) => pair,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) if e.kind() == std::io::ErrorKind::InvalidInput => {
            return Err(ApiError::Denied {
                principal: "mailbridge".into(),
                action: format!("read non-regular acks.jsonl: {e}"),
            });
        }
        Err(e) => return Err(ApiError::Internal(format!("read acks.jsonl: {e}"))),
    };
    let mut reader = std::io::BufReader::new(file);
    let mut line_buf = Vec::new();
    let aliases = acks::AliasMap::empty();
    let mut matched = false;
    let mut line_no = 0usize;
    while read_bounded_line(&mut reader, &mut line_buf, MAX_ACK_LINE_BYTES)
        .map_err(|e| ApiError::Internal(format!("read acks.jsonl: {e}")))?
        .is_some()
    {
        line_no += 1;
        let line = match std::str::from_utf8(&line_buf) {
            Ok(s) => s,
            Err(_) if !strict_lines => continue,
            Err(_) => {
                return Err(ApiError::Internal(format!(
                    "corrupt non-UTF-8 row at state/acks.jsonl:{line_no}; repair or remove that line before appending new acks"
                )));
            }
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let val: serde_json::Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(_) if !strict_lines => continue,
            Err(e) => {
                return Err(ApiError::Internal(format!(
                    "corrupt JSON row at state/acks.jsonl:{line_no} ({e}); repair or remove that line before appending new acks"
                )));
            }
        };
        if !val.is_object() {
            if !strict_lines {
                continue;
            }
            return Err(ApiError::Internal(format!(
                "corrupt non-object JSON row at state/acks.jsonl:{line_no}; repair or remove that line before appending new acks"
            )));
        }
        if !matched && acks::ack_value_matches(&val, to_seat, rel_path, sha256, &aliases) {
            matched = true;
        }
    }
    Ok(matched)
}

fn is_acked_in_sandbox(
    root: &SandboxRoot,
    to_seat: &str,
    rel_path: &str,
    sha256: &Sha256Hex,
) -> Result<bool, ApiError> {
    scan_sandbox_acks(root, to_seat, rel_path, sha256, false)
}

pub fn project(root: &SandboxRoot, path: &Path, bytes: &[u8]) -> Result<MailboxItem, SandboxError> {
    let (abs_path, rel_path, exists) = root.confine(path)?;
    let sha256 = sha256_bytes(bytes);
    let text = String::from_utf8_lossy(bytes);
    let fm = parse_frontmatter(&text);

    let box_seat = rel_path
        .split_once('/')
        .and_then(|(first, _)| first.strip_prefix("to-"))
        .filter(|s| is_valid_address(s))
        .map(str::to_owned);

    let to = box_seat
        .or_else(|| {
            fm.to
                .as_deref()
                .map(|s| s.trim_start_matches('@').to_ascii_lowercase())
                .filter(|s| is_valid_address(s))
        })
        .unwrap_or_else(|| "unknown".into());

    let from = fm
        .from
        .as_deref()
        .map(|s| s.trim_start_matches('@').to_ascii_lowercase())
        .filter(|s| is_valid_address(s))
        .unwrap_or_else(|| "unknown".into());

    let mtime_ms = if exists {
        fs::metadata(&abs_path)
            .ok()
            .and_then(|meta| meta.modified().ok())
            .and_then(|modified| modified.duration_since(UNIX_EPOCH).ok())
            .map(|dur| UnixMs(dur.as_millis() as u64))
    } else {
        None
    };

    let parsed_time = shadow::extract_letter_timestamp_detailed(
        &rel_path,
        fm.id.as_deref(),
        fm.date_ms.as_deref(),
        fm.date.as_deref(),
        fm.ts.as_deref(),
        fm.in_reply_to.as_deref(),
        mtime_ms,
    );
    let (ts, ts_basis) = if parsed_time.basis == TimeBasis::FileModified && mtime_ms.is_none() {
        ("1970-01-01T00:00:00Z".to_owned(), "recorded".to_owned())
    } else {
        (
            parsed_time.ts.to_rfc3339_sec(),
            parsed_time.basis.as_mailbox_ts_basis().to_owned(),
        )
    };

    let acked = is_acked_in_sandbox(root, &to, &rel_path, &sha256)
        .map_err(|e| SandboxError::Io(e.to_string()))?;
    let state = if acked {
        "acked".to_owned()
    } else {
        "open".to_owned()
    };

    let topic = fm.topic.filter(|t| is_valid_token(t));
    let round = fm.round.filter(|&r| r <= 9_999);
    let label = match (fm.priority.as_deref(), fm.subject.as_deref()) {
        (Some("blocking"), Some(subj)) if !subj.is_empty() => {
            Some(truncate_label(&format!("[blocking] {subj}"), 160))
        }
        (Some("blocking"), _) => Some("[blocking]".into()),
        (_, Some(subj)) if !subj.is_empty() => Some(truncate_label(subj, 160)),
        _ => None,
    };

    Ok(MailboxItem {
        schema: MailSchemaV1,
        id: format!("letter:{rel_path}"),
        from,
        to,
        kind: "letter".into(),
        state,
        ts,
        ts_basis,
        reference: MailRef {
            store: "letters".into(),
            path: PathBuf::from(&rel_path),
            sha256,
        },
        topic,
        round,
        label,
    })
}

pub(crate) fn atomic_write_if_absent(
    dir: &Path,
    file_name: &str,
    bytes: &[u8],
) -> Result<PathBuf, ApiError> {
    let dest = dir.join(file_name);
    let created = rex_wave_fs::write_atomic_if_absent_path(&dest, bytes, SANDBOX_FILE_MODE, true)
        .map_err(|e| ApiError::Internal(format!("write {}: {e}", dest.display())))?;
    if created || read_letter(&dest)? == bytes {
        return Ok(dest);
    }
    Err(ApiError::conflict(format!(
        "canon file {} already exists with different bytes (BoxMonotone)",
        dest.display()
    )))
}

pub async fn bind_wake_bell_sink(addr: SocketAddr) -> std::io::Result<TcpListener> {
    if !addr.ip().is_loopback() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "wake-bell sink must bind a loopback address",
        ));
    }
    TcpListener::bind(addr).await
}

pub async fn serve_wake_bell_sink_listener<C: Client + 'static>(
    listener: TcpListener,
    client: C,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> std::io::Result<()> {
    let client = Arc::new(client);
    let sem = Arc::new(Semaphore::new(MAX_SINK_CONNS));
    loop {
        if *shutdown.borrow() {
            break;
        }
        let accepted = tokio::select! {
            biased;
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    break;
                }
                continue;
            }
            pair = listener.accept() => pair?,
        };
        let (stream, _) = accepted;
        let Ok(permit) = sem.clone().acquire_owned().await else {
            break;
        };
        let client = client.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let _ = tokio::time::timeout(
                Duration::from_secs(10),
                handle_wake_bell_conn(stream, client.as_ref()),
            )
            .await;
        });
    }
    Ok(())
}

pub async fn serve_wake_bell_sink<C: Client + 'static>(
    addr: SocketAddr,
    client: C,
) -> std::io::Result<()> {
    let listener = bind_wake_bell_sink(addr).await?;
    let (_tx, rx) = tokio::sync::watch::channel(false);
    serve_wake_bell_sink_listener(listener, client, rx).await
}

async fn handle_wake_bell_conn<C: Client>(
    mut stream: TcpStream,
    client: &C,
) -> std::io::Result<()> {
    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0u8; 1024];
    let header_end = loop {
        if buf.len() > MAX_HTTP_HEADER {
            write_http_json(
                &mut stream,
                431,
                "Request Header Fields Too Large",
                &serde_json::json!({"ok": false, "code": "headers_too_large", "detail": "header limit exceeded"}),
            )
            .await?;
            return Ok(());
        }
        let n = match tokio::time::timeout(Duration::from_secs(5), stream.read(&mut chunk)).await {
            Ok(Ok(0)) => return Ok(()),
            Ok(Ok(n)) => n,
            Ok(Err(e)) => return Err(e),
            Err(_) => return Ok(()),
        };
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
    };

    let header_str = String::from_utf8_lossy(&buf[..header_end]);
    let mut lines = header_str.split("\r\n");
    let Some(req_line) = lines.next() else {
        return Ok(());
    };
    let mut parts = req_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let path = parts.next().unwrap_or("");

    if method != "POST" || path != "/sink" {
        write_http_json(
            &mut stream,
            404,
            "Not Found",
            &serde_json::json!({"ok": false, "code": "not_found", "detail": "expected POST /sink"}),
        )
        .await?;
        return Ok(());
    }

    let mut content_length = 0usize;
    let mut content_type_json = false;
    let mut host_ok = false;
    for line in lines {
        if let Some((name, val)) = line.split_once(':') {
            let header = name.trim();
            if header.eq_ignore_ascii_case("content-length")
                && let Ok(len) = val.trim().parse::<usize>()
            {
                content_length = len;
            } else if header.eq_ignore_ascii_case("content-type") {
                let media = val.split(';').next().unwrap_or("").trim();
                content_type_json = media.eq_ignore_ascii_case("application/json");
            } else if header.eq_ignore_ascii_case("host") {
                host_ok = is_loopback_host(val);
            }
        }
    }

    if content_length > MAX_HTTP_BODY {
        write_http_json(
            &mut stream,
            413,
            "Payload Too Large",
            &serde_json::json!({"ok": false, "code": "payload_too_large", "detail": "body limit exceeded"}),
        )
        .await?;
        return Ok(());
    }

    let body_offset = header_end + 4;
    while buf.len() < body_offset + content_length {
        let need = (body_offset + content_length - buf.len()).min(chunk.len());
        let n = match tokio::time::timeout(Duration::from_secs(5), stream.read(&mut chunk[..need]))
            .await
        {
            Ok(Ok(0)) => break,
            Ok(Ok(n)) => n,
            Ok(Err(e)) => return Err(e),
            Err(_) => break,
        };
        buf.extend_from_slice(&chunk[..n]);
    }

    if !host_ok {
        write_http_json(
            &mut stream,
            403,
            "Forbidden",
            &serde_json::json!({"ok": false, "code": "forbidden_host", "detail": "Host must be loopback"}),
        )
        .await?;
        return Ok(());
    }

    if !content_type_json {
        write_http_json(
            &mut stream,
            415,
            "Unsupported Media Type",
            &serde_json::json!({"ok": false, "code": "unsupported_media_type", "detail": "Content-Type must be application/json"}),
        )
        .await?;
        return Ok(());
    }

    if buf.len() < body_offset + content_length {
        write_http_json(
            &mut stream,
            400,
            "Bad Request",
            &serde_json::json!({"ok": false, "code": "truncated_body", "detail": "incomplete request body"}),
        )
        .await?;
        return Ok(());
    }

    let payload: MailWakeBell =
        match serde_json::from_slice(&buf[body_offset..body_offset + content_length]) {
            Ok(p) => p,
            Err(e) => {
                write_http_json(
                &mut stream,
                400,
                "Bad Request",
                &serde_json::json!({"ok": false, "code": "invalid_json", "detail": e.to_string()}),
            )
            .await?;
                return Ok(());
            }
        };

    match client.call(payload).await {
        Ok(Ack) => {
            write_http_json(&mut stream, 200, "OK", &serde_json::json!({"ok": true})).await?;
        }
        Err(e) => {
            write_http_json(
                &mut stream,
                422,
                "Unprocessable Entity",
                &serde_json::json!({"ok": false, "code": "dispatch_failed", "detail": e.to_string()}),
            )
            .await?;
        }
    }
    Ok(())
}

async fn write_http_json(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    body: &serde_json::Value,
) -> std::io::Result<()> {
    let payload = serde_json::to_vec(body).unwrap_or_else(|_| b"{}".to_vec());
    let head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        payload.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(&payload).await?;
    stream.flush().await?;
    stream.shutdown().await
}

async fn deliver_bell_dm(
    client: &LocalClient,
    sandbox: &SandboxRoot,
    seat: SeatName,
    bell_id: String,
) -> Result<(), ApiError> {
    let digest16 = bell_digest16(&seat, &bell_id);
    let idem = IdemKey::parse(format!("bell:{digest16}"))?;
    let prompt = sandbox
        .read_bell_prompt(&digest16)
        .ok_or_else(|| ApiError::NotFound {
            what: format!("banked wake bell {bell_id} for @{seat}"),
        })?;
    let body = room::Body::parse(prompt)?;
    client
        .call(room::RoomPost {
            idem: Some(idem),
            ..room::RoomPost::new(
                room::RoomRef::Dm {
                    with: Principal::Seat { seat },
                },
                body,
            )
        })
        .await?;
    Ok(())
}

/// Delivers each rung bell's banked prompt, read from the sandbox it was
/// banked in, as a DM to its seat.
pub struct BellCourier {
    sandbox: SandboxRoot,
}

impl BellCourier {
    pub fn new(sandbox: SandboxRoot) -> Self {
        Self { sandbox }
    }
}

impl Reactor for BellCourier {
    const NAME: &'static str = "bell-courier";

    fn interest(&self) -> Interest {
        Interest::Streams {
            streams: vec![StreamId::Mail],
        }
    }

    fn react(
        &mut self,
        frame: Frame,
        client: &LocalClient,
    ) -> impl Future<Output = Result<(), ApiError>> + Send {
        let client = client.clone();
        let sandbox = self.sandbox.clone();
        async move {
            match frame {
                Frame::Committed(Envelope {
                    event: Event::Mail(MailEvent::BellRang { bell_id, seat }),
                    ..
                }) => deliver_bell_dm(&client, &sandbox, seat, bell_id).await,
                _ => Ok(()),
            }
        }
    }
}
