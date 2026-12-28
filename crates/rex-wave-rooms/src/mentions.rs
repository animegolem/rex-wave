//! Mention resolution, room member handle allocation, and deterministic task
//! `OrgId` minting.

use rex_wave_api::room::*;
use rex_wave_api::*;
use std::collections::{BTreeMap, BTreeSet};

fn is_mention_prev_char(ch: char) -> bool {
    ch.is_alphanumeric() || matches!(ch, '_' | '-' | '.' | '/')
}

fn mention_token_end(bytes: &[u8], start: usize) -> usize {
    let mut end = start;
    while let Some(&b) = bytes.get(end) {
        let numeric_dot = b == b'.'
            && end > start
            && bytes[end - 1].is_ascii_digit()
            && bytes.get(end + 1).is_some_and(u8::is_ascii_digit);
        if !(b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-') || numeric_dot) {
            break;
        }
        end += 1;
    }
    end
}

fn backtick_run(bytes: &[u8], at: usize) -> usize {
    bytes[at..].iter().take_while(|&&b| b == b'`').count()
}

/// Where the code span or fenced block opening at `open` ends: just past the
/// next backtick run of the same length (CommonMark's closing rule), or `None`
/// when it never closes and the backticks are literal.
fn code_span_end(bytes: &[u8], open: usize) -> Option<usize> {
    let n = backtick_run(bytes, open);
    let mut i = open + n;
    while i < bytes.len() {
        if bytes[i] == b'`' {
            let run = backtick_run(bytes, i);
            if run == n {
                return Some(i + run);
            }
            i += run;
        } else {
            i += 1;
        }
    }
    None
}

/// Mentions inside inline code or fenced blocks are quoted, not addressed.
pub fn resolve_mentions(body: &Body, members: &BTreeMap<Handle, Principal>) -> Mentions {
    let text = body.as_str();
    let bytes = text.as_bytes();
    let mut resolved = BTreeSet::new();
    let mut all = false;
    let mut i = 0;

    while i < bytes.len() {
        if bytes[i] == b'`' {
            i = code_span_end(bytes, i).unwrap_or(i + backtick_run(bytes, i));
            continue;
        }
        if bytes[i] == b'@'
            && text[..i]
                .chars()
                .next_back()
                .is_none_or(|ch| !is_mention_prev_char(ch))
        {
            let start = i + 1;
            let end = mention_token_end(bytes, start);
            if end > start {
                let seg1 = &text[start..end];
                if end < bytes.len() && bytes[end] == b'/' {
                    let role_start = end + 1;
                    let role_end = mention_token_end(bytes, role_start);
                    if role_end > role_start {
                        let seg2 = &text[role_start..role_end];
                        if let Some(worker) = members.values().find(|p| {
                            matches!(p, Principal::Worker { wave, role } if wave.as_str() == seg1 && role.as_str() == seg2)
                        }) {
                            resolved.insert(worker.clone());
                        }
                        // An explicit `@wave/role` mention must never fall through to handle `@wave`.
                        i = role_end;
                        continue;
                    }
                }
                if seg1 == "all" {
                    all = true;
                } else if let Ok(handle) = Handle::parse(seg1)
                    && let Some(principal) = members.get(&handle)
                {
                    resolved.insert(principal.clone());
                }
                i = end;
                continue;
            }
        }
        i += 1;
    }

    if all {
        for member in members.values() {
            if !matches!(member, Principal::System { .. }) {
                resolved.insert(member.clone());
            }
        }
    }

    Mentions {
        principals: resolved.into_iter().collect(),
        all,
    }
}

pub(crate) fn resolve_mentions_for_room(
    id: &RoomId,
    by: &Principal,
    body: &Body,
    members: &BTreeMap<Handle, Principal>,
) -> Mentions {
    let mut mentions = resolve_mentions(body, members);
    if matches!(by, Principal::System { .. }) && matches!(id, RoomId::Channel { .. }) {
        mentions.principals.retain(|p| !p.is_operator());
    }
    mentions
}

fn system_slug(part: SystemPart) -> &'static str {
    match part {
        SystemPart::WaveConductor => "wave_conductor",
        SystemPart::Herald => "herald",
        SystemPart::BbBridge => "bb_bridge",
        SystemPart::T3Bridge => "t3_bridge",
        SystemPart::MailBridge => "mail_bridge",
        SystemPart::CourierHub => "courier_hub",
        SystemPart::WakeBell => "wake_bell",
        SystemPart::PresenceMonitor => "presence_monitor",
        SystemPart::ConfigSync => "config_sync",
    }
}

fn principal_seed(p: &Principal) -> String {
    match p {
        Principal::Operator { seat } => format!("op:{seat}"),
        Principal::Seat { seat } => format!("seat:{seat}"),
        Principal::Worker { wave, role } => format!("worker:{wave}/{role}"),
        Principal::System { part } => format!("sys:{}", system_slug(*part)),
    }
}

fn room_id_seed(id: &RoomId) -> String {
    match id {
        RoomId::Channel {
            scope: RoomScope::Global,
            name,
        } => format!("channel:global:{name}"),
        RoomId::Channel {
            scope: RoomScope::Project { project },
            name,
        } => format!("channel:project:{project}:{name}"),
        RoomId::Direct { pair } => {
            let (lo, hi): (Principal, Principal) = pair.clone().into();
            format!("dm:{}:{}", principal_seed(&lo), principal_seed(&hi))
        }
    }
}

pub(crate) fn mint_task_org_id(
    room_id: &RoomId,
    seq: Seq,
    existing: &BTreeMap<OrgId, Seq>,
) -> OrgId {
    let room_key = room_id_seed(room_id);
    for attempt in 0u64.. {
        let seed = if attempt == 0 {
            format!("rex-wave:room:{room_key}:task:{}", seq.0)
        } else {
            format!("rex-wave:room:{room_key}:task:{}:{attempt}", seq.0)
        };
        let candidate = OrgId::mint_deterministic(&seed);
        if !existing.contains_key(&candidate) {
            return candidate;
        }
    }
    unreachable!("deterministic OrgId namespace exhausted")
}

fn sanitize_handle_prefix(raw: &str, max_len: usize) -> String {
    let mut s: String = raw
        .bytes()
        .map(|b| {
            let lower = b.to_ascii_lowercase();
            if lower.is_ascii_lowercase()
                || lower.is_ascii_digit()
                || lower == b'-'
                || lower == b'_'
            {
                lower as char
            } else {
                '_'
            }
        })
        .collect();
    while s.starts_with('-') {
        s.remove(0);
    }
    if s.is_empty() {
        s.push('u');
    }
    s.truncate(max_len);
    s
}

fn default_handle(p: &Principal) -> Result<Handle, ApiError> {
    let raw = match p {
        Principal::Operator { seat } | Principal::Seat { seat } => seat.as_str().to_owned(),
        Principal::Worker { role, .. } => role.as_str().to_owned(),
        Principal::System { part } => system_slug(*part).to_owned(),
    };
    Ok(Handle::parse(raw)?)
}

pub(crate) fn unique_handle(
    p: &Principal,
    members: &BTreeMap<Handle, Principal>,
) -> Result<Handle, ApiError> {
    let primary = default_handle(p)?;
    if members.get(&primary).is_none_or(|existing| existing == p) {
        return Ok(primary);
    }

    let qualified_raw = match p {
        Principal::Worker { wave, role } => format!("{wave}_{role}"),
        Principal::Operator { seat } => format!("op_{seat}"),
        Principal::Seat { seat } => format!("seat_{seat}"),
        Principal::System { part } => format!("sys_{}", system_slug(*part)),
    };
    let qualified = Handle::parse(sanitize_handle_prefix(&qualified_raw, 32))?;
    if members.get(&qualified).is_none_or(|existing| existing == p) {
        return Ok(qualified);
    }

    let base = sanitize_handle_prefix(primary.as_str(), 24);
    for n in 2u32.. {
        let candidate = Handle::parse(format!("{base}_{n}"))?;
        if members.get(&candidate).is_none_or(|existing| existing == p) {
            return Ok(candidate);
        }
    }
    unreachable!("u32 handle suffixes exceed room member count")
}
