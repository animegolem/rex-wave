use crate::StoreError;
use crate::journal::{head_of, read_rows};
use rex_wave_api::{Envelope, Event, Seq, StreamId, UnixMs, mail::MailEvent};
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::BTreeSet;

/// One ranked match returned by [`crate::Journal::search_mail`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MailFtsMatch {
    pub seq: Seq,
    pub sha256: String,
    pub from_seat: String,
    pub subject: String,
    pub path: String,
    pub created_at: UnixMs,
    pub snippet: String,
}

fn normalize_fts_seat(raw: &str) -> String {
    raw.trim().trim_start_matches('@').to_ascii_lowercase()
}

fn escape_fts_phrase(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() + 2);
    out.push('"');
    for ch in raw.chars() {
        if ch == '"' {
            out.push_str("\"\"");
        } else if !ch.is_control() {
            out.push(ch);
        }
    }
    out.push('"');
    out
}

fn build_fts5_query(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let mut tokens: Vec<(String, bool)> = Vec::new();
    let mut chars = trimmed.chars().peekable();
    while let Some(&ch) = chars.peek() {
        if ch.is_whitespace() {
            chars.next();
            continue;
        }
        if ch == '"' {
            chars.next();
            let mut phrase = String::new();
            while let Some(c) = chars.next() {
                if c == '"' {
                    if chars.peek() == Some(&'"') {
                        chars.next();
                        phrase.push('"');
                    } else {
                        break;
                    }
                } else {
                    phrase.push(c);
                }
            }
            if !phrase.trim().is_empty() {
                tokens.push((escape_fts_phrase(&phrase), false));
            }
            continue;
        }
        let mut word = String::new();
        while let Some(&c) = chars.peek() {
            if c.is_whitespace() {
                break;
            }
            word.push(c);
            chars.next();
        }
        if matches!(word.as_str(), "AND" | "OR" | "NOT") {
            tokens.push((word, true));
        } else if let Some(prefix) = word.strip_suffix('*')
            && !prefix.is_empty()
            && prefix
                .chars()
                .all(|c| c.is_alphanumeric() || matches!(c, '_' | '-'))
        {
            tokens.push((format!("{}*", escape_fts_phrase(prefix)), false));
        } else {
            tokens.push((escape_fts_phrase(&word), false));
        }
    }

    let mut out = Vec::with_capacity(tokens.len());
    let mut last_was_op = true;
    for (idx, (tok, is_op)) in tokens.iter().enumerate() {
        if *is_op {
            let next_is_term = tokens.get(idx + 1).is_some_and(|(_, next_op)| !next_op);
            if !last_was_op && next_is_term {
                out.push(tok.clone());
                last_was_op = true;
            }
        } else {
            out.push(tok.clone());
            last_was_op = false;
        }
    }
    if out.is_empty() {
        Some(escape_fts_phrase(trimmed))
    } else {
        Some(out.join(" "))
    }
}

pub(crate) fn index_mail_envelope(
    tx: &rusqlite::Transaction<'_>,
    env: &Envelope,
) -> Result<bool, StoreError> {
    if env.stream != StreamId::Mail {
        return Ok(false);
    }
    match &env.event {
        Event::Mail(MailEvent::MessageCommitted { message, .. }) => {
            let from_seat = normalize_fts_seat(&message.from);
            let mut recips = BTreeSet::new();
            for s in message.to.iter().chain(message.cc.iter()) {
                recips.insert(s.as_str().to_owned());
            }
            let recipients_padded = if recips.is_empty() {
                String::new()
            } else {
                format!(" {} ", recips.into_iter().collect::<Vec<_>>().join(" "))
            };
            let path_str = message.path.to_string_lossy();
            let inserted = tx.execute(
                "INSERT OR IGNORE INTO mail_fts_meta(seq, sha256, from_seat, recipients, subject, path, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    env.seq.0 as i64,
                    message.sha256.as_str(),
                    from_seat,
                    recipients_padded,
                    message.subject,
                    path_str.as_ref(),
                    message.created_at.0 as i64,
                ],
            )?;
            if inserted > 0 {
                let topic_str = message.topic.as_deref().unwrap_or("");
                tx.execute(
                    "INSERT INTO mail_fts(rowid, sha256, msg_id, from_seat, recipients, subject, topic, body, path)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                    params![
                        env.seq.0 as i64,
                        message.sha256.as_str(),
                        message.id,
                        from_seat,
                        recipients_padded,
                        message.subject,
                        topic_str,
                        message.body,
                        path_str.as_ref(),
                    ],
                )?;
                Ok(true)
            } else {
                Ok(false)
            }
        }
        Event::Mail(MailEvent::RecipientsAdded { sha256, to }) => {
            type ExistingMailRow = (i64, String, String, String, String, String, String, String);
            let existing: Option<ExistingMailRow> = tx
                .query_row(
                    "SELECT m.seq, f.msg_id, f.from_seat, m.recipients, f.subject, f.topic, f.body, m.path
                     FROM mail_fts_meta m
                     JOIN mail_fts f ON f.rowid = m.seq
                     WHERE m.sha256 = ?1",
                    params![sha256.as_str()],
                    |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get(2)?,
                            r.get(3)?,
                            r.get(4)?,
                            r.get(5)?,
                            r.get(6)?,
                            r.get(7)?,
                        ))
                    },
                )
                .optional()?;
            let Some((row_seq, msg_id, from_seat, old_recips, subject, topic, body, path_val)) =
                existing
            else {
                return Ok(false);
            };
            let mut recips: BTreeSet<String> = old_recips
                .split_whitespace()
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect();
            let mut changed = false;
            for seat in to {
                if recips.insert(seat.as_str().to_owned()) {
                    changed = true;
                }
            }
            if !changed {
                return Ok(false);
            }
            let new_padded = format!(" {} ", recips.into_iter().collect::<Vec<_>>().join(" "));
            tx.execute(
                "UPDATE mail_fts_meta SET recipients = ?1 WHERE seq = ?2",
                params![new_padded, row_seq],
            )?;
            tx.execute("DELETE FROM mail_fts WHERE rowid = ?1", params![row_seq])?;
            tx.execute(
                "INSERT INTO mail_fts(rowid, sha256, msg_id, from_seat, recipients, subject, topic, body, path)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    row_seq,
                    sha256.as_str(),
                    msg_id,
                    from_seat,
                    new_padded,
                    subject,
                    topic,
                    body,
                    path_val,
                ],
            )?;
            Ok(false)
        }
        _ => Ok(false),
    }
}

pub(crate) fn set_mail_fts_watermark(
    tx: &rusqlite::Transaction<'_>,
    seq: Seq,
) -> Result<(), StoreError> {
    tx.execute(
        "INSERT INTO mail_fts_state(id, last_seq) VALUES (1, ?1)
         ON CONFLICT(id) DO UPDATE SET last_seq = MAX(last_seq, excluded.last_seq)",
        params![seq.0 as i64],
    )?;
    Ok(())
}

pub(crate) fn mail_fts_watermark(conn: &Connection) -> Result<Seq, StoreError> {
    let last: Option<i64> = conn
        .query_row(
            "SELECT last_seq FROM mail_fts_state WHERE id = 1",
            [],
            |r| r.get(0),
        )
        .optional()?;
    Ok(Seq(last.unwrap_or(0).max(0) as u64))
}

pub(crate) fn backfill_mail_fts_tx(tx: &rusqlite::Transaction<'_>) -> Result<usize, StoreError> {
    let mail_head = head_of(tx, &StreamId::Mail)?;
    let last = mail_fts_watermark(tx)?;
    let meta_count: i64 = tx.query_row("SELECT COUNT(*) FROM mail_fts_meta", [], |r| r.get(0))?;
    let fts_count: i64 = tx.query_row("SELECT COUNT(*) FROM mail_fts", [], |r| r.get(0))?;
    let mut cursor = if fts_count != meta_count {
        tx.execute("DELETE FROM mail_fts", [])?;
        tx.execute("DELETE FROM mail_fts_meta", [])?;
        tx.execute("DELETE FROM mail_fts_state", [])?;
        Seq::ORIGIN
    } else if mail_head <= last {
        return Ok(0);
    } else {
        last
    };

    let mut indexed = 0usize;
    while cursor < mail_head {
        let page = read_rows(tx, &StreamId::Mail, cursor, Some(mail_head), 512)?;
        if page.is_empty() {
            break;
        }
        for env in &page {
            cursor = env.seq;
            if index_mail_envelope(tx, env)? {
                indexed += 1;
            }
        }
    }
    set_mail_fts_watermark(tx, mail_head)?;
    Ok(indexed)
}

pub(crate) fn search_mail_conn(
    conn: &mut Connection,
    query: &str,
    seat_filter: Option<&str>,
    limit: usize,
) -> Result<Vec<MailFtsMatch>, StoreError> {
    let Some(fts_query) = build_fts5_query(query) else {
        return Ok(Vec::new());
    };
    let cap = limit.clamp(1, 1_000) as i64;
    let seat_norm = seat_filter.map(normalize_fts_seat);
    let seat_needle = seat_norm
        .as_deref()
        .map(|s| format!(" {s} "))
        .unwrap_or_default();

    if head_of(conn, &StreamId::Mail)? > mail_fts_watermark(conn)? {
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        backfill_mail_fts_tx(&tx)?;
        tx.commit()?;
    }

    let run_query = |expr: &str| -> Result<Vec<MailFtsMatch>, rusqlite::Error> {
        let mut stmt = conn.prepare_cached(
            "SELECT
               m.seq,
               m.sha256,
               m.from_seat,
               m.subject,
               m.path,
               m.created_at,
               snippet(mail_fts, 6, '[', ']', '...', 18) AS snip
             FROM mail_fts
             JOIN mail_fts_meta m ON m.seq = mail_fts.rowid
             WHERE mail_fts MATCH ?1
               AND (?2 IS NULL OR m.from_seat = ?2 OR instr(m.recipients, ?3) > 0)
             ORDER BY bm25(mail_fts), m.created_at DESC, m.seq DESC
             LIMIT ?4",
        )?;
        let rows = stmt.query_map(
            params![expr, seat_norm.as_deref(), seat_needle.as_str(), cap],
            |r| {
                Ok(MailFtsMatch {
                    seq: Seq(r.get::<_, i64>(0)? as u64),
                    sha256: r.get(1)?,
                    from_seat: r.get(2)?,
                    subject: r.get(3)?,
                    path: r.get(4)?,
                    created_at: UnixMs(r.get::<_, i64>(5)? as u64),
                    snippet: r.get(6)?,
                })
            },
        )?;
        rows.collect()
    };

    match run_query(&fts_query) {
        Ok(hits) => Ok(hits),
        Err(rusqlite::Error::SqliteFailure(ffi_err, _))
            if ffi_err.code == rusqlite::ErrorCode::Unknown =>
        {
            let literal = escape_fts_phrase(query.trim());
            Ok(run_query(&literal)?)
        }
        Err(e) => Err(e.into()),
    }
}
