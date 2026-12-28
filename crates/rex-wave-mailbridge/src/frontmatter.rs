//! Lossless YAML-subset frontmatter parser, formatter, and header extractors
//! shared across sandbox mail promotion, shadow scanning, and future dissolved
//! `.md` export/import.

use crate::acks::AliasMap;
use rex_wave_api::SeatName;
use rex_wave_api::presence::is_non_seat_target;

/// One recipient token extracted from `to:`, `cc:`, or `from:`/`author:`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecipientCandidate {
    pub raw: String,
    pub require_known_alias: bool,
}

/// Ordered key-value frontmatter entry paired with its unquoted value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FrontmatterEntry {
    pub key: String,
    pub raw_value: String,
    pub value: String,
}

/// Lossless split of a Markdown document into optional `---` frontmatter and body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FrontmatterDoc {
    pub has_frontmatter: bool,
    pub crlf: bool,
    pub open_newline: &'static str,
    pub close_fence: String,
    pub close_newline: &'static str,
    pub entries: Vec<FrontmatterEntry>,
    pub raw_frontmatter: String,
    pub body: String,
}

impl Default for FrontmatterDoc {
    fn default() -> Self {
        Self {
            has_frontmatter: false,
            crlf: false,
            open_newline: "\n",
            close_fence: "---".to_owned(),
            close_newline: "\n",
            entries: Vec::new(),
            raw_frontmatter: String::new(),
            body: String::new(),
        }
    }
}

impl FrontmatterDoc {
    /// Splits `text` at a leading `---` YAML frontmatter fence when terminated by
    /// a matching `---` line (allowing trailing spaces/tabs on the closing fence),
    /// preserving exact `open_newline`, `raw_frontmatter`, `close_fence`,
    /// `close_newline` (including EOF with no newline), and `body` so round-trip
    /// reconstruction via [`Self::render_lossless`] is 100% byte-preserving.
    pub fn parse(text: &str) -> Self {
        let (after_open, crlf, open_newline) = if let Some(r) = text.strip_prefix("---\r\n") {
            (r, true, "\r\n")
        } else if let Some(r) = text.strip_prefix("---\n") {
            (r, false, "\n")
        } else {
            let is_crlf = text.contains("\r\n");
            return FrontmatterDoc {
                has_frontmatter: false,
                crlf: is_crlf,
                open_newline: if is_crlf { "\r\n" } else { "\n" },
                close_fence: "---".to_owned(),
                close_newline: if is_crlf { "\r\n" } else { "\n" },
                entries: Vec::new(),
                raw_frontmatter: String::new(),
                body: text.to_owned(),
            };
        };

        let mut cursor = 0usize;
        let mut entries = Vec::new();
        let bytes = after_open.as_bytes();
        while cursor <= bytes.len() {
            let line_end = after_open[cursor..]
                .find('\n')
                .map(|off| cursor + off)
                .unwrap_or(bytes.len());
            let next_cursor = if line_end < bytes.len() {
                line_end + 1
            } else {
                bytes.len() + 1
            };
            let (line_body, line_nl) = if line_end == bytes.len() {
                (&after_open[cursor..line_end], "")
            } else if line_end > cursor && bytes[line_end - 1] == b'\r' {
                (&after_open[cursor..line_end - 1], "\r\n")
            } else {
                (&after_open[cursor..line_end], "\n")
            };
            if line_body.trim_end_matches([' ', '\t', '\r']) == "---" {
                let raw_fm = after_open[..cursor].to_owned();
                let body = if line_end < bytes.len() {
                    after_open[line_end + 1..].to_owned()
                } else {
                    String::new()
                };
                return FrontmatterDoc {
                    has_frontmatter: true,
                    crlf,
                    open_newline,
                    close_fence: line_body.to_owned(),
                    close_newline: line_nl,
                    entries,
                    raw_frontmatter: raw_fm,
                    body,
                };
            }
            let line_no_cr = line_body.trim_end_matches('\r');
            if let Some((k, v)) = line_no_cr.split_once(':') {
                let key = k.trim().to_owned();
                if !key.is_empty() {
                    let raw_value = v.trim().to_owned();
                    let value = unquote_yaml(&raw_value);
                    entries.push(FrontmatterEntry {
                        key,
                        raw_value,
                        value,
                    });
                }
            }
            if next_cursor > bytes.len() {
                break;
            }
            cursor = next_cursor;
        }

        FrontmatterDoc {
            has_frontmatter: false,
            crlf,
            open_newline,
            close_fence: "---".to_owned(),
            close_newline: open_newline,
            entries: Vec::new(),
            raw_frontmatter: String::new(),
            body: text.to_owned(),
        }
    }

    /// Lenient header scan matching historical drop-folder behavior: returns
    /// closed frontmatter entries when present, or scans header lines to EOF
    /// when a leading `---` block is unterminated.
    pub fn parse_headers_lenient(text: &str) -> Vec<FrontmatterEntry> {
        let doc = Self::parse(text);
        if doc.has_frontmatter {
            return doc.entries;
        }
        let Some(after_open) = text
            .strip_prefix("---\r\n")
            .or_else(|| text.strip_prefix("---\n"))
        else {
            return Vec::new();
        };
        let mut entries = Vec::new();
        for raw_line in after_open.lines() {
            let line = raw_line.trim_end_matches('\r');
            if let Some((k, v)) = line.split_once(':') {
                let key = k.trim().to_owned();
                if !key.is_empty() {
                    let raw_value = v.trim().to_owned();
                    let value = unquote_yaml(&raw_value);
                    entries.push(FrontmatterEntry {
                        key,
                        raw_value,
                        value,
                    });
                }
            }
        }
        entries
    }

    /// Reconstructs the exact original document from `open_newline`,
    /// `raw_frontmatter`, `close_fence`, `close_newline`, and `body` when parsed
    /// from source, or renders structured `entries` deterministically.
    pub fn render_lossless(&self) -> String {
        if !self.has_frontmatter {
            return self.body.clone();
        }
        if !self.raw_frontmatter.is_empty() || self.entries.is_empty() {
            let mut out = String::with_capacity(
                3 + self.open_newline.len()
                    + self.raw_frontmatter.len()
                    + self.close_fence.len()
                    + self.close_newline.len()
                    + self.body.len(),
            );
            out.push_str("---");
            out.push_str(self.open_newline);
            out.push_str(&self.raw_frontmatter);
            out.push_str(&self.close_fence);
            out.push_str(self.close_newline);
            out.push_str(&self.body);
            return out;
        }
        self.render_canonical()
    }

    /// Renders `entries` + `body` using canonical `---` fences and deterministic quoting.
    pub fn render_canonical(&self) -> String {
        if !self.has_frontmatter {
            return self.body.clone();
        }
        let nl = if self.crlf { "\r\n" } else { "\n" };
        let mut out = String::new();
        out.push_str("---");
        out.push_str(nl);
        for entry in &self.entries {
            out.push_str(&entry.key);
            out.push_str(": ");
            if !entry.raw_value.is_empty() {
                out.push_str(&entry.raw_value);
            } else {
                out.push_str(&yaml_quote_if_needed(&entry.value));
            }
            out.push_str(nl);
        }
        out.push_str("---");
        out.push_str(nl);
        out.push_str(&self.body);
        out
    }

    /// Case-insensitive lookup returning the last non-empty value for `key`.
    pub fn get(&self, key: &str) -> Option<&str> {
        self.entries
            .iter()
            .rev()
            .find(|e| e.key.eq_ignore_ascii_case(key) && !e.value.is_empty())
            .map(|e| e.value.as_str())
    }
}

/// Quotes a string as a single-line YAML double-quoted scalar, escaping `\`, `"`,
/// `\n`, `\r`, and `\t`, while stripping other control characters.
pub fn yaml_quote(raw: &str) -> String {
    let mut s = String::with_capacity(raw.len() + 2);
    s.push('"');
    for ch in raw.chars() {
        match ch {
            '\\' => s.push_str("\\\\"),
            '"' => s.push_str("\\\""),
            '\n' => s.push_str("\\n"),
            '\r' => s.push_str("\\r"),
            '\t' => s.push_str("\\t"),
            c if c.is_control() => {}
            c => s.push(c),
        }
    }
    s.push('"');
    s
}

/// Quotes a single-line header scalar where newlines flatten to spaces (used for
/// human-facing `subject:` and `room:` headers in promoted letters).
pub fn yaml_quote_inline(raw: &str) -> String {
    let mut s = String::with_capacity(raw.len() + 2);
    s.push('"');
    for ch in raw.chars() {
        match ch {
            '\\' => s.push_str("\\\\"),
            '"' => s.push_str("\\\""),
            '\n' | '\r' => s.push(' '),
            c if c.is_control() => {}
            c => s.push(c),
        }
    }
    s.push('"');
    s
}

pub fn yaml_quote_if_needed(val: &str) -> String {
    let needs_quote = val.is_empty()
        || val.trim() != val
        || val.contains([
            ':', '#', '"', '\'', '\\', '[', ']', '{', '}', ',', '\n', '\r', '\t',
        ]);
    if needs_quote {
        yaml_quote(val)
    } else {
        val.to_owned()
    }
}

/// Unquotes a YAML scalar (supporting double-quoted `\"`, `\\`, `\n`, `\r`, `\t`
/// escapes and single-quoted `''` escapes).
pub fn unquote_yaml(val: &str) -> String {
    let trimmed = val.trim();
    if trimmed.len() >= 2 && trimmed.starts_with('"') && trimmed.ends_with('"') {
        let inner = &trimmed[1..trimmed.len() - 1];
        let mut out = String::with_capacity(inner.len());
        let mut chars = inner.chars();
        while let Some(c) = chars.next() {
            if c == '\\' {
                if let Some(next) = chars.next() {
                    match next {
                        'n' => out.push('\n'),
                        'r' => out.push('\r'),
                        't' => out.push('\t'),
                        other => out.push(other),
                    }
                }
            } else {
                out.push(c);
            }
        }
        out
    } else if trimmed.len() >= 2 && trimmed.starts_with('\'') && trimmed.ends_with('\'') {
        let inner = &trimmed[1..trimmed.len() - 1];
        inner.replace("''", "'")
    } else {
        trimmed.to_owned()
    }
}

fn strip_recipient_prefix(raw: &str) -> &str {
    let s = raw.trim();
    for prefix in ["cc:", "to:", "cc ", "to ", "cc\t", "to\t"] {
        if s.len() >= prefix.len()
            && s.as_bytes()[..prefix.len()].eq_ignore_ascii_case(prefix.as_bytes())
        {
            return s[prefix.len()..].trim();
        }
    }
    s
}

fn slash_parts(head: &str) -> impl Iterator<Item = String> + '_ {
    head.split('/').filter_map(|seg| {
        let unquoted = unquote_yaml(seg);
        let part = strip_recipient_prefix(unquoted.trim_matches(['"', '\'']).trim());
        (!part.is_empty()).then(|| part.to_owned())
    })
}

/// Parses a `to:` / `cc:` / `from:` scalar or inline `[a, b]` list into
/// [`RecipientCandidate`]s, flagging `/`-split and parenthetical tokens as
/// alias-only so embedded paths never materialize bogus seat names.
pub fn parse_recipient_list(val: &str) -> Vec<RecipientCandidate> {
    recipient_candidates(recipient_units(val), true)
}

/// Keep explicit slash-separated addresses intact until aliases are available.
pub(crate) fn parse_addressee_list(val: &str) -> Vec<RecipientCandidate> {
    recipient_candidates(recipient_units(val), false)
}

/// A single YAML scalar can contain the whole list. Keep individually quoted
/// entries intact when the opening quote closes before the end of the header.
fn unwrap_recipient_list(val: &str) -> &str {
    let mut chars = val.chars();
    let Some(delimiter @ ('"' | '\'')) = chars.next() else {
        return val;
    };
    while let Some(ch) = chars.next() {
        if delimiter == '"' && ch == '\\' {
            chars.next();
        } else if ch == delimiter {
            if chars.as_str().is_empty() {
                return &val[1..val.len() - 1];
            }
            if delimiter != '\'' || !chars.as_str().starts_with('\'') {
                break;
            }
            chars.next();
        }
    }
    val
}

/// Keep annotations and quoted aliases together, including nested parentheses.
fn recipient_units(val: &str) -> Vec<&str> {
    let trimmed = unwrap_recipient_list(val.trim())
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']');
    let mut depth = 0usize;
    let mut quote = None;
    let mut escaped = false;
    let mut previous = ' ';
    let units = trimmed
        .split(|ch: char| {
            let follows_word = previous.is_alphanumeric();
            previous = ch;
            if let Some(delimiter) = quote {
                if escaped {
                    escaped = false;
                } else if ch == '\\' && delimiter == '"' {
                    escaped = true;
                } else if ch == delimiter {
                    quote = None;
                }
            } else {
                match ch {
                    '"' => quote = Some(ch),
                    '\'' if depth == 0 && !follows_word => quote = Some(ch),
                    '(' => depth += 1,
                    ')' => depth = depth.saturating_sub(1),
                    ',' | ';' if depth == 0 => return true,
                    _ => {}
                }
            }
            false
        })
        .collect();
    // A broken annotation or quote must not swallow subsequent addresses.
    if depth != 0 || quote.is_some() {
        return trimmed.split([',', ';']).collect();
    }
    units
}

fn recipient_candidates(units: Vec<&str>, split_slashes: bool) -> Vec<RecipientCandidate> {
    let mut out = Vec::new();
    for raw_unit in units {
        let unit = unquote_yaml(raw_unit);
        let unit = unit.trim_matches(['"', '\'']).trim();
        if unit.is_empty() {
            continue;
        }
        let (head_raw, paren_raw) = match unit.split_once('(') {
            Some((h, rest)) => {
                let inner = rest.split_once(')').map_or(rest, |(inside, _)| inside);
                (h, Some(inner))
            }
            None => (unit, None),
        };
        let head_unquoted = unquote_yaml(head_raw);
        let head_trimmed = head_unquoted.trim_matches(['"', '\'']).trim();
        let head = strip_recipient_prefix(head_trimmed);
        if split_slashes && head.contains('/') {
            for raw in slash_parts(head) {
                out.push(RecipientCandidate {
                    raw,
                    require_known_alias: true,
                });
            }
        } else if !head.is_empty() {
            out.push(RecipientCandidate {
                raw: head.to_owned(),
                require_known_alias: false,
            });
        }
        if let Some(p_raw) = paren_raw {
            for seg in p_raw.split('/') {
                let inner_unquoted = unquote_yaml(seg);
                let inner = inner_unquoted.trim_matches(['"', '\'']).trim();
                if !inner.is_empty() {
                    out.push(RecipientCandidate {
                        raw: inner.to_owned(),
                        require_known_alias: true,
                    });
                }
            }
        }
    }
    out
}

/// Preserve every unresolved explicit header token for diagnostics. Parenthetical
/// glosses and slash components can identify known aliases but never create seats
/// from descriptive text or arbitrary path segments.
pub(crate) fn resolve_addressees<'a>(
    candidates: impl IntoIterator<Item = &'a RecipientCandidate>,
    aliases: &AliasMap,
    unseated: &mut Vec<String>,
) -> Vec<SeatName> {
    let mut seats = Vec::new();
    for cand in candidates {
        let raw = cand.raw.as_str();
        if cand.require_known_alias
            && (!aliases.contains_known(raw)
                || aliases.is_operator_surface(raw)
                || is_non_seat_target(raw))
        {
            continue;
        }
        if let Some(seat) = aliases.canonical_seat_name(raw) {
            seats.push(seat);
        } else if raw.contains('/') {
            let mut parts = slash_parts(raw).peekable();
            let mut unresolved = parts.peek().is_none();
            for part in parts {
                if aliases.is_operator_surface(&part) || is_non_seat_target(&part) {
                    continue;
                }
                if aliases.contains_known(&part)
                    && let Some(seat) = aliases.canonical_seat_name(&part)
                {
                    seats.push(seat);
                } else {
                    unresolved = true;
                }
            }
            if unresolved {
                unseated.push(cand.raw.clone());
            }
        } else if !aliases.is_operator_surface(raw) {
            unseated.push(cand.raw.clone());
        }
    }
    seats
}

pub fn is_receipt_only_status(val: &str) -> bool {
    let lower = val.to_ascii_lowercase();
    lower.contains("receipt only")
        || lower.contains("receipt-only")
        || lower.contains("no return ack")
        || lower.contains("no ack requested")
        || lower.contains("no-ack")
}

pub fn is_receipt_only_entry(key_lower: &str, val: &str) -> bool {
    match key_lower {
        "receipt_only" | "receipt-only" | "no_ack" | "no-ack" => {
            matches!(val.to_ascii_lowercase().as_str(), "true" | "yes" | "1")
        }
        "ack_required" | "return_ack" => {
            matches!(
                val.to_ascii_lowercase().as_str(),
                "false" | "no" | "0" | "none"
            )
        }
        "ack" => matches!(
            val.to_ascii_lowercase().as_str(),
            "none" | "false" | "no" | "receipt-only" | "receipt_only"
        ),
        "kind" => matches!(
            val.to_ascii_lowercase().as_str(),
            "receipt" | "receipt-only"
        ),
        "status" => is_receipt_only_status(val),
        _ => false,
    }
}

/// Leniently parsed frontmatter headers shared by legacy sandbox projection
/// and read-only shadow interchange scanning.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ParsedLetterHeaders {
    pub from: Option<String>,
    pub authors: Vec<RecipientCandidate>,
    pub to_first: Option<String>,
    pub to: Vec<RecipientCandidate>,
    pub cc: Vec<RecipientCandidate>,
    pub subject: Option<String>,
    pub topic: Option<String>,
    pub round: Option<u32>,
    pub priority: Option<String>,
    pub id: Option<String>,
    pub date_ms: Option<String>,
    pub date: Option<String>,
    pub ts: Option<String>,
    pub in_reply_to: Option<String>,
    pub receipt_only: bool,
}

impl ParsedLetterHeaders {
    pub fn parse_lenient(text: &str) -> Self {
        let mut fm = Self::default();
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
                    fm.authors.extend(parse_recipient_list(&val));
                    if fm.from.is_none() || key == "from" {
                        fm.from = Some(val);
                    }
                }
                "to" => {
                    let units = recipient_units(&entry.raw_value);
                    let first = units.first().copied().unwrap_or("").trim();
                    if !first.is_empty() {
                        fm.to_first = Some(unquote_yaml(first));
                    }
                    fm.to.extend(recipient_candidates(units, false));
                }
                "cc" => fm.cc.extend(parse_addressee_list(&entry.raw_value)),
                "subject" => fm.subject = Some(val),
                "topic" => fm.topic = Some(val),
                "round" => fm.round = val.parse::<u32>().ok(),
                "priority" => fm.priority = Some(val.to_ascii_lowercase()),
                "id" => fm.id = Some(val),
                "date_ms" => fm.date_ms = Some(val),
                "date" => fm.date = Some(val),
                "ts" => fm.ts = Some(val),
                "in_reply_to" => fm.in_reply_to = Some(val),
                other if is_receipt_only_entry(other, &val) => {
                    fm.receipt_only = true;
                }
                _ => {}
            }
        }
        fm
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recipient_lists_keep_later_addresses_in_quoted_or_unclosed_headers() {
        for value in [
            "alice (review, bob",
            "alice (the '26 cohort), bob",
            "alice (the '26 cohort, urgent), bob",
            r#""alice, bob""#,
            r#""alice", "bob""#,
            "'alice, bob'",
            "'alice', 'bob'",
            r#""alice, bob"#,
        ] {
            let headers = ParsedLetterHeaders::parse_lenient(&format!("---\nto: {value}\n---\n"));
            let mut unseated = Vec::new();
            let seats = resolve_addressees(&headers.to, &AliasMap::empty(), &mut unseated);
            assert_eq!(
                seats.iter().map(SeatName::as_str).collect::<Vec<_>>(),
                ["alice", "bob"],
                "{value}"
            );
            assert!(unseated.is_empty(), "{value}: {unseated:?}");
        }
    }

    #[test]
    fn recipient_units_split_only_at_top_level() {
        let headers = ParsedLetterHeaders::parse_lenient(
            r#"---
to: alice (review, urgent), bob
cc: "last, first", "other, \"quoted\" name", 'o''malley, sam'
---
"#,
        );
        assert_eq!(headers.to_first.as_deref(), Some("alice (review, urgent)"));
        assert_eq!(
            headers
                .cc
                .iter()
                .map(|c| c.raw.as_str())
                .collect::<Vec<_>>(),
            ["last, first", "other, \"quoted\" name", "o'malley, sam"]
        );
    }

    #[test]
    fn lossless_parse_and_render_preserves_unknown_keys_and_crlf() {
        let lf_doc = "---\nfrom: alice\nto: [bob, carol]\nsubject: \"hello: \\\"world\\\"\"\ncustom_header: keep-me\n---\n\n# Heading\nBody line.\n";
        let parsed = FrontmatterDoc::parse(lf_doc);
        assert!(parsed.has_frontmatter);
        assert!(!parsed.crlf);
        assert_eq!(parsed.get("from"), Some("alice"));
        assert_eq!(parsed.get("subject"), Some("hello: \"world\""));
        assert_eq!(parsed.get("custom_header"), Some("keep-me"));
        assert_eq!(parsed.body, "\n# Heading\nBody line.\n");
        assert_eq!(parsed.render_lossless(), lf_doc);

        let crlf_doc = "---\r\nfrom: 'o''malley'\r\nto: sam\r\n---\r\nBody\r\n";
        let parsed_crlf = FrontmatterDoc::parse(crlf_doc);
        assert!(parsed_crlf.has_frontmatter);
        assert!(parsed_crlf.crlf);
        assert_eq!(parsed_crlf.get("from"), Some("o'malley"));
        assert_eq!(parsed_crlf.render_lossless(), crlf_doc);

        let unclosed = "---\nfrom: alice\nto: bob\nno closing fence\n";
        let parsed_unclosed = FrontmatterDoc::parse(unclosed);
        assert!(!parsed_unclosed.has_frontmatter);
        assert_eq!(parsed_unclosed.body, unclosed);
        assert_eq!(parsed_unclosed.render_lossless(), unclosed);
        let lenient = FrontmatterDoc::parse_headers_lenient(unclosed);
        assert_eq!(lenient.len(), 2);
        assert_eq!(lenient[0].key, "from");
        assert_eq!(lenient[0].value, "alice");
        assert_eq!(lenient[1].key, "to");
        assert_eq!(lenient[1].value, "bob");

        let eof_close = "---\nfrom: alice\n---";
        let parsed_eof = FrontmatterDoc::parse(eof_close);
        assert!(parsed_eof.has_frontmatter);
        assert_eq!(parsed_eof.close_newline, "");
        assert_eq!(parsed_eof.render_lossless(), eof_close);

        let mixed_nl = "---\r\nfrom: alice\r\n---\nBody with LF\n";
        let parsed_mixed = FrontmatterDoc::parse(mixed_nl);
        assert!(parsed_mixed.has_frontmatter);
        assert_eq!(parsed_mixed.render_lossless(), mixed_nl);

        let spaced_close = "---\nfrom: alice\n---   \nBody\n";
        let parsed_spaced = FrontmatterDoc::parse(spaced_close);
        assert!(parsed_spaced.has_frontmatter);
        assert_eq!(parsed_spaced.get("from"), Some("alice"));
        assert_eq!(parsed_spaced.render_lossless(), spaced_close);

        for cr_edge in [
            "---\nfrom: alice\n---\r",
            "---\nfrom: alice\n---\r\r\nBody\n",
            "---\r\nfrom: alice\r\n---\r\r\r",
        ] {
            let doc = FrontmatterDoc::parse(cr_edge);
            assert!(doc.has_frontmatter);
            assert_eq!(doc.render_lossless(), cr_edge, "lost bytes on {cr_edge:?}");
        }
    }

    #[test]
    fn yaml_quote_and_unquote_roundtrip_special_scalars() {
        let samples = [
            "",
            "plain",
            " trailing space ",
            "colon: inside",
            "quote \" and backslash \\",
            "multi\nline\r\ntext\twith\ttabs",
            "[alice, bob]",
        ];
        for s in samples {
            let quoted = yaml_quote(s);
            assert_eq!(unquote_yaml(&quoted), s, "roundtrip failed for {s:?}");
            let maybe = yaml_quote_if_needed(s);
            assert_eq!(unquote_yaml(&maybe), s, "if_needed failed for {s:?}");
        }
    }
}
