use rex_wave_api::{ApiError, Seq};
use serde::Deserialize;
use serde_json::{Value, json};
use std::io;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};

pub(super) const MAX_HEADER_LINES: usize = 64;
pub(super) const MAX_HEADER_LINE_BYTES: usize = 16 * 1024;
pub(super) const MAX_BODY_BYTES: usize = 4 * 1024 * 1024;
const INITIAL_BODY_CAP: usize = 64 * 1024;
pub(super) const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(15);
pub(super) const BODY_READ_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum HttpMethod {
    Get,
    Post,
    Patch,
    Delete,
}

impl HttpMethod {
    pub(super) fn parse(raw: &str) -> Option<Self> {
        match raw {
            "GET" => Some(HttpMethod::Get),
            "POST" => Some(HttpMethod::Post),
            "PATCH" => Some(HttpMethod::Patch),
            "DELETE" => Some(HttpMethod::Delete),
            _ => None,
        }
    }

    pub(super) fn is_mutating(self) -> bool {
        matches!(
            self,
            HttpMethod::Post | HttpMethod::Patch | HttpMethod::Delete
        )
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct RequestHeaders {
    pub(super) host: Option<String>,
    pub(super) origin: Option<String>,
    pub(super) sec_fetch_site: Option<String>,
    pub(super) authorization: Option<String>,
    pub(super) content_type: Option<String>,
    pub(super) x_rex_wave: Option<String>,
    pub(super) last_event_id: Option<String>,
    pub(super) content_length: Option<usize>,
    pub(super) has_transfer_encoding: bool,
    pub(super) duplicate_security_header: Option<&'static str>,
}

pub(super) struct RequestHead {
    pub(super) method: HttpMethod,
    pub(super) path: String,
    pub(super) query: Vec<(String, String)>,
    pub(super) headers: RequestHeaders,
}

impl RequestHead {
    pub(super) fn query_param(&self, key: &str) -> Option<&str> {
        self.query
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }

    pub(super) fn query_params<'a>(&'a self, key: &'a str) -> impl Iterator<Item = &'a str> + 'a {
        self.query
            .iter()
            .filter(move |(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }

    pub(super) fn query_u32(&self, key: &str) -> Result<Option<u32>, HttpError> {
        self.query_param(key)
            .map(|raw| {
                raw.parse::<u32>().map_err(|_| {
                    HttpError::new("400 Bad Request", "invalid", format!("invalid {key}"))
                })
            })
            .transpose()
    }

    pub(super) fn query_seq(&self, key: &str) -> Result<Option<Seq>, HttpError> {
        self.query_param(key)
            .map(|raw| {
                raw.parse::<u64>().map(Seq).map_err(|_| {
                    HttpError::new("400 Bad Request", "invalid", format!("invalid {key} seq"))
                })
            })
            .transpose()
    }

    pub(super) fn query_bool(&self, key: &str) -> Result<bool, HttpError> {
        match self.query_param(key) {
            Some(v) => parse_bool_query(v),
            None => Ok(false),
        }
    }

    pub(super) fn query_bool_any(&self, keys: &[&str]) -> Result<bool, HttpError> {
        for key in keys {
            if let Some(v) = self.query_param(key) {
                return parse_bool_query(v);
            }
        }
        Ok(false)
    }
}

pub(super) struct ParsedRequest {
    pub(super) head: RequestHead,
    pub(super) body: Vec<u8>,
}

impl std::ops::Deref for ParsedRequest {
    type Target = RequestHead;

    fn deref(&self) -> &Self::Target {
        &self.head
    }
}

#[derive(Debug)]
pub(super) struct HttpError {
    pub(super) status: &'static str,
    pub(super) body: Value,
}

impl HttpError {
    pub(super) fn new(status: &'static str, code: &str, detail: impl Into<String>) -> Self {
        HttpError {
            status,
            body: json!({
                "error": code,
                "detail": detail.into(),
            }),
        }
    }

    pub(super) fn from_api(err: ApiError) -> Self {
        let status = match &err {
            ApiError::Invalid(_) => "400 Bad Request",
            ApiError::Denied { .. } => "403 Forbidden",
            ApiError::NotFound { .. } => "404 Not Found",
            ApiError::Conflict { .. } => "409 Conflict",
            ApiError::Unavailable { .. } => "503 Service Unavailable",
            ApiError::Timeout => "504 Gateway Timeout",
            ApiError::Transport(_) => "502 Bad Gateway",
            ApiError::ReplyMismatch { .. } | ApiError::Internal(_) => "500 Internal Server Error",
        };
        let body = serde_json::to_value(&err).unwrap_or_else(|_| {
            json!({
                "error": "internal",
                "detail": err.to_string(),
            })
        });
        HttpError { status, body }
    }
}

pub(super) async fn wait_for_client_eof<R: AsyncRead + Unpin>(reader: &mut BufReader<R>) {
    let mut sink = [0u8; 64];
    loop {
        match reader.read(&mut sink).await {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
    }
}

pub(super) async fn read_http_head<R: AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
) -> Result<Option<RequestHead>, HttpError> {
    let mut req_line = Vec::new();
    let n = read_bounded_line(reader, &mut req_line).await?;
    if n == 0 {
        return Ok(None);
    }
    let line_str = std::str::from_utf8(&req_line)
        .map_err(|_| HttpError::new("400 Bad Request", "invalid", "non-UTF-8 request line"))?
        .trim_end_matches(['\r', '\n']);

    let mut parts = line_str.split_whitespace();
    let method_raw = parts
        .next()
        .ok_or_else(|| HttpError::new("400 Bad Request", "invalid", "missing HTTP method"))?;
    let target = parts
        .next()
        .ok_or_else(|| HttpError::new("400 Bad Request", "invalid", "missing request target"))?;
    let version = parts
        .next()
        .ok_or_else(|| HttpError::new("400 Bad Request", "invalid", "missing HTTP version"))?;
    if parts.next().is_some() || !version.starts_with("HTTP/1.") {
        return Err(HttpError::new(
            "400 Bad Request",
            "invalid",
            "malformed HTTP/1.x request line",
        ));
    }

    let (raw_path, raw_query) = match target.split_once('?') {
        Some((p, q)) => (p, Some(q)),
        None => (target, None),
    };
    if !raw_path.starts_with('/') {
        return Err(HttpError::new(
            "400 Bad Request",
            "invalid",
            "request path must start with '/'",
        ));
    }
    let query = match raw_query {
        Some(q) => parse_query_string(q)?,
        None => Vec::new(),
    };

    let mut headers = RequestHeaders::default();
    let mut saw_blank = false;
    for _ in 0..MAX_HEADER_LINES {
        let mut hdr_buf = Vec::new();
        let hn = read_bounded_line(reader, &mut hdr_buf).await?;
        if hn == 0 {
            return Err(HttpError::new(
                "400 Bad Request",
                "invalid",
                "truncated HTTP headers",
            ));
        }
        let line = std::str::from_utf8(&hdr_buf)
            .map_err(|_| HttpError::new("400 Bad Request", "invalid", "non-UTF-8 header"))?
            .trim_end_matches(['\r', '\n']);
        if line.is_empty() {
            saw_blank = true;
            break;
        }
        let Some((name, val)) = line.split_once(':') else {
            return Err(HttpError::new(
                "400 Bad Request",
                "invalid",
                "malformed HTTP header",
            ));
        };
        let key = name.trim();
        let value = val.trim();
        if key.eq_ignore_ascii_case("host") {
            set_single_header(
                &mut headers.host,
                value,
                "Host",
                &mut headers.duplicate_security_header,
            );
        } else if key.eq_ignore_ascii_case("origin") {
            set_single_header(
                &mut headers.origin,
                value,
                "Origin",
                &mut headers.duplicate_security_header,
            );
        } else if key.eq_ignore_ascii_case("sec-fetch-site") {
            set_single_header(
                &mut headers.sec_fetch_site,
                value,
                "Sec-Fetch-Site",
                &mut headers.duplicate_security_header,
            );
        } else if key.eq_ignore_ascii_case("authorization") {
            set_single_header(
                &mut headers.authorization,
                value,
                "Authorization",
                &mut headers.duplicate_security_header,
            );
        } else if key.eq_ignore_ascii_case("content-type") {
            set_single_header(
                &mut headers.content_type,
                value,
                "Content-Type",
                &mut headers.duplicate_security_header,
            );
        } else if key.eq_ignore_ascii_case("x-rex-wave") {
            set_single_header(
                &mut headers.x_rex_wave,
                value,
                "X-Rex-Wave",
                &mut headers.duplicate_security_header,
            );
        } else if key.eq_ignore_ascii_case("last-event-id") {
            headers.last_event_id = Some(value.to_owned());
        } else if key.eq_ignore_ascii_case("content-length") {
            let parsed = value.parse::<usize>().map_err(|_| {
                HttpError::new("400 Bad Request", "invalid", "invalid Content-Length")
            })?;
            if let Some(prev) = headers.content_length
                && prev != parsed
            {
                return Err(HttpError::new(
                    "400 Bad Request",
                    "invalid",
                    "conflicting Content-Length headers",
                ));
            }
            if parsed > MAX_BODY_BYTES {
                return Err(HttpError::new(
                    "413 Payload Too Large",
                    "payload_too_large",
                    "request body exceeds 4 MiB limit",
                ));
            }
            headers.content_length = Some(parsed);
        } else if key.eq_ignore_ascii_case("transfer-encoding") {
            headers.has_transfer_encoding = true;
        }
    }

    if !saw_blank {
        return Err(HttpError::new(
            "431 Request Header Fields Too Large",
            "headers_too_large",
            "too many HTTP headers",
        ));
    }
    if headers.has_transfer_encoding {
        return Err(HttpError::new(
            "501 Not Implemented",
            "unsupported_transfer_encoding",
            "Transfer-Encoding is not supported; send Content-Length",
        ));
    }

    let method = HttpMethod::parse(method_raw).ok_or_else(|| {
        HttpError::new(
            "405 Method Not Allowed",
            "method_not_allowed",
            format!("unsupported HTTP method {method_raw}"),
        )
    })?;

    Ok(Some(RequestHead {
        method,
        path: raw_path.to_owned(),
        query,
        headers,
    }))
}

pub(super) async fn read_http_body<R: AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
    body_len: usize,
) -> Result<Vec<u8>, HttpError> {
    if body_len == 0 {
        return Ok(Vec::new());
    }
    if body_len > MAX_BODY_BYTES {
        return Err(HttpError::new(
            "413 Payload Too Large",
            "payload_too_large",
            "request body exceeds 4 MiB limit",
        ));
    }
    let mut body = Vec::with_capacity(body_len.min(INITIAL_BODY_CAP));
    let n = reader
        .take(body_len as u64)
        .read_to_end(&mut body)
        .await
        .map_err(|_| HttpError::new("400 Bad Request", "invalid", "truncated request body"))?;
    if n != body_len {
        return Err(HttpError::new(
            "400 Bad Request",
            "invalid",
            "truncated request body",
        ));
    }
    Ok(body)
}

fn set_single_header(
    slot: &mut Option<String>,
    value: &str,
    name: &'static str,
    dup: &mut Option<&'static str>,
) {
    if slot.is_some() {
        *dup = Some(name);
    } else {
        *slot = Some(value.to_owned());
    }
}

async fn read_bounded_line<R: AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
    out: &mut Vec<u8>,
) -> Result<usize, HttpError> {
    let mut total = 0usize;
    loop {
        let available = reader
            .fill_buf()
            .await
            .map_err(|e| HttpError::new("400 Bad Request", "io", e.to_string()))?;
        if available.is_empty() {
            return Ok(total);
        }
        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            let take = pos + 1;
            if total + take > MAX_HEADER_LINE_BYTES {
                return Err(HttpError::new(
                    "431 Request Header Fields Too Large",
                    "headers_too_large",
                    "HTTP header line exceeds 16 KiB",
                ));
            }
            out.extend_from_slice(&available[..take]);
            reader.consume(take);
            return Ok(total + take);
        }
        let len = available.len();
        if total + len > MAX_HEADER_LINE_BYTES {
            return Err(HttpError::new(
                "431 Request Header Fields Too Large",
                "headers_too_large",
                "HTTP header line exceeds 16 KiB",
            ));
        }
        out.extend_from_slice(available);
        reader.consume(len);
        total += len;
    }
}

fn percent_decode_bytes(raw: &str, plus_as_space: bool) -> Result<String, HttpError> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' => {
                if i + 2 >= bytes.len() {
                    return Err(HttpError::new(
                        "400 Bad Request",
                        "invalid",
                        "truncated percent-encoding",
                    ));
                }
                let hi = hex_nibble(bytes[i + 1]).ok_or_else(|| {
                    HttpError::new("400 Bad Request", "invalid", "invalid percent-encoding")
                })?;
                let lo = hex_nibble(bytes[i + 2]).ok_or_else(|| {
                    HttpError::new("400 Bad Request", "invalid", "invalid percent-encoding")
                })?;
                let decoded = (hi << 4) | lo;
                if decoded == 0 {
                    return Err(HttpError::new(
                        "400 Bad Request",
                        "invalid",
                        "NUL byte in URL",
                    ));
                }
                out.push(decoded);
                i += 3;
            }
            b'+' if plus_as_space => {
                out.push(b' ');
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8(out)
        .map_err(|_| HttpError::new("400 Bad Request", "invalid", "non-UTF-8 URL component"))
}

pub(super) fn percent_decode_path(raw: &str) -> Result<String, HttpError> {
    percent_decode_bytes(raw, false)
}

fn parse_query_string(raw: &str) -> Result<Vec<(String, String)>, HttpError> {
    let mut out = Vec::new();
    for pair in raw.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = match pair.split_once('=') {
            Some((k, v)) => (
                percent_decode_bytes(k, true)?,
                percent_decode_bytes(v, true)?,
            ),
            None => (percent_decode_bytes(pair, true)?, String::new()),
        };
        out.push((k, v));
    }
    Ok(out)
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

pub(super) fn parse_bool_query(raw: &str) -> Result<bool, HttpError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "" | "1" | "true" | "yes" => Ok(true),
        "0" | "false" | "no" => Ok(false),
        other => Err(HttpError::new(
            "400 Bad Request",
            "invalid",
            format!("invalid boolean query value '{other}'"),
        )),
    }
}

pub(super) fn parse_json_body<T: for<'de> Deserialize<'de>>(body: &[u8]) -> Result<T, HttpError> {
    let slice = if body.is_empty() {
        b"{}".as_slice()
    } else {
        body
    };
    serde_json::from_slice(slice).map_err(|e| {
        HttpError::new(
            "400 Bad Request",
            "invalid_json",
            format!("invalid JSON body: {e}"),
        )
    })
}

pub(super) fn to_json_value<T: serde::Serialize>(val: &T) -> Result<Value, HttpError> {
    serde_json::to_value(val).map_err(|e| {
        HttpError::new(
            "500 Internal Server Error",
            "internal",
            format!("serialize response: {e}"),
        )
    })
}

pub(super) async fn write_json_response<W: AsyncWrite + Unpin>(
    writer: &mut W,
    status: &str,
    value: &Value,
) -> io::Result<()> {
    let body = serde_json::to_vec(value).map_err(io::Error::other)?;
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\nConnection: close\r\n\r\n",
        body.len()
    );
    writer.write_all(header.as_bytes()).await?;
    if !body.is_empty() {
        writer.write_all(&body).await?;
    }
    writer.flush().await
}

pub(super) async fn write_error_response<W: AsyncWrite + Unpin>(
    writer: &mut W,
    err: &HttpError,
) -> io::Result<()> {
    write_json_response(writer, err.status, &err.body).await
}
