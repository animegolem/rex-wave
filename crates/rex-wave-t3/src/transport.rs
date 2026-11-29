//! Pure-Tokio HTTP/1.1 client and RFC 6455 WebSocket framing over loopback TCP.

use crate::discovery::{ORCHESTRATION_PROTOCOL_VERSION, T3Origin};
pub use rex_wave_host_common::ws::ws_accept;
use rex_wave_host_common::ws::{MAX_HEADER_BYTES, read_http_headers};
pub(crate) use rex_wave_host_common::ws::{WsInbound, WsReader, WsWriter};
use rex_wave_waves::HostError;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::net::TcpStream;

const MAX_BODY_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug)]
pub(crate) struct HttpResponse {
    pub(crate) status: u16,
    pub(crate) body: Vec<u8>,
}

pub(crate) async fn http_request(
    origin: &T3Origin,
    method: &str,
    path: &str,
    bearer_token: Option<&str>,
    json_body: Option<&[u8]>,
    timeout: Duration,
) -> Result<HttpResponse, HostError> {
    tokio::time::timeout(
        timeout,
        http_request_inner(origin, method, path, bearer_token, json_body),
    )
    .await
    .map_err(|_| HostError::Unreachable(format!("T3 HTTP {method} {path} timed out")))?
}

async fn http_request_inner(
    origin: &T3Origin,
    method: &str,
    path: &str,
    bearer_token: Option<&str>,
    json_body: Option<&[u8]>,
) -> Result<HttpResponse, HostError> {
    if path.contains(['\r', '\n']) {
        return Err(HostError::Rejected("HTTP path contains CR/LF".into()));
    }
    if bearer_token.is_some_and(|t| t.contains(['\r', '\n'])) {
        return Err(HostError::Rejected("T3 bearer token contains CR/LF".into()));
    }
    let authority = origin.authority();
    let mut stream = TcpStream::connect(&authority)
        .await
        .map_err(|e| HostError::Unreachable(format!("connect T3 HTTP {authority}: {e}")))?;
    let _ = stream.set_nodelay(true);

    let mut req = format!(
        "{method} {path} HTTP/1.1\r\n\
         Host: {authority}\r\n\
         Connection: close\r\n\
         Accept: application/json\r\n\
         x-t3-orchestration-protocol: {ORCHESTRATION_PROTOCOL_VERSION}\r\n"
    );
    if let Some(token) = bearer_token {
        req.push_str(&format!("Authorization: Bearer {token}\r\n"));
    }
    if let Some(body) = json_body {
        req.push_str("Content-Type: application/json\r\n");
        req.push_str(&format!("Content-Length: {}\r\n", body.len()));
    } else if method == "POST" {
        req.push_str("Content-Length: 0\r\n");
    }
    req.push_str("\r\n");

    stream
        .write_all(req.as_bytes())
        .await
        .map_err(|e| HostError::Unreachable(format!("T3 HTTP write headers: {e}")))?;
    if let Some(body) = json_body {
        stream
            .write_all(body)
            .await
            .map_err(|e| HostError::Unreachable(format!("T3 HTTP write body: {e}")))?;
    }
    stream
        .flush()
        .await
        .map_err(|e| HostError::Unreachable(format!("T3 HTTP flush: {e}")))?;

    let (header_bytes, leftover) = read_http_headers(&mut stream).await?;
    let header_str = std::str::from_utf8(&header_bytes)
        .map_err(|_| HostError::Unreachable("non-UTF8 T3 HTTP response headers".into()))?;
    let mut lines = header_str.split("\r\n");
    let status_line = lines.next().unwrap_or("");
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| {
            HostError::Unreachable(format!("invalid T3 HTTP status line: {status_line}"))
        })?;

    let mut content_length: Option<usize> = None;
    let mut chunked = false;
    for line in lines {
        if let Some((name, val)) = line.split_once(':') {
            let name = name.trim();
            let val = val.trim();
            if name.eq_ignore_ascii_case("content-length") {
                if let Ok(len) = val.parse::<usize>() {
                    content_length = Some(len);
                }
            } else if name.eq_ignore_ascii_case("transfer-encoding")
                && val
                    .split(',')
                    .any(|part| part.trim().eq_ignore_ascii_case("chunked"))
            {
                chunked = true;
            }
        }
    }

    let body = if chunked {
        read_chunked_body(&mut stream, leftover).await?
    } else if let Some(len) = content_length {
        if len > MAX_BODY_BYTES {
            return Err(HostError::Unreachable(format!(
                "T3 HTTP body exceeds {MAX_BODY_BYTES} bytes"
            )));
        }
        read_exact_body(&mut stream, leftover, len).await?
    } else {
        read_eof_body(&mut stream, leftover).await?
    };

    Ok(HttpResponse { status, body })
}

async fn read_exact_body<S: AsyncRead + Unpin>(
    stream: &mut S,
    mut buf: Vec<u8>,
    len: usize,
) -> Result<Vec<u8>, HostError> {
    if buf.len() >= len {
        buf.truncate(len);
        return Ok(buf);
    }
    let start = buf.len();
    buf.resize(len, 0);
    stream
        .read_exact(&mut buf[start..])
        .await
        .map_err(|e| HostError::Unreachable(format!("T3 HTTP body read: {e}")))?;
    Ok(buf)
}

async fn read_eof_body<S: AsyncRead + Unpin>(
    stream: &mut S,
    mut buf: Vec<u8>,
) -> Result<Vec<u8>, HostError> {
    let mut scratch = [0u8; 4096];
    loop {
        let n = stream
            .read(&mut scratch)
            .await
            .map_err(|e| HostError::Unreachable(format!("T3 HTTP body read: {e}")))?;
        if n == 0 {
            return Ok(buf);
        }
        if buf.len().saturating_add(n) > MAX_BODY_BYTES {
            return Err(HostError::Unreachable(format!(
                "T3 HTTP body exceeds {MAX_BODY_BYTES} bytes"
            )));
        }
        buf.extend_from_slice(&scratch[..n]);
    }
}

async fn read_chunked_body<S: AsyncRead + Unpin>(
    stream: &mut S,
    mut raw: Vec<u8>,
) -> Result<Vec<u8>, HostError> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    let mut scratch = [0u8; 4096];

    loop {
        let line_end = loop {
            if let Some(rel) = raw[pos..].windows(2).position(|w| w == b"\r\n") {
                break pos + rel;
            }
            let n = stream
                .read(&mut scratch)
                .await
                .map_err(|e| HostError::Unreachable(format!("T3 HTTP chunk header read: {e}")))?;
            if n == 0 {
                return Err(HostError::Unreachable(
                    "unexpected EOF in T3 HTTP chunked body".into(),
                ));
            }
            raw.extend_from_slice(&scratch[..n]);
            if raw.len() - pos > MAX_HEADER_BYTES {
                return Err(HostError::Unreachable(
                    "T3 HTTP chunk header too large".into(),
                ));
            }
        };

        let size_line = std::str::from_utf8(&raw[pos..line_end])
            .map_err(|_| HostError::Unreachable("invalid UTF-8 in chunk size".into()))?;
        let hex_part = size_line.split(';').next().unwrap_or("").trim();
        let chunk_len = usize::from_str_radix(hex_part, 16)
            .map_err(|_| HostError::Unreachable(format!("invalid chunk size: {hex_part}")))?;
        pos = line_end + 2;

        if chunk_len == 0 {
            return Ok(out);
        }
        if out.len().saturating_add(chunk_len) > MAX_BODY_BYTES {
            return Err(HostError::Unreachable(format!(
                "T3 HTTP chunked body exceeds {MAX_BODY_BYTES} bytes"
            )));
        }

        let needed = chunk_len + 2;
        while raw.len() - pos < needed {
            let n = stream
                .read(&mut scratch)
                .await
                .map_err(|e| HostError::Unreachable(format!("T3 HTTP chunk body read: {e}")))?;
            if n == 0 {
                return Err(HostError::Unreachable(
                    "unexpected EOF in T3 HTTP chunk payload".into(),
                ));
            }
            raw.extend_from_slice(&scratch[..n]);
        }

        out.extend_from_slice(&raw[pos..pos + chunk_len]);
        if &raw[pos + chunk_len..pos + chunk_len + 2] != b"\r\n" {
            return Err(HostError::Unreachable(
                "missing CRLF after HTTP chunk payload".into(),
            ));
        }
        pos += needed;

        if pos > 64 * 1024 {
            raw.drain(..pos);
            pos = 0;
        }
    }
}

pub(crate) struct WsConn<S>(rex_wave_host_common::ws::WsConn<S>);

impl WsConn<TcpStream> {
    pub(crate) async fn connect(
        origin: &T3Origin,
        ws_ticket: &str,
        bearer_token: &str,
        timeout: Duration,
    ) -> Result<Self, HostError> {
        tokio::time::timeout(
            timeout,
            Self::connect_inner(origin, ws_ticket, bearer_token),
        )
        .await
        .map_err(|_| HostError::Unreachable("T3 WebSocket handshake timed out".into()))?
    }

    async fn connect_inner(
        origin: &T3Origin,
        ws_ticket: &str,
        bearer_token: &str,
    ) -> Result<Self, HostError> {
        if bearer_token.contains(['\r', '\n']) {
            return Err(HostError::Rejected("T3 bearer token contains CR/LF".into()));
        }
        let authority = origin.authority();
        let encoded_ticket = crate::discovery::percent_encode_query(ws_ticket);
        let path = format!(
            "/ws?orchestrationProtocol={ORCHESTRATION_PROTOCOL_VERSION}&wsTicket={encoded_ticket}"
        );
        let auth_val = format!("Bearer {bearer_token}");
        let proto_val = ORCHESTRATION_PROTOCOL_VERSION.to_string();
        let conn = rex_wave_host_common::ws::WsConn::connect_with_headers(
            &authority,
            &path,
            &[
                ("Origin", origin.origin.as_str()),
                ("Authorization", auth_val.as_str()),
                ("x-t3-orchestration-protocol", proto_val.as_str()),
            ],
        )
        .await?;
        Ok(Self(conn))
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> WsConn<S> {
    pub(crate) fn into_split(self) -> (WsReader<ReadHalf<S>>, WsWriter<WriteHalf<S>>) {
        self.0.into_split()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc6455_accept_vector() {
        assert_eq!(
            ws_accept("dGhlIHNhbXBsZSBub25jZQ=="),
            "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
        );
    }

    #[tokio::test]
    async fn decodes_chunked_http_response() {
        let wire = b"4\r\n{\"ok\r\n7\r\n\":true}\r\n0\r\n\r\n";
        let mut cursor = std::io::Cursor::new(&wire[..]);
        let body = read_chunked_body(&mut cursor, Vec::new()).await.unwrap();
        assert_eq!(body, br#"{"ok":true}"#);
    }
}
