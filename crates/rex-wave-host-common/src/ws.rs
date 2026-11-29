//! Pure-Tokio RFC 6455 WebSocket client/framing shared by `rex-wave-bb` and `rex-wave-t3`.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use rex_wave_waves::HostError;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::net::TcpStream;

const WS_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
pub const MAX_HEADER_BYTES: usize = 32 * 1024;
pub const MAX_FRAME_BYTES: usize = 32 * 1024 * 1024;

/// RFC 6455 requires SHA-1 solely for the `Sec-WebSocket-Accept` handshake digest.
pub fn sha1(data: &[u8]) -> [u8; 20] {
    let mut h0: u32 = 0x6745_2301;
    let mut h1: u32 = 0xEFCD_AB89;
    let mut h2: u32 = 0x98BA_DCFE;
    let mut h3: u32 = 0x1032_5476;
    let mut h4: u32 = 0xC3D2_E1F0;

    let bit_len = (data.len() as u64) * 8;
    let mut padded = Vec::with_capacity(data.len() + 72);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.chunks_exact(64) {
        let mut w = [0u32; 80];
        for (i, word) in chunk.chunks_exact(4).enumerate() {
            w[i] = u32::from_be_bytes([word[0], word[1], word[2], word[3]]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }

        let (mut a, mut b, mut c, mut d, mut e) = (h0, h1, h2, h3, h4);
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A82_7999),
                20..=39 => (b ^ c ^ d, 0x6ED9_EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC),
                _ => (b ^ c ^ d, 0xCA62_C1D6),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }

        h0 = h0.wrapping_add(a);
        h1 = h1.wrapping_add(b);
        h2 = h2.wrapping_add(c);
        h3 = h3.wrapping_add(d);
        h4 = h4.wrapping_add(e);
    }

    let mut out = [0u8; 20];
    out[0..4].copy_from_slice(&h0.to_be_bytes());
    out[4..8].copy_from_slice(&h1.to_be_bytes());
    out[8..12].copy_from_slice(&h2.to_be_bytes());
    out[12..16].copy_from_slice(&h3.to_be_bytes());
    out[16..20].copy_from_slice(&h4.to_be_bytes());
    out
}

pub fn ws_accept(client_key: &str) -> String {
    let mut combined = Vec::with_capacity(client_key.len() + WS_GUID.len());
    combined.extend_from_slice(client_key.as_bytes());
    combined.extend_from_slice(WS_GUID.as_bytes());
    BASE64.encode(sha1(&combined))
}

pub fn parse_ws_url(url: &str) -> Result<(String, String), HostError> {
    if url.contains(['\r', '\n']) {
        return Err(HostError::Rejected("bridge URL contains CR/LF".into()));
    }
    let rest = url.strip_prefix("ws://").ok_or_else(|| {
        HostError::Rejected(format!(
            "unsupported bridge URL scheme (expected ws://): {url}"
        ))
    })?;
    let (authority, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, "/"),
    };
    if authority.is_empty() {
        return Err(HostError::Rejected(format!(
            "missing host:port in bridge URL: {url}"
        )));
    }
    Ok((authority.to_owned(), path.to_owned()))
}

fn random_bytes<const N: usize>() -> Result<[u8; N], HostError> {
    let mut buf = [0u8; N];
    getrandom::fill(&mut buf)
        .map_err(|e| HostError::Unreachable(format!("OS CSPRNG unavailable: {e}")))?;
    Ok(buf)
}

#[derive(Debug)]
pub enum WsInbound {
    Text(String),
    Ping(Vec<u8>),
    Close(Vec<u8>),
}

pub struct WsConn<S> {
    stream: S,
    leftover: Vec<u8>,
    mask_outbound: bool,
}

pub struct WsReader<R> {
    reader: R,
    read_buf: Vec<u8>,
    read_pos: usize,
    frag_buf: Vec<u8>,
    frag_active: bool,
}

pub struct WsWriter<W> {
    writer: W,
    mask_outbound: bool,
    closed: bool,
}

impl WsConn<TcpStream> {
    /// Connects to `authority` over loopback/TCP and completes an RFC 6455 HTTP/1.1
    /// upgrade for `path`, validating that no header name or value contains CR/LF.
    pub async fn connect_with_headers(
        authority: &str,
        path: &str,
        extra_headers: &[(&str, &str)],
    ) -> Result<Self, HostError> {
        if authority.contains(['\r', '\n']) || path.contains(['\r', '\n']) {
            return Err(HostError::Rejected(
                "WebSocket authority or path contains CR/LF".into(),
            ));
        }
        for (name, val) in extra_headers {
            if name.contains(['\r', '\n', ':']) || val.contains(['\r', '\n']) {
                return Err(HostError::Rejected(format!(
                    "WebSocket header '{name}' contains invalid characters"
                )));
            }
        }
        let mut stream = TcpStream::connect(authority)
            .await
            .map_err(|e| HostError::Unreachable(format!("connect {authority}: {e}")))?;
        let _ = stream.set_nodelay(true);

        let key = BASE64.encode(random_bytes::<16>()?);
        let mut req = format!(
            "GET {path} HTTP/1.1\r\n\
             Host: {authority}\r\n\
             Upgrade: websocket\r\n\
             Connection: Upgrade\r\n\
             Sec-WebSocket-Key: {key}\r\n\
             Sec-WebSocket-Version: 13\r\n"
        );
        for (name, val) in extra_headers {
            req.push_str(name);
            req.push_str(": ");
            req.push_str(val);
            req.push_str("\r\n");
        }
        req.push_str("\r\n");

        stream
            .write_all(req.as_bytes())
            .await
            .map_err(|e| HostError::Unreachable(format!("handshake write: {e}")))?;
        stream
            .flush()
            .await
            .map_err(|e| HostError::Unreachable(format!("handshake flush: {e}")))?;

        let (header_bytes, leftover) = read_http_headers(&mut stream).await?;
        let header_str = std::str::from_utf8(&header_bytes)
            .map_err(|_| HostError::Unreachable("invalid UTF-8 in HTTP upgrade response".into()))?;
        let mut lines = header_str.split("\r\n");
        let status = lines.next().unwrap_or("");
        if status.split_whitespace().nth(1) != Some("101") {
            return Err(HostError::Unreachable(format!(
                "unexpected upgrade status: {status}"
            )));
        }

        let expected_accept = ws_accept(&key);
        let mut accept_ok = false;
        for line in lines {
            if let Some((name, val)) = line.split_once(':')
                && name.trim().eq_ignore_ascii_case("sec-websocket-accept")
                && val.trim() == expected_accept
            {
                accept_ok = true;
            }
        }
        if !accept_ok {
            return Err(HostError::Unreachable(
                "missing or invalid Sec-WebSocket-Accept".into(),
            ));
        }

        Ok(WsConn {
            stream,
            leftover,
            mask_outbound: true,
        })
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> WsConn<S> {
    pub fn from_accepted(stream: S, leftover: Vec<u8>) -> Self {
        WsConn {
            stream,
            leftover,
            mask_outbound: false,
        }
    }

    pub fn into_split(self) -> (WsReader<ReadHalf<S>>, WsWriter<WriteHalf<S>>) {
        let (reader, writer) = tokio::io::split(self.stream);
        (
            WsReader {
                reader,
                read_buf: self.leftover,
                read_pos: 0,
                frag_buf: Vec::new(),
                frag_active: false,
            },
            WsWriter {
                writer,
                mask_outbound: self.mask_outbound,
                closed: false,
            },
        )
    }
}

impl<R: AsyncRead + Unpin> WsReader<R> {
    pub async fn recv(&mut self) -> Result<Option<WsInbound>, HostError> {
        loop {
            let mut hdr = [0u8; 2];
            if !self.read_exact_or_eof(&mut hdr).await? {
                if self.frag_active {
                    return Err(HostError::Unreachable(
                        "unexpected EOF during fragmented websocket message".into(),
                    ));
                }
                return Ok(None);
            }
            let fin = (hdr[0] & 0x80) != 0;
            let opcode = hdr[0] & 0x0F;
            let masked = (hdr[1] & 0x80) != 0;
            let len7 = (hdr[1] & 0x7F) as usize;

            let payload_len = match len7 {
                126 => {
                    let mut ext = [0u8; 2];
                    self.read_exact_bytes(&mut ext).await?;
                    u16::from_be_bytes(ext) as usize
                }
                127 => {
                    let mut ext = [0u8; 8];
                    self.read_exact_bytes(&mut ext).await?;
                    let n = u64::from_be_bytes(ext);
                    usize::try_from(n)
                        .map_err(|_| HostError::Unreachable("frame too large".into()))?
                }
                n => n,
            };
            if payload_len > MAX_FRAME_BYTES {
                return Err(HostError::Unreachable(format!(
                    "frame exceeds {MAX_FRAME_BYTES} bytes"
                )));
            }

            let mask_key = if masked {
                let mut key = [0u8; 4];
                self.read_exact_bytes(&mut key).await?;
                Some(key)
            } else {
                None
            };

            let mut payload = vec![0u8; payload_len];
            if payload_len > 0 {
                self.read_exact_bytes(&mut payload).await?;
                if let Some(key) = mask_key {
                    for (i, b) in payload.iter_mut().enumerate() {
                        *b ^= key[i & 3];
                    }
                }
            }

            match opcode {
                0x8 => {
                    let reply = if payload.len() >= 2 {
                        payload[..2].to_vec()
                    } else {
                        Vec::new()
                    };
                    return Ok(Some(WsInbound::Close(reply)));
                }
                0x9 => return Ok(Some(WsInbound::Ping(payload))),
                0xA => {}
                0x1 | 0x2 if !self.frag_active => {
                    if fin {
                        return String::from_utf8(payload)
                            .map(|s| Some(WsInbound::Text(s)))
                            .map_err(|_| {
                                HostError::Unreachable("non-UTF8 websocket frame".into())
                            });
                    }
                    self.frag_active = true;
                    self.frag_buf.clear();
                    self.frag_buf.extend_from_slice(&payload);
                }
                0x0 if self.frag_active => {
                    if self.frag_buf.len().saturating_add(payload.len()) > MAX_FRAME_BYTES {
                        return Err(HostError::Unreachable(format!(
                            "fragmented message exceeds {MAX_FRAME_BYTES} bytes"
                        )));
                    }
                    self.frag_buf.extend_from_slice(&payload);
                    if fin {
                        self.frag_active = false;
                        let bytes = std::mem::take(&mut self.frag_buf);
                        return String::from_utf8(bytes)
                            .map(|s| Some(WsInbound::Text(s)))
                            .map_err(|_| {
                                HostError::Unreachable(
                                    "non-UTF8 fragmented websocket message".into(),
                                )
                            });
                    }
                }
                other => {
                    return Err(HostError::Unreachable(format!(
                        "unsupported websocket opcode {other}"
                    )));
                }
            }
        }
    }

    async fn read_exact_or_eof(&mut self, dst: &mut [u8]) -> Result<bool, HostError> {
        let mut filled = 0;
        while filled < dst.len() {
            let buffered = self.read_buf.len() - self.read_pos;
            if buffered > 0 {
                let take = buffered.min(dst.len() - filled);
                dst[filled..filled + take]
                    .copy_from_slice(&self.read_buf[self.read_pos..self.read_pos + take]);
                self.read_pos += take;
                if self.read_pos == self.read_buf.len() {
                    self.read_buf.clear();
                    self.read_pos = 0;
                }
                filled += take;
            } else {
                let n = self
                    .reader
                    .read(&mut dst[filled..])
                    .await
                    .map_err(|e| HostError::Unreachable(format!("websocket read: {e}")))?;
                if n == 0 {
                    if filled == 0 {
                        return Ok(false);
                    }
                    return Err(HostError::Unreachable("unexpected EOF mid-frame".into()));
                }
                filled += n;
            }
        }
        Ok(true)
    }

    async fn read_exact_bytes(&mut self, dst: &mut [u8]) -> Result<(), HostError> {
        if !self.read_exact_or_eof(dst).await? {
            return Err(HostError::Unreachable("unexpected EOF".into()));
        }
        Ok(())
    }
}

impl<W: AsyncWrite + Unpin> WsWriter<W> {
    pub async fn send_text(&mut self, text: &str) -> Result<(), HostError> {
        self.write_frame(0x1, text.as_bytes()).await
    }

    pub async fn send_pong(&mut self, payload: &[u8]) -> Result<(), HostError> {
        self.write_frame(0xA, payload).await
    }

    pub async fn send_close_reply(&mut self, reply: &[u8]) -> Result<(), HostError> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        self.write_frame(0x8, reply).await
    }

    pub async fn send_close(&mut self, code: u16, reason: &str) -> Result<(), HostError> {
        let mut payload = Vec::with_capacity(2 + reason.len());
        payload.extend_from_slice(&code.to_be_bytes());
        payload.extend_from_slice(reason.as_bytes());
        self.closed = true;
        self.write_frame(0x8, &payload).await
    }

    async fn write_frame(&mut self, opcode: u8, payload: &[u8]) -> Result<(), HostError> {
        let mask_bit = if self.mask_outbound { 0x80u8 } else { 0u8 };
        let mut frame = Vec::with_capacity(14 + payload.len());
        frame.push(0x80 | (opcode & 0x0F));

        let len = payload.len();
        if len < 126 {
            frame.push(mask_bit | (len as u8));
        } else if len <= u16::MAX as usize {
            frame.push(mask_bit | 126);
            frame.extend_from_slice(&(len as u16).to_be_bytes());
        } else {
            frame.push(mask_bit | 127);
            frame.extend_from_slice(&(len as u64).to_be_bytes());
        }

        if self.mask_outbound {
            let key = random_bytes::<4>()?;
            frame.extend_from_slice(&key);
            for (i, &b) in payload.iter().enumerate() {
                frame.push(b ^ key[i & 3]);
            }
        } else {
            frame.extend_from_slice(payload);
        }

        self.writer
            .write_all(&frame)
            .await
            .map_err(|e| HostError::Unreachable(format!("websocket write: {e}")))?;
        self.writer
            .flush()
            .await
            .map_err(|e| HostError::Unreachable(format!("websocket flush: {e}")))
    }
}

pub async fn read_http_headers<S: AsyncRead + Unpin>(
    stream: &mut S,
) -> Result<(Vec<u8>, Vec<u8>), HostError> {
    let mut buf = Vec::with_capacity(512);
    let mut scratch = [0u8; 1024];
    loop {
        if let Some(pos) = find_header_end(&buf) {
            let leftover = buf[pos + 4..].to_vec();
            buf.truncate(pos);
            return Ok((buf, leftover));
        }
        if buf.len() >= MAX_HEADER_BYTES {
            return Err(HostError::Unreachable(format!(
                "HTTP headers exceeded {MAX_HEADER_BYTES} bytes"
            )));
        }
        let n = stream
            .read(&mut scratch)
            .await
            .map_err(|e| HostError::Unreachable(format!("HTTP header read: {e}")))?;
        if n == 0 {
            return Err(HostError::Unreachable("EOF during HTTP headers".into()));
        }
        buf.extend_from_slice(&scratch[..n]);
    }
}

pub fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}
