pub(crate) use rex_wave_host_common::ws::{WsInbound, WsReader, WsWriter, parse_ws_url};
#[cfg(test)]
pub(crate) use rex_wave_host_common::ws::{read_http_headers, ws_accept};
use rex_wave_waves::HostError;
#[cfg(test)]
use tokio::io::AsyncWriteExt;
use tokio::io::{AsyncRead, AsyncWrite, ReadHalf, WriteHalf};
use tokio::net::TcpStream;

pub(crate) struct WsConn<S>(rex_wave_host_common::ws::WsConn<S>);

impl WsConn<TcpStream> {
    pub(crate) async fn connect(url: &str, token: &str) -> Result<Self, HostError> {
        let (authority, path) = parse_ws_url(url)?;
        // BB's plugin HTTP/WebSocket `auth: "token"` guard checks `x-bb-plugin-token` or `?token=`.
        let conn = rex_wave_host_common::ws::WsConn::connect_with_headers(
            &authority,
            &path,
            &[("x-bb-plugin-token", token)],
        )
        .await?;
        Ok(Self(conn))
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> WsConn<S> {
    #[cfg(test)]
    pub(crate) async fn accept(mut stream: S, expected_token: &str) -> Result<Self, HostError> {
        let (header_bytes, leftover) = read_http_headers(&mut stream).await?;
        let header_str = std::str::from_utf8(&header_bytes)
            .map_err(|_| HostError::Rejected("invalid UTF-8 in upgrade request".into()))?;
        let mut lines = header_str.split("\r\n");
        let req_line = lines.next().unwrap_or("");
        let query_token = req_line
            .split_whitespace()
            .nth(1)
            .and_then(|target| target.split_once('?'))
            .and_then(|(_, q)| q.split('&').find_map(|kv| kv.strip_prefix("token=")));

        let mut ws_key: Option<String> = None;
        let mut header_token: Option<&str> = None;

        for line in lines {
            if let Some((name, val)) = line.split_once(':') {
                let name = name.trim();
                let val = val.trim();
                if name.eq_ignore_ascii_case("sec-websocket-key") {
                    ws_key = Some(val.to_owned());
                } else if name.eq_ignore_ascii_case("x-bb-plugin-token") {
                    header_token = Some(val);
                }
            }
        }
        let presented = header_token.or(query_token);
        let auth_ok = expected_token.is_empty() || presented == Some(expected_token);
        if !auth_ok {
            let _ = stream
                .write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n")
                .await;
            return Err(HostError::Rejected("unauthorized x-bb-plugin-token".into()));
        }
        let key = ws_key.ok_or_else(|| HostError::Rejected("missing Sec-WebSocket-Key".into()))?;
        let accept = ws_accept(&key);
        let resp = format!(
            "HTTP/1.1 101 Switching Protocols\r\n\
             Upgrade: websocket\r\n\
             Connection: Upgrade\r\n\
             Sec-WebSocket-Accept: {accept}\r\n\
             \r\n"
        );
        stream
            .write_all(resp.as_bytes())
            .await
            .map_err(|e| HostError::Unreachable(format!("accept write: {e}")))?;

        Ok(Self(rex_wave_host_common::ws::WsConn::from_accepted(
            stream, leftover,
        )))
    }

    pub(crate) fn into_split(self) -> (WsReader<ReadHalf<S>>, WsWriter<WriteHalf<S>>) {
        self.0.into_split()
    }
}
