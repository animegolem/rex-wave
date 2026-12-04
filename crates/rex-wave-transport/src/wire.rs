use crate::{Credential, daemon_log};
use rex_wave_api::*;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::io;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::task::AbortHandle;

pub(crate) const MAX_FRAME: usize = 16 * 1024 * 1024;

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
pub(crate) enum ClientFrame {
    Hello {
        credential: Credential,
        client: String,
    },
    Call {
        id: u64,
        cmd: WireCommand,
    },
    Watch {
        id: u64,
        interest: Interest,
        from: Cursor,
    },
    Unwatch {
        id: u64,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
pub(crate) enum ServerFrame {
    Welcome {
        result: Result<Principal, ApiError>,
        daemon: String,
    },
    Reply {
        id: u64,
        result: Result<WireReply, ApiError>,
    },
    WatchOpened {
        id: u64,
        result: Result<(), ApiError>,
    },
    Frame {
        id: u64,
        frame: Frame,
    },
    WatchEnded {
        id: u64,
        error: Option<ApiError>,
    },
}

impl ServerFrame {
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            ServerFrame::Welcome { .. } => "welcome",
            ServerFrame::Reply { .. } => "reply",
            ServerFrame::WatchOpened { .. } => "watch_opened",
            ServerFrame::Frame { .. } => "frame",
            ServerFrame::WatchEnded { .. } => "watch_ended",
        }
    }

    /// The frame to send instead when this one cannot be encoded: the
    /// same answer slot, carrying `error`. A watch frame ends its watch.
    pub(crate) fn fallback(&self, error: ApiError) -> ServerFrame {
        match self {
            ServerFrame::Welcome { daemon, .. } => ServerFrame::Welcome {
                result: Err(error),
                daemon: daemon.clone(),
            },
            ServerFrame::Reply { id, .. } => ServerFrame::Reply {
                id: *id,
                result: Err(error),
            },
            ServerFrame::WatchOpened { id, .. } => ServerFrame::WatchOpened {
                id: *id,
                result: Err(error),
            },
            ServerFrame::Frame { id, .. } | ServerFrame::WatchEnded { id, .. } => {
                ServerFrame::WatchEnded {
                    id: *id,
                    error: Some(error),
                }
            }
        }
    }
}

pub(crate) fn encode<T: Serialize>(msg: &T) -> io::Result<Vec<u8>> {
    let bytes =
        serde_json::to_vec(msg).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    if bytes.len() > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "frame exceeds 16 MiB",
        ));
    }
    Ok(bytes)
}

pub(crate) async fn write_bytes<W: AsyncWrite + Unpin>(w: &mut W, bytes: &[u8]) -> io::Result<()> {
    w.write_u32(bytes.len() as u32).await?;
    w.write_all(bytes).await?;
    w.flush().await
}

pub(crate) async fn write_frame<W: AsyncWrite + Unpin, T: Serialize>(
    w: &mut W,
    msg: &T,
) -> io::Result<()> {
    write_bytes(w, &encode(msg)?).await
}

/// Write `frame`, or its [`ServerFrame::fallback`] if it cannot be encoded,
/// so one bad payload answers one request instead of closing the connection.
/// Errors only when the socket itself fails.
pub(crate) async fn write_server_frame<W: AsyncWrite + Unpin>(
    w: &mut W,
    conn: u64,
    frame: &ServerFrame,
) -> io::Result<()> {
    let bytes = match encode(frame) {
        Ok(bytes) => bytes,
        Err(e) => {
            let kind = frame.kind();
            daemon_log!(
                "conn #{conn}: cannot encode {kind} frame ({e}); sending an internal error"
            );
            encode(&frame.fallback(ApiError::Internal(format!(
                "daemon could not encode {kind} frame: {e}"
            ))))?
        }
    };
    write_bytes(w, &bytes).await
}

pub(crate) async fn read_frame<R: AsyncRead + Unpin, T: DeserializeOwned>(
    r: &mut R,
) -> io::Result<Option<T>> {
    let mut len_buf = [0u8; 4];
    match r.read_exact(&mut len_buf).await {
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame exceeds 16 MiB",
        ));
    }
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf).await?;
    let msg =
        serde_json::from_slice(&buf).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    Ok(Some(msg))
}

/// Aborts a spawned task when dropped, so a connection's helper tasks die with it.
pub(crate) struct AbortOnDrop(pub(crate) AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}
