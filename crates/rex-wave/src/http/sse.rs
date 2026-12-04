use super::HttpConfig;
use super::security::{mask_err, parse_http_principal, resolve_visible_room};
use super::wire::{
    HttpError, RequestHead, parse_bool_query, wait_for_client_eof, write_error_response,
};
use rex_wave_api::*;
use rex_wave_runtime::{LocalClient, Router, can_read_visible_in, mask_unauthorized_as_not_found};
use std::io;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::watch;

fn parse_sse_interest_and_cursor(
    router: &Router,
    req: &RequestHead,
    principal: &Principal,
) -> Result<(Interest, Cursor), HttpError> {
    let mut single_stream: Option<StreamId> = None;
    let interest = if let Some(room_raw) = req.query_param("room") {
        let (room_ref, room_id) = resolve_visible_room(router, principal, room_raw)?;
        single_stream = Some(StreamId::Room { room: room_id });
        let re = req.query_seq("re")?;
        let labels: Vec<Label> = req
            .query_params("label")
            .map(Label::parse)
            .collect::<Result<_, _>>()
            .map_err(|e| HttpError::from_api(e.into()))?;
        if re.is_some() || !labels.is_empty() {
            Interest::RoomFiltered {
                room: room_ref,
                re,
                labels,
            }
        } else {
            Interest::Room { room: room_ref }
        }
    } else if let Some(stream_raw) = req.query_param("stream") {
        let stream = parse_sse_stream_param(stream_raw).map_err(HttpError::from_api)?;
        can_read_visible_in(
            principal,
            &stream,
            &router.read.journal,
            Some(&router.read.sidebar),
            "stream",
        )
        .map_err(HttpError::from_api)?;
        single_stream = Some(stream.clone());
        Interest::Streams {
            streams: vec![stream],
        }
    } else if let Some(project_raw) = req.query_param("project") {
        Interest::Project {
            project: BbProjectId::parse(project_raw).map_err(|e| HttpError::from_api(e.into()))?,
        }
    } else if let Some(agent_raw) = req.query_param("agent") {
        let (w, r) = agent_raw.split_once('/').ok_or_else(|| {
            HttpError::new("400 Bad Request", "invalid", "agent must be <wave>/<role>")
        })?;
        Interest::Agent {
            wave: WaveSlug::parse(w).map_err(|e| HttpError::from_api(e.into()))?,
            role: RoleName::parse(r).map_err(|e| HttpError::from_api(e.into()))?,
        }
    } else if let Some(kind) = req.query_param("interest") {
        match kind.trim().to_ascii_lowercase().as_str() {
            "everything" => Interest::Everything,
            "mentions" => Interest::Mentions,
            "inbox" | "my_inbox" => Interest::MyInbox,
            "sidebar" => Interest::Sidebar,
            other => {
                return Err(HttpError::new(
                    "400 Bad Request",
                    "invalid",
                    format!("unknown interest '{other}'"),
                ));
            }
        }
    } else if principal.is_operator() {
        Interest::Everything
    } else {
        Interest::MyInbox
    };

    let resume_raw = req
        .headers
        .last_event_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            req.query_param("after")
                .map(str::trim)
                .filter(|s| !s.is_empty())
        });

    let cursor = match resume_raw {
        Some(raw) => parse_resume_cursor(raw, single_stream.as_ref())?,
        None => match req.query_param("live") {
            Some(v) if parse_bool_query(v)? => Cursor::live(),
            _ if single_stream.is_some() => Cursor::default(),
            _ => Cursor::live(),
        },
    };

    Ok((interest, cursor))
}

fn parse_sse_stream_param(raw: &str) -> Result<StreamId, ApiError> {
    let trimmed = raw.trim();
    if trimmed.starts_with('{') {
        return serde_json::from_str(trimmed).map_err(|e| {
            ApiError::Invalid(InvalidId {
                what: "stream".into(),
                reason: format!("invalid StreamId JSON: {e}"),
            })
        });
    }
    if let Some(owner_raw) = trimmed.strip_prefix("inbox:") {
        let owner = parse_http_principal(owner_raw)?;
        return Ok(StreamId::Inbox { owner });
    }
    if trimmed == "presence" {
        return Ok(StreamId::Presence);
    }
    if trimmed == "mail" {
        return Ok(StreamId::Mail);
    }
    if trimmed == "config" {
        return Ok(StreamId::Config);
    }
    Err(ApiError::Invalid(InvalidId {
        what: "stream".into(),
        reason: "expected StreamId JSON, inbox:<principal>, presence, mail, or config".into(),
    }))
}

fn parse_resume_cursor(raw: &str, single_stream: Option<&StreamId>) -> Result<Cursor, HttpError> {
    if raw.starts_with('{') {
        return serde_json::from_str::<Cursor>(raw).map_err(|e| {
            HttpError::new(
                "400 Bad Request",
                "invalid",
                format!("invalid cursor JSON: {e}"),
            )
        });
    }
    if let Ok(seq) = raw.parse::<u64>() {
        if let Some(stream) = single_stream {
            return Ok(Cursor::default().with(stream.clone(), Seq(seq)));
        }
        return Err(HttpError::new(
            "400 Bad Request",
            "invalid",
            "numeric after cursor requires ?room= or ?stream=",
        ));
    }
    Err(HttpError::new(
        "400 Bad Request",
        "invalid",
        "invalid Last-Event-ID / after cursor",
    ))
}

pub(super) fn advance_sse_cursor(running_cursor: &mut Cursor, frame: &Frame) {
    match frame {
        Frame::Committed(env) => {
            running_cursor.advance(&env.stream, env.seq);
        }
        Frame::CaughtUp { cursor } => {
            *running_cursor = cursor.clone();
        }
        Frame::Sidebar(snap) => {
            *running_cursor = snap.cursor.clone();
        }
        Frame::Stage { inner, .. } => {
            advance_sse_cursor(running_cursor, inner);
        }
        _ => {}
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn handle_sse_events<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    reader: &mut BufReader<R>,
    writer: &mut W,
    req: &RequestHead,
    router: Arc<Router>,
    principal: Principal,
    worker_thread: Option<BbThreadId>,
    config: HttpConfig,
    mut shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    let (interest, initial_cursor) = match parse_sse_interest_and_cursor(&router, req, &principal) {
        Ok(pair) => pair,
        Err(err) => return write_error_response(writer, &err).await,
    };

    let client = LocalClient::with_worker_thread(router, principal, worker_thread);
    let mut stream = match client.watch(interest, initial_cursor.clone()).await {
        Ok(s) => s,
        Err(err) => return write_error_response(writer, &mask_err(err, "events")).await,
    };

    writer
        .write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\nConnection: close\r\n\r\n",
        )
        .await?;
    writer.flush().await?;

    let mut running_cursor = initial_cursor;
    let mut keepalive = tokio::time::interval(config.keepalive_interval);
    keepalive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    keepalive.tick().await;

    loop {
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            biased;
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            () = wait_for_client_eof(reader) => break,
            item = std::future::poll_fn(|cx| stream.as_mut().poll_next(cx)) => {
                match item {
                    Some(Ok(frame)) => {
                        advance_sse_cursor(&mut running_cursor, &frame);
                        let id_json = serde_json::to_string(&running_cursor)
                            .map_err(io::Error::other)?;
                        let data_json = serde_json::to_string(&frame)
                            .map_err(io::Error::other)?;
                        let chunk = format!("id: {id_json}\nevent: frame\ndata: {data_json}\n\n");
                        writer.write_all(chunk.as_bytes()).await?;
                        writer.flush().await?;
                    }
                    Some(Err(err)) => {
                        let masked = mask_unauthorized_as_not_found(err, "events");
                        let data_json = serde_json::to_string(&masked)
                            .map_err(io::Error::other)?;
                        let chunk = format!("event: error\ndata: {data_json}\n\n");
                        let _ = writer.write_all(chunk.as_bytes()).await;
                        let _ = writer.flush().await;
                        break;
                    }
                    None => break,
                }
            }
            _ = keepalive.tick() => {
                writer.write_all(b": keepalive\n\n").await?;
                writer.flush().await?;
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rex_wave_api::room::{Body, RoomEvent, RoomId, RoomScope};

    #[test]
    fn advance_sse_cursor_unwraps_stage_frames() {
        let mut cursor = Cursor::default();
        let stream = StreamId::Room {
            room: RoomId::Channel {
                scope: RoomScope::Global,
                name: ChannelName::parse("general").unwrap(),
            },
        };
        let env = Envelope {
            stream: stream.clone(),
            seq: Seq(7),
            at: UnixMs(100),
            by: Principal::Operator {
                seat: SeatName::parse("owner").unwrap(),
            },
            event: Event::Room(RoomEvent::Posted {
                body: Body::parse("hi").unwrap(),
                re: None,
                after: None,
                labels: Vec::new(),
                mentions: Default::default(),
                task: None,
                idem: None,
                origin: Default::default(),
            }),
        };
        let wrapped = Frame::Stage {
            generation: FocusGeneration(3),
            inner: Box::new(Frame::Committed(env)),
        };
        advance_sse_cursor(&mut cursor, &wrapped);
        assert_eq!(cursor.at(&stream), Seq(7));
    }
}
