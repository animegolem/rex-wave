use super::security::{mask_err, parse_http_principal, resolve_visible_room};
use super::wire::{
    HttpError, HttpMethod, ParsedRequest, parse_json_body, percent_decode_path, to_json_value,
};
use rex_wave_api::board::{Priority, Title};
use rex_wave_api::config::{ConfigGet, ConfigSet, ConfigShow};
use rex_wave_api::mail::{LetterPriority, MailAck, MailCheck, MailSearch, MailSend};
use rex_wave_api::notify::{InboxAck, InboxList};
use rex_wave_api::presence::{PresenceList, PresenceResolve};
use rex_wave_api::read::{Page, Read, Sidebar, Wait};
use rex_wave_api::room::{
    Body, RoomLabel, RoomPost, RoomTasks, TaskClaim, TaskFilter, TaskHeartbeat, TaskSpec,
    TaskStatus, TaskTransition, TaskUpdate,
};
use rex_wave_api::*;
use rex_wave_runtime::{LocalClient, Router, can_read_visible, can_read_visible_in};
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Route {
    Health,
    Sidebar,
    Inbox,
    InboxAck,
    Presence,
    MailGet,
    MailPost,
    MailAck,
    ConfigGet,
    ConfigSet,
    Events,
    RoomMessagesGet { room: String },
    RoomMessagesPost { room: String },
    RoomMessageLabelsPatch { room: String, seq: u64 },
    RoomTasksGet { room: String },
    RoomTaskClaim { room: String, seq: u64 },
    RoomTaskHeartbeat { room: String, seq: u64 },
    RoomTaskTransition { room: String, seq: u64 },
    RoomTaskUpdate { room: String, seq: u64 },
    CallTool { tool: String },
}

pub(super) fn match_route(method: HttpMethod, raw_path: &str) -> Result<Route, HttpError> {
    let trimmed = raw_path.strip_prefix('/').unwrap_or(raw_path);
    let segments: Vec<&str> = if trimmed.is_empty() {
        Vec::new()
    } else {
        trimmed.split('/').collect()
    };

    match (method, segments.as_slice()) {
        (HttpMethod::Get, ["v1", "health"]) => Ok(Route::Health),
        (HttpMethod::Get, ["v1", "sidebar"]) => Ok(Route::Sidebar),
        (HttpMethod::Get, ["v1", "inbox"]) => Ok(Route::Inbox),
        (HttpMethod::Post, ["v1", "inbox", "ack"]) => Ok(Route::InboxAck),
        (HttpMethod::Get, ["v1", "presence"]) => Ok(Route::Presence),
        (HttpMethod::Get, ["v1", "mail"]) => Ok(Route::MailGet),
        (HttpMethod::Post, ["v1", "mail"]) => Ok(Route::MailPost),
        (HttpMethod::Post, ["v1", "mail", "ack"]) => Ok(Route::MailAck),
        (HttpMethod::Get, ["v1", "config"] | ["api", "config"]) => Ok(Route::ConfigGet),
        (HttpMethod::Post | HttpMethod::Patch, ["v1", "config"] | ["api", "config"]) => {
            Ok(Route::ConfigSet)
        }
        (HttpMethod::Get, ["v1", "events"]) => Ok(Route::Events),
        (HttpMethod::Get, ["v1", "rooms", room, "messages"]) => Ok(Route::RoomMessagesGet {
            room: percent_decode_path(room)?,
        }),
        (HttpMethod::Post, ["v1", "rooms", room, "messages"]) => Ok(Route::RoomMessagesPost {
            room: percent_decode_path(room)?,
        }),
        (HttpMethod::Patch, ["v1", "rooms", room, "messages", seq, "labels"]) => {
            Ok(Route::RoomMessageLabelsPatch {
                room: percent_decode_path(room)?,
                seq: parse_seq_segment(seq)?,
            })
        }
        (HttpMethod::Get, ["v1", "rooms", room, "tasks"]) => Ok(Route::RoomTasksGet {
            room: percent_decode_path(room)?,
        }),
        (HttpMethod::Post, ["v1", "rooms", room, "tasks", seq, "claim"]) => {
            Ok(Route::RoomTaskClaim {
                room: percent_decode_path(room)?,
                seq: parse_seq_segment(seq)?,
            })
        }
        (HttpMethod::Post, ["v1", "rooms", room, "tasks", seq, "heartbeat"]) => {
            Ok(Route::RoomTaskHeartbeat {
                room: percent_decode_path(room)?,
                seq: parse_seq_segment(seq)?,
            })
        }
        (HttpMethod::Post, ["v1", "rooms", room, "tasks", seq, "transition"]) => {
            Ok(Route::RoomTaskTransition {
                room: percent_decode_path(room)?,
                seq: parse_seq_segment(seq)?,
            })
        }
        (HttpMethod::Patch, ["v1", "rooms", room, "tasks", seq]) => Ok(Route::RoomTaskUpdate {
            room: percent_decode_path(room)?,
            seq: parse_seq_segment(seq)?,
        }),
        (HttpMethod::Post, ["v1", "call", tool]) => Ok(Route::CallTool {
            tool: percent_decode_path(tool)?,
        }),
        _ => Err(HttpError::new(
            "404 Not Found",
            "not_found",
            format!("unknown route {raw_path}"),
        )),
    }
}

fn parse_seq_segment(raw: &str) -> Result<u64, HttpError> {
    raw.parse::<u64>()
        .map_err(|_| HttpError::new("400 Bad Request", "invalid", format!("invalid seq {raw}")))
}

#[derive(Deserialize)]
struct PostMessagePayload {
    body: Body,
    #[serde(default, alias = "reply_to")]
    re: Option<Seq>,
    #[serde(default)]
    after: Option<Seq>,
    #[serde(default)]
    labels: Vec<Label>,
    #[serde(default)]
    task: Option<TaskSpec>,
    #[serde(default, alias = "id")]
    idem: Option<IdemKey>,
}

#[derive(Deserialize)]
struct PatchLabelsPayload {
    #[serde(default)]
    add: Vec<Label>,
    #[serde(default)]
    remove: Vec<Label>,
    #[serde(default, alias = "id")]
    idem: Option<IdemKey>,
}

#[derive(Deserialize, Default)]
struct ClaimTaskPayload {
    #[serde(default)]
    ttl_ms: Option<u64>,
    #[serde(default)]
    expected_rev: Option<u64>,
    #[serde(default)]
    force: bool,
    #[serde(default, alias = "id")]
    idem: Option<IdemKey>,
}

#[derive(Deserialize)]
struct HeartbeatTaskPayload {
    epoch: LeaseEpoch,
    #[serde(default)]
    ttl_ms: Option<u64>,
}

#[derive(Deserialize)]
struct TransitionTaskPayload {
    status: TaskStatus,
    #[serde(default)]
    epoch: Option<LeaseEpoch>,
    #[serde(default)]
    expected_rev: Option<u64>,
    #[serde(default)]
    note: Option<Body>,
    #[serde(default, alias = "id")]
    idem: Option<IdemKey>,
}

#[derive(Deserialize, Default)]
struct UpdateTaskPayload {
    #[serde(default)]
    expected_rev: Option<u64>,
    #[serde(default)]
    title: Option<Title>,
    #[serde(default)]
    needs_add: Vec<Seq>,
    #[serde(default)]
    needs_remove: Vec<Seq>,
    #[serde(default)]
    priority: Option<Priority>,
    #[serde(default)]
    due_ms: Option<UnixMs>,
    #[serde(default)]
    clear_due: bool,
    #[serde(default, alias = "id")]
    idem: Option<IdemKey>,
}

fn deserialize_explicit_opt_str<'de, D>(deserializer: D) -> Result<Option<Option<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Some(Option::<String>::deserialize(deserializer)?))
}

#[derive(Deserialize)]
struct SetConfigPayload {
    key: String,
    #[serde(default, deserialize_with = "deserialize_explicit_opt_str")]
    value: Option<Option<String>>,
    #[serde(default)]
    unset: bool,
    #[serde(default, alias = "id")]
    idem: Option<IdemKey>,
}

#[derive(Deserialize)]
struct SendMailPayload {
    to: Vec<SeatName>,
    #[serde(default)]
    cc: Vec<SeatName>,
    subject: String,
    body: String,
    #[serde(default)]
    from: Option<SeatName>,
    #[serde(default)]
    priority: LetterPriority,
    #[serde(default)]
    topic: Option<String>,
    #[serde(default)]
    in_reply_to: Option<String>,
    #[serde(default)]
    refs: Vec<String>,
    #[serde(default)]
    wait_export: bool,
    #[serde(default, alias = "id")]
    idem: Option<IdemKey>,
}

#[derive(Deserialize, Default)]
struct AckMailPayload {
    #[serde(default)]
    target: Option<String>,
    #[serde(default)]
    path: Option<std::path::PathBuf>,
    #[serde(default)]
    sha256: Option<Sha256Hex>,
    #[serde(default)]
    seat: Option<SeatName>,
    #[serde(default)]
    note: Option<String>,
}

pub(super) async fn dispatch_json_route(
    route: Route,
    req: &ParsedRequest,
    router: Arc<Router>,
    principal: Principal,
    worker_thread: Option<BbThreadId>,
) -> Result<(&'static str, Value), HttpError> {
    let client = LocalClient::with_worker_thread(router.clone(), principal.clone(), worker_thread);

    match route {
        Route::Health => Ok((
            "200 OK",
            json!({
                "ok": true,
                "version": env!("CARGO_PKG_VERSION"),
                "git_sha": env!("REX_WAVE_GIT_SHA"),
                "principal": principal,
            }),
        )),
        Route::Sidebar => {
            let snap = client
                .call(Sidebar {})
                .await
                .map_err(|e| mask_err(e, "sidebar"))?;
            Ok(("200 OK", to_json_value(&snap)?))
        }
        Route::Inbox => {
            let limit = req.query_u32("limit")?;
            if let Some(owner_raw) = req.query_param("owner") {
                let owner = parse_http_principal(owner_raw).map_err(HttpError::from_api)?;
                can_read_visible(
                    &principal,
                    &StreamId::Inbox {
                        owner: owner.clone(),
                    },
                    "inbox",
                )
                .map_err(HttpError::from_api)?;
                if owner != principal {
                    let after = req.query_seq("after")?.unwrap_or(Seq::ORIGIN);
                    let page = client
                        .call(Read::stream(StreamId::Inbox { owner }, after, limit))
                        .await
                        .map_err(|e| mask_err(e, "inbox"))?;
                    return Ok(("200 OK", to_json_value(&page)?));
                }
            }
            let include_done = req.query_bool_any(&["include_done", "all"])?;
            let page = client
                .call(InboxList {
                    include_done,
                    limit,
                })
                .await
                .map_err(|e| mask_err(e, "inbox"))?;
            Ok(("200 OK", to_json_value(&page)?))
        }
        Route::InboxAck => {
            let ack: InboxAck = parse_json_body(&req.body)?;
            client.call(ack).await.map_err(|e| mask_err(e, "inbox"))?;
            Ok(("200 OK", json!({ "ok": true })))
        }
        Route::Presence => {
            if let Some(query) = req.query_param("resolve") {
                let res = client
                    .call(PresenceResolve {
                        query: query.to_owned(),
                        lane: req.query_param("lane").map(str::to_owned),
                    })
                    .await
                    .map_err(|e| mask_err(e, "presence"))?;
                return Ok(("200 OK", to_json_value(&res)?));
            }
            let snap = client
                .call(PresenceList {
                    project: req.query_param("project").map(str::to_owned),
                    live_only: req.query_bool("live_only")?,
                    include_retired: req.query_bool("include_retired")?,
                })
                .await
                .map_err(|e| mask_err(e, "presence"))?;
            Ok(("200 OK", to_json_value(&snap)?))
        }
        Route::MailGet => {
            let seat = req
                .query_param("seat")
                .map(crate::parse_seat_handle)
                .transpose()
                .map_err(|e| HttpError::from_api(e.into()))?;
            let limit = req.query_u32("limit")?;
            if let Some(q) = req.query_param("q").or_else(|| req.query_param("query")) {
                let view = client
                    .call(MailSearch {
                        query: q.to_owned(),
                        seat,
                        limit,
                    })
                    .await
                    .map_err(|e| mask_err(e, "mail"))?;
                return Ok(("200 OK", to_json_value(&view)?));
            }
            let include_all = req.query_bool_any(&["all", "include_all"])?;
            let view = client
                .call(MailCheck {
                    seat,
                    include_all,
                    limit,
                })
                .await
                .map_err(|e| mask_err(e, "mail"))?;
            Ok(("200 OK", to_json_value(&view)?))
        }
        Route::MailPost => {
            let payload: SendMailPayload = parse_json_body(&req.body)?;
            let sent = client
                .call(MailSend {
                    to: payload.to,
                    cc: payload.cc,
                    subject: payload.subject,
                    body: payload.body,
                    from: payload.from,
                    priority: payload.priority,
                    topic: payload.topic,
                    in_reply_to: payload.in_reply_to,
                    refs: payload.refs,
                    wait_export: payload.wait_export,
                    idem: payload.idem,
                })
                .await
                .map_err(|e| mask_err(e, "mail"))?;
            let status = if sent.replayed {
                "200 OK"
            } else {
                "201 Created"
            };
            Ok((status, to_json_value(&sent)?))
        }
        Route::MailAck => {
            let payload: AckMailPayload = parse_json_body(&req.body)?;
            let cmd = MailAck::from_target_parts(
                payload.target.as_deref(),
                payload.path,
                payload.sha256,
                payload.seat,
                payload.note,
            );
            let acked = client.call(cmd).await.map_err(|e| mask_err(e, "mail"))?;
            Ok(("200 OK", to_json_value(&acked)?))
        }
        Route::ConfigGet => {
            if let Some(key) = req.query_param("key") {
                let view = client
                    .call(ConfigGet {
                        key: key.to_owned(),
                    })
                    .await
                    .map_err(|e| mask_err(e, "config"))?;
                Ok(("200 OK", to_json_value(&view)?))
            } else {
                let snap = client
                    .call(ConfigShow {})
                    .await
                    .map_err(|e| mask_err(e, "config"))?;
                Ok(("200 OK", to_json_value(&snap)?))
            }
        }
        Route::ConfigSet => {
            rex_wave_api::authorize(Audience::Operator, &principal)
                .map_err(|e| mask_err(e, "config"))?;
            let payload: SetConfigPayload = parse_json_body(&req.body)?;
            let value = if payload.unset {
                None
            } else {
                match payload.value {
                    Some(v) => v,
                    None => {
                        return Err(HttpError::new(
                            "400 Bad Request",
                            "invalid",
                            "missing 'value' field (pass null or \"unset\": true to clear)",
                        ));
                    }
                }
            };
            let snap = client
                .call(ConfigSet {
                    key: payload.key,
                    value,
                    idem: payload.idem,
                })
                .await
                .map_err(|e| mask_err(e, "config"))?;
            Ok(("200 OK", to_json_value(&snap)?))
        }
        Route::RoomMessagesGet { room } => {
            let (room_ref, _) = resolve_visible_room(&router, &principal, &room)?;
            let after = req.query_seq("after")?.unwrap_or(Seq::ORIGIN);
            let limit = req.query_u32("limit")?;
            let re = req.query_seq("re")?;
            let labels: Vec<Label> = req
                .query_params("label")
                .map(Label::parse)
                .collect::<Result<_, _>>()
                .map_err(|e| HttpError::from_api(e.into()))?;

            let mut page: Page = if re.is_some() || !labels.is_empty() {
                let mut wait = Wait::room_ref_filtered(room_ref, &principal, after, re, labels)
                    .map_err(|e| HttpError::from_api(e.into()))?;
                wait.timeout_ms = Some(0);
                wait.limit = Some(limit.unwrap_or(200).clamp(1, 1000));
                client
                    .call(wait)
                    .await
                    .map_err(|e| mask_err(e, &format!("room {room}")))?
            } else {
                let read_cmd = Read::room_ref(room_ref, &principal, after, None, limit)
                    .map_err(|e| HttpError::from_api(e.into()))?;
                client
                    .call(read_cmd)
                    .await
                    .map_err(|e| mask_err(e, &format!("room {room}")))?
            };
            page.timed_out = false;
            Ok(("200 OK", to_json_value(&page)?))
        }
        Route::RoomMessagesPost { room } => {
            let (room_ref, _) = resolve_visible_room(&router, &principal, &room)?;
            let payload: PostMessagePayload = parse_json_body(&req.body)?;
            let posted = client
                .call(RoomPost {
                    room: room_ref,
                    body: payload.body,
                    re: payload.re,
                    after: payload.after,
                    labels: payload.labels,
                    task: payload.task,
                    idem: payload.idem,
                    origin: Default::default(),
                })
                .await
                .map_err(|e| mask_err(e, &format!("room {room}")))?;
            Ok(("201 Created", to_json_value(&posted)?))
        }
        Route::RoomMessageLabelsPatch { room, seq } => {
            let (room_ref, _) = resolve_visible_room(&router, &principal, &room)?;
            let payload: PatchLabelsPayload = parse_json_body(&req.body)?;
            let labeled = client
                .call(RoomLabel {
                    room: room_ref,
                    seq: Seq(seq),
                    add: payload.add,
                    remove: payload.remove,
                    idem: payload.idem,
                })
                .await
                .map_err(|e| mask_err(e, &format!("room {room} message {seq}")))?;
            Ok(("200 OK", to_json_value(&labeled)?))
        }
        Route::RoomTasksGet { room } => {
            let (room_ref, _) = resolve_visible_room(&router, &principal, &room)?;
            let status = req
                .query_param("status")
                .map(|raw| rex_wave_api::parse_enum::<TaskStatus>("status", raw))
                .transpose()
                .map_err(HttpError::from_api)?;
            let ready_only = req.query_bool_any(&["ready_only", "ready"])?;
            let mine = req.query_bool("mine")?;
            let holder = if mine {
                Some(principal.clone())
            } else if let Some(raw) = req.query_param("holder") {
                Some(parse_http_principal(raw).map_err(HttpError::from_api)?)
            } else {
                None
            };
            let label = req
                .query_param("label")
                .map(Label::parse)
                .transpose()
                .map_err(|e| HttpError::from_api(e.into()))?;
            let filter = if status.is_some() || ready_only || holder.is_some() || label.is_some() {
                Some(TaskFilter {
                    status,
                    ready_only,
                    holder,
                    label,
                })
            } else {
                None
            };
            let limit = req.query_u32("limit")?;
            let tasks = client
                .call(RoomTasks {
                    room: room_ref,
                    filter,
                    limit,
                })
                .await
                .map_err(|e| mask_err(e, &format!("room {room}")))?;
            Ok(("200 OK", to_json_value(&tasks)?))
        }
        Route::RoomTaskClaim { room, seq } => {
            let (room_ref, _) = resolve_visible_room(&router, &principal, &room)?;
            let payload: ClaimTaskPayload = parse_json_body(&req.body)?;
            let receipt = client
                .call(TaskClaim {
                    room: room_ref,
                    task: Seq(seq),
                    ttl_ms: payload.ttl_ms,
                    expected_rev: payload.expected_rev,
                    force: payload.force,
                    idem: payload.idem,
                })
                .await
                .map_err(|e| mask_err(e, &format!("room {room} task {seq}")))?;
            Ok(("200 OK", to_json_value(&receipt)?))
        }
        Route::RoomTaskHeartbeat { room, seq } => {
            let (room_ref, _) = resolve_visible_room(&router, &principal, &room)?;
            let payload: HeartbeatTaskPayload = parse_json_body(&req.body)?;
            let receipt = client
                .call(TaskHeartbeat {
                    room: room_ref,
                    task: Seq(seq),
                    epoch: payload.epoch,
                    ttl_ms: payload.ttl_ms,
                })
                .await
                .map_err(|e| mask_err(e, &format!("room {room} task {seq}")))?;
            Ok(("200 OK", to_json_value(&receipt)?))
        }
        Route::RoomTaskTransition { room, seq } => {
            let (room_ref, _) = resolve_visible_room(&router, &principal, &room)?;
            let payload: TransitionTaskPayload = parse_json_body(&req.body)?;
            let view = client
                .call(TaskTransition {
                    room: room_ref,
                    task: Seq(seq),
                    status: payload.status,
                    epoch: payload.epoch,
                    expected_rev: payload.expected_rev,
                    note: payload.note,
                    idem: payload.idem,
                })
                .await
                .map_err(|e| mask_err(e, &format!("room {room} task {seq}")))?;
            Ok(("200 OK", to_json_value(&view)?))
        }
        Route::RoomTaskUpdate { room, seq } => {
            let (room_ref, _) = resolve_visible_room(&router, &principal, &room)?;
            let payload: UpdateTaskPayload = parse_json_body(&req.body)?;
            let view = client
                .call(TaskUpdate {
                    room: room_ref,
                    task: Seq(seq),
                    expected_rev: payload.expected_rev,
                    title: payload.title,
                    needs_add: payload.needs_add,
                    needs_remove: payload.needs_remove,
                    priority: payload.priority,
                    due_ms: payload.due_ms,
                    clear_due: payload.clear_due,
                    idem: payload.idem,
                })
                .await
                .map_err(|e| mask_err(e, &format!("room {room} task {seq}")))?;
            Ok(("200 OK", to_json_value(&view)?))
        }
        Route::CallTool { tool } => {
            let args: Value = parse_json_body(&req.body)?;
            let envelope = json!({
                "cmd": tool,
                "args": args,
            });
            let cmd: WireCommand = serde_json::from_value(envelope).map_err(|e| {
                HttpError::new(
                    "400 Bad Request",
                    "invalid",
                    format!("invalid command payload for '{tool}': {e}"),
                )
            })?;
            if let WireCommand::Read(ref r) = cmd {
                let target_stream = match &r.room {
                    Some(room_ref) => StreamId::Room {
                        room: router
                            .read
                            .resolve_room_ref(room_ref, &principal)
                            .map_err(HttpError::from_api)?,
                    },
                    None => r.stream.clone(),
                };
                can_read_visible_in(
                    &principal,
                    &target_stream,
                    &router.read.journal,
                    Some(&router.read.sidebar),
                    &tool,
                )
                .map_err(HttpError::from_api)?;
            }
            if let WireCommand::PresenceBind(ref b) = cmd
                && matches!(
                    b.endpoint,
                    rex_wave_api::presence::TransportEndpoint::UdsSession { .. }
                )
            {
                return Err(HttpError::new(
                    "400 Bad Request",
                    "invalid",
                    "UdsSession presence bindings are only allowed over a Unix socket connection",
                ));
            }
            let reply = client
                .call_wire(cmd)
                .await
                .map_err(|e| mask_err(e, &tool))?;
            Ok(("200 OK", to_json_value(&reply)?))
        }
        Route::Events => unreachable!("SSE events handled before JSON dispatch"),
    }
}
