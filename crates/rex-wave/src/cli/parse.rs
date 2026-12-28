use super::args::{
    Cmd, ConfigCmd, MailCmd, PresenceCmd, TaskCmd, TaskTransitionFlags, TokenArgs, TokenSubcmd,
    TokenTarget, WaveCmd,
};
use rex_wave::{parse_principal_ref, parse_room_ref, parse_seat_handle};
use rex_wave_api::{
    board::{
        Assign, Assignee, BoardFilter, BoardId, BoardView, CardArchive, CardNo, CardPatch,
        CardUpsert, LaneName, Priority, Title,
    },
    config::{ConfigGet, ConfigSet, ConfigShow},
    mail::{
        LetterPriority, MailAck, MailCheck, MailPromote, MailRead, MailReconcile, MailSearch,
        MailSend,
    },
    notify::InboxList,
    presence::{
        LivenessMode, PresenceBind, PresenceClaim, PresenceConfirmCanary, PresenceHeartbeat,
        PresenceList, PresenceResolve, PresenceSetStatus, PresenceUnbind, TransportEndpoint,
        VerificationKind, WorkClass,
    },
    read::{Read, Wait},
    room::{
        Body, RoomLabel, RoomPost, RoomTasks, TaskClaim, TaskFilter, TaskHeartbeat, TaskSpec,
        TaskStatus, TaskTransition, TaskUpdate,
    },
    wave::{
        AgentSpec, BaseBranch, InteractionResolution, PermissionMode, SteerDeliveryMode,
        WaveAddWorker, WaveFinish, WaveOutcome, WaveResolve, WaveRetireWorker, WaveSpec, WaveStart,
        WaveTell, WaveView, WorkerSpec, Workspace,
    },
    *,
};
use rex_wave_mailbridge::{load_claude_session_file, parse_claude_session_json};
use std::io::Read as _;
use std::path::{Path, PathBuf};

/// The largest file the CLI reads as command input (bodies, briefs,
/// manifests, shadow and acks logs).
pub const MAX_CLI_INPUT_BYTES: u64 = 64 * 1024 * 1024;
const MAX_ROOM_BODY_STDIN_BYTES: u64 = 64 * 1024;

pub fn invalid(what: &str, reason: impl Into<String>) -> ApiError {
    ApiError::Invalid(InvalidId {
        what: what.to_owned(),
        reason: reason.into(),
    })
}

fn map_board_val<T, E: std::fmt::Display>(what: &str, res: Result<T, E>) -> Result<T, ApiError> {
    res.map_err(|e| invalid(what, e.to_string()))
}

fn is_room_syntax(s: &str) -> bool {
    s.starts_with('#') || s.starts_with('@')
}

pub fn read_cli_text(path: &Path) -> std::io::Result<String> {
    rex_wave_fs::read_input_string(path, MAX_CLI_INPUT_BYTES)
}

/// Reads UTF-8 text from `reader`, failing explicitly instead of silently
/// truncating when the input exceeds `max_bytes`.
pub(super) fn read_bounded_reader<R: std::io::Read>(
    reader: R,
    max_bytes: u64,
    what: &str,
) -> Result<String, ApiError> {
    let mut bytes = Vec::new();
    reader
        .take(max_bytes.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(|e| invalid(what, format!("failed reading stdin: {e}")))?;
    if bytes.len() as u64 > max_bytes {
        return Err(invalid(
            what,
            format!("stdin input exceeds maximum limit of {max_bytes} bytes"),
        ));
    }
    String::from_utf8(bytes).map_err(|e| invalid(what, format!("stdin is not valid UTF-8: {e}")))
}

fn read_body_arg(raw: &str) -> Result<Body, ApiError> {
    if raw == "-" {
        let buf = read_bounded_reader(std::io::stdin(), MAX_ROOM_BODY_STDIN_BYTES, "body")?;
        let trimmed = buf
            .strip_suffix("\r\n")
            .or_else(|| buf.strip_suffix('\n'))
            .unwrap_or(&buf);
        let text = if trimmed.is_empty() {
            buf
        } else {
            trimmed.to_owned()
        };
        Body::parse(text).map_err(Into::into)
    } else {
        Body::parse(raw.to_owned()).map_err(Into::into)
    }
}

fn read_text_source(
    inline: Option<&String>,
    file: Option<&PathBuf>,
    what: &str,
) -> Result<String, ApiError> {
    match (inline, file) {
        (Some(s), _) => Ok(s.clone()),
        (None, Some(path)) => read_cli_text(path)
            .map_err(|e| invalid(what, format!("failed reading {}: {e}", path.display()))),
        (None, None) => Err(invalid(what, format!("provide --{what} or --{what}-file"))),
    }
}

fn read_mail_body_source(
    inline: Option<&String>,
    file: Option<&PathBuf>,
) -> Result<String, ApiError> {
    match (inline, file) {
        (Some(raw), _) if raw == "-" => {
            let buf = read_bounded_reader(std::io::stdin(), MAX_CLI_INPUT_BYTES, "body")?;
            if buf.is_empty() {
                return Err(invalid("body", "mail body from stdin must not be empty"));
            }
            Ok(buf)
        }
        (Some(raw), _) => Ok(raw.clone()),
        (None, Some(path)) => read_cli_text(path).map_err(|e| {
            invalid(
                "body-file",
                format!("failed reading {}: {e}", path.display()),
            )
        }),
        (None, None) => Err(invalid(
            "body",
            "provide --body <text> or --body-file <path>",
        )),
    }
}

pub fn parse_duration_ms(raw: &str) -> Result<u64, ApiError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(invalid("ttl", "duration must not be empty"));
    }
    let (digits, mult) = if let Some(n) = trimmed.strip_suffix("ms") {
        (n, 1u64)
    } else if let Some(n) = trimmed.strip_suffix('s') {
        (n, 1_000u64)
    } else if let Some(n) = trimmed.strip_suffix('m') {
        (n, 60_000u64)
    } else if let Some(n) = trimmed.strip_suffix('h') {
        (n, 3_600_000u64)
    } else {
        (trimmed, 1_000u64)
    };
    let val = digits
        .trim()
        .parse::<u64>()
        .map_err(|_| invalid("ttl", format!("invalid duration '{raw}'")))?;
    val.checked_mul(mult)
        .ok_or_else(|| invalid("ttl", "duration overflow"))
}

fn resolve_ttl_ms(ttl: Option<&String>, ttl_ms: Option<u64>) -> Result<Option<u64>, ApiError> {
    if let Some(ms) = ttl_ms {
        return Ok(Some(ms));
    }
    ttl.map(|raw| parse_duration_ms(raw)).transpose()
}

fn parse_opt_idem(idem: Option<&String>) -> Result<Option<IdemKey>, ApiError> {
    idem.map(|k| IdemKey::parse(k.as_str()).map_err(Into::into))
        .transpose()
}

fn parse_opt_board_idem(
    idem: Option<&String>,
) -> Result<Option<rex_wave_api::board::BoardIdemKey>, ApiError> {
    idem.map(|k| map_board_val("idem", rex_wave_api::board::BoardIdemKey::parse(k.clone())))
        .transpose()
}

fn parse_labels(raw: &[String]) -> Result<Vec<Label>, ApiError> {
    raw.iter()
        .map(|s| Label::parse(s.as_str()).map_err(Into::into))
        .collect()
}

fn parse_cursor_arg(raw: &str) -> Result<Cursor, ApiError> {
    serde_json::from_str(raw).map_err(|e| invalid("cursor", format!("invalid cursor JSON: {e}")))
}

fn ensure_cursor_from_head(cursor: Cursor) -> Cursor {
    if cursor.from_head() || cursor.snapshot().is_some() {
        return cursor;
    }
    cursor.with_from_head(true)
}

fn parse_seq_range(s: &str) -> Result<SeqRange, ApiError> {
    let (a, b) = if let Some((l, r)) = s.split_once("..=") {
        (l, r)
    } else if let Some((l, r)) = s.split_once("..") {
        (l, r)
    } else {
        (s, s)
    };
    let first: u64 = a
        .trim()
        .parse()
        .map_err(|_| invalid("range", "start seq must be an integer"))?;
    let last: u64 = b
        .trim()
        .parse()
        .map_err(|_| invalid("range", "end seq must be an integer"))?;
    Ok(SeqRange::new(Seq(first), Seq(last))?)
}

fn parse_workspace(s: &str) -> Result<Workspace, ApiError> {
    match s {
        "managed-worktree" => Ok(Workspace::ManagedWorktree {
            base: BaseBranch::Default,
        }),
        "project-default" => Ok(Workspace::ProjectDefault),
        other => {
            if let Some(branch) = other.strip_prefix("managed-worktree:") {
                return Ok(Workspace::ManagedWorktree {
                    base: BaseBranch::Named {
                        name: branch.to_owned(),
                    },
                });
            }
            let path = other.strip_prefix("existing:").unwrap_or(other);
            if path.is_empty() {
                return Err(invalid("workspace", "empty workspace path"));
            }
            Ok(Workspace::ExistingPath {
                path: PathBuf::from(path),
            })
        }
    }
}

fn parse_worker_spec(
    spec_str: &str,
    brief_text: String,
    permission: PermissionMode,
    workspace: Workspace,
    account: Option<String>,
) -> Result<WorkerSpec, ApiError> {
    let (role_raw, rhs) = spec_str
        .split_once('=')
        .ok_or_else(|| invalid("worker", "expected <role>=<provider>[/<model>]"))?;
    let role = RoleName::parse(role_raw)?;
    let (prov_raw, model_opt) = match rhs.split_once('/') {
        Some((p, m)) if !m.is_empty() => (p, Some(ModelId::parse(m)?)),
        Some((p, _)) => (p, None),
        None => (rhs, None),
    };
    let provider = ProviderId::parse(prov_raw)?;
    let brief = Body::parse(brief_text)?;
    Ok(WorkerSpec {
        role,
        brief,
        agent: Some(AgentSpec {
            provider,
            model: model_opt,
            account,
            reasoning: None,
            service_tier: None,
            permission,
            workspace,
        }),
        output_dir: None,
        writes: Vec::new(),
        return_schema: None,
    })
}

fn parse_role_kv<'a>(raw: &'a str, flag: &str) -> Result<(RoleName, &'a str), ApiError> {
    let (role_raw, val) = raw
        .split_once('=')
        .ok_or_else(|| invalid(flag, format!("expected <role>=<value>, got '{raw}'")))?;
    let role = RoleName::parse(role_raw)?;
    Ok((role, val))
}

fn find_worker_mut<'a>(
    workers: &'a mut [WorkerSpec],
    role: &RoleName,
    flag: &str,
) -> Result<&'a mut WorkerSpec, ApiError> {
    workers.iter_mut().find(|w| &w.role == role).ok_or_else(|| {
        invalid(
            flag,
            format!("unknown worker role @{role} (declare with --worker first)"),
        )
    })
}

pub fn resolve_seat_arg(explicit: Option<&String>, me: &Principal) -> Result<SeatName, ApiError> {
    if let Some(raw) = explicit {
        return Ok(parse_seat_handle(raw)?);
    }
    match me {
        Principal::Operator { seat } | Principal::Seat { seat } => Ok(seat.clone()),
        _ => Err(invalid("seat", "provide --seat <seat>")),
    }
}

fn load_claude_session_endpoint(
    path_arg: &str,
    pid_arg: Option<u32>,
    claude_pid_arg: Option<u32>,
    allow_fork: bool,
) -> Result<TransportEndpoint, ApiError> {
    if let (Some(a), Some(b)) = (pid_arg, claude_pid_arg)
        && a != b
    {
        return Err(invalid(
            "pid",
            format!("--pid ({a}) and --claude-pid ({b}) disagree"),
        ));
    }
    let session = if !path_arg.trim().is_empty() {
        if pid_arg.is_some() || claude_pid_arg.is_some() {
            return Err(invalid(
                "from-claude-session",
                "pass either a session JSON path or --pid/--claude-pid, not both",
            ));
        }
        let path = PathBuf::from(path_arg.trim());
        let raw = read_cli_text(&path).map_err(|e| {
            if e.kind() == std::io::ErrorKind::InvalidInput {
                ApiError::Denied {
                    principal: "presence".into(),
                    action: format!("read non-regular session file {}: {e}", path.display()),
                }
            } else {
                invalid(
                    "from-claude-session",
                    format!("failed reading {}: {e}", path.display()),
                )
            }
        })?;
        parse_claude_session_json(&raw)?
    } else {
        let resolved_pid = pid_arg
            .or(claude_pid_arg)
            .or_else(|| {
                std::env::var("CLAUDE_PID")
                    .ok()
                    .and_then(|s| s.trim().parse::<u32>().ok())
            })
            .or_else(|| {
                let ppid = std::os::unix::process::parent_id();
                if ppid > 0 {
                    eprintln!(
                        "rex-wave presence bind: no --pid or CLAUDE_PID set; using parent PID {ppid}"
                    );
                    Some(ppid)
                } else {
                    None
                }
            })
            .ok_or_else(|| {
                invalid(
                    "from-claude-session",
                    "pass a session JSON path, --pid <pid>, or set CLAUDE_PID",
                )
            })?;
        load_claude_session_file(resolved_pid)?
    };

    session.into_endpoint(allow_fork)
}

pub fn to_command_for(cmd: &Cmd, me: &Principal) -> Result<WireCommand, ApiError> {
    match cmd {
        Cmd::Post {
            room,
            text,
            re,
            after,
            labels,
            idem,
            task,
            org_id,
            needs,
            priority,
            due,
        } => {
            if task.is_none()
                && (org_id.is_some() || !needs.is_empty() || priority.is_some() || due.is_some())
            {
                return Err(invalid(
                    "task",
                    "--org-id, --needs, --priority, and --due require --task <title>",
                ));
            }
            let task_spec = match task {
                Some(title_raw) => Some(TaskSpec {
                    title: map_board_val("title", Title::parse(title_raw.clone()))?,
                    org_id: org_id
                        .as_ref()
                        .map(|raw| map_board_val("org_id", OrgId::parse(raw.clone())))
                        .transpose()?,
                    needs: needs.iter().copied().map(Seq).collect(),
                    priority: priority
                        .as_deref()
                        .map(|p| rex_wave_api::parse_enum::<Priority>("priority", p))
                        .transpose()?,
                    due_ms: due.map(UnixMs),
                }),
                None => None,
            };
            Ok(WireCommand::RoomPost(RoomPost {
                room: parse_room_ref(room)?,
                body: read_body_arg(text)?,
                re: re.map(Seq),
                after: after.map(Seq),
                labels: parse_labels(labels)?,
                task: task_spec,
                idem: parse_opt_idem(idem.as_ref())?,
                origin: Default::default(),
            }))
        }
        Cmd::Reply {
            room,
            root_seq,
            text,
            after,
            labels,
            idem,
        } => Ok(WireCommand::RoomPost(RoomPost {
            room: parse_room_ref(room)?,
            body: read_body_arg(text)?,
            re: Some(Seq(*root_seq)),
            after: after.map(Seq),
            labels: parse_labels(labels)?,
            task: None,
            idem: parse_opt_idem(idem.as_ref())?,
            origin: Default::default(),
        })),
        Cmd::Read {
            room,
            after,
            re,
            labels,
            cursor,
            limit,
        } => {
            let room_ref = parse_room_ref(room)?;
            let parsed_labels = parse_labels(labels)?;
            let parsed_cursor = cursor.as_deref().map(parse_cursor_arg).transpose()?;
            let start_seq = after.map_or(Seq::ORIGIN, Seq);
            if re.is_some() || !parsed_labels.is_empty() {
                let mut wait =
                    Wait::room_ref_filtered(room_ref, me, start_seq, re.map(Seq), parsed_labels)?;
                if after.is_none()
                    && let Some(c) = parsed_cursor
                {
                    wait.after = c.clone();
                    wait.since = None;
                    wait.cursor = Some(c);
                }
                wait.timeout_ms = Some(0);
                wait.limit = Some(limit.unwrap_or(200).clamp(1, 1000));
                Ok(WireCommand::Wait(wait))
            } else {
                Ok(WireCommand::Read(Read::room_ref(
                    room_ref,
                    me,
                    start_seq,
                    if after.is_some() { None } else { parsed_cursor },
                    *limit,
                )?))
            }
        }
        Cmd::Wait {
            room,
            since,
            cursor,
            re,
            labels,
            mentions_only: _,
            all,
            timeout,
        } => {
            let parsed_labels = parse_labels(labels)?;
            let has_filter = re.is_some() || !parsed_labels.is_empty();
            let base_cursor = cursor.as_deref().map(parse_cursor_arg).transpose()?;

            let wait = match room {
                Some(r) => {
                    let room_ref = parse_room_ref(r)?;
                    let room_id = room_ref.resolve(me)?;
                    let stream = StreamId::Room {
                        room: room_id.clone(),
                    };
                    if has_filter {
                        if *since == 0
                            && let Some(c) = base_cursor
                        {
                            Wait {
                                interest: Interest::RoomFiltered {
                                    room: room_ref.clone(),
                                    re: re.map(Seq),
                                    labels: parsed_labels,
                                },
                                after: c.clone(),
                                room: Some(room_ref),
                                since: None,
                                cursor: Some(c),
                                timeout_ms: *timeout,
                                limit: None,
                            }
                        } else {
                            let mut w = Wait::room_ref_filtered(
                                room_ref,
                                me,
                                Seq(*since),
                                re.map(Seq),
                                parsed_labels,
                            )?;
                            if let Some(c) = base_cursor {
                                let mut wire_c = c.clone();
                                wire_c.advance(&stream, Seq(*since));
                                w.after = wire_c;
                                w.cursor = Some(c);
                            }
                            w.timeout_ms = *timeout;
                            w
                        }
                    } else {
                        let mentions = !*all;
                        let mut w = Wait::room_ref(room_ref, me, Seq(*since), mentions)?;
                        if let Some(c) = base_cursor {
                            let was_unscoped = !c.from_head() && c.snapshot().is_none();
                            let base_c = if mentions {
                                ensure_cursor_from_head(c)
                            } else {
                                c
                            };
                            let mut wire_c = base_c.clone();
                            if *since > 0 {
                                wire_c.advance(&stream, Seq(*since));
                            } else if was_unscoped {
                                w.since = Some(Seq::ORIGIN);
                                if mentions && !wire_c.lists(&stream) {
                                    wire_c.advance(&stream, Seq::ORIGIN);
                                }
                            } else {
                                w.since = None;
                            }
                            w.after = wire_c;
                            w.cursor = Some(base_c);
                        }
                        w.timeout_ms = *timeout;
                        w
                    }
                }
                None => {
                    if *since > 0 {
                        return Err(invalid("since", "--since requires a target room"));
                    }
                    if has_filter {
                        return Err(invalid("room", "--re and --label require a target room"));
                    }
                    let after = match base_cursor {
                        Some(c) if !*all => ensure_cursor_from_head(c),
                        Some(c) => c,
                        None => Cursor::live(),
                    };
                    Wait {
                        timeout_ms: *timeout,
                        ..Wait::new(
                            if *all {
                                Interest::Everything
                            } else {
                                Interest::Mentions
                            },
                            after,
                        )
                    }
                }
            };
            Ok(WireCommand::Wait(wait))
        }
        Cmd::Inbox { all, limit } => Ok(WireCommand::InboxList(InboxList {
            include_done: *all,
            limit: *limit,
        })),
        Cmd::Promote {
            room,
            range,
            to,
            subject,
            topic,
            priority,
        } => {
            if to.is_empty() {
                return Err(invalid("to", "specify at least one --to <seat>"));
            }
            let recipients: Vec<SeatName> = to
                .iter()
                .map(|s| parse_seat_handle(s))
                .collect::<Result<_, _>>()?;
            let room_id = parse_room_ref(room)?.resolve(me)?;
            Ok(WireCommand::MailPromote(MailPromote {
                room: room_id,
                range: parse_seq_range(range)?,
                to: recipients,
                subject: subject.clone(),
                topic: topic.clone(),
                priority: rex_wave_api::parse_enum::<LetterPriority>("priority", priority)?,
            }))
        }
        Cmd::Call { tool, args } => {
            let parsed_args: serde_json::Value = serde_json::from_str(args)
                .map_err(|e| invalid("args", format!("invalid JSON: {e}")))?;
            let envelope = serde_json::json!({
                "cmd": tool,
                "args": parsed_args,
            });
            serde_json::from_value(envelope)
                .map_err(|e| invalid("call", format!("invalid command payload for `{tool}`: {e}")))
        }
        Cmd::Wave(wave_cmd) => wave_to_command(wave_cmd),
        Cmd::Tasks(task_cmd) => task_to_command(task_cmd, me),
        Cmd::Presence(pres_cmd) => presence_to_command(pres_cmd, me),
        Cmd::Config(cfg_cmd) => config_to_command(cfg_cmd),
        Cmd::Mail(mail_cmd) => mail_to_command(mail_cmd),
        Cmd::Daemon(_)
        | Cmd::Tui { .. }
        | Cmd::Mcp { .. }
        | Cmd::Token(_)
        | Cmd::Watch { .. }
        | Cmd::Schema { .. } => Err(invalid(
            "command",
            "handled locally rather than via single WireCommand",
        )),
    }
}

fn wave_to_command(cmd: &WaveCmd) -> Result<WireCommand, ApiError> {
    match cmd {
        WaveCmd::Start {
            slug,
            project,
            goal_file,
            goal,
            workers,
            brief_dir,
            account,
            output_dir,
            worker_outputs,
            worker_writes,
            worker_schemas,
            permission,
            workspace,
        } => {
            let slug = WaveSlug::parse(slug.clone())?;
            let project = BbProjectId::parse(project.clone())?;
            let goal_raw = read_text_source(goal.as_ref(), goal_file.as_ref(), "goal")?;
            let goal_body = Body::parse(goal_raw.trim_end_matches('\n').to_owned())?;
            let perm = rex_wave_api::parse_enum::<PermissionMode>(
                "permission",
                permission.as_deref().unwrap_or("accept-edits"),
            )?;
            let ws = parse_workspace(workspace.as_deref().unwrap_or("managed-worktree"))?;

            let mut parsed_workers = Vec::with_capacity(workers.len());
            for entry in workers {
                let role_part = entry
                    .split_once('=')
                    .map(|(r, _)| r)
                    .unwrap_or(entry.as_str());
                let brief_str = if let Some(dir) = brief_dir {
                    let candidate = dir.join(format!("{role_part}.md"));
                    if candidate.exists() {
                        read_cli_text(&candidate).map_err(|e| {
                            invalid(
                                "brief",
                                format!("failed reading {}: {e}", candidate.display()),
                            )
                        })?
                    } else {
                        goal_body.as_str().to_owned()
                    }
                } else {
                    goal_body.as_str().to_owned()
                };
                parsed_workers.push(parse_worker_spec(
                    entry,
                    brief_str,
                    perm,
                    ws.clone(),
                    account.clone(),
                )?);
            }

            for raw in worker_outputs {
                let (role, path_str) = parse_role_kv(raw, "worker-output")?;
                find_worker_mut(&mut parsed_workers, &role, "worker-output")?.output_dir =
                    Some(PathBuf::from(path_str));
            }
            for raw in worker_writes {
                let (role, path_str) = parse_role_kv(raw, "worker-writes")?;
                find_worker_mut(&mut parsed_workers, &role, "worker-writes")?
                    .writes
                    .push(PathBuf::from(path_str));
            }
            for raw in worker_schemas {
                let (role, json_str) = parse_role_kv(raw, "worker-schema")?;
                let schema: serde_json::Value = serde_json::from_str(json_str).map_err(|e| {
                    invalid(
                        "worker-schema",
                        format!("invalid JSON schema for @{role}: {e}"),
                    )
                })?;
                find_worker_mut(&mut parsed_workers, &role, "worker-schema")?.return_schema =
                    Some(schema);
            }

            let default_provider = parsed_workers
                .first()
                .and_then(|w| w.agent.as_ref().map(|a| a.provider.clone()))
                .unwrap_or_else(|| ProviderId::parse("codex").expect("valid provider"));
            let defaults = AgentSpec {
                provider: default_provider,
                model: None,
                account: account.clone(),
                reasoning: None,
                service_tier: None,
                permission: perm,
                workspace: ws,
            };

            Ok(WireCommand::WaveStart(WaveStart {
                spec: WaveSpec {
                    slug,
                    project,
                    goal: goal_body,
                    defaults,
                    output_dir: output_dir.clone(),
                    workers: parsed_workers,
                },
                idem: None,
                config_defaults: rex_wave_api::wave::WaveConfigDefaults {
                    permission: permission.is_none(),
                    workspace: workspace.is_none(),
                    ..Default::default()
                },
            }))
        }
        WaveCmd::AddWorker {
            wave,
            worker,
            brief_file,
            brief,
            account,
            output_dir,
            writes,
            return_schema,
            permission,
            workspace,
        } => {
            let wave = WaveSlug::parse(wave.clone())?;
            let perm = rex_wave_api::parse_enum::<PermissionMode>(
                "permission",
                permission.as_deref().unwrap_or("accept-edits"),
            )?;
            let ws = parse_workspace(workspace.as_deref().unwrap_or("managed-worktree"))?;
            let brief_raw = read_text_source(brief.as_ref(), brief_file.as_ref(), "brief")?;
            let mut spec = parse_worker_spec(worker, brief_raw, perm, ws, account.clone())?;
            spec.output_dir = output_dir.clone();
            spec.writes = writes.clone();
            spec.return_schema = return_schema
                .as_deref()
                .map(|raw| {
                    serde_json::from_str(raw)
                        .map_err(|e| invalid("return-schema", format!("invalid JSON schema: {e}")))
                })
                .transpose()?;
            Ok(WireCommand::WaveAddWorker(WaveAddWorker {
                wave,
                worker: spec,
                config_defaults: rex_wave_api::wave::WaveConfigDefaults {
                    permission: permission.is_none(),
                    workspace: workspace.is_none(),
                    ..Default::default()
                },
            }))
        }
        WaveCmd::Approve {
            wave,
            role,
            interaction,
            session,
        } => Ok(WireCommand::WaveResolve(WaveResolve {
            wave: WaveSlug::parse(wave.clone())?,
            role: RoleName::parse(role.clone())?,
            interaction: BbInteractionId::parse(interaction.clone())?,
            resolution: if *session {
                InteractionResolution::AllowForSession {
                    granted_permissions: None,
                }
            } else {
                InteractionResolution::AllowOnce {
                    granted_permissions: None,
                }
            },
        })),
        WaveCmd::Deny {
            wave,
            role,
            interaction,
        } => Ok(WireCommand::WaveResolve(WaveResolve {
            wave: WaveSlug::parse(wave.clone())?,
            role: RoleName::parse(role.clone())?,
            interaction: BbInteractionId::parse(interaction.clone())?,
            resolution: InteractionResolution::Deny,
        })),
        WaveCmd::Steer {
            wave,
            role,
            text,
            mode,
        } => Ok(WireCommand::WaveTell(WaveTell {
            wave: WaveSlug::parse(wave.clone())?,
            role: RoleName::parse(role.clone())?,
            body: Body::parse(text.clone())?,
            mode: rex_wave_api::parse_enum::<SteerDeliveryMode>("mode", mode)?,
        })),
        WaveCmd::Retire { wave, role, reason } => {
            Ok(WireCommand::WaveRetireWorker(WaveRetireWorker {
                wave: WaveSlug::parse(wave.clone())?,
                role: RoleName::parse(role.clone())?,
                reason: reason.clone(),
            }))
        }
        WaveCmd::Status { wave } => Ok(WireCommand::WaveView(WaveView {
            wave: WaveSlug::parse(wave.clone())?,
        })),
        WaveCmd::Finish {
            wave,
            summary,
            allow_incomplete,
        } => Ok(WireCommand::WaveFinish(WaveFinish {
            wave: WaveSlug::parse(wave.clone())?,
            outcome: WaveOutcome::Completed {
                summary: Body::parse(summary.clone())?,
            },
            allow_incomplete: *allow_incomplete,
        })),
    }
}

fn build_task_transition(
    room: &str,
    seq: u64,
    status: TaskStatus,
    flags: &TaskTransitionFlags,
) -> Result<WireCommand, ApiError> {
    Ok(WireCommand::TaskTransition(TaskTransition {
        room: parse_room_ref(room)?,
        task: Seq(seq),
        status,
        epoch: flags.epoch.map(LeaseEpoch),
        expected_rev: flags.expected_rev,
        note: flags.note.as_deref().map(read_body_arg).transpose()?,
        idem: parse_opt_idem(flags.idem.as_ref())?,
    }))
}

fn task_to_command(cmd: &TaskCmd, me: &Principal) -> Result<WireCommand, ApiError> {
    match cmd {
        TaskCmd::Add {
            first,
            second,
            board,
            lane,
            assign,
            priority,
            body,
            org_id,
            needs,
            due,
            labels,
            idem,
        } => {
            if let Some(board_raw) = board {
                if second.is_some()
                    || body.is_some()
                    || org_id.is_some()
                    || !needs.is_empty()
                    || due.is_some()
                    || !labels.is_empty()
                {
                    return Err(invalid(
                        "board",
                        "extra title, --body, --org-id, --needs, --due, and --label are only supported for room tasks (not `--board` Kanban cards)",
                    ));
                }
                let assignee = assign
                    .as_ref()
                    .map(|who| {
                        Ok::<_, ApiError>(Assign::To {
                            who: map_board_val("assignee", Assignee::parse(who.clone()))?,
                        })
                    })
                    .transpose()?;
                let lane_parsed = lane
                    .as_ref()
                    .map(|l| map_board_val("lane", LaneName::parse(l.clone())))
                    .transpose()?;
                let prio_parsed = priority
                    .as_deref()
                    .map(|p| rex_wave_api::parse_enum::<Priority>("priority", p))
                    .transpose()?;
                return Ok(WireCommand::CardUpsert(CardUpsert {
                    board: map_board_val("board", BoardId::parse(board_raw.clone()))?,
                    card: None,
                    expected: None,
                    patch: CardPatch {
                        title: Some(map_board_val("title", Title::parse(first.clone()))?),
                        lane: lane_parsed,
                        assignee,
                        priority: prio_parsed,
                        ..CardPatch::default()
                    },
                    idem: parse_opt_board_idem(idem.as_ref())?,
                }));
            }

            let title_raw = second.as_ref().ok_or_else(|| {
                invalid(
                    "title",
                    "usage: `rex-wave tasks add <room> <title>` or `rex-wave task add <title> --board <board>`",
                )
            })?;
            let room_ref = parse_room_ref(first)?;
            let title = map_board_val("title", Title::parse(title_raw.clone()))?;
            let msg_body = match body {
                Some(raw) => read_body_arg(raw)?,
                None => Body::parse(title_raw.clone())?,
            };
            Ok(WireCommand::RoomPost(RoomPost {
                room: room_ref,
                body: msg_body,
                re: None,
                after: None,
                labels: parse_labels(labels)?,
                task: Some(TaskSpec {
                    title,
                    org_id: org_id
                        .as_ref()
                        .map(|raw| map_board_val("org_id", OrgId::parse(raw.clone())))
                        .transpose()?,
                    needs: needs.iter().copied().map(Seq).collect(),
                    priority: priority
                        .as_deref()
                        .map(|p| rex_wave_api::parse_enum::<Priority>("priority", p))
                        .transpose()?,
                    due_ms: due.map(UnixMs),
                }),
                idem: parse_opt_idem(idem.as_ref())?,
                origin: Default::default(),
            }))
        }
        TaskCmd::Move {
            board,
            no,
            lane,
            expected,
        } => Ok(WireCommand::CardUpsert(CardUpsert {
            board: map_board_val("board", BoardId::parse(board.clone()))?,
            card: Some(CardNo(*no)),
            expected: expected.map(rex_wave_api::board::CardRevision),
            patch: CardPatch {
                lane: Some(map_board_val("lane", LaneName::parse(lane.clone()))?),
                ..CardPatch::default()
            },
            idem: None,
        })),
        TaskCmd::List {
            target,
            board_flag,
            lane,
            assign,
            status,
            ready,
            mine,
            holder,
            label,
            limit,
        } => {
            if board_flag.is_none()
                && let Some(room_raw) = target
                && is_room_syntax(room_raw)
            {
                let status_val = status
                    .as_deref()
                    .map(|s| rex_wave_api::parse_enum::<TaskStatus>("status", s))
                    .transpose()?;
                let holder_val = if *mine {
                    Some(me.clone())
                } else if let Some(h) = holder {
                    Some(parse_principal_ref(h)?)
                } else {
                    None
                };
                let label_val = label
                    .as_ref()
                    .map(|l| Label::parse(l.clone()))
                    .transpose()?;
                let filter = if status_val.is_some()
                    || *ready
                    || holder_val.is_some()
                    || label_val.is_some()
                {
                    Some(TaskFilter {
                        status: status_val,
                        ready_only: *ready,
                        holder: holder_val,
                        label: label_val,
                    })
                } else {
                    None
                };
                return Ok(WireCommand::RoomTasks(RoomTasks {
                    room: parse_room_ref(room_raw)?,
                    filter,
                    limit: *limit,
                }));
            }

            if limit.is_some() {
                return Err(invalid(
                    "--limit",
                    "only supported for room task lists (board views return all cards)",
                ));
            }
            if status.is_some() || *ready || *mine || holder.is_some() {
                return Err(invalid(
                    "board",
                    "--status, --ready, --mine, and --holder are only supported for room task lists (pass `#room` instead of a board)",
                ));
            }
            let chosen_board = match target.as_ref().or(board_flag.as_ref()) {
                Some(b) => map_board_val("board", BoardId::parse(b.clone()))?,
                None => match me {
                    Principal::Operator { seat } | Principal::Seat { seat } => {
                        rex_wave_api::board::seat_board(seat)
                    }
                    _ => map_board_val("board", BoardId::parse("seat:owner"))?,
                },
            };
            let filter = if lane.is_some() || assign.is_some() || label.is_some() {
                Some(BoardFilter {
                    assignee: assign
                        .as_ref()
                        .map(|a| map_board_val("assignee", Assignee::parse(a.clone())))
                        .transpose()?,
                    label: label.clone(),
                    lane: lane
                        .as_ref()
                        .map(|l| map_board_val("lane", LaneName::parse(l.clone())))
                        .transpose()?,
                })
            } else {
                None
            };
            Ok(WireCommand::BoardView(BoardView {
                board: chosen_board,
                filter,
            }))
        }
        TaskCmd::Show { room, .. } => Ok(WireCommand::RoomTasks(RoomTasks {
            room: parse_room_ref(room)?,
            filter: None,
            limit: None,
        })),
        TaskCmd::Claim {
            room,
            seq,
            ttl,
            ttl_ms,
            expected_rev,
            force,
            idem,
        } => Ok(WireCommand::TaskClaim(TaskClaim {
            room: parse_room_ref(room)?,
            task: Seq(*seq),
            ttl_ms: resolve_ttl_ms(ttl.as_ref(), *ttl_ms)?,
            expected_rev: *expected_rev,
            force: *force,
            idem: parse_opt_idem(idem.as_ref())?,
        })),
        TaskCmd::Heartbeat {
            room,
            seq,
            epoch,
            ttl,
            ttl_ms,
        } => Ok(WireCommand::TaskHeartbeat(TaskHeartbeat {
            room: parse_room_ref(room)?,
            task: Seq(*seq),
            epoch: LeaseEpoch(*epoch),
            ttl_ms: resolve_ttl_ms(ttl.as_ref(), *ttl_ms)?,
        })),
        TaskCmd::Transition {
            room,
            seq,
            status,
            flags,
        } => build_task_transition(
            room,
            *seq,
            rex_wave_api::parse_enum::<TaskStatus>("status", status)?,
            flags,
        ),
        TaskCmd::Done { target, no, flags } => {
            if is_room_syntax(target) {
                build_task_transition(target, *no, TaskStatus::Done, flags)
            } else {
                if flags.epoch.is_some() || flags.note.is_some() {
                    return Err(invalid(
                        "board",
                        "--epoch and --note are only supported for room tasks (not Kanban boards)",
                    ));
                }
                let card_no = u32::try_from(*no)
                    .map_err(|_| invalid("card", "kanban card number out of u32 range"))?;
                Ok(WireCommand::CardUpsert(CardUpsert {
                    board: map_board_val("board", BoardId::parse(target.clone()))?,
                    card: Some(CardNo(card_no)),
                    expected: flags.expected_rev.map(rex_wave_api::board::CardRevision),
                    patch: CardPatch {
                        lane: Some(map_board_val("lane", LaneName::parse("done"))?),
                        ..CardPatch::default()
                    },
                    idem: parse_opt_board_idem(flags.idem.as_ref())?,
                }))
            }
        }
        TaskCmd::Block { room, seq, flags } => {
            build_task_transition(room, *seq, TaskStatus::Blocked, flags)
        }
        TaskCmd::Review { room, seq, flags } => {
            build_task_transition(room, *seq, TaskStatus::Review, flags)
        }
        TaskCmd::Release { room, seq, flags } => {
            build_task_transition(room, *seq, TaskStatus::Open, flags)
        }
        TaskCmd::Update {
            room,
            seq,
            expected_rev,
            title,
            needs_add,
            needs_rm,
            priority,
            due,
            clear_due,
            idem,
        } => Ok(WireCommand::TaskUpdate(TaskUpdate {
            room: parse_room_ref(room)?,
            task: Seq(*seq),
            expected_rev: *expected_rev,
            title: title
                .as_ref()
                .map(|t| map_board_val("title", Title::parse(t.clone())))
                .transpose()?,
            needs_add: needs_add.iter().copied().map(Seq).collect(),
            needs_remove: needs_rm.iter().copied().map(Seq).collect(),
            priority: priority
                .as_deref()
                .map(|p| rex_wave_api::parse_enum::<Priority>("priority", p))
                .transpose()?,
            due_ms: due.map(UnixMs),
            clear_due: *clear_due,
            idem: parse_opt_idem(idem.as_ref())?,
        })),
        TaskCmd::Label {
            room,
            seq,
            add,
            remove,
            idem,
        } => {
            if add.is_empty() && remove.is_empty() {
                return Err(invalid(
                    "label",
                    "provide at least one --add <k=v> or --rm <k=v>",
                ));
            }
            Ok(WireCommand::RoomLabel(RoomLabel {
                room: parse_room_ref(room)?,
                seq: Seq(*seq),
                add: parse_labels(add)?,
                remove: parse_labels(remove)?,
                idem: parse_opt_idem(idem.as_ref())?,
            }))
        }
        TaskCmd::OrgSync { .. } => Err(invalid(
            "tasks org-sync",
            "handled locally via two-way org reconciler",
        )),
        TaskCmd::Archive { board, no } => Ok(WireCommand::CardArchive(CardArchive {
            board: map_board_val("board", BoardId::parse(board.clone()))?,
            card: CardNo(*no),
            expected: None,
        })),
    }
}

fn presence_to_command(cmd: &PresenceCmd, me: &Principal) -> Result<WireCommand, ApiError> {
    match cmd {
        PresenceCmd::Claim {
            seat,
            status,
            role,
            projects,
            aliases,
            home_room,
            mail_horizon,
            work_class,
            avatar,
            home_dir,
            start_cmd,
            resume_cmd,
            rex_target,
            replace,
            idem,
        } => Ok(WireCommand::PresenceClaim(PresenceClaim {
            seat: parse_seat_handle(seat)?,
            status: status
                .as_deref()
                .map(|s| {
                    rex_wave_api::parse_enum::<rex_wave_api::presence::SeatStatus>("status", s)
                })
                .transpose()?,
            role: role.clone(),
            projects: projects.clone(),
            aliases: aliases
                .iter()
                .map(|a| parse_seat_handle(a))
                .collect::<Result<_, _>>()?,
            home_room: home_room
                .as_deref()
                .map(|r| Ok::<_, ApiError>(parse_room_ref(r)?.resolve(me)?))
                .transpose()?,
            mail_horizon_at: mail_horizon.map(UnixMs),
            work_class: work_class
                .as_deref()
                .map(|wc| rex_wave_api::parse_enum::<WorkClass>("work_class", wc))
                .transpose()?,
            avatar: avatar.clone(),
            home_dir: home_dir.clone(),
            start_cmd: start_cmd.clone(),
            resume_cmd: resume_cmd.clone(),
            rex_target: rex_target.clone(),
            verified_how: Some(VerificationKind::SelfWord),
            replace: replace.as_deref().map(parse_seat_handle).transpose()?,
            idem: parse_opt_idem(idem.as_ref())?,
        })),
        PresenceCmd::SetStatus {
            seat,
            status,
            reason,
        } => Ok(WireCommand::PresenceSetStatus(PresenceSetStatus {
            seat: parse_seat_handle(seat)?,
            status: rex_wave_api::parse_enum::<rex_wave_api::presence::SeatStatus>(
                "status", status,
            )?,
            verified_how: Some(VerificationKind::SelfWord),
            reason: reason.clone(),
        })),
        PresenceCmd::Bind {
            seat,
            incarnation,
            machine_id,
            lane,
            from_claude_session,
            claude_pid,
            bb_thread,
            t3_thread,
            self_watcher,
            thread,
            pid,
            operator_toast,
            ttl,
            ttl_ms,
            takeover,
            allow_fork,
            require_canary,
            mail_horizon,
            idem,
        } => {
            let mut chosen: Vec<(TransportEndpoint, LivenessMode)> = Vec::new();
            if let Some(session_path) = from_claude_session {
                let ep =
                    load_claude_session_endpoint(session_path, *pid, *claude_pid, *allow_fork)?;
                chosen.push((ep, LivenessMode::ProcessAndLease));
            }
            if let Some(tid) = bb_thread {
                chosen.push((
                    TransportEndpoint::BbThread {
                        thread_id: BbThreadId::parse(tid.clone())?,
                    },
                    LivenessMode::LeaseOnly,
                ));
            }
            if let Some(tid) = t3_thread {
                chosen.push((
                    TransportEndpoint::T3Thread {
                        thread_id: T3ThreadId::parse(tid.clone())?,
                    },
                    LivenessMode::ProcessAndLease,
                ));
            }
            if let Some(harness) = self_watcher {
                chosen.push((
                    TransportEndpoint::SelfWatcher {
                        harness: harness.clone(),
                        thread_id: thread.clone(),
                        pid: *pid,
                        proc_start: None,
                    },
                    LivenessMode::LeaseOnly,
                ));
            }
            if let Some(command) = operator_toast {
                chosen.push((
                    TransportEndpoint::OperatorToast {
                        command: command.clone(),
                    },
                    LivenessMode::LeaseOnly,
                ));
            }
            if chosen.len() != 1 {
                return Err(invalid(
                    "endpoint",
                    "specify exactly one of --from-claude-session, --bb-thread, --t3-thread, --self-watcher, or --operator-toast",
                ));
            }
            let (endpoint, liveness) = chosen.remove(0);
            Ok(WireCommand::PresenceBind(PresenceBind {
                seat: resolve_seat_arg(seat.as_ref(), me)?,
                incarnation_id: incarnation
                    .as_ref()
                    .map(|raw| IncarnationId::parse(raw.clone()))
                    .transpose()?,
                machine_id: machine_id.clone(),
                lane: lane.clone(),
                endpoint,
                liveness,
                ttl_ms: resolve_ttl_ms(ttl.as_ref(), *ttl_ms)?,
                takeover: *takeover,
                allow_fork: *allow_fork,
                require_canary: *require_canary,
                mail_horizon_at: mail_horizon.map(UnixMs),
                idem: parse_opt_idem(idem.as_ref())?,
            }))
        }
        PresenceCmd::ConfirmCanary {
            seat,
            incarnation,
            canary,
        } => Ok(WireCommand::PresenceConfirmCanary(PresenceConfirmCanary {
            seat: resolve_seat_arg(seat.as_ref(), me)?,
            incarnation_id: IncarnationId::parse(incarnation.clone())?,
            token: canary.clone(),
        })),
        PresenceCmd::Hold { .. } => Err(invalid(
            "presence hold",
            "handled interactively via long-lived UDS session",
        )),
        PresenceCmd::SeedInterchange { .. } => Err(invalid(
            "presence seed-interchange",
            "handled locally via client batch command",
        )),
        PresenceCmd::ExportManifest { .. } => Err(invalid(
            "presence export-manifest",
            "handled locally via client export command",
        )),
        PresenceCmd::ImportManifest { .. } => Err(invalid(
            "presence import-manifest",
            "handled locally via client import command",
        )),
        PresenceCmd::Heartbeat {
            seat,
            incarnation,
            ttl,
            ttl_ms,
        } => Ok(WireCommand::PresenceHeartbeat(PresenceHeartbeat {
            seat: resolve_seat_arg(seat.as_ref(), me)?,
            incarnation_id: IncarnationId::parse(incarnation.clone())?,
            ttl_ms: resolve_ttl_ms(ttl.as_ref(), *ttl_ms)?,
        })),
        PresenceCmd::Unbind {
            seat,
            incarnation,
            reason,
        } => Ok(WireCommand::PresenceUnbind(PresenceUnbind {
            seat: resolve_seat_arg(seat.as_ref(), me)?,
            incarnation_id: IncarnationId::parse(incarnation.clone())?,
            expected_epoch: None,
            reason: reason.clone(),
        })),
        PresenceCmd::List {
            project,
            live_only,
            include_retired,
        } => Ok(WireCommand::PresenceList(PresenceList {
            project: project.clone(),
            live_only: *live_only,
            include_retired: *include_retired,
        })),
        PresenceCmd::Resolve { query, lane } => Ok(WireCommand::PresenceResolve(PresenceResolve {
            query: query.clone(),
            lane: lane.clone(),
        })),
    }
}

fn config_to_command(cmd: &ConfigCmd) -> Result<WireCommand, ApiError> {
    match cmd {
        ConfigCmd::Show => Ok(WireCommand::ConfigShow(ConfigShow {})),
        ConfigCmd::Get { key } => Ok(WireCommand::ConfigGet(ConfigGet { key: key.clone() })),
        ConfigCmd::Set { key, value, idem } => Ok(WireCommand::ConfigSet(ConfigSet {
            key: key.clone(),
            value: Some(value.clone()),
            idem: parse_opt_idem(idem.as_ref())?,
        })),
        ConfigCmd::Unset { key, idem } => Ok(WireCommand::ConfigSet(ConfigSet {
            key: key.clone(),
            value: None,
            idem: parse_opt_idem(idem.as_ref())?,
        })),
    }
}

fn mail_to_command(cmd: &MailCmd) -> Result<WireCommand, ApiError> {
    match cmd {
        MailCmd::Send {
            to,
            cc,
            subject,
            body,
            body_file,
            from,
            priority,
            in_reply_to,
            topic,
            refs,
            wait_export,
            idem,
        } => {
            if to.is_empty() && cc.is_empty() {
                return Err(invalid("to", "specify at least one --to or --cc <seat>"));
            }
            let parsed_to: Vec<SeatName> = to
                .iter()
                .map(|s| parse_seat_handle(s))
                .collect::<Result<_, _>>()?;
            let parsed_cc: Vec<SeatName> = cc
                .iter()
                .map(|s| parse_seat_handle(s))
                .collect::<Result<_, _>>()?;
            let parsed_from = from.as_deref().map(parse_seat_handle).transpose()?;
            let body_text = read_mail_body_source(body.as_ref(), body_file.as_ref())?;
            Ok(WireCommand::MailSend(MailSend {
                to: parsed_to,
                cc: parsed_cc,
                subject: subject.clone(),
                body: body_text,
                from: parsed_from,
                priority: rex_wave_api::parse_enum::<LetterPriority>("priority", priority)?,
                topic: topic.clone(),
                in_reply_to: in_reply_to.clone(),
                refs: refs.clone(),
                wait_export: *wait_export,
                idem: parse_opt_idem(idem.as_ref())?,
            }))
        }
        MailCmd::Check { seat, all, limit } => Ok(WireCommand::MailCheck(MailCheck {
            seat: seat.as_deref().map(parse_seat_handle).transpose()?,
            include_all: *all,
            limit: *limit,
        })),
        MailCmd::Read { sha256, offset } => Ok(WireCommand::MailRead(MailRead {
            sha256: Sha256Hex::parse(sha256.trim().to_ascii_lowercase())?,
            offset: *offset,
        })),
        MailCmd::Ack {
            target,
            seat,
            sha256,
            note,
        } => {
            let trimmed = target.trim();
            if trimmed.is_empty() {
                return Err(invalid("target", "target sha256 or path must not be empty"));
            }
            let explicit_sha = sha256
                .as_deref()
                .map(|raw| Sha256Hex::parse(raw.trim().to_ascii_lowercase()))
                .transpose()?;
            let parsed_seat = seat.as_deref().map(parse_seat_handle).transpose()?;
            Ok(WireCommand::MailAck(MailAck::from_target_parts(
                Some(trimmed),
                None,
                explicit_sha,
                parsed_seat,
                note.clone(),
            )))
        }
        MailCmd::Search { query, seat, limit } => Ok(WireCommand::MailSearch(MailSearch {
            query: query.clone(),
            seat: seat.as_deref().map(parse_seat_handle).transpose()?,
            limit: *limit,
        })),
        MailCmd::Reconcile => Ok(WireCommand::MailReconcile(MailReconcile {})),
        MailCmd::Rebuild { .. }
        | MailCmd::MigrateVerify { .. }
        | MailCmd::Shadow { .. }
        | MailCmd::Score { .. } => Err(invalid(
            "mail",
            "handled locally rather than via single WireCommand",
        )),
    }
}

pub fn parse_watch_target(
    target: &str,
    since: u64,
    me: &Principal,
) -> Result<(Interest, Cursor), ApiError> {
    match target {
        "inbox" => Ok((Interest::MyInbox, Cursor::live())),
        "sidebar" => Ok((Interest::Sidebar, Cursor::live())),
        "everything" => Ok((Interest::Everything, Cursor::live())),
        "config" => Ok((
            Interest::Streams {
                streams: vec![StreamId::Config],
            },
            Cursor::default().with(StreamId::Config, Seq(since)),
        )),
        other => {
            if let Some(rest) = other.strip_prefix("agent:") {
                let (w, r) = rest
                    .split_once('/')
                    .ok_or_else(|| invalid("watch", "expected agent:<wave>/<role>"))?;
                return Ok((
                    Interest::Agent {
                        wave: WaveSlug::parse(w)?,
                        role: RoleName::parse(r)?,
                    },
                    Cursor::live(),
                ));
            }
            let room_ref = parse_room_ref(other)?;
            let room_id = room_ref.resolve(me)?;
            let cursor = Cursor::default().with(StreamId::Room { room: room_id }, Seq(since));
            Ok((Interest::Room { room: room_ref }, cursor))
        }
    }
}

fn parse_worker_ref(raw: &str) -> Result<(WaveSlug, RoleName), ApiError> {
    let trimmed = raw.strip_prefix('@').unwrap_or(raw);
    let (w, r) = trimmed
        .split_once('/')
        .ok_or_else(|| invalid("worker", "expected <wave>/<role>"))?;
    Ok((WaveSlug::parse(w)?, RoleName::parse(r)?))
}

pub fn extract_token_target(args: &TokenArgs) -> Result<TokenTarget, ApiError> {
    match (&args.seat, &args.worker, &args.sub) {
        (Some(s), None, None) => Ok(TokenTarget::Seat(parse_seat_handle(s)?)),
        (None, Some(w), None) => {
            let (wave, role) = parse_worker_ref(w)?;
            Ok(TokenTarget::Worker {
                wave,
                role,
                thread_id: args.thread.clone(),
            })
        }
        (
            _,
            _,
            Some(TokenSubcmd::Mint {
                seat_flag,
                worker_flag,
                thread,
                seat,
            }),
        ) => {
            if let Some(w) = worker_flag.as_deref().or(args.worker.as_deref()) {
                let (wave, role) = parse_worker_ref(w)?;
                return Ok(TokenTarget::Worker {
                    wave,
                    role,
                    thread_id: thread.clone().or_else(|| args.thread.clone()),
                });
            }
            let raw = seat_flag
                .as_deref()
                .or(seat.as_deref())
                .or(args.seat.as_deref())
                .ok_or_else(|| {
                    invalid(
                        "seat",
                        "provide --seat <seat>, --worker <wave>/<role>, or `token mint <seat>`",
                    )
                })?;
            Ok(TokenTarget::Seat(parse_seat_handle(raw)?))
        }
        _ => Err(invalid(
            "seat",
            "provide `--seat <seat>`, `--worker <wave>/<role>`, or `token mint <seat>`",
        )),
    }
}
