pub mod args;
pub mod auth;
pub mod format;
pub mod mail;
pub mod org_sync;
pub mod parse;
pub mod presence;

use args::{Cli, Cmd, MailCmd, PresenceCmd, TaskCmd, TokenTarget};
use auth::{connect_cli, connect_or_autostart_tui};
use format::{
    CliError, EXIT_TIMEOUT, format_envelope_line, format_task_line, print_error, print_reply,
};
use mail::{
    execute_mail_migrate_verify, execute_mail_rebuild, execute_mail_score, execute_mail_shadow,
};
use org_sync::execute_tasks_org_sync;
use parse::{extract_token_target, parse_watch_target, to_command_for};
use presence::{
    execute_presence_export_manifest, execute_presence_hold, execute_presence_import_manifest,
    execute_presence_seed_interchange,
};
use rex_wave::{daemon, parse_room_ref};
use rex_wave_api::{read::Wait, room::RoomTasks, *};
use rex_wave_mcp::McpServer;
use rex_wave_transport::{Credential, Endpoint, RemoteClient};
use std::io::IsTerminal as _;
use std::process::ExitCode;

async fn execute_task_show<C: Client>(
    client: &C,
    room: &str,
    seq: u64,
    as_json: bool,
) -> Result<ExitCode, CliError> {
    let room_ref = parse_room_ref(room)?;
    let room_id = room_ref.resolve(client.me())?;
    let list = client
        .call(RoomTasks {
            room: room_ref,
            filter: None,
            limit: None,
        })
        .await?;
    let task = list
        .tasks
        .into_iter()
        .find(|t| t.seq == Seq(seq))
        .ok_or_else(|| ApiError::NotFound {
            what: format!("task #{seq} in {room}"),
        })?;

    let mut wait = Wait::room_filtered(room_id, Seq::ORIGIN, Some(Seq(seq)), Vec::new());
    wait.timeout_ms = Some(0);
    let replies = client.call(wait).await?.entries;

    if as_json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "task": task,
                "entries": replies,
            }))
            .expect("task show json")
        );
    } else {
        println!("{}", format_task_line(&task).trim_start());
        for env in &replies {
            println!("  {}", format_envelope_line(env));
        }
    }
    Ok(ExitCode::SUCCESS)
}

pub async fn execute_remote<C: Client>(
    client: &C,
    cmd: &Cmd,
    as_json: bool,
) -> Result<ExitCode, CliError> {
    if let Cmd::Tasks(TaskCmd::Show { room, seq }) = cmd {
        return execute_task_show(client, room, *seq, as_json).await;
    }
    if let Cmd::Tasks(TaskCmd::OrgSync {
        room,
        file,
        once: _,
        watch,
        interval_ms,
        conflict_sidecar,
    }) = cmd
    {
        return execute_tasks_org_sync(
            client,
            room,
            file,
            *watch,
            *interval_ms,
            *conflict_sidecar,
            as_json,
        )
        .await;
    }

    let wire = to_command_for(cmd, client.me())?;
    let read_user_cursor = match &wire {
        WireCommand::Wait(w) => w.cursor.clone(),
        _ => None,
    };
    let mut reply = client.call_wire(wire).await?;

    if let Cmd::Read { limit, .. } = cmd
        && let WireReply::Wait(mut page) = reply
    {
        page.timed_out = false;
        let cap = limit.unwrap_or(200).clamp(1, 1000) as usize;
        if page.entries.len() > cap {
            let total_count = page.total_count.max(page.entries.len());
            page.entries.truncate(cap);
            let mut retained = read_user_cursor.unwrap_or_default();
            for env in &page.entries {
                retained.advance(&env.stream, env.seq);
            }
            page.cursor = retained;
            page.total_count = total_count;
            page.truncated = true;
        }
        reply = WireReply::Read(page);
    }

    let timed_out = matches!(cmd, Cmd::Wait { .. })
        && matches!(&reply, WireReply::Wait(p) if p.timed_out && p.entries.is_empty());

    print_reply(&reply, as_json);
    if timed_out {
        Ok(ExitCode::from(EXIT_TIMEOUT))
    } else {
        Ok(ExitCode::SUCCESS)
    }
}

pub async fn run_cli(cli: Cli) -> ExitCode {
    let sock_path = daemon::resolve_socket_path(cli.socket.as_deref());
    let as_json = cli.json;
    let is_mail_cmd = matches!(cli.cmd, Cmd::Mail(_));
    match dispatch_inner(cli, &sock_path).await {
        Ok(code) => code,
        Err(err) => {
            print_error(&err, as_json);
            err.exit_code(is_mail_cmd)
        }
    }
}

async fn dispatch_inner(cli: Cli, sock_path: &std::path::Path) -> Result<ExitCode, CliError> {
    let tok = cli.token.as_deref();
    match cli.cmd {
        Cmd::Daemon(args) => {
            let is_detached = args.detached;
            let bb = daemon::sanitize_persisted_url(&args.bb_url);
            let runner = daemon::resolve_runner_mode(&args);
            let http_str = args.http.map(|a| format!(", http={a}")).unwrap_or_default();
            eprintln!(
                "rex-wave daemon: starting (operator={}, runner={runner:?}, socket={}, bb={bb}{http_str})",
                args.operator,
                sock_path.display(),
            );
            match daemon::run_classified(args, cli.socket).await {
                Ok(()) => {
                    eprintln!("rex-wave daemon: stopped");
                    Ok(ExitCode::SUCCESS)
                }
                Err(daemon::DaemonRunError::LockContended(msg)) if is_detached => {
                    eprintln!("rex-wave daemon: {msg}");
                    Ok(ExitCode::from(daemon::EXIT_DAEMON_LOCK_CONTENDED))
                }
                Err(err) => Err(CliError::Msg(err.to_string())),
            }
        }
        Cmd::Tui {
            self_test: true,
            no_autostart: _,
        } => rex_wave_tui::demo::run_self_test_demo()
            .await
            .map(|_| ExitCode::SUCCESS)
            .map_err(|e| CliError::Msg(e.to_string())),
        Cmd::Tui {
            self_test: false,
            no_autostart,
        } => {
            let client =
                connect_or_autostart_tui(sock_path, cli.socket.as_deref(), tok, no_autostart)
                    .await?;
            if !std::io::stdin().is_terminal() || !std::io::stdout().is_terminal() {
                return Err(CliError::Msg(
                    "rex-wave tui requires an interactive terminal (stdin and stdout must be a TTY)"
                        .to_owned(),
                ));
            }
            let connection = client.watch_connection();
            rex_wave_tui::run_with_connection(client, connection)
                .await
                .map(|()| ExitCode::SUCCESS)
                .map_err(|e| CliError::Msg(e.to_string()))
        }
        Cmd::Mcp { stdio: _, http } => {
            let token = tok
                .map(str::trim)
                .filter(|t| !t.is_empty())
                .ok_or_else(|| {
                    CliError::Msg("mcp requires --token <tok> or REX_WAVE_TOKEN".to_owned())
                })?
                .to_owned();
            let endpoint = Endpoint::Unix(sock_path.to_path_buf());
            let client = RemoteClient::connect(
                endpoint,
                Credential::Token {
                    token: token.clone(),
                },
                "mcp",
            )
            .await?;
            let server = McpServer::new(client);
            let res = match http {
                Some(addr) => server.with_http_token(token).serve_http(addr).await,
                None => server.serve_stdio().await,
            };
            res.map(|()| ExitCode::SUCCESS)
                .map_err(|e| CliError::Msg(e.to_string()))
        }
        Cmd::Token(token_args) => match extract_token_target(&token_args)? {
            TokenTarget::Seat(seat) => {
                let tok = daemon::mint_seat_token(sock_path, &seat)
                    .map_err(|e| CliError::Msg(format!("mint token: {e}")))?;
                if cli.json {
                    println!(
                        "{}",
                        serde_json::json!({ "seat": seat.as_str(), "token": tok })
                    );
                } else {
                    println!("{tok}");
                }
                Ok(ExitCode::SUCCESS)
            }
            TokenTarget::Worker {
                wave,
                role,
                thread_id,
            } => {
                let tok = daemon::mint_worker_token(sock_path, &wave, &role, thread_id.as_deref())
                    .map_err(|e| CliError::Msg(format!("mint worker token: {e}")))?;
                if cli.json {
                    println!(
                        "{}",
                        serde_json::json!({
                            "wave": wave.as_str(),
                            "role": role.as_str(),
                            "thread_id": thread_id,
                            "token": tok,
                        })
                    );
                } else {
                    println!("{tok}");
                }
                Ok(ExitCode::SUCCESS)
            }
        },
        Cmd::Mail(MailCmd::Rebuild { from, journal }) => {
            execute_mail_rebuild(&from, &journal, cli.json)
        }
        Cmd::Mail(MailCmd::MigrateVerify {
            interchange,
            work_dir,
        }) => execute_mail_migrate_verify(&interchange, work_dir.as_deref(), cli.json),
        Cmd::Mail(MailCmd::Shadow {
            interchange,
            out,
            once: _,
            watch,
            interval_ms,
            offline,
            shadow_read_only: _,
        }) => {
            execute_mail_shadow(
                &interchange,
                &out,
                watch,
                interval_ms,
                offline,
                sock_path,
                tok,
                cli.json,
            )
            .await
        }
        Cmd::Mail(MailCmd::Score {
            shadow,
            acks,
            fixtures,
            mailwatch_seen,
        }) => execute_mail_score(
            &shadow,
            &acks,
            fixtures.as_deref(),
            &mailwatch_seen,
            cli.json,
        ),
        mail_remote @ Cmd::Mail(_) => {
            let client = connect_cli(sock_path, tok, "cli-mail").await?;
            execute_remote(&client, &mail_remote, cli.json)
                .await
                .map_err(|err| match err {
                    CliError::Api(ApiError::Conflict { detail, .. }) => CliError::Refused(detail),
                    other => other,
                })
        }
        Cmd::Schema { bb } => {
            let out = if bb {
                rex_wave_bb::bb_tool_catalog()
            } else {
                rex_wave_api::tool_catalog()
            };
            println!(
                "{}",
                serde_json::to_string_pretty(&out).expect("schema json")
            );
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Watch { target, since } => {
            let client = connect_cli(sock_path, tok, "cli-watch").await?;
            let (interest, cursor) = parse_watch_target(&target, since, client.me())?;
            let mut stream = client.watch(interest, cursor).await?;
            loop {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => return Ok(ExitCode::SUCCESS),
                    item = std::future::poll_fn(|cx| stream.as_mut().poll_next(cx)) => match item {
                        Some(Ok(frame)) => {
                            println!("{}", serde_json::to_string(&frame).expect("frame json"));
                        }
                        Some(Err(e)) => return Err(CliError::Api(e)),
                        None => return Ok(ExitCode::SUCCESS),
                    }
                }
            }
        }
        Cmd::Presence(PresenceCmd::Hold {
            seat,
            machine_id,
            lane,
            incarnation,
            takeover,
            mail_horizon,
            client: client_name,
        }) => {
            let client = connect_cli(sock_path, tok, &client_name).await?;
            execute_presence_hold(
                &client,
                seat.as_ref(),
                machine_id.as_ref(),
                lane.as_ref(),
                incarnation.as_ref(),
                takeover,
                mail_horizon,
                &client_name,
                cli.json,
            )
            .await
        }
        Cmd::Presence(PresenceCmd::SeedInterchange {
            interchange,
            seats_tsv,
            dry_run,
        }) => {
            execute_presence_seed_interchange(
                &interchange,
                seats_tsv.as_deref(),
                dry_run,
                sock_path,
                tok,
                cli.json,
            )
            .await
        }
        Cmd::Presence(PresenceCmd::ExportManifest {
            path,
            include_retired,
        }) => {
            execute_presence_export_manifest(&path, include_retired, sock_path, tok, cli.json).await
        }
        Cmd::Presence(PresenceCmd::ImportManifest { path, dry_run }) => {
            execute_presence_import_manifest(&path, dry_run, sock_path, tok, cli.json).await
        }
        other => {
            let client = connect_cli(sock_path, tok, "cli").await?;
            execute_remote(&client, &other, cli.json).await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    use rex_wave_api::{
        board::CardNo,
        room::{RoomTasks, TaskFilter, TaskStatus, TaskTransition},
        wave::{InteractionResolution, SteerDeliveryMode, WaveFinish, WaveResolve, WaveTell},
    };
    use rex_wave_transport::Authenticator;
    use rex_wave_tui::demo::DemoClient;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;

    fn parse_cli(args: &[&str]) -> Cli {
        Cli::try_parse_from(args).expect("valid CLI args")
    }

    fn to_command(cmd: &Cmd) -> Result<WireCommand, ApiError> {
        let default_me = Principal::Operator {
            seat: SeatName::parse("owner").expect("valid seat"),
        };
        to_command_for(cmd, &default_me)
    }

    #[test]
    fn cli_parses_every_architecture_verb_into_exact_wire_command() {
        let dir = tempfile::tempdir().unwrap();
        let tmp = dir.path().join("goal.md");
        std::fs::write(&tmp, "Ship OAuth refresh token rotation").unwrap();

        let wave_cli = parse_cli(&[
            "rex-wave",
            "wave",
            "start",
            "auth-v2",
            "--project",
            "p_123",
            "--goal-file",
            tmp.to_str().unwrap(),
            "--worker",
            "author-jwt=codex/gpt-6.1-sol",
            "--worker",
            "verifier=claude-code/claude-opus-5-5",
            "--worker",
            "migrator=pi/openrouter/~anthropic/claude-sonnet-latest",
        ]);
        let WireCommand::WaveStart(ws) = to_command(&wave_cli.cmd).unwrap() else {
            panic!("expected WaveStart");
        };
        assert_eq!(ws.spec.slug.as_str(), "auth-v2");
        assert_eq!(ws.spec.project.as_str(), "p_123");
        assert_eq!(ws.spec.workers.len(), 3);
        assert_eq!(
            ws.spec.workers[2].agent.as_ref().unwrap().provider.as_str(),
            "pi"
        );
        assert_eq!(
            ws.spec.workers[2]
                .agent
                .as_ref()
                .unwrap()
                .model
                .as_ref()
                .unwrap()
                .as_str(),
            "openrouter/~anthropic/claude-sonnet-latest"
        );

        let add_cli = parse_cli(&[
            "rex-wave",
            "wave",
            "add-worker",
            "auth-v2",
            "auditor=codex/gpt-6.1-sol",
            "--brief",
            "Audit JWT claims",
        ]);
        assert!(matches!(
            to_command(&add_cli.cmd).unwrap(),
            WireCommand::WaveAddWorker(_)
        ));

        let approve_cli = parse_cli(&[
            "rex-wave", "wave", "approve", "auth-v2", "migrator", "int_8f2",
        ]);
        assert!(matches!(
            to_command(&approve_cli.cmd).unwrap(),
            WireCommand::WaveResolve(WaveResolve {
                resolution: InteractionResolution::AllowOnce { .. },
                ..
            })
        ));

        let deny_cli = parse_cli(&["rex-wave", "wave", "deny", "auth-v2", "migrator", "int_8f2"]);
        assert!(matches!(
            to_command(&deny_cli.cmd).unwrap(),
            WireCommand::WaveResolve(WaveResolve {
                resolution: InteractionResolution::Deny,
                ..
            })
        ));

        let steer_cli = parse_cli(&[
            "rex-wave",
            "wave",
            "steer",
            "auth-v2",
            "migrator",
            "pause writes",
            "--mode",
            "steer-if-active",
        ]);
        assert!(matches!(
            to_command(&steer_cli.cmd).unwrap(),
            WireCommand::WaveTell(WaveTell {
                mode: SteerDeliveryMode::SteerIfActive,
                ..
            })
        ));

        let retire_cli = parse_cli(&["rex-wave", "wave", "retire", "auth-v2", "migrator"]);
        assert!(matches!(
            to_command(&retire_cli.cmd).unwrap(),
            WireCommand::WaveRetireWorker(_)
        ));

        let status_cli = parse_cli(&["rex-wave", "wave", "status", "auth-v2"]);
        assert!(matches!(
            to_command(&status_cli.cmd).unwrap(),
            WireCommand::WaveView(_)
        ));

        let honesty_wave = parse_cli(&[
            "rex-wave",
            "wave",
            "start",
            "honesty-1",
            "--project",
            "p_123",
            "--goal",
            "Audit outputs",
            "--account",
            "work-acct",
            "--output-dir",
            "runs/honesty-1",
            "--worker",
            "auditor=claude-code/claude-opus-5-5",
            "--worker-output",
            "auditor=runs/honesty-1/custom",
            "--worker-writes",
            "auditor=src/lib.rs",
            "--worker-schema",
            "auditor={\"type\":\"object\"}",
        ]);
        let WireCommand::WaveStart(hws) = to_command(&honesty_wave.cmd).unwrap() else {
            panic!("expected WaveStart");
        };
        assert_eq!(hws.spec.defaults.account.as_deref(), Some("work-acct"));
        assert_eq!(
            hws.spec.output_dir.as_deref(),
            Some(std::path::Path::new("runs/honesty-1"))
        );
        assert_eq!(
            hws.spec.workers[0].output_dir.as_deref(),
            Some(std::path::Path::new("runs/honesty-1/custom"))
        );
        assert_eq!(
            hws.spec.workers[0].writes,
            vec![PathBuf::from("src/lib.rs")]
        );
        assert_eq!(
            hws.spec.workers[0].return_schema,
            Some(serde_json::json!({"type": "object"}))
        );

        let finish_cli = parse_cli(&[
            "rex-wave",
            "wave",
            "finish",
            "honesty-1",
            "--summary",
            "partial",
            "--allow-incomplete",
        ]);
        assert!(matches!(
            to_command(&finish_cli.cmd).unwrap(),
            WireCommand::WaveFinish(WaveFinish {
                allow_incomplete: true,
                ..
            })
        ));

        let post_chan = parse_cli(&[
            "rex-wave",
            "post",
            "#p_123/wave-auth-v2",
            "@verifier check #4",
            "--re",
            "2",
            "--after",
            "3",
            "--label",
            "status=ready",
            "--id",
            "k1",
        ]);
        let WireCommand::RoomPost(rp) = to_command(&post_chan.cmd).unwrap() else {
            panic!("expected RoomPost");
        };
        assert_eq!(rp.re, Some(Seq(2)));
        assert_eq!(rp.after, Some(Seq(3)));
        assert_eq!(rp.labels.len(), 1);
        assert_eq!(rp.idem.as_ref().unwrap().as_str(), "k1");

        let reply_cli = parse_cli(&[
            "rex-wave",
            "reply",
            "#general",
            "7",
            "looks good",
            "--after",
            "8",
            "--label",
            "review=lgtm",
        ]);
        let WireCommand::RoomPost(rep) = to_command(&reply_cli.cmd).unwrap() else {
            panic!("expected RoomPost for reply");
        };
        assert_eq!(rep.re, Some(Seq(7)));
        assert_eq!(rep.after, Some(Seq(8)));

        let read_filtered = parse_cli(&[
            "rex-wave",
            "read",
            "#general",
            "--after",
            "1",
            "--re",
            "2",
            "--label",
            "status=open",
        ]);
        assert!(matches!(
            to_command(&read_filtered.cmd).unwrap(),
            WireCommand::Wait(Wait {
                interest: Interest::RoomFiltered {
                    re: Some(Seq(2)),
                    ..
                },
                timeout_ms: Some(0),
                ..
            })
        ));

        let wait_filtered = parse_cli(&[
            "rex-wave",
            "wait",
            "#p_123/wave-auth-v2",
            "--since",
            "41",
            "--re",
            "10",
            "--label",
            "kind=review",
            "--timeout",
            "5000",
        ]);
        assert!(matches!(
            to_command(&wait_filtered.cmd).unwrap(),
            WireCommand::Wait(Wait {
                interest: Interest::RoomFiltered {
                    re: Some(Seq(10)),
                    ..
                },
                timeout_ms: Some(5000),
                ..
            })
        ));

        let read_cursor = serde_json::to_string(&Cursor::default().with(
            StreamId::Room {
                room: rex_wave_api::room::RoomId::Channel {
                    scope: rex_wave_api::room::RoomScope::Global,
                    name: ChannelName::parse("general").unwrap(),
                },
            },
            Seq(12),
        ))
        .unwrap();
        let wait_mentions_cursor =
            parse_cli(&["rex-wave", "wait", "#general", "--cursor", &read_cursor]);
        let WireCommand::Wait(wmc) = to_command(&wait_mentions_cursor.cmd).unwrap() else {
            panic!("expected Wait");
        };
        assert!(
            wmc.after.from_head(),
            "mentions wait with a read cursor must preserve from_head=true"
        );
        assert_eq!(
            wmc.after.at(&StreamId::Room {
                room: rex_wave_api::room::RoomId::Channel {
                    scope: rex_wave_api::room::RoomScope::Global,
                    name: ChannelName::parse("general").unwrap(),
                },
            }),
            Seq(12)
        );

        let other_stream = StreamId::Room {
            room: rex_wave_api::room::RoomId::Channel {
                scope: rex_wave_api::room::RoomScope::Global,
                name: ChannelName::parse("ops").unwrap(),
            },
        };
        let chained_cursor = serde_json::to_string(
            &Cursor::live()
                .with(
                    StreamId::Room {
                        room: rex_wave_api::room::RoomId::Channel {
                            scope: rex_wave_api::room::RoomScope::Global,
                            name: ChannelName::parse("general").unwrap(),
                        },
                    },
                    Seq(12),
                )
                .with(other_stream.clone(), Seq(7)),
        )
        .unwrap();
        let wait_chained =
            parse_cli(&["rex-wave", "wait", "#general", "--cursor", &chained_cursor]);
        let WireCommand::Wait(wc) = to_command(&wait_chained.cmd).unwrap() else {
            panic!("expected Wait");
        };
        assert!(wc.after.from_head());
        assert_eq!(
            wc.after.at(&other_stream),
            Seq(7),
            "chaining a live mentions cursor must retain other stream positions"
        );

        let wait_no_room_read_cursor = parse_cli(&["rex-wave", "wait", "--cursor", &read_cursor]);
        let WireCommand::Wait(wnr) = to_command(&wait_no_room_read_cursor.cmd).unwrap() else {
            panic!("expected Wait");
        };
        assert!(
            wnr.after.from_head(),
            "no-room mentions wait with a read cursor must promote from_head=true"
        );
        assert_eq!(
            wnr.after.at(&StreamId::Room {
                room: rex_wave_api::room::RoomId::Channel {
                    scope: rex_wave_api::room::RoomScope::Global,
                    name: ChannelName::parse("general").unwrap(),
                },
            }),
            Seq(12)
        );

        let task_add = parse_cli(&[
            "rex-wave",
            "task",
            "add",
            "Wire OAuth refresh",
            "--board",
            "project:p_123",
            "--lane",
            "todo",
            "--assign",
            "@auth-v2/author-jwt",
        ]);
        assert!(
            matches!(to_command(&task_add.cmd).unwrap(), WireCommand::CardUpsert(u) if u.card.is_none())
        );

        let room_task_add = parse_cli(&[
            "rex-wave",
            "tasks",
            "add",
            "#general",
            "Ship HTTP server",
            "--org-id",
            "rw-http1",
            "--needs",
            "4",
            "--priority",
            "high",
            "--label",
            "area=http",
        ]);
        let WireCommand::RoomPost(rt) = to_command(&room_task_add.cmd).unwrap() else {
            panic!("expected RoomPost task");
        };
        let spec = rt.task.expect("task spec");
        assert_eq!(spec.org_id.unwrap().as_str(), "rw-http1");
        assert_eq!(spec.needs, vec![Seq(4)]);

        let task_claim = parse_cli(&[
            "rex-wave",
            "tasks",
            "claim",
            "#general",
            "9",
            "--ttl",
            "90s",
            "--expected-rev",
            "2",
        ]);
        let WireCommand::TaskClaim(tc) = to_command(&task_claim.cmd).unwrap() else {
            panic!("expected TaskClaim");
        };
        assert_eq!(tc.task, Seq(9));
        assert_eq!(tc.ttl_ms, Some(90_000));
        assert_eq!(tc.expected_rev, Some(2));

        let task_done_room = parse_cli(&[
            "rex-wave", "tasks", "done", "#general", "9", "--epoch", "3", "--note", "merged",
        ]);
        assert!(matches!(
            to_command(&task_done_room.cmd).unwrap(),
            WireCommand::TaskTransition(TaskTransition {
                status: TaskStatus::Done,
                epoch: Some(LeaseEpoch(3)),
                ..
            })
        ));

        let task_move = parse_cli(&["rex-wave", "task", "move", "project:p_123", "1", "review"]);
        assert!(matches!(
            to_command(&task_move.cmd).unwrap(),
            WireCommand::CardUpsert(u) if u.card == Some(CardNo(1))
        ));

        let task_list = parse_cli(&["rex-wave", "task", "list", "--board", "project:p_123"]);
        assert!(matches!(
            to_command(&task_list.cmd).unwrap(),
            WireCommand::BoardView(_)
        ));

        let room_task_list = parse_cli(&["rex-wave", "tasks", "list", "#general", "--ready"]);
        assert!(matches!(
            to_command(&room_task_list.cmd).unwrap(),
            WireCommand::RoomTasks(RoomTasks {
                filter: Some(TaskFilter {
                    ready_only: true,
                    ..
                }),
                ..
            })
        ));

        let pres_claim = parse_cli(&[
            "rex-wave",
            "presence",
            "claim",
            "sam",
            "--role",
            "reviewer",
            "--project",
            "rex-wave",
            "--alias",
            "sammy",
        ]);
        assert!(matches!(
            to_command(&pres_claim.cmd).unwrap(),
            WireCommand::PresenceClaim(_)
        ));

        let pres_bind = parse_cli(&[
            "rex-wave",
            "presence",
            "bind",
            "--seat",
            "sam",
            "--self-watcher",
            "codex",
            "--ttl",
            "15m",
        ]);
        let WireCommand::PresenceBind(pb) = to_command(&pres_bind.cmd).unwrap() else {
            panic!("expected PresenceBind");
        };
        assert_eq!(pb.ttl_ms, Some(900_000));

        let promote_cli = parse_cli(&[
            "rex-wave",
            "promote",
            "#p_123/wave-auth-v2",
            "40..44",
            "--to",
            "owner",
            "--subject",
            "auth-v2 ruling",
            "--topic",
            "auth-v2-ruling",
        ]);
        let WireCommand::MailPromote(mp) = to_command(&promote_cli.cmd).unwrap() else {
            panic!("expected MailPromote");
        };
        assert_eq!(mp.range.first(), Seq(40));
        assert_eq!(mp.range.last(), Seq(44));

        let call_cli = parse_cli(&[
            "rex-wave",
            "call",
            "room_post",
            r#"{"room":{"ref":"dm","with":{"kind":"seat","seat":"alice"}},"body":"lgtm"}"#,
        ]);
        assert!(matches!(
            to_command(&call_cli.cmd).unwrap(),
            WireCommand::RoomPost(_)
        ));
    }

    #[test]
    fn board_commands_reject_ignored_room_only_flags_and_bounded_reader_rejects_oversize() {
        let bad_add = parse_cli(&[
            "rex-wave",
            "task",
            "add",
            "Title",
            "--board",
            "project:p1",
            "--org-id",
            "rw-1",
        ]);
        assert!(to_command(&bad_add.cmd).is_err());

        let bad_list = parse_cli(&[
            "rex-wave",
            "task",
            "list",
            "--board",
            "project:p1",
            "--ready",
        ]);
        assert!(to_command(&bad_list.cmd).is_err());

        let bad_done = parse_cli(&[
            "rex-wave",
            "task",
            "done",
            "project:p1",
            "1",
            "--epoch",
            "2",
        ]);
        assert!(to_command(&bad_done.cmd).is_err());

        assert_eq!(
            parse::read_bounded_reader(b"hello".as_slice(), 5, "body").unwrap(),
            "hello"
        );
        assert!(parse::read_bounded_reader(b"hello!".as_slice(), 5, "body").is_err());

        let err = mail::format_outside_shadow_err(
            std::path::Path::new("/tmp/a/b"),
            std::path::Path::new("/tmp/a"),
            rex_wave_fs::OutsideError::Symlink(PathBuf::from("/tmp/a/b")),
        );
        assert_eq!(err.exit_code(true), ExitCode::from(format::EXIT_REFUSED));
    }

    #[tokio::test]
    async fn token_mint_and_demo_dispatch_work_end_to_end() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("daemon.sock");

        let tok_cli = parse_cli(&["rex-wave", "token", "mint", "--seat", "sam"]);
        let Cmd::Token(targs) = tok_cli.cmd else {
            panic!("expected token");
        };
        let TokenTarget::Seat(seat) = extract_token_target(&targs).unwrap() else {
            panic!("expected seat target");
        };
        let minted = daemon::mint_seat_token(&sock, &seat).unwrap();
        assert!(minted.starts_with("rw_"));

        let tok_path = daemon::tokens_path_for(&sock);
        let mode = std::fs::metadata(&tok_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        let auth = rex_wave_transport::StateDirAuthenticator::from_state_dir(
            SeatName::parse("owner").unwrap(),
            None,
            dir.path(),
        );
        let principal = auth
            .authenticate(None, &Credential::Token { token: minted })
            .unwrap();
        assert_eq!(principal, Principal::Seat { seat });

        let wave = WaveSlug::parse("auth-v2").unwrap();
        let role = RoleName::parse("author").unwrap();
        let standalone_wtok = daemon::mint_worker_token(&sock, &wave, &role, None).unwrap();
        assert!(standalone_wtok.starts_with("rw_w_"));
        assert_eq!(
            auth.authenticate(
                None,
                &Credential::Token {
                    token: standalone_wtok,
                },
            )
            .unwrap(),
            Principal::Worker {
                wave: wave.clone(),
                role: role.clone(),
            }
        );

        let wtok =
            daemon::mint_worker_token(&sock, &wave, &role, Some("t3:auth-v2:author:a1")).unwrap();
        assert!(wtok.starts_with("rw_w_"));
        let wprincipal = auth
            .authenticate(
                None,
                &Credential::Token {
                    token: wtok.clone(),
                },
            )
            .unwrap();
        assert_eq!(
            wprincipal,
            Principal::Worker {
                wave: wave.clone(),
                role: role.clone(),
            }
        );
        rex_wave_t3::remove_worker_token_file(dir.path(), "t3:auth-v2:author:a1").unwrap();
        assert!(
            auth.authenticate(None, &Credential::Token { token: wtok })
                .is_err(),
            "unlinked worker token file must revoke authentication"
        );

        let org_sync_cli = parse_cli(&[
            "rex-wave",
            "tasks",
            "org-sync",
            "#general",
            "/tmp/tasks.org",
            "--once",
        ]);
        assert!(matches!(
            org_sync_cli.cmd,
            Cmd::Tasks(TaskCmd::OrgSync {
                once: true,
                watch: false,
                ..
            })
        ));

        let shadow_cli = parse_cli(&[
            "rex-wave",
            "mail",
            "shadow",
            "--offline",
            "--interchange",
            "/tmp/interchange",
            "--out",
            "/tmp/shadow.jsonl",
            "--once",
        ]);
        assert!(matches!(
            shadow_cli.cmd,
            Cmd::Mail(MailCmd::Shadow {
                offline: true,
                once: true,
                watch: false,
                ..
            })
        ));

        let score_cli = parse_cli(&[
            "rex-wave",
            "mail",
            "score",
            "--shadow",
            "/tmp/shadow.jsonl",
            "--acks",
            "/tmp/acks.jsonl",
            "--fixtures",
            "/tmp/cases.jsonl",
            "--json",
        ]);
        assert!(score_cli.json);
        assert!(matches!(
            score_cli.cmd,
            Cmd::Mail(MailCmd::Score {
                fixtures: Some(_),
                ..
            })
        ));

        let client = DemoClient::new();
        let status_cli = parse_cli(&["rex-wave", "wave", "status", "auth-v2"]);
        execute_remote(&client, &status_cli.cmd, true)
            .await
            .unwrap();

        let canary_bind_cli = parse_cli(&[
            "rex-wave",
            "presence",
            "bind",
            "--seat",
            "bob",
            "--t3-thread",
            "thr-42",
            "--machine-id",
            "workstation-a",
            "--require-canary",
        ]);
        let WireCommand::PresenceBind(pb) = to_command(&canary_bind_cli.cmd).unwrap() else {
            panic!("expected PresenceBind");
        };
        assert_eq!(pb.machine_id.as_deref(), Some("workstation-a"));
        assert!(pb.require_canary);

        let confirm_cli = parse_cli(&[
            "rex-wave",
            "--token",
            "seat-auth-cred-xyz",
            "presence",
            "confirm-canary",
            "--seat",
            "bob",
            "--incarnation",
            "inc-bob-1",
            "--canary",
            "rwc_0123456789abcdef0123456789abcdef",
        ]);
        assert_eq!(confirm_cli.token.as_deref(), Some("seat-auth-cred-xyz"));
        let WireCommand::PresenceConfirmCanary(cc) = to_command(&confirm_cli.cmd).unwrap() else {
            panic!("expected PresenceConfirmCanary");
        };
        assert_eq!(cc.seat.as_str(), "bob");
        assert_eq!(cc.incarnation_id.as_str(), "inc-bob-1");
        assert_eq!(cc.token, "rwc_0123456789abcdef0123456789abcdef");
    }
}
