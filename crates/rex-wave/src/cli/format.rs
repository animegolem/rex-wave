use rex_wave_api::{
    config::SETTINGS_FIELDS,
    room::{RoomEvent, TaskView},
    wave::WorkerPhase,
    *,
};
use std::process::ExitCode;

pub const EXIT_REFUSED: u8 = 2;
pub const EXIT_CONFLICT: u8 = 3;
pub const EXIT_TIMEOUT: u8 = 124;

#[derive(Debug)]
pub enum CliError {
    Api(ApiError),
    Refused(String),
    ConflictValue {
        summary: String,
        payload: serde_json::Value,
    },
    Msg(String),
}

impl CliError {
    pub fn exit_code(&self, is_mail_cmd: bool) -> ExitCode {
        match self {
            CliError::Refused(_) => ExitCode::from(EXIT_REFUSED),
            CliError::Api(ApiError::Denied { .. } | ApiError::Invalid(_)) if is_mail_cmd => {
                ExitCode::from(EXIT_REFUSED)
            }
            CliError::Api(ApiError::Conflict { .. }) | CliError::ConflictValue { .. } => {
                ExitCode::from(EXIT_CONFLICT)
            }
            CliError::Api(ApiError::Timeout) => ExitCode::from(EXIT_TIMEOUT),
            _ => ExitCode::FAILURE,
        }
    }
}

impl From<ApiError> for CliError {
    fn from(e: ApiError) -> Self {
        CliError::Api(e)
    }
}

impl From<InvalidId> for CliError {
    fn from(e: InvalidId) -> Self {
        CliError::Api(ApiError::Invalid(e))
    }
}

impl From<String> for CliError {
    fn from(s: String) -> Self {
        CliError::Msg(s)
    }
}

pub fn format_envelope_line(env: &Envelope) -> String {
    match &env.event {
        Event::Room(RoomEvent::Posted {
            body, re, labels, ..
        }) => {
            let re_part = re.map(|r| format!(" re=#{}", r.0)).unwrap_or_default();
            let lbl_part = if labels.is_empty() {
                String::new()
            } else {
                let joined: Vec<&str> = labels.iter().map(Label::as_str).collect();
                format!(" [{}]", joined.join(","))
            };
            format!(
                "[seq={}] {}{}{}: {}",
                env.seq.0,
                env.by,
                re_part,
                lbl_part,
                body.as_str()
            )
        }
        Event::Room(RoomEvent::Labeled {
            target,
            added,
            removed,
            ..
        }) => {
            let add_s: Vec<&str> = added.iter().map(Label::as_str).collect();
            let rm_s: Vec<&str> = removed.iter().map(Label::as_str).collect();
            format!(
                "[seq={}] {} labeled #{} +[{}] -[{}]",
                env.seq.0,
                env.by,
                target.0,
                add_s.join(","),
                rm_s.join(",")
            )
        }
        Event::Room(RoomEvent::TaskClaimed { task, rev, lease }) => format!(
            "[seq={}] {} claimed task #{} (rev={}, epoch={})",
            env.seq.0, env.by, task.0, rev, lease.epoch.0
        ),
        Event::Room(RoomEvent::TaskTransitioned { task, rev, status }) => format!(
            "[seq={}] {} set task #{} -> {:?} (rev={})",
            env.seq.0, env.by, task.0, status, rev
        ),
        _ => format!("[seq={}] {}: {:?}", env.seq.0, env.by, env.event),
    }
}

pub fn format_task_line(task: &TaskView) -> String {
    let holder = task
        .lease
        .as_ref()
        .map(|l| format!(" holder={} epoch={}", l.holder, l.epoch.0))
        .unwrap_or_default();
    let ready = if task.ready { " ready" } else { "" };
    let labels = if task.labels.is_empty() {
        String::new()
    } else {
        let joined: Vec<&str> = task.labels.iter().map(Label::as_str).collect();
        format!(" [{}]", joined.join(","))
    };
    format!(
        "  #{} [{:?}] {} (id={}, rev={}){}{}{}",
        task.seq.0, task.status, task.title, task.org_id, task.rev, ready, holder, labels
    )
}

pub fn print_reply(reply: &WireReply, as_json: bool) {
    if as_json {
        println!(
            "{}",
            serde_json::to_string_pretty(reply).expect("reply json")
        );
        return;
    }
    match reply {
        WireReply::RoomPost(p) => {
            let mut extra = String::new();
            if let Some(re) = p.re {
                extra.push_str(&format!(" re=#{}", re.0));
            }
            if let Some(ref org_id) = p.org_id {
                extra.push_str(&format!(" org_id={org_id}"));
            }
            if let Some(ref notice) = p.delivery_notice {
                extra.push_str(&format!(" ({notice})"));
            }
            println!("posted seq={} in {:?}{extra}", p.seq.0, p.room);
        }
        WireReply::RoomLabel(l) => {
            let joined: Vec<&str> = l.labels.iter().map(Label::as_str).collect();
            println!(
                "labeled seq={} in {:?}: [{}]",
                l.seq.0,
                l.room,
                joined.join(",")
            );
        }
        WireReply::TaskClaim(r) | WireReply::TaskHeartbeat(r) => {
            println!(
                "task #{} leased (org_id={}, rev={}, epoch={}, expires_at={})",
                r.task.0, r.org_id, r.rev, r.epoch.0, r.expires_at.0
            );
        }
        WireReply::TaskTransition(t) | WireReply::TaskUpdate(t) => {
            println!("{}", format_task_line(t).trim_start());
        }
        WireReply::RoomTasks(list) => {
            println!(
                "tasks in {:?} ({} tasks, head={}):",
                list.room,
                list.tasks.len(),
                list.head.0
            );
            for task in &list.tasks {
                println!("{}", format_task_line(task));
            }
            if list.truncated {
                println!(
                    "[showing {} of {} — raise --limit (max 1000) to see more]",
                    list.tasks.len(),
                    list.total_count
                );
            }
        }
        WireReply::PresenceClaim(rec) | WireReply::PresenceSetStatus(rec) => {
            println!("seat @{} ({:?})", rec.seat, rec.status);
        }
        WireReply::PresenceBind(b)
        | WireReply::PresenceConfirmCanary(b)
        | WireReply::PresenceHeartbeat(b) => {
            let machine_part = b
                .machine_id
                .as_deref()
                .map(|m| format!(" machine={m}"))
                .unwrap_or_default();
            let canary_part = if b.status == rex_wave_api::presence::BindingStatus::PendingCanary {
                " canary=pending"
            } else {
                ""
            };
            println!(
                "bound @{} incarnation={} epoch={} status={:?}{machine_part}{canary_part}",
                b.seat, b.incarnation_id, b.epoch, b.status
            );
        }
        WireReply::PresenceList(snap) => {
            println!(
                "presence ({} seats, head={}):",
                snap.seats.len(),
                snap.head.0
            );
            for entry in &snap.seats {
                let live = entry
                    .bindings
                    .iter()
                    .filter(|b| b.status == rex_wave_api::presence::BindingStatus::Live)
                    .count();
                println!(
                    "  @{} ({:?}) live_bindings={}",
                    entry.record.seat, entry.record.status, live
                );
            }
        }
        WireReply::PresenceResolve(res) => {
            println!(
                "resolved @{} ({:?}, live_bindings={})",
                res.record.seat,
                res.record.status,
                res.live_bindings.len()
            );
        }
        WireReply::ConfigShow(snap)
        | WireReply::ConfigSet(snap)
        | WireReply::ConfigSyncFile(snap) => {
            let path = snap
                .config_path
                .as_ref()
                .map(|p| p.display().to_string())
                .unwrap_or_else(|| "(in-memory)".to_owned());
            let eff = snap
                .effective_default_runner
                .map(|r| r.as_str())
                .unwrap_or("auto");
            println!(
                "config (head={}, file={}, effective_default={}):",
                snap.head.0, path, eff
            );
            if !snap.runners_health.is_empty() {
                let parts: Vec<String> = snap
                    .runners_health
                    .iter()
                    .map(|rh| {
                        let st = if rh.configured && rh.healthy {
                            "ok".to_owned()
                        } else if rh.configured {
                            rh.detail.clone().unwrap_or_else(|| "degraded".to_owned())
                        } else {
                            rh.detail.clone().unwrap_or_else(|| "off".to_owned())
                        };
                        format!("{}={st}", rh.runner.display_name())
                    })
                    .collect();
                println!("  runners: {}", parts.join("  "));
            }
            if !snap.couriers_health.is_empty() {
                let parts: Vec<String> = snap
                    .couriers_health
                    .iter()
                    .map(|c| {
                        format!(
                            "{}({}/{}/{}{})",
                            c.name,
                            c.rung,
                            c.unknown,
                            c.refused,
                            if c.degraded { ",degraded" } else { "" }
                        )
                    })
                    .collect();
                println!("  couriers: {}", parts.join("  "));
            }
            if let Some(ref perr) = snap.persist_error {
                println!("  persist_error: {perr}");
            }
            if !snap.mail_failures.is_empty() {
                println!("  mail_failures ({}):", snap.mail_failures.len());
                for f in &snap.mail_failures {
                    println!(
                        "    {} @{} via {} ({}) owner=@{}",
                        f.kind.as_str(),
                        f.seat,
                        f.courier,
                        f.reason,
                        f.hub_owner_seat
                    );
                }
            }
            for spec in SETTINGS_FIELDS {
                let val = snap.config.get_key(spec.key).ok().flatten();
                println!("  {} = {}", spec.key, val.as_deref().unwrap_or("(default)"));
            }
        }
        WireReply::ConfigGet(v) => {
            if let Some(ref val) = v.value {
                println!("{val}");
            } else {
                println!("(default)");
            }
        }
        WireReply::WaveStart(w) => {
            println!(
                "started wave {} (room={:?}, board={})",
                w.wave, w.room, w.board
            )
        }
        WireReply::WaveView(snap) => {
            let c = &snap.counts;
            println!(
                "wave {} ({:?}) project={} [total={} working={} idle={} parked={} blocked={} refused={} errored={} failed={} retiring={} retired(clean={}, refused={}, errored={})]:",
                snap.spec.slug,
                snap.status,
                snap.spec.project,
                c.total,
                c.working,
                c.idle,
                c.parked,
                c.blocked,
                c.refused,
                c.errored,
                c.failed,
                c.retiring,
                c.retired_clean,
                c.retired_refused,
                c.retired_errored,
            );
            for (role, spec, phase) in &snap.workers {
                let phase_str = match phase {
                    WorkerPhase::Requested { attempt } => format!("requested(attempt={attempt})"),
                    WorkerPhase::Live { thread, activity } => match activity {
                        rex_wave_api::wave::Activity::Refused { reason } => {
                            format!("live({thread}, ⊘ refused: {reason})")
                        }
                        rex_wave_api::wave::Activity::Errored { error } => {
                            format!("live({thread}, ✕ errored: {error})")
                        }
                        other => format!("live({thread}, {other:?})"),
                    },
                    WorkerPhase::Retiring {
                        thread,
                        errored,
                        refused,
                    } => {
                        if let Some(reason) = refused {
                            format!("retiring({thread}, ⊘ refused: {reason})")
                        } else if let Some(err) = errored {
                            format!("retiring({thread}, ✕ errored: {err})")
                        } else {
                            format!("retiring({thread})")
                        }
                    }
                    WorkerPhase::Retired {
                        errored, refused, ..
                    } => {
                        if let Some(reason) = refused {
                            format!("retired(⊘ refused: {reason})")
                        } else if let Some(err) = errored {
                            format!("retired(✕ errored: {err})")
                        } else {
                            "retired(✓ clean)".to_owned()
                        }
                    }
                    WorkerPhase::Failed { error } => format!("failed(✕ {error})"),
                };
                let meta = snap.worker_meta.get(role);
                let req_model = meta
                    .and_then(|m| m.requested_model.as_ref())
                    .or(spec.model.as_ref())
                    .map(ModelId::as_str);
                let act_model = meta
                    .and_then(|m| m.actual_model.as_ref())
                    .map(ModelId::as_str);
                let model_part = match (req_model, act_model) {
                    (Some(r), Some(a)) if r != a => format!("/{r}->{a}"),
                    (Some(r), _) => format!("/{r}"),
                    (None, Some(a)) => format!("/actual={a}"),
                    (None, None) => String::new(),
                };
                let req_acct = meta
                    .and_then(|m| m.requested_account.as_deref())
                    .or(spec.account.as_deref());
                let act_acct = meta.and_then(|m| m.actual_account.as_deref());
                let acct_part =
                    if meta.is_some_and(rex_wave_api::wave::WorkerRuntimeMeta::account_mismatch) {
                        format!(
                            " acct={}->{} [ACCOUNT MISMATCH]",
                            req_acct.unwrap_or("?"),
                            act_acct.unwrap_or("?")
                        )
                    } else {
                        match (req_acct, act_acct) {
                            (Some(r), Some(_)) => format!(" acct={r}"),
                            (Some(r), None) => format!(" acct={r} (unconfirmed)"),
                            (None, Some(a)) => format!(" acct=actual:{a}"),
                            (None, None) => String::new(),
                        }
                    };
                println!(
                    "  - {role} [{}{model_part}{acct_part}] -> {phase_str}",
                    spec.provider
                );
            }
        }
        WireReply::BoardView(b) => {
            println!("board {} (head={}):", b.board, b.head);
            for lane in &b.lanes {
                println!("  [{}] ({})", lane.lane, lane.cards.len());
                for c in &lane.cards {
                    let who = c
                        .assignee
                        .as_ref()
                        .map(|a| format!(" {a}"))
                        .unwrap_or_default();
                    println!("    #{} {}{}", c.no.0, c.title, who);
                }
            }
        }
        WireReply::CardUpsert(c) => {
            println!("card #{} on {} (rev={})", c.no.0, c.board, c.revision.0)
        }
        WireReply::InboxList(page) => {
            println!("inbox ({} unread, head={}):", page.unread, page.head.0);
            for item in &page.items {
                println!(
                    "  [{}] ({:?}) {} - {}",
                    item.id.0, item.state, item.draft.title, item.draft.preview
                );
            }
            if page.truncated {
                println!(
                    "[showing {} of {} — raise --limit (max 1000) to see more]",
                    page.items.len(),
                    page.total_count
                );
            }
        }
        WireReply::MailPromote(letter) => {
            println!(
                "banked {} (sha256={}, wake={})",
                letter.path.display(),
                letter.sha256,
                letter.wake_id.0
            )
        }
        WireReply::MailSend(sent) => {
            let dup = if sent.replayed { " replayed=true" } else { "" };
            let room_str = sent
                .room
                .as_ref()
                .map(|r| format!(" room={r:?}"))
                .unwrap_or_default();
            println!(
                "sent {} (sha256={}, exported={}{dup}{room_str})",
                sent.path.display(),
                sent.sha256,
                sent.exported
            );
            for notice in &sent.delivery_notices {
                println!(
                    "  notice @{}: {} ({})",
                    notice.seat, notice.status, notice.notice
                );
            }
        }
        WireReply::MailCheck(view) => {
            println!(
                "mail @{} ({} unread, {} shown of {}):",
                view.seat,
                view.unread_count,
                view.messages.len(),
                view.total_count
            );
            for msg in &view.messages {
                let state = if msg.mutated_after_ack {
                    "flagged"
                } else if msg.acked {
                    "acked"
                } else {
                    "unread"
                };
                println!(
                    "  [{}] {} from=@{} {} ({})",
                    state,
                    msg.sha16,
                    msg.from,
                    msg.subject,
                    msg.path.display()
                );
            }
            for notice in &view.delivery_notices {
                println!(
                    "  delivery-notice @{}: {} ({})",
                    notice.seat, notice.status, notice.notice
                );
            }
        }
        WireReply::MailRead(page) => {
            let next = page
                .next_offset
                .map_or_else(|| "end".to_owned(), |n| n.to_string());
            eprintln!(
                "mail @{} sha256={} offset={} total_bytes={} next_offset={} base64={} mutated_after_ack={} receipt_only={}",
                page.seat,
                page.sha256,
                page.offset,
                page.total_bytes,
                next,
                page.base64,
                page.mutated_after_ack,
                page.receipt_only
            );
            print!("{}", page.chunk);
        }
        WireReply::MailAck(acked) => {
            let path_str = acked
                .path
                .as_ref()
                .map(|p| p.display().to_string())
                .unwrap_or_else(|| acked.sha256.as_str()[..16].to_owned());
            println!(
                "acked {} (seat=@{}, sha256={}, already_acked={}, exported={})",
                path_str, acked.seat, acked.sha256, acked.already_acked, acked.exported
            );
        }
        WireReply::MailSearch(res) => {
            println!("mail search '{}' ({} hit(s)):", res.query, res.hits.len());
            for hit in &res.hits {
                println!(
                    "  {} from=@{} {} [{}] -- {}",
                    hit.sha16,
                    hit.from,
                    hit.subject,
                    hit.path.display(),
                    hit.snippet
                );
            }
        }
        WireReply::MailReconcile(rep) => {
            println!(
                "mail reconcile: ingested={} acks_in={} blobs_out={} letters_out={} acks_out={} drop_consumed={} flagged={}",
                rep.files_ingested,
                rep.acks_ingested,
                rep.blobs_exported,
                rep.working_tree_exported,
                rep.acks_exported,
                rep.drop_files_consumed,
                rep.mutated_after_ack_flagged,
            );
        }
        WireReply::Read(page) | WireReply::Wait(page) => {
            if page.timed_out && page.entries.is_empty() {
                println!("timed out (0 new entries)");
            } else if page.entries.is_empty() {
                println!("0 entries");
            } else {
                for env in &page.entries {
                    println!("{}", format_envelope_line(env));
                }
                if page.truncated {
                    let last_seq = page.entries.last().map(|e| e.seq.0).unwrap_or(0);
                    println!(
                        "[showing {} of {} — use --after {} / --cursor / --limit to page]",
                        page.entries.len(),
                        page.total_count,
                        last_seq
                    );
                }
            }
        }
        other => println!(
            "{}",
            serde_json::to_string_pretty(other).expect("reply json")
        ),
    }
}

pub fn print_error(err: &CliError, as_json: bool) {
    match err {
        CliError::Api(api_err) if as_json => {
            eprintln!(
                "{}",
                serde_json::to_string_pretty(api_err).expect("api error json")
            );
        }
        CliError::ConflictValue { payload, .. } if as_json => {
            eprintln!(
                "{}",
                serde_json::to_string_pretty(payload).expect("conflict error json")
            );
        }
        CliError::ConflictValue { summary, .. } => {
            eprintln!("error: conflict: {summary}");
        }
        CliError::Api(ApiError::Conflict { detail, data }) => {
            eprintln!("error: conflict: {detail}");
            if let Some(ConflictData::NewerMessage {
                expected,
                latest,
                newer_message,
            }) = data
            {
                eprintln!(
                    "newer_message: seq={} (expected after={}, latest={}) {}: {}",
                    newer_message.seq.0,
                    expected.0,
                    latest.0,
                    newer_message.by,
                    newer_message.body.as_str()
                );
            } else if let Some(d) = data {
                eprintln!(
                    "conflict_data: {}",
                    serde_json::to_string(d).unwrap_or_default()
                );
            }
        }
        CliError::Refused(msg) if as_json => {
            eprintln!(
                "{}",
                serde_json::json!({
                    "error": "refused",
                    "detail": msg,
                })
            );
        }
        CliError::Refused(msg) => eprintln!("error: refused: {msg}"),
        CliError::Api(api_err) => eprintln!("error: {api_err}"),
        CliError::Msg(msg) => eprintln!("error: {msg}"),
    }
}
