use super::format::{CliError, print_error};
use rex_wave::parse_room_ref;
use rex_wave_api::Client;
use rex_wave_board::task_org::{
    OrgConflictKind, OrgSyncConflict, OrgSyncOptions, OrgSyncState, OrgToRoomOutcome,
    RoomToOrgOutcome, sync_org_to_room, sync_room_to_org,
};
use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;

fn org_conflict_to_json(c: &OrgSyncConflict) -> serde_json::Value {
    let kind = match &c.kind {
        OrgConflictKind::RevisionConflict { expected, actual } => serde_json::json!({
            "kind": "revision_conflict",
            "expected": expected,
            "actual": actual,
        }),
        OrgConflictKind::LeaseFenced {
            expected,
            actual,
            holder,
        } => serde_json::json!({
            "kind": "lease_fenced",
            "expected": expected.0,
            "actual": actual.0,
            "holder": holder.as_ref().map(ToString::to_string),
        }),
        OrgConflictKind::UnmetNeeds { unmet } => serde_json::json!({
            "kind": "unmet_needs",
            "unmet": unmet.iter().map(|s| s.0).collect::<Vec<_>>(),
        }),
        OrgConflictKind::UnresolvedDependency { missing } => serde_json::json!({
            "kind": "unresolved_dependency",
            "missing": missing.as_str(),
        }),
        OrgConflictKind::DependencyCycle => serde_json::json!({
            "kind": "dependency_cycle",
        }),
        OrgConflictKind::Other => serde_json::json!({
            "kind": "other",
        }),
    };
    serde_json::json!({
        "path": c.path.to_string_lossy(),
        "org_id": c.org_id.as_str(),
        "seq": c.seq.map(|s| s.0),
        "kind": kind,
        "detail": c.detail,
    })
}

enum OrgSyncStep {
    OrgToRoom(OrgToRoomOutcome),
    RoomToOrg(RoomToOrgOutcome),
}

async fn run_org_sync_step<C: Client>(
    client: &C,
    room: &rex_wave_api::room::RoomRef,
    file: &Path,
    state: &mut OrgSyncState,
    options: &OrgSyncOptions,
    cached_bytes: Option<&[u8]>,
) -> Result<OrgSyncStep, CliError> {
    let use_org_to_room = if !file.exists() {
        false
    } else if let Some(ref synced) = state.last_synced_bytes {
        match cached_bytes {
            Some(cur) => cur != synced.as_slice(),
            None => rex_wave_board::task_org::read_org_file(file)
                .map(|cur| cur != *synced)
                .unwrap_or(true),
        }
    } else {
        true
    };
    if use_org_to_room {
        let outcome = sync_org_to_room(client, room, file, state, options)
            .await
            .map_err(|e| CliError::Msg(e.to_string()))?;
        Ok(OrgSyncStep::OrgToRoom(outcome))
    } else {
        let outcome = sync_room_to_org(client, room, file, state)
            .await
            .map_err(|e| CliError::Msg(e.to_string()))?;
        Ok(OrgSyncStep::RoomToOrg(outcome))
    }
}

fn format_org_sync_step(step: &OrgSyncStep) -> (serde_json::Value, String, bool) {
    match step {
        OrgSyncStep::OrgToRoom(OrgToRoomOutcome::IgnoredEphemeral)
        | OrgSyncStep::RoomToOrg(RoomToOrgOutcome::IgnoredEphemeral) => (
            serde_json::json!({ "outcome": "ignored_ephemeral" }),
            "org-sync: ignored Emacs lock or autosave path".into(),
            false,
        ),
        OrgSyncStep::OrgToRoom(OrgToRoomOutcome::DeferredLock { lock_path })
        | OrgSyncStep::RoomToOrg(RoomToOrgOutcome::DeferredLock { lock_path }) => (
            serde_json::json!({
                "outcome": "deferred_lock",
                "lock_path": lock_path.to_string_lossy(),
            }),
            format!(
                "org-sync: deferred while Emacs lock {} exists",
                lock_path.display()
            ),
            false,
        ),
        OrgSyncStep::RoomToOrg(RoomToOrgOutcome::DeferredLocalEdits) => (
            serde_json::json!({ "outcome": "deferred_local_edits" }),
            "org-sync: deferred write-back due to local edits".into(),
            false,
        ),
        OrgSyncStep::RoomToOrg(RoomToOrgOutcome::Unchanged) => (
            serde_json::json!({ "outcome": "unchanged" }),
            "org-sync: unchanged".into(),
            false,
        ),
        OrgSyncStep::RoomToOrg(RoomToOrgOutcome::Written { tasks_synced }) => (
            serde_json::json!({
                "outcome": "written",
                "tasks_synced": tasks_synced,
            }),
            format!("org-sync: wrote {tasks_synced} task(s) from room to org"),
            false,
        ),
        OrgSyncStep::OrgToRoom(OrgToRoomOutcome::Synced {
            created,
            updated,
            transitioned,
            labeled,
            wrote_back,
        }) => (
            serde_json::json!({
                "outcome": "synced",
                "created": created.iter().map(|id| id.as_str()).collect::<Vec<_>>(),
                "updated": updated.iter().map(|id| id.as_str()).collect::<Vec<_>>(),
                "transitioned": transitioned.iter().map(|id| id.as_str()).collect::<Vec<_>>(),
                "labeled": labeled.iter().map(|id| id.as_str()).collect::<Vec<_>>(),
                "wrote_back": wrote_back,
            }),
            format!(
                "org-sync: created={} updated={} transitioned={} labeled={} wrote_back={}",
                created.len(),
                updated.len(),
                transitioned.len(),
                labeled.len(),
                wrote_back
            ),
            false,
        ),
        OrgSyncStep::OrgToRoom(OrgToRoomOutcome::Conflict {
            applied,
            conflicts,
            sidecar_path,
        }) => {
            let details: Vec<String> = conflicts
                .iter()
                .map(|c| format!("{} ({})", c.org_id, c.detail))
                .collect();
            let payload = serde_json::json!({
                "outcome": "conflict",
                "applied": applied.iter().map(|id| id.as_str()).collect::<Vec<_>>(),
                "conflicts": conflicts.iter().map(org_conflict_to_json).collect::<Vec<_>>(),
                "sidecar_path": sidecar_path.as_ref().map(|p| p.to_string_lossy().into_owned()),
            });
            (payload, details.join("; "), true)
        }
    }
}

#[derive(Default)]
struct OrgWatchState {
    sync: OrgSyncState,
    consecutive_errors: u32,
    last_conflict_bytes: Option<Vec<u8>>,
}

pub async fn execute_tasks_org_sync<C: Client>(
    client: &C,
    room: &str,
    file: &Path,
    watch: bool,
    interval_ms: u64,
    conflict_sidecar: bool,
    as_json: bool,
) -> Result<ExitCode, CliError> {
    let room_ref = parse_room_ref(room)?;
    let options = OrgSyncOptions {
        write_conflict_sidecar: conflict_sidecar,
        notify_principal: None,
    };

    if !watch {
        let mut state = OrgSyncState::default();
        let step = run_org_sync_step(client, &room_ref, file, &mut state, &options, None).await?;
        let (payload, summary, is_conflict) = format_org_sync_step(&step);
        if is_conflict {
            return Err(CliError::ConflictValue { summary, payload });
        }
        if as_json {
            println!(
                "{}",
                serde_json::to_string_pretty(&payload).expect("org sync json")
            );
        } else {
            println!("{summary}");
        }
        return Ok(ExitCode::SUCCESS);
    }

    const MAX_WATCH_CONSECUTIVE_ERRORS: u32 = 20;
    let sleep_dur = Duration::from_millis(interval_ms.max(50));
    let mut watch_state = OrgWatchState::default();
    loop {
        let disk_bytes = rex_wave_board::task_org::read_org_file(file).ok();
        let skip_same_conflict = match (&watch_state.last_conflict_bytes, &disk_bytes) {
            (Some(prev), Some(cur)) if prev == cur => true,
            (Some(_), Some(_)) => {
                watch_state.last_conflict_bytes = None;
                false
            }
            _ => false,
        };

        if !skip_same_conflict {
            match run_org_sync_step(
                client,
                &room_ref,
                file,
                &mut watch_state.sync,
                &options,
                disk_bytes.as_deref(),
            )
            .await
            {
                Ok(step) => {
                    watch_state.consecutive_errors = 0;
                    let (payload, summary, is_conflict) = format_org_sync_step(&step);
                    if is_conflict {
                        watch_state.last_conflict_bytes =
                            rex_wave_board::task_org::read_org_file(file)
                                .ok()
                                .or(disk_bytes);
                        if as_json {
                            eprintln!(
                                "{}",
                                serde_json::to_string(&payload).expect("conflict json")
                            );
                        } else {
                            eprintln!("error: conflict: {summary}");
                        }
                    } else {
                        watch_state.last_conflict_bytes = None;
                        if !matches!(step, OrgSyncStep::RoomToOrg(RoomToOrgOutcome::Unchanged)) {
                            if as_json {
                                println!(
                                    "{}",
                                    serde_json::to_string(&payload).expect("org sync json")
                                );
                            } else {
                                println!("{summary}");
                            }
                        }
                    }
                }
                Err(err) => {
                    watch_state.consecutive_errors += 1;
                    if !as_json {
                        eprintln!(
                            "rex-wave tasks org-sync: watch error ({}/{MAX_WATCH_CONSECUTIVE_ERRORS})",
                            watch_state.consecutive_errors
                        );
                    }
                    print_error(&err, as_json);
                    if watch_state.consecutive_errors >= MAX_WATCH_CONSECUTIVE_ERRORS {
                        return Err(err);
                    }
                }
            }
        }
        tokio::select! {
            _ = tokio::signal::ctrl_c() => return Ok(ExitCode::SUCCESS),
            () = tokio::time::sleep(sleep_dur) => {}
        }
    }
}
