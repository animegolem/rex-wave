use super::auth::connect_cli;
use super::format::{CliError, print_reply};
use super::parse::{MAX_CLI_INPUT_BYTES, resolve_seat_arg};
use rex_wave_api::{
    presence::{
        LivenessMode, PresenceBind, PresenceList, PresenceUnbind, RESIDENT_MANIFEST_SCHEMA,
        ResidentManifest, SeatRecord, SeatStatus, TransportEndpoint,
    },
    *,
};
use rex_wave_mailbridge::{load_house_profile, seed_records_from_interchange_with_options};
use rex_wave_transport::RemoteClient;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;
use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;

const HOLD_UNBIND_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3);

#[allow(clippy::too_many_arguments)]
pub async fn execute_presence_hold(
    client: &RemoteClient,
    seat: Option<&String>,
    machine_id: Option<&String>,
    lane: Option<&String>,
    incarnation: Option<&String>,
    takeover: bool,
    mail_horizon: Option<u64>,
    client_name: &str,
    as_json: bool,
) -> Result<ExitCode, CliError> {
    let seat_name = resolve_seat_arg(seat, client.me())?;
    let mut binding = client
        .call(PresenceBind {
            seat: seat_name.clone(),
            incarnation_id: incarnation
                .map(|raw| IncarnationId::parse(raw.as_str()))
                .transpose()?,
            machine_id: machine_id.cloned(),
            lane: lane.cloned(),
            endpoint: TransportEndpoint::UdsSession {
                conn_id: 0,
                client: client_name.to_owned(),
            },
            liveness: LivenessMode::SocketLifetime,
            ttl_ms: None,
            takeover,
            allow_fork: false,
            require_canary: false,
            mail_horizon_at: mail_horizon.map(UnixMs),
            idem: None,
        })
        .await?;
    print_reply(&WireReply::PresenceBind(binding.clone()), as_json);
    let _ = std::io::stdout().flush();

    let mut conn_rx = client.watch_connection();
    let _ = conn_rx.borrow_and_update();
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                let _ = tokio::time::timeout(
                    HOLD_UNBIND_SHUTDOWN_TIMEOUT,
                    client.call(PresenceUnbind {
                        seat: seat_name,
                        incarnation_id: binding.incarnation_id,
                        expected_epoch: Some(binding.epoch),
                        reason: Some("hold interrupted".into()),
                    }),
                )
                .await;
                return Ok(ExitCode::SUCCESS);
            }
            changed = conn_rx.changed() => match changed {
                Ok(()) => {
                    if *conn_rx.borrow_and_update() {
                        binding = client
                            .call(PresenceBind {
                                seat: seat_name.clone(),
                                incarnation_id: Some(binding.incarnation_id.clone()),
                                machine_id: machine_id.cloned(),
                                lane: lane.cloned(),
                                endpoint: TransportEndpoint::UdsSession {
                                    conn_id: 0,
                                    client: client_name.to_owned(),
                                },
                                liveness: LivenessMode::SocketLifetime,
                                ttl_ms: None,
                                takeover: false,
                                allow_fork: false,
                                require_canary: false,
                                mail_horizon_at: None,
                                idem: None,
                            })
                            .await?;
                        print_reply(&WireReply::PresenceBind(binding.clone()), as_json);
                        let _ = std::io::stdout().flush();
                    }
                }
                Err(_) => {
                    return Err(CliError::Msg(
                        "presence hold: daemon connection closed permanently".into(),
                    ));
                }
            }
        }
    }
}

fn write_file_atomic_plain(target: &Path, bytes: &[u8]) -> Result<(), CliError> {
    if let Some(parent) = target.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)
            .map_err(|e| CliError::Msg(format!("create {}: {e}", parent.display())))?;
    }
    rex_wave_fs::write_atomic_path(target, bytes, 0o644, false)
        .map_err(|e| CliError::Msg(format!("write {}: {e}", target.display())))
}

pub async fn execute_presence_seed_interchange(
    interchange: &Path,
    seats_tsv: Option<&Path>,
    dry_run: bool,
    sock_path: &Path,
    explicit_token: Option<&str>,
    as_json: bool,
) -> Result<ExitCode, CliError> {
    let house = load_house_profile()?;
    let plan = seed_records_from_interchange_with_options(interchange, seats_tsv, &house)?;
    if dry_run {
        if as_json {
            let mut val = plan.to_json_value();
            if let Some(obj) = val.as_object_mut() {
                obj.insert("dry_run".to_owned(), serde_json::Value::Bool(true));
            }
            println!(
                "{}",
                serde_json::to_string_pretty(&val).expect("seed plan json")
            );
        } else {
            println!(
                "presence seed-interchange (dry-run): {} seats from {} source(s), skipped={:?}",
                plan.claims.len(),
                plan.sources_read.len(),
                plan.skipped_targets
            );
            for c in &plan.claims {
                let aliases: Vec<&str> = c.aliases.iter().map(SeatName::as_str).collect();
                println!(
                    "  @{} aliases=[{}] verified_how={:?}",
                    c.seat,
                    aliases.join(", "),
                    c.verified_how
                );
            }
        }
        return Ok(ExitCode::SUCCESS);
    }

    let client = connect_cli(sock_path, explicit_token, "presence-seed").await?;
    if !client.me().is_operator() {
        return Err(CliError::Api(ApiError::Denied {
            principal: client.me().to_string(),
            action: "presence seed-interchange".to_owned(),
        }));
    }
    let existing = client
        .call(PresenceList {
            include_retired: true,
            ..PresenceList::default()
        })
        .await?;
    let existing_by_seat: BTreeMap<SeatName, SeatRecord> = existing
        .seats
        .into_iter()
        .map(|v| (v.record.seat.clone(), v.record))
        .collect();
    let mut existing_alias_owners: BTreeMap<SeatName, SeatName> = BTreeMap::new();
    for (seat, rec) in &existing_by_seat {
        existing_alias_owners.insert(seat.clone(), seat.clone());
        for alias in &rec.aliases {
            existing_alias_owners.insert(alias.value.clone(), seat.clone());
        }
    }

    let mut applied = Vec::new();
    let mut skipped_retired = Vec::new();
    let mut skipped_conflicts = Vec::new();
    for mut claim in plan.claims {
        if let Some(prev) = existing_by_seat.get(&claim.seat) {
            if prev.status == SeatStatus::Retired {
                skipped_retired.push(claim.seat.as_str().to_owned());
                continue;
            }
            claim.status = Some(prev.status);
            let mut merged: BTreeSet<SeatName> =
                prev.aliases.iter().map(|a| a.value.clone()).collect();
            for a in claim.aliases {
                if existing_alias_owners
                    .get(&a)
                    .is_none_or(|owner| owner == &claim.seat)
                {
                    merged.insert(a);
                }
            }
            claim.aliases = merged.into_iter().collect();
        } else {
            if let Some(owner) = existing_alias_owners.get(&claim.seat)
                && owner != &claim.seat
            {
                skipped_conflicts.push(format!("{} (alias of {})", claim.seat, owner));
                continue;
            }
            claim.aliases.retain(|a| {
                existing_alias_owners
                    .get(a)
                    .is_none_or(|owner| owner == &claim.seat)
            });
        }
        let rec = client.call(claim).await?;
        existing_alias_owners.insert(rec.seat.clone(), rec.seat.clone());
        for alias in &rec.aliases {
            existing_alias_owners.insert(alias.value.clone(), rec.seat.clone());
        }
        applied.push(rec);
    }

    if as_json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "dry_run": false,
                "sources_read": plan
                    .sources_read
                    .iter()
                    .map(|p| p.to_string_lossy().into_owned())
                    .collect::<Vec<_>>(),
                "skipped_targets": plan.skipped_targets,
                "skipped_retired": skipped_retired,
                "skipped_conflicts": skipped_conflicts,
                "applied_count": applied.len(),
                "seats": applied,
            }))
            .expect("seed applied json")
        );
    } else {
        println!(
            "presence seed-interchange: applied {} seat(s), skipped_targets={:?}, skipped_retired={:?}, skipped_conflicts={:?}",
            applied.len(),
            plan.skipped_targets,
            skipped_retired,
            skipped_conflicts
        );
    }
    Ok(ExitCode::SUCCESS)
}

pub async fn execute_presence_export_manifest(
    path: &Path,
    include_retired: bool,
    sock_path: &Path,
    explicit_token: Option<&str>,
    as_json: bool,
) -> Result<ExitCode, CliError> {
    let client = connect_cli(sock_path, explicit_token, "presence-export-manifest").await?;
    let snap = client
        .call(PresenceList {
            include_retired,
            ..PresenceList::default()
        })
        .await?;
    let records: Vec<_> = snap.seats.iter().map(|v| &v.record).collect();
    let manifest = ResidentManifest::from_records(records);
    let mut pretty =
        serde_json::to_string_pretty(&manifest).expect("resident manifest json serialization");
    pretty.push('\n');

    if path == Path::new("-") {
        print!("{pretty}");
        let _ = std::io::stdout().flush();
    } else {
        write_file_atomic_plain(path, pretty.as_bytes())?;
        if as_json {
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "schema": manifest.schema,
                    "path": path.to_string_lossy(),
                    "seat_count": manifest.seats.len(),
                }))
                .expect("export summary json")
            );
        } else {
            println!(
                "presence export-manifest: wrote {} seat(s) to {}",
                manifest.seats.len(),
                path.display()
            );
        }
    }
    Ok(ExitCode::SUCCESS)
}

pub async fn execute_presence_import_manifest(
    path: &Path,
    dry_run: bool,
    sock_path: &Path,
    explicit_token: Option<&str>,
    as_json: bool,
) -> Result<ExitCode, CliError> {
    let raw = rex_wave_fs::read_regular_string(path, MAX_CLI_INPUT_BYTES).map_err(|e| {
        CliError::Msg(format!(
            "refusing to read manifest file {}: {e}",
            path.display()
        ))
    })?;
    let manifest: ResidentManifest = serde_json::from_str(&raw)
        .map_err(|e| CliError::Msg(format!("parse manifest {}: {e}", path.display())))?;
    if manifest.schema != RESIDENT_MANIFEST_SCHEMA {
        return Err(CliError::Msg(format!(
            "unsupported resident manifest schema '{}' (expected '{}')",
            manifest.schema, RESIDENT_MANIFEST_SCHEMA
        )));
    }
    let mut seen_seats = BTreeSet::new();
    for entry in &manifest.seats {
        if !seen_seats.insert(entry.seat.clone()) {
            return Err(CliError::Msg(format!(
                "duplicate seat '{}' in manifest {}",
                entry.seat,
                path.display()
            )));
        }
    }

    if dry_run {
        if as_json {
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "dry_run": true,
                    "schema": manifest.schema,
                    "path": path.to_string_lossy(),
                    "seat_count": manifest.seats.len(),
                    "seats": manifest.seats,
                }))
                .expect("import dry-run json")
            );
        } else {
            println!(
                "presence import-manifest (dry-run): {} seat(s) validated from {}",
                manifest.seats.len(),
                path.display()
            );
        }
        return Ok(ExitCode::SUCCESS);
    }

    let client = connect_cli(sock_path, explicit_token, "presence-import-manifest").await?;
    if !client.me().is_operator() {
        return Err(CliError::Api(ApiError::Denied {
            principal: client.me().to_string(),
            action: "presence import-manifest".to_owned(),
        }));
    }
    let mut imported = Vec::with_capacity(manifest.seats.len());
    for entry in manifest.seats {
        let rec = client.call(entry.into_claim(None)).await?;
        imported.push(rec);
    }

    if as_json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "dry_run": false,
                "schema": manifest.schema,
                "path": path.to_string_lossy(),
                "imported_count": imported.len(),
                "seats": imported,
            }))
            .expect("import summary json")
        );
    } else {
        println!(
            "presence import-manifest: imported {} seat(s) from {}",
            imported.len(),
            path.display()
        );
    }
    Ok(ExitCode::SUCCESS)
}
