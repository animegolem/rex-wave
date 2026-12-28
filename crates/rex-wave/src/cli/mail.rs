use super::auth::resolve_cli_credential;
use super::format::CliError;
use super::parse::read_cli_text;
use rex_wave_api::{presence::HouseProfile, read::Read, *};
use rex_wave_mailbridge::{
    AliasMap, IncarnationAffinity, Presence, PresenceState, ReadOnlyInterchange, RetryState,
    RingPolicy, SandboxError, ShadowWatchTracker, check_gate1_fixtures_with_profile,
    compare_shadow_with_mailwatch_seen, extract_shadow_aliases, load_house_profile,
    load_protected_roots, migrate_verify_interchange, parse_acks_jsonl,
    parse_mailwatch_seen_sources, rebuild_mail_from_mirror, run_shadow_pass, score_shadow_jsonl,
    seed_records_from_interchange_with_options,
};
use rex_wave_runtime::{Decider, EntryMeta};
use rex_wave_transport::{Endpoint, RemoteClient};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

/// The largest `mail shadow --watch` log resumed.
const MAX_SHADOW_LOG_BYTES: u64 = 256 * 1024 * 1024;

pub(super) fn format_outside_shadow_err(
    out: &Path,
    interchange_root: &Path,
    err: rex_wave_fs::OutsideError,
) -> CliError {
    use rex_wave_fs::OutsideError;
    match err {
        OutsideError::Inside(_, ref root) => CliError::Refused(format!(
            "refusing to write shadow output {} inside read-only interchange {}",
            out.display(),
            if root.as_os_str().is_empty() {
                interchange_root.display()
            } else {
                root.display()
            }
        )),
        OutsideError::Symlink(_) => CliError::Refused(format!(
            "refusing to write shadow output through symlink {}",
            out.display()
        )),
        OutsideError::ParentDir(_) => CliError::Refused(format!(
            "refusing shadow output {} containing '..' parent traversal",
            out.display()
        )),
        other => CliError::Msg(format!("shadow output {}: {other}", out.display())),
    }
}

/// Read-only verification that shadow output `out` resolves outside
/// `interchange_root` without creating or mutating any filesystem entries.
fn verify_shadow_out_target(out: &Path, interchange_root: &Path) -> Result<PathBuf, CliError> {
    rex_wave_fs::OutsidePath::verify(out, interchange_root)
        .map(|p| p.path().to_path_buf())
        .map_err(|e| format_outside_shadow_err(out, interchange_root, e))
}

fn write_file_atomic_outside(
    target: &Path,
    interchange_root: &Path,
    bytes: &[u8],
) -> Result<(), CliError> {
    rex_wave_fs::write_outside_atomic_confined(target, interchange_root, bytes, 0o644)
        .map(|_| ())
        .map_err(|e| format_outside_shadow_err(target, interchange_root, e))
}

struct ShadowWatchLogFile {
    out_arg: PathBuf,
    file: std::fs::File,
    id: rex_wave_fs::FileId,
}

struct ShadowWatchState {
    log_file: Option<ShadowWatchLogFile>,
    tracker: ShadowWatchTracker,
    needs_newline: bool,
}

/// Appends `bytes` to the retained `--watch` shadow log handle after
/// read-only verification that `out_arg` still resolves outside
/// `interchange_root` to the exact same regular file `(dev, ino)` opened at
/// startup.
fn append_shadow_delta(
    log: &mut ShadowWatchLogFile,
    interchange_root: &Path,
    bytes: &[u8],
) -> Result<(), CliError> {
    assert!(!bytes.is_empty(), "callers skip empty deltas");
    let cur_target = verify_shadow_out_target(&log.out_arg, interchange_root)?;
    rex_wave_fs::verify_same_regular_nofollow(&cur_target, log.id).map_err(|e| {
        CliError::Refused(format!(
            "refusing to append shadow output to {}: {e}",
            cur_target.display()
        ))
    })?;
    log.file
        .write_all(bytes)
        .and_then(|()| log.file.sync_data())
        .map_err(|e| CliError::Msg(format!("append {}: {e}", cur_target.display())))
}

/// Opens and retains the `--watch` append log handle (`O_NOFOLLOW`), hydrating
/// a [`ShadowWatchTracker`] from any existing bytes on that exact handle so a
/// restarted watcher appends only new transitions.
fn open_shadow_watch_log(
    out: &Path,
    interchange_root: &Path,
) -> Result<ShadowWatchState, CliError> {
    let (final_target, file, meta) =
        rex_wave_fs::open_outside_rw_append_confined(out, interchange_root, 0o644)
            .map_err(|e| format_outside_shadow_err(out, interchange_root, e))?;
    let id = rex_wave_fs::file_id(&meta);
    let reader_copy = file.try_clone().map_err(|e| {
        CliError::Msg(format!(
            "clone shadow --watch output handle {}: {e}",
            final_target.display()
        ))
    })?;
    let raw_bytes =
        rex_wave_fs::read_open_bounded(&final_target, reader_copy, &meta, MAX_SHADOW_LOG_BYTES)
            .map_err(|e| {
                CliError::Refused(format!(
                    "refusing shadow --watch output {}: {e}",
                    final_target.display()
                ))
            })?;
    let existing = String::from_utf8(raw_bytes).map_err(|_| {
        CliError::Refused(format!(
            "refusing shadow --watch output {}: not UTF-8",
            final_target.display()
        ))
    })?;
    let tracker = ShadowWatchTracker::from_existing_jsonl(&existing).map_err(|e| {
        CliError::Msg(format!(
            "cannot resume shadow --watch log {}: {e}; move it aside or repair it",
            final_target.display()
        ))
    })?;
    let needs_newline = !existing.is_empty() && !existing.ends_with('\n');
    Ok(ShadowWatchState {
        log_file: Some(ShadowWatchLogFile {
            out_arg: out.to_path_buf(),
            file,
            id,
        }),
        tracker,
        needs_newline,
    })
}

/// Persistent incremental `StreamId::Presence` reader for `mail shadow --watch`,
/// reusing one UDS connection across ticks instead of reconnecting and replaying
/// from `Seq::ORIGIN` every poll interval.
struct PresenceTail {
    house: HouseProfile,
    state: PresenceState,
    after: Seq,
    client: Option<RemoteClient>,
}

impl PresenceTail {
    fn new() -> Result<Self, CliError> {
        let house = load_house_profile()?;
        let state = PresenceState::with_house_profile(house.clone());
        Ok(Self {
            house,
            state,
            after: Seq::ORIGIN,
            client: None,
        })
    }

    async fn poll(
        &mut self,
        sock_path: &Path,
        explicit_token: Option<&str>,
        offline: bool,
    ) -> Result<(&PresenceState, bool), CliError> {
        if offline {
            return Ok((&self.state, false));
        }
        if self.client.is_none() {
            self.connect(sock_path, explicit_token).await?;
        }
        match self.drain_new_events().await {
            Ok(()) => Ok((&self.state, true)),
            Err(ApiError::Transport(_)) => {
                // Reconnect once and reset cursor in case the daemon restarted with a new journal.
                self.client = None;
                self.state = PresenceState::with_house_profile(self.house.clone());
                self.after = Seq::ORIGIN;
                self.connect(sock_path, explicit_token).await?;
                self.drain_new_events().await?;
                Ok((&self.state, true))
            }
            Err(err) => Err(CliError::Api(err)),
        }
    }

    async fn connect(
        &mut self,
        sock_path: &Path,
        explicit_token: Option<&str>,
    ) -> Result<(), CliError> {
        let cred = resolve_cli_credential(sock_path, explicit_token)?;
        match RemoteClient::connect(Endpoint::Unix(sock_path.to_path_buf()), cred, "mail-shadow")
            .await
        {
            Ok(c) => {
                self.client = Some(c);
                Ok(())
            }
            Err(ApiError::Transport(msg)) => Err(CliError::Msg(format!(
                "mail shadow: daemon socket {} unreachable ({msg}); start the daemon or pass --offline for empty presence",
                sock_path.display()
            ))),
            Err(e) => Err(CliError::Api(e)),
        }
    }

    async fn drain_new_events(&mut self) -> Result<(), ApiError> {
        let client = self
            .client
            .as_ref()
            .expect("client connected before drain_new_events");
        loop {
            let page = client
                .call(Read::stream(StreamId::Presence, self.after, Some(1000)))
                .await?;
            if page.entries.is_empty() {
                break;
            }
            for env in page.entries {
                self.after = env.seq;
                if let Event::Presence(ev) = &env.event {
                    let meta = EntryMeta {
                        seq: env.seq,
                        at: env.at,
                        by: env.by.clone(),
                    };
                    Presence::evolve(&mut self.state, ev, &meta);
                }
            }
        }
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn execute_mail_shadow(
    interchange: &Path,
    out: &Path,
    watch: bool,
    interval_ms: u64,
    offline: bool,
    sock_path: &Path,
    explicit_token: Option<&str>,
    as_json: bool,
) -> Result<ExitCode, CliError> {
    let ro = ReadOnlyInterchange::open(interchange)
        .map_err(|e| CliError::Msg(format!("open read-only interchange: {e}")))?;
    if out != Path::new("-") {
        verify_shadow_out_target(out, ro.root())?;
    }
    let policy = RingPolicy::default();
    let affinity = IncarnationAffinity::new();
    let retry_state = RetryState::new();
    let sleep_dur = Duration::from_millis(interval_ms.max(100));
    let to_stdout = out == Path::new("-");
    let mut presence_tail = PresenceTail::new()?;
    // `--watch` appends transitions (a fresh tracker for stdout); `--once`
    // keeps the atomic snapshot overwrite.
    let mut watch_state: Option<ShadowWatchState> = match (watch, to_stdout) {
        (false, _) => None,
        (true, true) => Some(ShadowWatchState {
            log_file: None,
            tracker: ShadowWatchTracker::new(),
            needs_newline: false,
        }),
        (true, false) => Some(open_shadow_watch_log(out, ro.root())?),
    };

    loop {
        let (presence, live_presence) = presence_tail
            .poll(sock_path, explicit_token, offline)
            .await?;
        let aliases = AliasMap::from_presence(presence);
        let now = rex_wave_runtime::now();
        let report = run_shadow_pass(
            &ro,
            presence,
            &affinity,
            &retry_state,
            &policy,
            &aliases,
            now,
        )
        .map_err(|e| CliError::Msg(format!("shadow pass: {e}")))?;
        let mut appended_decisions: Option<usize> = None;
        if let Some(ws) = watch_state.as_mut() {
            let delta = ws
                .tracker
                .observe_pass(&report.decisions, &aliases, now)
                .map_err(|e| CliError::Msg(format!("shadow watch: {e}")))?;
            appended_decisions = Some(delta.decision_lines);
            match ws.log_file.as_mut() {
                None => {
                    print!("{}", delta.jsonl);
                    let _ = std::io::stdout().flush();
                }
                Some(log_file) if !delta.jsonl.is_empty() => {
                    let mut bytes = Vec::with_capacity(delta.jsonl.len() + 1);
                    if ws.needs_newline {
                        bytes.push(b'\n');
                    }
                    bytes.extend_from_slice(delta.jsonl.as_bytes());
                    append_shadow_delta(log_file, ro.root(), &bytes)?;
                    ws.needs_newline = false;
                }
                Some(_) => {}
            }
        } else if to_stdout {
            print!("{}", report.to_jsonl_with_aliases(&aliases));
            let _ = std::io::stdout().flush();
        } else {
            let jsonl = report.to_jsonl_with_aliases(&aliases);
            write_file_atomic_outside(out, ro.root(), jsonl.as_bytes())?;
        }
        if to_stdout && report.unseated_addressees != 0 {
            eprintln!(
                "mail shadow: unseated_addressees={} unseated_recipients={}",
                report.unseated_addressees,
                serde_json::json!(report.unseated_recipients)
            );
        }
        if !to_stdout {
            if as_json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "interchange": ro.root().to_string_lossy(),
                        "out": out.to_string_lossy(),
                        "live_presence": live_presence,
                        "letters_scanned": report.letters_scanned,
                        "unseated_addressees": report.unseated_addressees,
                        "unseated_recipients": report.unseated_recipients,
                        "acks_records": report.acks_report.records.len(),
                        "acks_skipped_lines": report.acks_report.skipped_lines.len(),
                        "decisions": report.decisions.len(),
                        "appended_decisions": appended_decisions,
                    }))
                    .expect("shadow summary json")
                );
            } else {
                let appended = appended_decisions
                    .map(|n| format!(" appended_decisions={n}"))
                    .unwrap_or_default();
                println!(
                    "mail shadow: scanned={} unseated_addressees={} unseated_recipients={} acks={} skipped_ack_lines={} decisions={}{} live_presence={} out={}",
                    report.letters_scanned,
                    report.unseated_addressees,
                    serde_json::json!(report.unseated_recipients),
                    report.acks_report.records.len(),
                    report.acks_report.skipped_lines.len(),
                    report.decisions.len(),
                    appended,
                    live_presence,
                    out.display()
                );
            }
        }
        if !watch {
            return Ok(ExitCode::SUCCESS);
        }
        tokio::select! {
            _ = tokio::signal::ctrl_c() => return Ok(ExitCode::SUCCESS),
            () = tokio::time::sleep(sleep_dur) => {}
        }
    }
}

fn map_sandbox_error(context: &str, err: SandboxError) -> CliError {
    match err {
        SandboxError::Production(_) | SandboxError::Config(_) | SandboxError::Unmarked(_) => {
            CliError::Refused(format!("{context}: {err}"))
        }
        SandboxError::Io(msg) => CliError::Msg(format!("{context}: {msg}")),
    }
}

fn build_offline_alias_map(interchange: Option<&Path>) -> AliasMap {
    let house = load_house_profile().unwrap_or_default();
    let mut pairs: Vec<(String, String)> = Vec::new();
    for (canon, aliases) in &house.aliases {
        pairs.push((canon.as_str().to_owned(), canon.as_str().to_owned()));
        for alias in aliases {
            pairs.push((alias.as_str().to_owned(), canon.as_str().to_owned()));
        }
    }
    if let Some(dir) = interchange
        && let Ok(plan) = seed_records_from_interchange_with_options(dir, None, &house)
    {
        for claim in plan.claims {
            let canon = claim.seat.as_str().to_owned();
            pairs.push((canon.clone(), canon.clone()));
            for alias in claim.aliases {
                pairs.push((alias.as_str().to_owned(), canon.clone()));
            }
        }
    }
    AliasMap::from_pairs(pairs.iter().map(|(a, c)| (a.as_str(), c.as_str())))
        .with_operator_seat(house.operator_seat)
}

pub fn execute_mail_rebuild(
    from: &Path,
    journal: &Path,
    as_json: bool,
) -> Result<ExitCode, CliError> {
    let protection = load_protected_roots().map_err(|e| map_sandbox_error("mail rebuild", e))?;
    let aliases = build_offline_alias_map(Some(from));
    let report = rebuild_mail_from_mirror(from, journal, &aliases, &protection)
        .map_err(|e| map_sandbox_error("mail rebuild", e))?;
    if as_json {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).expect("rebuild report json")
        );
    } else {
        println!(
            "mail rebuild: messages={} acks={} flagged={} dm_rooms={} thread_channels={} fts={} journal={}",
            report.messages_rebuilt,
            report.acks_rebuilt,
            report.mutated_after_ack_flagged,
            report.dm_rooms_projected,
            report.thread_channels_projected,
            report.fts_indexed,
            report.journal_path.display()
        );
    }
    Ok(ExitCode::SUCCESS)
}

pub fn execute_mail_migrate_verify(
    interchange: &Path,
    work_dir: Option<&Path>,
    as_json: bool,
) -> Result<ExitCode, CliError> {
    let protection =
        load_protected_roots().map_err(|e| map_sandbox_error("mail migrate-verify", e))?;
    let aliases = build_offline_alias_map(Some(interchange));
    let _temp_guard: Option<tempfile::TempDir>;
    let target_work: PathBuf = match work_dir {
        Some(dir) => {
            _temp_guard = None;
            dir.to_path_buf()
        }
        None => {
            let td = tempfile::Builder::new()
                .prefix("rex-wave-migrate-verify-")
                .tempdir()
                .map_err(|e| CliError::Msg(format!("create temporary work directory: {e}")))?;
            let path = td.path().to_path_buf();
            _temp_guard = Some(td);
            path
        }
    };
    let report = migrate_verify_interchange(interchange, &target_work, &aliases, &protection)
        .map_err(|e| map_sandbox_error("mail migrate-verify", e))?;
    if as_json {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).expect("migrate-verify report json")
        );
    } else {
        println!(
            "mail migrate-verify: scanned={} unique_sha256={} duplicates={} imported_acks={} flagged={} dm_rooms={} channels={} rebuilt_msgs={} rebuilt_acks={} blob_parity={}/{} wt_parity={}/{} fts_hits={} parity_ok={}",
            report.source_files_scanned,
            report.unique_sha256_count,
            report.duplicate_content_copies,
            report.imported_acks,
            report.imported_mutated_after_ack,
            report.imported_dm_rooms,
            report.imported_thread_channels,
            report.rebuilt_messages,
            report.rebuilt_acks,
            report.blob_parity_count,
            report.unique_sha256_count,
            report.working_tree_parity_count,
            report.expected_working_tree_count,
            report.fts_sample_query_hits,
            report.parity_ok,
        );
        println!(
            "source_ack_lines_total={} source_ack_lines_parsed={} source_ack_lines_skipped={} source_ack_records={} ack_reason_counts={} unaccounted_ack_rows={}",
            report.source_ack_lines_total,
            report.source_ack_lines_parsed,
            report.source_ack_lines_skipped,
            report.source_ack_records,
            serde_json::json!(report.ack_reason_counts),
            report.unaccounted_ack_rows
        );
        println!(
            "unseated_recipient_tokens={} unseated_recipients={}",
            report.unseated_recipient_tokens,
            serde_json::json!(report.unseated_recipients)
        );
    }
    if report.parity_ok {
        Ok(ExitCode::SUCCESS)
    } else {
        Ok(ExitCode::FAILURE)
    }
}

pub fn execute_mail_score(
    shadow_path: &Path,
    acks_path: &Path,
    fixtures_path: Option<&Path>,
    mailwatch_seen_paths: &[PathBuf],
    as_json: bool,
) -> Result<ExitCode, CliError> {
    let shadow_text = read_cli_text(shadow_path)
        .map_err(|e| CliError::Msg(format!("read shadow {}: {e}", shadow_path.display())))?;
    let acks_text = read_cli_text(acks_path)
        .map_err(|e| CliError::Msg(format!("read acks {}: {e}", acks_path.display())))?;
    let aliases = extract_shadow_aliases(&shadow_text).map_err(CliError::Msg)?;
    let acks_report = parse_acks_jsonl(&acks_text, &aliases);
    let ack_index = acks_report.index();
    let score = score_shadow_jsonl(&shadow_text, &ack_index, &aliases).map_err(CliError::Msg)?;

    let fixtures = match fixtures_path {
        Some(path) => {
            let house = load_house_profile()
                .map_err(|e| CliError::Msg(format!("load house profile: {e}")))?;
            let raw = read_cli_text(path)
                .map_err(|e| CliError::Msg(format!("read fixtures {}: {e}", path.display())))?;
            Some(check_gate1_fixtures_with_profile(&raw, &house).map_err(CliError::Msg)?)
        }
        None => None,
    };

    let mailwatch_seen = if mailwatch_seen_paths.is_empty() {
        None
    } else {
        let mut texts = Vec::with_capacity(mailwatch_seen_paths.len());
        for path in mailwatch_seen_paths {
            let raw = read_cli_text(path).map_err(|e| {
                CliError::Msg(format!("read mailwatch seen {}: {e}", path.display()))
            })?;
            texts.push((path.display().to_string(), raw));
        }
        let sources: Vec<(&str, &str)> = texts
            .iter()
            .map(|(label, raw)| (label.as_str(), raw.as_str()))
            .collect();
        let seen_idx = parse_mailwatch_seen_sources(&sources, &aliases).map_err(CliError::Msg)?;
        Some(
            compare_shadow_with_mailwatch_seen(&shadow_text, &seen_idx, &aliases)
                .map_err(CliError::Msg)?,
        )
    };

    if as_json {
        let mut root = serde_json::json!({
            "shadow_score": score.to_json_value(),
            "acks": {
                "total_lines": acks_report.total_lines,
                "blank_lines": acks_report.blank_lines,
                "non_ack_rows": acks_report.non_ack_rows,
                "records_parsed": acks_report.records.len(),
                "skipped_lines": acks_report.skipped_lines.len(),
            },
        });
        if let Some(ref fx) = fixtures
            && let Some(obj) = root.as_object_mut()
        {
            obj.insert("fixtures".to_owned(), fx.to_json_value());
        }
        if let Some(ref mw) = mailwatch_seen
            && let Some(obj) = root.as_object_mut()
        {
            obj.insert("mailwatch_seen".to_owned(), mw.to_json_value());
        }
        println!(
            "{}",
            serde_json::to_string_pretty(&root).expect("score json")
        );
    } else {
        println!(
            "mail score: decisions={} rings={} referents_rung={} confirmed_acked={} pending_ack={} skipped_acked={} receipt_only={} dormant_or_retired={} pre_horizon={} operator_surface={} non_seat_target={} mutated_after_ack={} deferred={} unrung_alerts={} unrung_caught={} unrung_already_acked={} missing_referent={}",
            score.total_decisions,
            score.rings_emitted,
            score.referents_rung,
            score.ring_referents_confirmed_acked,
            score.ring_referents_pending_ack,
            score.skipped_already_acked,
            score.skipped_receipt_only,
            score.skipped_dormant_or_retired,
            score.skipped_pre_horizon,
            score.skipped_operator_surface,
            score.skipped_non_seat_target,
            score.mutated_after_ack_flags,
            score.deferred,
            score.unrung_alerts,
            score.unrung_referents_caught,
            score.unrung_referents_already_acked,
            score.missing_referent_refusals,
        );
        println!(
            "acks: lines={} blank={} non_ack={} records={} skipped={}",
            acks_report.total_lines,
            acks_report.blank_lines,
            acks_report.non_ack_rows,
            acks_report.records.len(),
            acks_report.skipped_lines.len(),
        );
        if let Some(ref mw) = mailwatch_seen {
            println!(
                "mailwatch seen: entries={} shadow_ring_referents={} agreed_rung={} own_knocker={} deferred_or_unrung={} other={} absent={}",
                mw.seen_entries,
                mw.shadow_ring_referents,
                mw.agreed_rung,
                mw.own_knocker_in_mailwatch,
                mw.deferred_or_unrung_in_mailwatch,
                mw.other_in_mailwatch,
                mw.absent_in_mailwatch,
            );
        }
        if let Some(ref fx) = fixtures {
            println!(
                "fixtures: {}/{} Gate 1 cases registered (fixture_ids_registered={}, missing={}, unknown={})",
                fx.covered_cases,
                fx.total_cases,
                fx.fixture_ids_registered(),
                fx.missing_case_ids.len(),
                fx.unknown_case_ids.len(),
            );
        }
    }
    if fixtures
        .as_ref()
        .is_some_and(|fx| !fx.fixture_ids_registered())
    {
        return Ok(ExitCode::from(1));
    }
    Ok(ExitCode::SUCCESS)
}
