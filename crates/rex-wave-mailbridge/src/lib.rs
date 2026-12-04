//! # rex-wave-mailbridge
//!
//! Non-production sandboxed canon mail service ([`SandboxRoot`], [`MailBridge`]),
//! `mailbox.item.schema.json` v1 projection ([`project`], [`wake_id`], [`bell_meta`]),
//! [`BellCourier`] scheduled wake delivery, `Family::Presence` decider
//! ([`presence::Presence`]), tolerant `acks.jsonl` parsing ([`acks`]),
//! structurally read-only shadow reactor ([`shadow`]), and Gate 2 scorer ([`score`]).

pub mod acks;
mod bridge;
pub mod couriers;
pub mod frontmatter;
mod legacy;
pub mod mail;
pub mod presence;
pub mod score;
pub mod shadow;

/// Backwards-compatible module alias for [`mail`].
pub use mail as dissolved;

pub use acks::{
    AckIndex, AckRecord, AcksParseReport, AliasMap, NormalizedLetterPath, SkippedAckLine,
    letter_paths_match, normalize_letter_path, normalize_seat_token, parse_acks_jsonl,
};
pub use bridge::MailBridge;
pub use couriers::{
    COURIER_CLAIM_SCHEMA, COURIER_HUB_SENDER_ADDRESS, CourierHub, CourierHubConfig,
    CourierHubHandle, CourierReply, DEFAULT_COURIER_TIMEOUT_MS, DEFAULT_DEFER_BACKOFF_MS,
    DEFAULT_DEGRADED_THRESHOLD, DEFAULT_MAX_DEFER_TRIES, DEFAULT_MAX_REFERENTS_PER_RING,
    DeliveryClaim, DeliveryReferent, DiscoveredCourier, MAX_COURIER_STDOUT_BYTES,
    MachineMailSyncState, RouteClaim, RouteSyncTable, RouteWithdrawal, discover_couriers_dir,
    effective_couriers_dir_for, invoke_courier_script, parse_courier_stdout, resolve_adapter_name,
    resolve_courier_executable,
};
pub use frontmatter::{
    FrontmatterDoc, FrontmatterEntry, RecipientCandidate, parse_recipient_list, unquote_yaml,
    yaml_quote, yaml_quote_if_needed, yaml_quote_inline,
};
pub use legacy::{
    BellCourier, SandboxRoot, bell_meta, bind_wake_bell_sink, project, render_letter,
    serve_wake_bell_sink, serve_wake_bell_sink_listener, wake_id,
};
pub use mail::{
    AckTargetResolution, ClaimedDropFile, CommittedAckRecord, CommittedMailEntry,
    CourierCounterState, DEFAULT_COURIER_DEGRADED_THRESHOLD, DiskMailFile, DiskReconcileInputs,
    DiskScanCache, MailMigrateVerifyReport, MailRebuildReport, MailState, MirrorIndexRecord,
    MirrorTarget, PendingReconcileWork, RoomProjectionOutcome, SendBinding,
    delivery_notices_for_seats, derive_mail_room, execute_reconcile_exports,
    finish_claimed_drop_file, format_mail_room_body, has_emacs_lock, is_emacs_lock_or_autosave,
    mail_room_labels, mail_snippet, message_raw_bytes, migrate_verify_interchange,
    parse_mail_index_jsonl, parse_mail_message_from_bytes, project_message_to_room_service,
    project_message_to_room_service_checked, project_messages_to_journal_rooms,
    project_messages_to_journal_rooms_with_authors, rebuild_mail_from_mirror,
    reconcile_commit_phase, reconcile_mail_store, scan_and_claim_drop_dir, scan_object_blobs,
    scan_object_blobs_cached, scan_working_tree_cached, scan_working_tree_dir,
    synthesize_mail_message,
};
pub use presence::{
    ClaudeSessionFile, DEFAULT_LEASE_TTL_MS, DEFAULT_MACHINE_ID, DeliveryRouteDecision,
    DeliveryStatus, DropRecord, HOUSE_PROFILE_MAX_BYTES, IncarnationAffinity, Presence,
    PresenceService, PresenceState, SeedInterchangePlan, current_process_start, default_machine_id,
    format_delivery_status, house_profile_path_from, is_process_alive, load_claude_session_file,
    load_claude_session_file_from, load_house_profile, load_house_profile_from,
    normalize_proc_start, parse_claude_session_json, proc_start_matches, query_process_start,
    route_binding_for_delivery_on_machine, sanitize_machine_id,
    seed_records_from_interchange_with_options, seed_records_from_interchange_with_profile,
    select_binding_for_delivery, select_binding_for_delivery_on_machine, sender_delivery_notice,
    try_query_process_start,
};
pub use rex_wave_fs::{
    MAX_PROTECTED_ROOTS, ProtectedRootsGuard, Protection, SandboxError, load_protected_roots,
    load_protected_roots_from, parse_protected_roots, protected_roots_file, resolve_links,
};
pub use score::{
    FixtureCoverageReport, GATE1_CASE_IDS, GATE1_CASE_TESTS, MailwatchComparisonReport,
    MailwatchSeenIndex, ShadowScoreReport, check_gate1_fixtures, check_gate1_fixtures_with_profile,
    compare_shadow_with_mailwatch_seen, extract_shadow_aliases, parse_mailwatch_seen_jsonl,
    parse_mailwatch_seen_sources, score_shadow_against_acks, score_shadow_jsonl,
};
pub use shadow::{
    DEFAULT_DIGEST_THRESHOLD, DEFAULT_RECONNECT_GRACE_MS, DEFAULT_RETRY_DEADLINE_MS, DeferKind,
    DeferReason, LetterCandidate, ParsedLetterTime, ReadOnlyInterchange, RetryEntry, RetryState,
    RingDecision, RingDeliveryChannel, RingPolicy, RingReferent, ScannedLetter, ShadowAction,
    ShadowPassReport, ShadowWatchTracker, TimeBasis, WATCH_TRACKER_MAX_ENTRIES, WatchDecisionState,
    WatchDelta, decide_mail_ring, decide_mail_rings_for_seat, extract_letter_timestamp,
    extract_letter_timestamp_detailed, parse_recorded_datetime_ms, run_shadow_pass,
};

pub(crate) use legacy::{sanitize_topic_for_file, sha256_bytes, sha256_short16};

pub(crate) const MARKER_FILE: &str = ".rex-wave-sandbox";
pub(crate) const MAX_PROMOTE_SPAN: u64 = 1_000;
pub(crate) const MAX_HTTP_HEADER: usize = 16 * 1024;
pub(crate) const MAX_HTTP_BODY: usize = 128 * 1024;
pub(crate) const MAX_SINK_CONNS: usize = 32;

/// The largest banked wake-bell record read.
pub(crate) const MAX_BELL_FILE_BYTES: u64 = 1024 * 1024;
/// The largest single JSONL line inside `state/acks.jsonl`.
pub(crate) const MAX_ACK_LINE_BYTES: usize = 1024 * 1024;
/// The largest letter read for projection or acknowledgement.
pub(crate) const MAX_LETTER_BYTES: u64 = 16 * 1024 * 1024;
/// Mode of letters, bells and acks written into the sandbox.
pub(crate) const SANDBOX_FILE_MODE: u32 = 0o644;
/// Mode of directories created in the sandbox.
pub(crate) const SANDBOX_DIR_MODE: u32 = 0o755;
