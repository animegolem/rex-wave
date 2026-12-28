use clap::{Parser, Subcommand};
use rex_wave::daemon;
use rex_wave_api::{RoleName, SeatName, WaveSlug};
use std::net::SocketAddr;
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(
    name = "rex-wave",
    version = env!("REX_WAVE_VERSION"),
    about = "Waves, #channels, DMs, kanban, tasks, presence, and notifications for BB + T3 + Rex"
)]
pub struct Cli {
    /// Daemon Unix socket path (default: `$XDG_STATE_HOME/rex-wave/daemon.sock`; on macOS, must share `/tmp`'s filesystem).
    #[arg(long, global = true, env = "REX_WAVE_SOCKET")]
    pub socket: Option<PathBuf>,
    /// Capability token for seat or worker authentication (falls back to `REX_WAVE_WORKER_THREAD_ID` / `T3CODE_THREAD_ID` worker token, then Unix peer UID).
    #[arg(long, global = true, env = "REX_WAVE_TOKEN")]
    pub token: Option<String>,
    /// Emit machine-readable JSON replies instead of human summaries.
    #[arg(long, global = true)]
    pub json: bool,
    #[command(subcommand)]
    pub cmd: Cmd,
}

#[derive(Subcommand, Debug)]
pub enum Cmd {
    /// Run the daemon composition root.
    Daemon(daemon::DaemonArgs),
    /// Open the two-pane Rex TUI (`--self-test` runs standalone against an in-process fixture).
    /// Automatically starts a background daemon if none is listening unless `--no-autostart` is set.
    Tui {
        #[arg(long)]
        self_test: bool,
        /// Fail immediately instead of auto-starting a background daemon when none is listening.
        #[arg(long)]
        no_autostart: bool,
    },
    /// Serve MCP atomic tools + Code Mode (`run_code`) for one capability token (`--token` / `REX_WAVE_TOKEN`).
    Mcp {
        #[arg(long, conflicts_with = "http")]
        stdio: bool,
        #[arg(long)]
        http: Option<SocketAddr>,
    },
    /// Mint a capability token for a seat (`--seat sam`) or wave worker (`--worker wave/role`).
    Token(TokenArgs),
    /// Post to `#channel`, `#<project>/<channel>`, `@seat`, or `@<wave>/<role>` (`-` reads stdin).
    Post {
        room: String,
        text: String,
        #[arg(long = "re", alias = "reply-to")]
        re: Option<u64>,
        #[arg(long)]
        after: Option<u64>,
        #[arg(long = "label")]
        labels: Vec<String>,
        #[arg(long = "id", alias = "idem")]
        idem: Option<String>,
        #[arg(long)]
        task: Option<String>,
        #[arg(long)]
        org_id: Option<String>,
        #[arg(long = "needs")]
        needs: Vec<u64>,
        #[arg(long)]
        priority: Option<String>,
        #[arg(long)]
        due: Option<u64>,
    },
    /// Reply to a thread root in a room (`-` reads stdin).
    Reply {
        room: String,
        root_seq: u64,
        text: String,
        #[arg(long)]
        after: Option<u64>,
        #[arg(long = "label")]
        labels: Vec<String>,
        #[arg(long = "id", alias = "idem")]
        idem: Option<String>,
    },
    /// Read messages from a room with optional thread (`--re`) and `--label` filters.
    Read {
        room: String,
        #[arg(long)]
        after: Option<u64>,
        #[arg(long = "re")]
        re: Option<u64>,
        #[arg(long = "label")]
        labels: Vec<String>,
        #[arg(long)]
        cursor: Option<String>,
        #[arg(long)]
        limit: Option<u32>,
    },
    /// Block until matching messages arrive after `--since` and return the catch-up slice (exit 124 on timeout).
    Wait {
        room: Option<String>,
        #[arg(long, default_value_t = 0)]
        since: u64,
        #[arg(long)]
        cursor: Option<String>,
        #[arg(long = "re")]
        re: Option<u64>,
        #[arg(long = "label")]
        labels: Vec<String>,
        #[arg(long, conflicts_with = "all")]
        mentions_only: bool,
        #[arg(long, conflicts_with = "mentions_only")]
        all: bool,
        /// Timeout in milliseconds.
        #[arg(long)]
        timeout: Option<u64>,
    },
    /// Stream live frames for a room, `inbox`, `sidebar`, or `agent:<wave>/<role>`.
    Watch {
        target: String,
        #[arg(long, default_value_t = 0)]
        since: u64,
    },
    /// Launch and manage multi-provider waves on BB and T3 Code.
    #[command(subcommand)]
    Wave(WaveCmd),
    /// Manage room task-threads (`#room`) and Kanban boards (`--board`).
    #[command(name = "tasks", visible_alias = "task", subcommand)]
    Tasks(TaskCmd),
    /// Manage durable seat records and ephemeral session bindings.
    #[command(subcommand)]
    Presence(PresenceCmd),
    /// Send, check, acknowledge, search, reconcile, rebuild, or verify content-addressed mail.
    #[command(subcommand)]
    Mail(MailCmd),
    /// Inspect or update operator configuration (`~/.config/rex-wave/config.toml`).
    #[command(subcommand)]
    Config(ConfigCmd),
    /// List ranked inbox notifications.
    Inbox {
        #[arg(long)]
        all: bool,
        #[arg(long)]
        limit: Option<u32>,
    },
    /// Bank a room message range (`40..44`) as a sandbox canon letter.
    Promote {
        room: String,
        range: String,
        #[arg(long)]
        to: Vec<String>,
        #[arg(long)]
        subject: String,
        #[arg(long)]
        topic: String,
        #[arg(long, default_value = "normal")]
        priority: String,
    },
    /// Send a raw tool call (`rex-wave call <tool> '<json>'`).
    Call {
        tool: String,
        #[arg(default_value = "{}")]
        args: String,
    },
    /// Emit generated JSON-Schema tool catalogs (`--bb` for `bb-plugin/tools.generated.json`).
    Schema {
        #[arg(long)]
        bb: bool,
    },
}

#[derive(clap::Args, Debug, Clone)]
pub struct TokenArgs {
    #[arg(long, conflicts_with = "worker")]
    pub seat: Option<String>,
    /// Mint a worker token (`<wave>/<role>`).
    #[arg(long, conflicts_with = "seat")]
    pub worker: Option<String>,
    /// Optional T3 thread ID; also writes `<state_dir>/worker-tokens/<thread_id>` with mode 0600.
    #[arg(long)]
    pub thread: Option<String>,
    #[command(subcommand)]
    pub sub: Option<TokenSubcmd>,
}

#[derive(Subcommand, Debug, Clone)]
pub enum TokenSubcmd {
    /// Mint a new token for a seat or wave worker.
    Mint {
        #[arg(long = "seat", conflicts_with = "worker_flag")]
        seat_flag: Option<String>,
        #[arg(long = "worker", conflicts_with = "seat_flag")]
        worker_flag: Option<String>,
        #[arg(long)]
        thread: Option<String>,
        seat: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TokenTarget {
    Seat(SeatName),
    Worker {
        wave: WaveSlug,
        role: RoleName,
        thread_id: Option<String>,
    },
}

#[derive(Subcommand, Debug)]
pub enum WaveCmd {
    /// Launch a wave (`--worker role=provider[/model]`).
    Start {
        slug: String,
        #[arg(long)]
        project: String,
        #[arg(long, conflicts_with = "goal")]
        goal_file: Option<PathBuf>,
        #[arg(long)]
        goal: Option<String>,
        #[arg(long = "worker")]
        workers: Vec<String>,
        #[arg(long)]
        brief_dir: Option<PathBuf>,
        #[arg(long)]
        account: Option<String>,
        #[arg(long)]
        output_dir: Option<PathBuf>,
        #[arg(long = "worker-output")]
        worker_outputs: Vec<String>,
        #[arg(long = "worker-writes")]
        worker_writes: Vec<String>,
        #[arg(long = "worker-schema")]
        worker_schemas: Vec<String>,
        #[arg(long)]
        permission: Option<String>,
        #[arg(long)]
        workspace: Option<String>,
    },
    /// Add a worker (`role=provider[/model]`) to a running wave.
    #[command(name = "add-worker", visible_alias = "add")]
    AddWorker {
        wave: String,
        worker: String,
        #[arg(long, conflicts_with = "brief")]
        brief_file: Option<PathBuf>,
        #[arg(long)]
        brief: Option<String>,
        #[arg(long)]
        account: Option<String>,
        #[arg(long)]
        output_dir: Option<PathBuf>,
        #[arg(long = "writes")]
        writes: Vec<PathBuf>,
        #[arg(long = "return-schema")]
        return_schema: Option<String>,
        #[arg(long)]
        permission: Option<String>,
        #[arg(long)]
        workspace: Option<String>,
    },
    /// Approve a worker's pending interaction.
    Approve {
        wave: String,
        role: String,
        interaction: String,
        #[arg(long)]
        session: bool,
    },
    /// Deny a worker's pending interaction.
    Deny {
        wave: String,
        role: String,
        interaction: String,
    },
    /// Steer or send a message to a worker's thread.
    #[command(name = "steer", visible_alias = "tell")]
    Steer {
        wave: String,
        role: String,
        text: String,
        #[arg(long, default_value = "auto")]
        mode: String,
    },
    /// Stop and archive a worker's thread.
    Retire {
        wave: String,
        role: String,
        #[arg(long)]
        reason: Option<String>,
    },
    /// Show wave roster and worker phases.
    #[command(name = "status", visible_alias = "show")]
    Status { wave: String },
    /// Close a wave with a completion summary.
    Finish {
        wave: String,
        #[arg(long)]
        summary: String,
        #[arg(long)]
        allow_incomplete: bool,
    },
}

/// Shared flags for room task-thread state transitions (`transition`, `done`, `block`, `review`, `release`).
#[derive(clap::Args, Debug, Clone)]
pub struct TaskTransitionFlags {
    #[arg(long)]
    pub epoch: Option<u64>,
    #[arg(long)]
    pub expected_rev: Option<u64>,
    #[arg(long)]
    pub note: Option<String>,
    #[arg(long = "id", alias = "idem")]
    pub idem: Option<String>,
}

#[derive(Subcommand, Debug)]
pub enum TaskCmd {
    /// Add a room task-thread (`tasks add #room "Title"`) or Kanban card (`task add "Title" --board <board>`).
    Add {
        /// Room (`#channel` / `@seat`) for a task-thread, or title when `--board` is set.
        first: String,
        /// Task title (for room task-threads).
        second: Option<String>,
        /// Kanban board id (legacy Kanban mode).
        #[arg(long)]
        board: Option<String>,
        #[arg(long)]
        lane: Option<String>,
        #[arg(long)]
        assign: Option<String>,
        #[arg(long)]
        priority: Option<String>,
        /// Task body text (`-` reads stdin; defaults to title).
        #[arg(long)]
        body: Option<String>,
        #[arg(long)]
        org_id: Option<String>,
        #[arg(long = "needs")]
        needs: Vec<u64>,
        #[arg(long)]
        due: Option<u64>,
        #[arg(long = "label")]
        labels: Vec<String>,
        #[arg(long = "id", alias = "idem")]
        idem: Option<String>,
    },
    /// Move a Kanban card to another lane.
    Move {
        board: String,
        no: u32,
        lane: String,
        #[arg(long)]
        expected: Option<u64>,
    },
    /// List room tasks (`tasks list #room`) or Kanban cards (`task list --board <board>`).
    #[command(name = "list", visible_alias = "board")]
    List {
        target: Option<String>,
        #[arg(long = "board")]
        board_flag: Option<String>,
        #[arg(long)]
        lane: Option<String>,
        #[arg(long)]
        assign: Option<String>,
        #[arg(long)]
        status: Option<String>,
        #[arg(long)]
        ready: bool,
        #[arg(long)]
        mine: bool,
        #[arg(long)]
        holder: Option<String>,
        #[arg(long)]
        label: Option<String>,
        #[arg(long)]
        limit: Option<u32>,
    },
    /// Show one room task-thread and its replies.
    Show { room: String, seq: u64 },
    /// Claim a room task-thread with a TTL lease.
    Claim {
        room: String,
        seq: u64,
        /// Lease duration (e.g. `60s`, `10m`, `5000ms`; bare integer is seconds).
        #[arg(long, conflicts_with = "ttl_ms")]
        ttl: Option<String>,
        #[arg(long)]
        ttl_ms: Option<u64>,
        #[arg(long)]
        expected_rev: Option<u64>,
        #[arg(long)]
        force: bool,
        #[arg(long = "id", alias = "idem")]
        idem: Option<String>,
    },
    /// Renew an active task lease for a given fencing epoch.
    Heartbeat {
        room: String,
        seq: u64,
        #[arg(long)]
        epoch: u64,
        #[arg(long, conflicts_with = "ttl_ms")]
        ttl: Option<String>,
        #[arg(long)]
        ttl_ms: Option<u64>,
    },
    /// Transition a room task-thread to a new status (`open|claimed|review|blocked|done|cancelled`).
    Transition {
        room: String,
        seq: u64,
        status: String,
        #[command(flatten)]
        flags: TaskTransitionFlags,
    },
    /// Mark a room task (`#room <seq>`) or Kanban card (`<board> <no>`) done.
    Done {
        target: String,
        no: u64,
        #[command(flatten)]
        flags: TaskTransitionFlags,
    },
    /// Mark a room task blocked.
    Block {
        room: String,
        seq: u64,
        #[command(flatten)]
        flags: TaskTransitionFlags,
    },
    /// Move a room task to review.
    Review {
        room: String,
        seq: u64,
        #[command(flatten)]
        flags: TaskTransitionFlags,
    },
    /// Release a claimed room task back to open.
    Release {
        room: String,
        seq: u64,
        #[command(flatten)]
        flags: TaskTransitionFlags,
    },
    /// Update room task metadata (title, dependencies, priority, due date).
    Update {
        room: String,
        seq: u64,
        #[arg(long)]
        expected_rev: Option<u64>,
        #[arg(long)]
        title: Option<String>,
        #[arg(long = "needs-add")]
        needs_add: Vec<u64>,
        #[arg(long = "needs-rm")]
        needs_rm: Vec<u64>,
        #[arg(long)]
        priority: Option<String>,
        #[arg(long)]
        due: Option<u64>,
        #[arg(long)]
        clear_due: bool,
        #[arg(long = "id", alias = "idem")]
        idem: Option<String>,
    },
    /// Add or remove `key=value` labels on a room message or task.
    Label {
        room: String,
        seq: u64,
        #[arg(long = "add")]
        add: Vec<String>,
        #[arg(long = "rm", alias = "remove")]
        remove: Vec<String>,
        #[arg(long = "id", alias = "idem")]
        idem: Option<String>,
    },
    /// Reconcile a room's task-threads two-way with an Emacs `.org` file.
    #[command(name = "org-sync")]
    OrgSync {
        room: String,
        file: PathBuf,
        /// Run one reconciliation pass and exit (default when `--watch` is omitted).
        #[arg(long, conflicts_with = "watch")]
        once: bool,
        /// Keep reconciling on a loop until interrupted.
        #[arg(long, conflicts_with = "once")]
        watch: bool,
        /// Poll interval in milliseconds for `--watch` mode.
        #[arg(long, default_value_t = 1000)]
        interval_ms: u64,
        /// Write a `<file>.rex-conflict` sidecar on revision or dependency conflicts.
        #[arg(long)]
        conflict_sidecar: bool,
    },
    /// Archive a Kanban card.
    Archive { board: String, no: u32 },
}

#[derive(Subcommand, Debug)]
pub enum ConfigCmd {
    /// Show full operator configuration and live runner/courier health.
    Show,
    /// Read one dotted configuration key (e.g. `runners.default_runner`).
    Get { key: String },
    /// Set one dotted configuration key and persist to `config.toml`.
    Set {
        key: String,
        value: String,
        #[arg(long = "id", alias = "idem")]
        idem: Option<String>,
    },
    /// Reset/clear one dotted configuration key back to its default.
    Unset {
        key: String,
        #[arg(long = "id", alias = "idem")]
        idem: Option<String>,
    },
}

#[derive(Subcommand, Debug)]
pub enum MailCmd {
    /// Send an immutable content-addressed (`sha256`) letter, dissolved into DMs/threads and mirrored to Markdown.
    Send {
        /// Recipient seat(s) (repeat `--to` for multi-seat mail threads).
        #[arg(long = "to", required_unless_present = "cc")]
        to: Vec<String>,
        /// Optional CC seat(s).
        #[arg(long = "cc")]
        cc: Vec<String>,
        /// Letter subject line.
        #[arg(long)]
        subject: String,
        /// Inline Markdown body (`-` reads stdin).
        #[arg(long, conflicts_with = "body_file")]
        body: Option<String>,
        /// Path to a Markdown body file.
        #[arg(long = "body-file", conflicts_with = "body")]
        body_file: Option<PathBuf>,
        /// Optional sender seat (Operator/System may override; Seats may only name themselves).
        #[arg(long)]
        from: Option<String>,
        /// Letter priority (`low`, `normal`, `high`, or `blocking`).
        #[arg(long, default_value = "normal")]
        priority: String,
        /// Parent message `sha256` or letter `id` for threading.
        #[arg(long = "in-reply-to")]
        in_reply_to: Option<String>,
        /// Optional topic slug (used for filename and multi-seat thread channel name).
        #[arg(long)]
        topic: Option<String>,
        /// Optional reference identifiers (`refs` YAML header).
        #[arg(long = "ref")]
        refs: Vec<String>,
        /// Wait until mirror `.md` and blob export finishes before returning.
        #[arg(long = "wait-export")]
        wait_export: bool,
        /// Optional caller idempotency key for safe send retries.
        #[arg(long = "id", alias = "idem")]
        idem: Option<String>,
    },
    /// Fast unread mail check for a seat, plus delivery notices for dormant/unregistered recipients.
    Check {
        /// Target seat (defaults to caller seat; non-Operator seats may only check themselves).
        #[arg(long)]
        seat: Option<String>,
        /// Include already-acknowledged and flagged letters.
        #[arg(long)]
        all: bool,
        /// Maximum number of summaries to return.
        #[arg(long)]
        limit: Option<u32>,
    },
    /// Read one page of an addressed letter from the journal without acknowledging it.
    Read {
        /// Full 64-hex message digest.
        sha256: String,
        /// Byte offset in the returned Markdown or base64 text. Resume at next_offset.
        #[arg(long, default_value_t = 0)]
        offset: u32,
    },
    /// Acknowledge a mail message by exact `sha256` hex or relative letter path (idempotent).
    Ack {
        /// Message `sha256` (64 hex chars) or relative letter path.
        target: String,
        /// Explicit seat to record the ACK under (Operator/System only for other seats).
        #[arg(long)]
        seat: Option<String>,
        /// Optional explicit `sha256` hex when `target` is a path.
        #[arg(long)]
        sha256: Option<String>,
        /// Optional short receipt note.
        #[arg(long)]
        note: Option<String>,
    },
    /// Full-text search across committed mail using SQLite FTS5.
    Search {
        /// FTS5 query string.
        query: String,
        /// Scope results to a seat (non-Operator seats are always scoped to themselves).
        #[arg(long)]
        seat: Option<String>,
        /// Maximum number of ranked hits to return.
        #[arg(long)]
        limit: Option<u32>,
    },
    /// Run a live reconciliation sweep between the SQLite journal and mirror/drop folders.
    Reconcile,
    /// Offline lossless rebuild of `journal.sqlite3` from a mirror directory (`objects/*.md` + working tree + `state/acks.jsonl`).
    Rebuild {
        /// Mirror directory to read from (opened read-only).
        #[arg(long = "from")]
        from: PathBuf,
        /// Target SQLite journal path to rebuild into (parent verified against `protected-roots`).
        #[arg(long)]
        journal: PathBuf,
    },
    /// Read-only migration + delete-journal + lossless-rebuild parity verifier over an interchange folder.
    #[command(name = "migrate-verify")]
    MigrateVerify {
        /// Interchange root directory (opened strictly read-only).
        #[arg(long)]
        interchange: PathBuf,
        /// Optional temporary workspace directory outside `protected-roots` and `--interchange` (auto-created and cleaned up when omitted).
        #[arg(long = "work-dir")]
        work_dir: Option<PathBuf>,
    },
    /// Run the structurally read-only shadow mail reactor over an interchange folder.
    Shadow {
        /// Interchange root directory (opened read-only).
        #[arg(long)]
        interchange: PathBuf,
        /// Output JSONL file path (`-` writes stdout; refused inside `--interchange`).
        #[arg(long)]
        out: PathBuf,
        /// Run one read-only shadow pass and exit (default when `--watch` is omitted).
        #[arg(long, conflicts_with = "watch")]
        once: bool,
        /// Re-scan periodically until interrupted.
        #[arg(long, conflicts_with = "once")]
        watch: bool,
        /// Poll interval in milliseconds for `--watch` mode.
        #[arg(long, default_value_t = 5000)]
        interval_ms: u64,
        /// Use an empty offline presence table without querying `--socket`.
        #[arg(long)]
        offline: bool,
        /// Explicit read-only marker flag (shadow is always structurally read-only).
        #[arg(long = "shadow-read-only")]
        shadow_read_only: bool,
    },
    /// Score a shadow JSONL decision log against ground-truth `acks.jsonl`.
    Score {
        /// Shadow JSONL output file produced by `rex-wave mail shadow`.
        #[arg(long)]
        shadow: PathBuf,
        /// Ground-truth `acks.jsonl` file (opened read-only).
        #[arg(long)]
        acks: PathBuf,
        /// Optional Gate 1 fixture file (`cases.jsonl`) to check case coverage.
        #[arg(long)]
        fixtures: Option<PathBuf>,
        /// Ring watcher log (`seen.jsonl`, mailwatch or t3-doorbell format) to
        /// cross-check shadow rings against. Repeat to merge several logs.
        #[arg(long = "mailwatch-seen")]
        mailwatch_seen: Vec<PathBuf>,
    },
}

#[derive(Subcommand, Debug)]
pub enum PresenceCmd {
    /// Claim or update durable seat identity and metadata.
    Claim {
        seat: String,
        #[arg(long)]
        status: Option<String>,
        #[arg(long)]
        role: Option<String>,
        #[arg(long = "project")]
        projects: Vec<String>,
        #[arg(long = "alias")]
        aliases: Vec<String>,
        #[arg(long)]
        home_room: Option<String>,
        /// Optional mail horizon watermark (Unix milliseconds).
        #[arg(long = "mail-horizon")]
        mail_horizon: Option<u64>,
        /// Resident work class (`class_a` or `class_b`, per `seat-in-a-card.org`).
        #[arg(long = "work-class")]
        work_class: Option<String>,
        /// Resident portrait/avatar asset path or URI.
        #[arg(long)]
        avatar: Option<String>,
        /// Resident home/working directory.
        #[arg(long = "home-dir")]
        home_dir: Option<String>,
        /// Command used to start a fresh resident session.
        #[arg(long = "start-cmd")]
        start_cmd: Option<String>,
        /// Command used to resume an existing resident session.
        #[arg(long = "resume-cmd")]
        resume_cmd: Option<String>,
        /// Stable Rex terminal target identifier.
        #[arg(long = "rex-target")]
        rex_target: Option<String>,
        #[arg(long)]
        replace: Option<String>,
        #[arg(long = "id", alias = "idem")]
        idem: Option<String>,
    },
    /// Set a durable seat's status (`active`, `dormant`, or `retired`).
    #[command(name = "set-status")]
    SetStatus {
        seat: String,
        status: String,
        #[arg(long)]
        reason: Option<String>,
    },
    /// Bind an ephemeral live session endpoint to a seat.
    Bind {
        #[arg(long)]
        seat: Option<String>,
        #[arg(long)]
        incarnation: Option<String>,
        /// Optional machine identifier owning this binding (`OneMachineRings`).
        #[arg(long = "machine-id")]
        machine_id: Option<String>,
        #[arg(long)]
        lane: Option<String>,
        /// Bind from a Claude session JSON file (omit value to inspect `~/.claude/sessions/<pid>.json`).
        #[arg(long, num_args = 0..=1, default_missing_value = "")]
        from_claude_session: Option<String>,
        #[arg(long)]
        claude_pid: Option<u32>,
        #[arg(long)]
        bb_thread: Option<String>,
        #[arg(long)]
        t3_thread: Option<String>,
        #[arg(long)]
        self_watcher: Option<String>,
        #[arg(long)]
        thread: Option<String>,
        #[arg(long)]
        pid: Option<u32>,
        #[arg(long)]
        operator_toast: Option<String>,
        #[arg(long, conflicts_with = "ttl_ms")]
        ttl: Option<String>,
        #[arg(long)]
        ttl_ms: Option<u64>,
        #[arg(long)]
        takeover: bool,
        #[arg(long)]
        allow_fork: bool,
        /// Start in `pending_canary` until confirmed from inside the session via `presence confirm-canary`.
        #[arg(long = "require-canary")]
        require_canary: bool,
        /// Optional explicit mail horizon watermark override (Unix milliseconds).
        #[arg(long = "mail-horizon")]
        mail_horizon: Option<u64>,
        #[arg(long = "id", alias = "idem")]
        idem: Option<String>,
    },
    /// Confirm a pending canary token from inside the claimed session to promote it to `live`.
    #[command(name = "confirm-canary")]
    ConfirmCanary {
        #[arg(long)]
        seat: Option<String>,
        #[arg(long)]
        incarnation: String,
        /// One-shot canary secret delivered out-of-band by `CourierHub` (distinct from global `--token`).
        #[arg(long = "canary", visible_alias = "canary-token")]
        canary: String,
    },
    /// Bind a UDS socket-lifetime presence session and block until interrupted.
    Hold {
        #[arg(long)]
        seat: Option<String>,
        #[arg(long = "machine-id")]
        machine_id: Option<String>,
        #[arg(long)]
        lane: Option<String>,
        #[arg(long)]
        incarnation: Option<String>,
        #[arg(long)]
        takeover: bool,
        /// Optional explicit mail horizon watermark override (Unix milliseconds).
        #[arg(long = "mail-horizon")]
        mail_horizon: Option<u64>,
        #[arg(long, default_value = "cli-hold")]
        client: String,
    },
    /// Seed durable seat records and aliases from an interchange folder (read-only on interchange).
    #[command(name = "seed-interchange")]
    SeedInterchange {
        /// Interchange directory containing house roster, route tables, and ledger files.
        #[arg(long)]
        interchange: PathBuf,
        /// Optional external `seats.tsv` (`session_name\tseat\troom_path`) file to include.
        #[arg(long = "seats-tsv")]
        seats_tsv: Option<PathBuf>,
        /// Preview the computed seed claims without connecting to or mutating the daemon.
        #[arg(long)]
        dry_run: bool,
    },
    /// Export durable presence seat records to a human-editable resident manifest JSON file.
    #[command(name = "export-manifest")]
    ExportManifest {
        /// Destination JSON file path (`-` writes to stdout).
        path: PathBuf,
        #[arg(long)]
        include_retired: bool,
    },
    /// Import durable seat records and resident manifest fields from a manifest JSON file.
    #[command(name = "import-manifest")]
    ImportManifest {
        /// Source resident manifest JSON file path.
        path: PathBuf,
        /// Validate and preview the manifest without connecting to or mutating the daemon.
        #[arg(long)]
        dry_run: bool,
    },
    /// Renew the TTL lease on an active presence binding.
    Heartbeat {
        #[arg(long)]
        seat: Option<String>,
        #[arg(long)]
        incarnation: String,
        #[arg(long, conflicts_with = "ttl_ms")]
        ttl: Option<String>,
        #[arg(long)]
        ttl_ms: Option<u64>,
    },
    /// Unbind an active seat incarnation.
    Unbind {
        #[arg(long)]
        seat: Option<String>,
        #[arg(long)]
        incarnation: String,
        #[arg(long)]
        reason: Option<String>,
    },
    /// List durable seats and their ephemeral bindings.
    List {
        #[arg(long)]
        project: Option<String>,
        #[arg(long)]
        live_only: bool,
        #[arg(long)]
        include_retired: bool,
    },
    /// Resolve a seat name, alias, or project to its durable record and live bindings.
    Resolve {
        query: String,
        #[arg(long)]
        lane: Option<String>,
    },
}
