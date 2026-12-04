//! Shared host-runner primitives for BB, T3, ACP, and native Claude/Codex bridges.

pub mod backend;
pub mod env;
pub mod feed;
pub mod pins;
pub mod process;
pub mod workspace;
pub mod ws;

pub use backend::{
    BoundedLine, ErasedBackend, MAX_ARCHIVED_WORKERS, MAX_STDOUT_LINE_BYTES, ObserverItem,
    STDIN_WRITE_TIMEOUT, StdinLine, WorkerRegistry, deliver_observation, flush_observer,
    format_thread_id, has_non_empty_granted_permissions, parse_prefixed_thread_id,
    provision_worker_token, read_bounded_line, reject_non_empty_granted_permissions,
    revoke_worker_token, spawn_stdin_writer, spawn_worker_observer, truncate_summary,
    write_stdin_line,
};
pub use env::{SCRUBBED_DAEMON_ENV, scrub_daemon_env};
pub use feed::ThreadEventLog;
pub use pins::BoundedPinStore;
pub use process::{
    DEFAULT_RETIRE_GRACE, LiveChild, PgidSlot, StderrTail, StdoutLineMsg, claim_and_kill_pgid,
    claim_pgid_slot, kill_process_group_now, new_pgid_slot, process_group_alive,
    signal_process_group, spawn_bounded_stdout_reader, spawn_in_process_group,
    spawn_stderr_drainer, spawn_stderr_tail_drainer, terminate_process_group,
    write_json_line_bounded,
};
pub use workspace::{resolve_worker_workspace, resolve_worker_workspace_with_title};
