//! Re-exports of shared native host primitives from [`rex_wave_host_common`].

pub use rex_wave_host_common::backend::{
    BoundedLine, ErasedBackend, MAX_ARCHIVED_WORKERS, MAX_STDOUT_LINE_BYTES, ObserverItem,
    STDIN_WRITE_TIMEOUT, StdinLine, WorkerRegistry, flush_observer, format_thread_id,
    has_non_empty_granted_permissions, parse_prefixed_thread_id,
    provision_worker_token as provision_native_worker_token, read_bounded_line,
    reject_non_empty_granted_permissions, revoke_worker_token as revoke_native_worker_token,
    spawn_stdin_writer, spawn_worker_observer, truncate_summary, write_stdin_line,
};
pub use rex_wave_host_common::env::{SCRUBBED_DAEMON_ENV, scrub_daemon_env};
pub use rex_wave_host_common::feed::ThreadEventLog;
