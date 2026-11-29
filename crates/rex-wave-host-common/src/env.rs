//! Daemon-scoped environment scrubbing shared across all worker child processes
//! and daemon-owned `git` subprocesses.

use rex_wave_transport::T3_WORKER_THREAD_ENV;

/// Daemon-scoped credentials, nested CLI markers, and git hook/config overrides scrubbed
/// from worker child processes and daemon-owned git commands.
pub const SCRUBBED_DAEMON_ENV: &[&str] = &[
    "REX_WAVE_BB_TOKEN",
    "REX_WAVE_T3_TOKEN",
    "REX_WAVE_T3_URL",
    "REX_WAVE_T3_HOME",
    "REX_WAVE_OPERATOR",
    "REX_WAVE_TOKEN",
    "REX_WAVE_SOCKET",
    "REX_WAVE_WORKER_THREAD_ID",
    "REX_WAVE_INTERCHANGE_DIR",
    "REX_WAVE_LIVE_INTERCHANGE_TEST_DIR",
    T3_WORKER_THREAD_ENV,
    "T3CODE_CLI_PATH",
    "T3CODE_DESKTOP_HOST_SCOPE",
    "T3_ACP_MCP_NODE",
    "T3_ACP_MCP_ENDPOINT",
    "T3_ACP_MCP_ENTRYPOINT",
    "T3_ACP_MCP_AUTHORIZATION",
    "CLAUDECODE",
    "CLAUDE_CODE_ENTRYPOINT",
    "CLAUDE_PID",
    "GIT_DIR",
    "GIT_WORK_TREE",
    "GIT_INDEX_FILE",
    "GIT_OBJECT_DIRECTORY",
    "GIT_COMMON_DIR",
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    "GIT_PREFIX",
    "GIT_CEILING_DIRECTORIES",
    "GIT_CONFIG_PARAMETERS",
    "GIT_CONFIG_COUNT",
    "GIT_CONFIG_GLOBAL",
    "GIT_CONFIG_SYSTEM",
    "GIT_EXEC_PATH",
    "GIT_TEMPLATE_DIR",
];

/// Removes all daemon credentials, nested harness variables, and `GIT_CONFIG_*`
/// overrides from a child process command before spawning.
pub fn scrub_daemon_env(cmd: &mut tokio::process::Command) {
    for key in SCRUBBED_DAEMON_ENV {
        cmd.env_remove(key);
    }
    for (k, _) in std::env::vars_os() {
        if let Some(s) = k.to_str()
            && (s.starts_with("GIT_CONFIG_KEY_") || s.starts_with("GIT_CONFIG_VALUE_"))
        {
            cmd.env_remove(s);
        }
    }
}
