//! OS process liveness verification (`ps -o lstart=`) and explicit opt-in
//! Claude Code session file parsing (`~/.claude/sessions/<pid>.json`).

use super::{invalid, read_text_nofollow};
use rex_wave_api::presence::{LivenessMode, PresenceBind, TransportEndpoint};
use rex_wave_api::{ApiError, SeatName};
use std::path::{Path, PathBuf};
use std::process::Command;

/// The largest Claude session file read.
const MAX_SESSION_FILE_BYTES: u64 = 64 * 1024;

/// Collapses ASCII whitespace runs so single-digit day padding (`Nov  6` vs
/// `Nov 6`) compares identically across `ps` and Claude session files.
pub fn normalize_proc_start(raw: &str) -> String {
    raw.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub fn proc_start_matches(expected: &str, actual: &str) -> bool {
    let e = normalize_proc_start(expected);
    let a = normalize_proc_start(actual);
    !e.is_empty() && e == a
}

fn try_query_process_start_with_bin(bin: &str, pid: u32) -> std::io::Result<Option<String>> {
    if pid == 0 {
        return Ok(None);
    }
    let output = Command::new(bin)
        .args(["-p", &pid.to_string(), "-o", "lstart="])
        .env("TZ", "UTC")
        .env("LC_ALL", "C")
        .output()?;
    if !output.status.success() {
        return Ok(None);
    }
    let Ok(text) = String::from_utf8(output.stdout) else {
        return Ok(None);
    };
    let line = text.lines().map(str::trim).find(|l| !l.is_empty());
    Ok(line.map(str::to_owned))
}

/// Queries the OS process start time in UTC (`TZ=UTC LC_ALL=C ps -p <pid> -o lstart=`)
/// without `unsafe`, distinguishing probe execution failure (`Err`) from a dead
/// process (`Ok(None)`).
pub fn try_query_process_start(pid: u32) -> std::io::Result<Option<String>> {
    try_query_process_start_with_bin("ps", pid)
}

/// Queries the OS process start time in UTC (`TZ=UTC LC_ALL=C ps -p <pid> -o lstart=`)
/// without `unsafe`, matching Claude Code's UTC `procStart` field verbatim.
pub fn query_process_start(pid: u32) -> Option<String> {
    try_query_process_start(pid).ok().flatten()
}

fn is_process_alive_with_bin(bin: &str, pid: u32, expected_proc_start: &str) -> bool {
    if pid == 0 || expected_proc_start.trim().is_empty() {
        return false;
    }
    match try_query_process_start_with_bin(bin, pid) {
        Ok(Some(actual)) => proc_start_matches(expected_proc_start, &actual),
        Ok(None) => false,
        Err(_) => true,
    }
}

/// Returns `true` when `pid` is currently running and its UTC `lstart` matches
/// `expected_proc_start`. Fails closed (`true`) if `ps` itself cannot execute so
/// a live session is never silently superseded on probe failure.
pub fn is_process_alive(pid: u32, expected_proc_start: &str) -> bool {
    is_process_alive_with_bin("ps", pid, expected_proc_start)
}

/// Returns the current process's UTC `lstart`, useful for hooks and tests.
pub fn current_process_start() -> Option<String> {
    query_process_start(std::process::id())
}

pub(crate) fn validate_claude_kind_and_fork(
    kind: &str,
    display_name: Option<&str>,
    allow_fork: bool,
) -> Result<(), ApiError> {
    if !TransportEndpoint::is_allowed_claude_kind(kind) {
        return Err(invalid(
            "claude_session.kind",
            format!("session kind '{kind}' is not allowed (only 'interactive' and 'bg' may bind)"),
        ));
    }
    if !allow_fork && display_name.is_some_and(TransportEndpoint::is_fork_display_name) {
        return Err(invalid(
            "claude_session.display_name",
            "fork session ('⑂') is refused unless allow_fork is explicitly set",
        ));
    }
    Ok(())
}

/// Parsed `~/.claude/sessions/<pid>.json` payload loaded explicitly on opt-in
/// hook invocation (never scanned passively).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClaudeSessionFile {
    pub pid: u32,
    pub proc_start: String,
    pub started_at_ms: u64,
    pub session_id: String,
    pub messaging_socket: PathBuf,
    pub kind: String,
    pub name: Option<String>,
    pub name_source: Option<String>,
    pub former_names: Vec<String>,
    pub cwd: Option<PathBuf>,
    pub status: Option<String>,
}

fn json_str<'a>(
    obj: &'a serde_json::Map<String, serde_json::Value>,
    keys: &[&str],
) -> Option<&'a str> {
    keys.iter()
        .find_map(|k| obj.get(*k).and_then(|v| v.as_str()))
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

/// Parses one Claude Code session JSON document into [`ClaudeSessionFile`].
pub fn parse_claude_session_json(raw: &str) -> Result<ClaudeSessionFile, ApiError> {
    let value: serde_json::Value = serde_json::from_str(raw)
        .map_err(|e| invalid("claude_session", format!("invalid JSON: {e}")))?;
    let obj = value
        .as_object()
        .ok_or_else(|| invalid("claude_session", "session file must be a JSON object"))?;

    let pid_u64 = obj
        .get("pid")
        .and_then(|v| v.as_u64())
        .ok_or_else(|| invalid("claude_session.pid", "missing integer pid"))?;
    let pid = u32::try_from(pid_u64)
        .ok()
        .filter(|&p| p > 0)
        .ok_or_else(|| invalid("claude_session.pid", "pid must be a positive u32"))?;

    let proc_start = json_str(obj, &["procStart", "proc_start"])
        .ok_or_else(|| invalid("claude_session.procStart", "missing procStart"))?
        .to_owned();

    let started_at_ms = obj
        .get("startedAt")
        .or_else(|| obj.get("started_at_ms"))
        .and_then(|v| v.as_u64())
        .unwrap_or(0);

    let session_id = json_str(obj, &["sessionId", "session_id"])
        .ok_or_else(|| invalid("claude_session.sessionId", "missing sessionId"))?
        .to_owned();

    let messaging_socket = json_str(obj, &["messagingSocketPath", "messaging_socket"])
        .map(PathBuf::from)
        .ok_or_else(|| {
            invalid(
                "claude_session.messagingSocketPath",
                "missing messagingSocketPath",
            )
        })?;

    let kind = json_str(obj, &["kind"])
        .ok_or_else(|| invalid("claude_session.kind", "missing session kind"))?
        .to_owned();

    let name = json_str(obj, &["name", "display_name"]).map(str::to_owned);
    let name_source = json_str(obj, &["nameSource", "name_source"]).map(str::to_owned);
    let former_names = obj
        .get("formerNames")
        .or_else(|| obj.get("former_names"))
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty()))
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    let cwd = json_str(obj, &["cwd"]).map(PathBuf::from);
    let status = json_str(obj, &["status"]).map(str::to_owned);

    Ok(ClaudeSessionFile {
        pid,
        proc_start,
        started_at_ms,
        session_id,
        messaging_socket,
        kind,
        name,
        name_source,
        former_names,
        cwd,
        status,
    })
}

/// Reads and parses `<sessions_dir>/<pid>.json` for an explicit hook call.
/// Never scans the directory.
pub fn load_claude_session_file_from(
    sessions_dir: &Path,
    pid: u32,
) -> Result<ClaudeSessionFile, ApiError> {
    if pid == 0 {
        return Err(invalid("pid", "pid must be positive"));
    }
    let path = sessions_dir.join(format!("{pid}.json"));
    let raw = read_text_nofollow(
        &path,
        MAX_SESSION_FILE_BYTES,
        "claude_session",
        "session file",
    )?
    .ok_or_else(|| ApiError::NotFound {
        what: format!("claude session file {}", path.display()),
    })?;
    let parsed = parse_claude_session_json(&raw)?;
    if parsed.pid != pid {
        return Err(invalid(
            "claude_session.pid",
            format!("file {pid}.json declared mismatched pid {}", parsed.pid),
        ));
    }
    Ok(parsed)
}

/// Reads and parses `$HOME/.claude/sessions/<pid>.json` on explicit
/// `--from-claude-session` hook invocation. Never scans `~/.claude/sessions/`.
pub fn load_claude_session_file(pid: u32) -> Result<ClaudeSessionFile, ApiError> {
    let home = std::env::var_os("HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .ok_or_else(|| invalid("HOME", "HOME is not set"))?;
    load_claude_session_file_from(&home.join(".claude").join("sessions"), pid)
}

impl ClaudeSessionFile {
    /// Enforces Claude session binding guardrails:
    /// `kind` must be `"interactive"` or `"bg"`, and `⑂` forks are rejected
    /// unless `allow_fork` is explicitly set.
    pub fn validate_for_bind(&self, allow_fork: bool) -> Result<(), ApiError> {
        validate_claude_kind_and_fork(&self.kind, self.name.as_deref(), allow_fork)
    }

    /// Converts a validated session file into a [`TransportEndpoint::ClaudeSession`].
    pub fn into_endpoint(&self, allow_fork: bool) -> Result<TransportEndpoint, ApiError> {
        self.validate_for_bind(allow_fork)?;
        Ok(TransportEndpoint::ClaudeSession {
            pid: self.pid,
            proc_start: self.proc_start.clone(),
            started_at_ms: self.started_at_ms,
            session_id: self.session_id.clone(),
            messaging_socket: self.messaging_socket.clone(),
            kind: self.kind.clone(),
            name_source: self.name_source.clone(),
            display_name: self.name.clone(),
        })
    }

    /// Returns `true` when the harness derived the session's display name
    /// (`nameSource == "derived"`). Seat identity is always passed explicitly to
    /// [`Self::into_bind_command`] and is never derived from a session display name.
    pub fn is_derived_name(&self) -> bool {
        TransportEndpoint::is_derived_name_source(self.name_source.as_deref())
    }

    /// Builds a [`PresenceBind`] command for an explicitly supplied `seat`.
    pub fn into_bind_command(
        &self,
        seat: SeatName,
        lane: Option<String>,
        ttl_ms: Option<u64>,
        takeover: bool,
        allow_fork: bool,
    ) -> Result<PresenceBind, ApiError> {
        let endpoint = self.into_endpoint(allow_fork)?;
        Ok(PresenceBind {
            seat,
            incarnation_id: None,
            machine_id: None,
            lane,
            endpoint,
            liveness: LivenessMode::ProcessAndLease,
            ttl_ms,
            takeover,
            allow_fork,
            require_canary: false,
            mail_horizon_at: None,
            idem: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_ps_binary_fails_closed_as_alive() {
        assert!(
            is_process_alive_with_bin(
                "/nonexistent/rex-wave-ps-binary",
                std::process::id(),
                "Thu Nov 14 00:00:00 2026",
            ),
            "probe spawn failure must fail closed so live sessions are never superseded without takeover"
        );
    }
}
