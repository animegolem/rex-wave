use super::format::CliError;
use rex_wave::daemon;
use rex_wave_api::RunnerKind;
use rex_wave_transport::{Credential, Endpoint, RemoteClient};
use std::path::Path;

/// Resolves CLI credentials in precedence order:
/// 1. Explicit `--token` / `REX_WAVE_TOKEN`.
/// 2. `<state_dir>/worker-tokens/$REX_WAVE_WORKER_THREAD_ID` when `REX_WAVE_WORKER_THREAD_ID` is set (always fails closed on missing/invalid file).
/// 3. `<state_dir>/worker-tokens/$T3CODE_THREAD_ID` when `T3CODE_THREAD_ID` is set (fails closed for wave worker schemes `t3:`, `acp:`, `claude:`, `codex:`).
/// 4. Unix `Credential::PeerUid`.
pub fn resolve_cli_credential(
    sock_path: &Path,
    explicit_token: Option<&str>,
) -> Result<Credential, String> {
    if let Some(tok) = explicit_token.map(str::trim).filter(|t| !t.is_empty()) {
        return Ok(Credential::Token {
            token: tok.to_owned(),
        });
    }
    if let Some(raw_os) = std::env::var_os(rex_wave_transport::WORKER_THREAD_ENV) {
        let Some(raw_str) = raw_os.to_str() else {
            return Err(format!(
                "{} contains non-UTF-8 bytes; refusing PeerUid fallback",
                rex_wave_transport::WORKER_THREAD_ENV
            ));
        };
        let tid = raw_str.trim();
        if tid.is_empty() {
            return Err(format!(
                "{} is set to an empty value; refusing PeerUid fallback",
                rex_wave_transport::WORKER_THREAD_ENV
            ));
        }
        let state_dir = daemon::state_dir_for(sock_path);
        return match rex_wave_transport::read_worker_token_file(&state_dir, tid) {
            Ok(Some(token)) => Ok(Credential::Token { token }),
            Ok(None) => Err(format!(
                "wave worker token missing or retired for {}={tid}; refusing PeerUid fallback",
                rex_wave_transport::WORKER_THREAD_ENV
            )),
            Err(e) => Err(format!(
                "failed reading worker token for {}={tid}: {e}",
                rex_wave_transport::WORKER_THREAD_ENV
            )),
        };
    }
    if let Some(raw_os) = std::env::var_os(rex_wave_transport::T3_WORKER_THREAD_ENV) {
        let Some(raw_str) = raw_os.to_str() else {
            return Err(format!(
                "{} contains non-UTF-8 bytes; refusing PeerUid fallback",
                rex_wave_transport::T3_WORKER_THREAD_ENV
            ));
        };
        let tid = raw_str.trim();
        if !tid.is_empty() {
            let has_worker_prefix = RunnerKind::from_thread_str(tid) != RunnerKind::Bb;
            let state_dir = daemon::state_dir_for(sock_path);
            match rex_wave_transport::read_worker_token_file(&state_dir, tid) {
                Ok(Some(token)) => return Ok(Credential::Token { token }),
                Ok(None) if has_worker_prefix => {
                    return Err(format!(
                        "T3 wave worker token missing or retired for thread {tid}; refusing PeerUid fallback"
                    ));
                }
                Ok(None) => {}
                Err(e) if !has_worker_prefix && e.kind() == std::io::ErrorKind::InvalidInput => {}
                Err(e) => {
                    return Err(format!(
                        "failed reading worker token for T3CODE_THREAD_ID={tid}: {e}"
                    ));
                }
            }
        }
    }
    Ok(Credential::PeerUid)
}

/// Resolves credentials and connects a [`RemoteClient`] to `sock_path`.
pub async fn connect_cli(
    sock_path: &Path,
    explicit_token: Option<&str>,
    label: &str,
) -> Result<RemoteClient, CliError> {
    let cred = resolve_cli_credential(sock_path, explicit_token)?;
    let endpoint = Endpoint::Unix(sock_path.to_path_buf());
    RemoteClient::connect(endpoint, cred, label)
        .await
        .map_err(CliError::Api)
}
