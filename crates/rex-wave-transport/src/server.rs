use crate::auth::Authenticator;
use crate::wire::{self, AbortOnDrop, read_frame, write_server_frame};
use crate::{Endpoint, HELLO_TIMEOUT, WATCH_BUFFER, daemon_log};
use futures_util::StreamExt;
use rex_wave_api::*;
use rex_wave_fs::{BoundUnixSocket, PreparedUnixSocket};
use rex_wave_runtime::{Router, Session};
use std::collections::HashMap;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

/// Bind `endpoint`, recording the daemon process's own Unix uid from `geteuid()`.
/// Detaches socket cleanup so the bound socket persists for the lifetime of `listener`.
pub fn bind_unix(path: &Path) -> io::Result<(UnixListener, u32)> {
    let prepared = rex_wave_fs::validate_unix_socket_target(path)?;
    let (listener, uid, bound) = bind_unix_prepared(path, prepared)?;
    bound.disarm();
    Ok((listener, uid))
}

/// Unlink any stale socket, bind inside the held parent directory, and apply
/// mode `0600` using a previously validated [`PreparedUnixSocket`], returning
/// the RAII [`BoundUnixSocket`] cleanup guard alongside the listener.
pub fn bind_unix_prepared(
    path: &Path,
    prepared: PreparedUnixSocket,
) -> io::Result<(UnixListener, u32, BoundUnixSocket)> {
    let (std_listener, bound) = prepared.bind(path)?;
    std_listener.set_nonblocking(true)?;
    let listener = UnixListener::from_std(std_listener)?;
    let uid = bound.uid();
    Ok((listener, uid, bound))
}

/// Lifecycle callbacks fired around each authenticated UDS connection.
///
/// `on_disconnect` runs from an RAII drop guard, so it fires on normal EOF,
/// socket error, protocol violation, and server cancellation alike.
pub trait ConnectionHooks: Send + Sync + 'static {
    fn on_connect(&self, _conn_id: u64, _principal: &Principal, _client: &str) {}
    fn on_uds_presence_bind(&self, _conn_id: u64) {}
    fn on_disconnect(&self, _conn_id: u64, _principal: &Principal) {}
}

/// Default connection hook that does nothing.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopHooks;

impl ConnectionHooks for NoopHooks {}

/// Closure-backed [`ConnectionHooks`] adapter.
pub struct FnConnectionHooks<C, D> {
    on_connect: C,
    on_disconnect: D,
}

impl<C, D> FnConnectionHooks<C, D>
where
    C: Fn(u64, &Principal, &str) + Send + Sync + 'static,
    D: Fn(u64, &Principal) + Send + Sync + 'static,
{
    pub fn new(on_connect: C, on_disconnect: D) -> Self {
        Self {
            on_connect,
            on_disconnect,
        }
    }
}

impl<C, D> ConnectionHooks for FnConnectionHooks<C, D>
where
    C: Fn(u64, &Principal, &str) + Send + Sync + 'static,
    D: Fn(u64, &Principal) + Send + Sync + 'static,
{
    fn on_connect(&self, conn_id: u64, principal: &Principal, client: &str) {
        (self.on_connect)(conn_id, principal, client);
    }

    fn on_disconnect(&self, conn_id: u64, principal: &Principal) {
        (self.on_disconnect)(conn_id, principal);
    }
}

/// Fires `hooks.on_disconnect` unconditionally when an authenticated connection ends.
struct DisconnectGuard {
    conn_id: u64,
    principal: Principal,
    hooks: Arc<dyn ConnectionHooks>,
}

impl Drop for DisconnectGuard {
    fn drop(&mut self) {
        self.hooks.on_disconnect(self.conn_id, &self.principal);
    }
}

/// Serve `router` on an already-bound `UnixListener` until cancelled, firing
/// `hooks` on every authenticated connect and RAII disconnect.
pub async fn serve_listener_with_hooks(
    listener: UnixListener,
    router: Arc<Router>,
    auth: Arc<dyn Authenticator>,
    hooks: Arc<dyn ConnectionHooks>,
) -> io::Result<()> {
    if let Ok(addr) = listener.local_addr()
        && let Some(path) = addr.as_pathname()
    {
        daemon_log!("listening on {}", path.display());
    }
    let mut conns = JoinSet::new();
    let mut next_conn = 0u64;
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (stream, _) = accepted.inspect_err(|e| daemon_log!("accept failed: {e}"))?;
                next_conn += 1;
                let conn = next_conn;
                let peer_uid = stream.peer_cred().ok().map(|c| c.uid());
                let router = router.clone();
                let auth = auth.clone();
                let hooks = hooks.clone();
                conns.spawn(async move {
                    if let Err(e) = handle_conn(conn, stream, peer_uid, router, auth, hooks).await {
                        daemon_log!("conn #{conn}: {e}");
                    }
                });
            }
            Some(_) = conns.join_next(), if !conns.is_empty() => {}
        }
    }
}

/// Serve `router` on an already-bound `UnixListener` until cancelled.
/// Cancelling closes every connection, as a daemon exit would.
pub async fn serve_listener(
    listener: UnixListener,
    router: Arc<Router>,
    auth: Arc<dyn Authenticator>,
) -> io::Result<()> {
    serve_listener_with_hooks(listener, router, auth, Arc::new(NoopHooks)).await
}

/// Serve `router` on `endpoint` with connection lifecycle hooks until cancelled.
pub async fn serve_with_hooks(
    endpoint: Endpoint,
    router: Arc<Router>,
    auth: Arc<dyn Authenticator>,
    hooks: Arc<dyn ConnectionHooks>,
) -> io::Result<()> {
    match endpoint {
        Endpoint::Unix(path) => {
            let (listener, _) = bind_unix(&path)?;
            serve_listener_with_hooks(listener, router, auth, hooks).await
        }
        Endpoint::WebSocket(_) => Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "websocket endpoint is not enabled",
        )),
    }
}

/// Serve `router` on `endpoint` until cancelled. One task per connection, one
/// task per watch; replies complete in whatever order they finish.
pub async fn serve(
    endpoint: Endpoint,
    router: Arc<Router>,
    auth: Arc<dyn Authenticator>,
) -> io::Result<()> {
    serve_with_hooks(endpoint, router, auth, Arc::new(NoopHooks)).await
}

/// Errors that point at the daemon or what it fronts, as opposed to a caller
/// asking for something it may not have.
fn worth_logging(e: &ApiError) -> bool {
    matches!(e, ApiError::Internal(_) | ApiError::Transport(_))
}

async fn handle_conn(
    conn: u64,
    stream: UnixStream,
    peer_uid: Option<u32>,
    router: Arc<Router>,
    auth: Arc<dyn Authenticator>,
    hooks: Arc<dyn ConnectionHooks>,
) -> io::Result<()> {
    let (mut reader, mut writer) = stream.into_split();
    let first: Option<wire::ClientFrame> =
        tokio::time::timeout(HELLO_TIMEOUT, read_frame(&mut reader))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "hello timed out"))??;
    let Some(wire::ClientFrame::Hello { credential, client }) = first else {
        daemon_log!("conn #{conn}: closed without hello");
        return Ok(());
    };
    let welcome_session = auth.authenticate_client_session(peer_uid, &credential, &client);
    let welcome = welcome_session
        .as_ref()
        .map(|(p, _)| p.clone())
        .map_err(Clone::clone);
    write_server_frame(
        &mut writer,
        conn,
        &wire::ServerFrame::Welcome {
            result: welcome,
            daemon: env!("CARGO_PKG_VERSION").into(),
        },
    )
    .await?;
    let (me, worker_thread) = match welcome_session {
        Ok(pair) => pair,
        Err(e) => {
            daemon_log!("conn #{conn}: refused {client}: {e}");
            return Ok(());
        }
    };
    daemon_log!("conn #{conn}: {client} connected as {me}");
    hooks.on_connect(conn, &me, &client);
    let disconnect_guard = DisconnectGuard {
        conn_id: conn,
        principal: me.clone(),
        hooks,
    };

    let session = Session::with_worker_thread(me.clone(), worker_thread);
    let (out_tx, mut out_rx) = mpsc::channel::<wire::ServerFrame>(WATCH_BUFFER * 2);
    let writer_task = tokio::spawn(async move {
        while let Some(frame) = out_rx.recv().await {
            write_server_frame(&mut writer, conn, &frame).await?;
        }
        Ok::<(), io::Error>(())
    });
    let _writer = AbortOnDrop(writer_task.abort_handle());

    let mut watches: HashMap<u64, AbortOnDrop> = HashMap::new();
    let mut in_flight_calls: JoinSet<()> = JoinSet::new();
    let ended = loop {
        let frame = match read_frame::<_, wire::ClientFrame>(&mut reader).await {
            Ok(Some(frame)) => frame,
            Ok(None) => break "client hung up".to_owned(),
            Err(e) => break format!("read failed: {e}"),
        };
        match frame {
            wire::ClientFrame::Hello { .. } => break "second hello".to_owned(),
            wire::ClientFrame::Call { id, mut cmd } => {
                while in_flight_calls.try_join_next().is_some() {}
                if let WireCommand::PresenceBind(ref mut bind) = cmd
                    && let rex_wave_api::presence::TransportEndpoint::UdsSession {
                        ref mut conn_id,
                        ..
                    } = bind.endpoint
                {
                    *conn_id = conn;
                    disconnect_guard.hooks.on_uds_presence_bind(conn);
                }
                let router = router.clone();
                let session = session.clone();
                let out_tx = out_tx.clone();
                let name = cmd.meta().name;
                in_flight_calls.spawn(async move {
                    let result = router.dispatch_session(&session, cmd).await;
                    if let Err(e) = &result
                        && worth_logging(e)
                    {
                        daemon_log!("conn #{conn}: {name} failed: {e}");
                    }
                    let _ = out_tx.send(wire::ServerFrame::Reply { id, result }).await;
                });
            }
            wire::ClientFrame::Watch { id, interest, from } => {
                let router = router.clone();
                let session = session.clone();
                let out_tx = out_tx.clone();
                let handle = tokio::spawn(async move {
                    let mut stream = match router.watch(&session, interest, from).await {
                        Ok(s) => {
                            if out_tx
                                .send(wire::ServerFrame::WatchOpened { id, result: Ok(()) })
                                .await
                                .is_err()
                            {
                                return;
                            }
                            s
                        }
                        Err(e) => {
                            if worth_logging(&e) {
                                daemon_log!("conn #{conn}: watch {id} refused: {e}");
                            }
                            let _ = out_tx
                                .send(wire::ServerFrame::WatchOpened { id, result: Err(e) })
                                .await;
                            return;
                        }
                    };
                    let mut end_err = None;
                    while let Some(item) = stream.next().await {
                        match item {
                            Ok(frame) => {
                                if out_tx
                                    .send(wire::ServerFrame::Frame { id, frame })
                                    .await
                                    .is_err()
                                {
                                    return;
                                }
                            }
                            Err(e) => {
                                if worth_logging(&e) {
                                    daemon_log!("conn #{conn}: watch {id} ended: {e}");
                                }
                                end_err = Some(e);
                                break;
                            }
                        }
                    }
                    let _ = out_tx
                        .send(wire::ServerFrame::WatchEnded { id, error: end_err })
                        .await;
                });
                watches.insert(id, AbortOnDrop(handle.abort_handle()));
            }
            wire::ClientFrame::Unwatch { id } => {
                watches.remove(&id);
            }
        }
    };

    drop(watches);
    // Allow short in-flight commands (such as MailBridge::promote or PresenceBind)
    // to finish cleanly before aborting stuck calls and firing RAII on_disconnect.
    const IN_FLIGHT_DRAIN_TIMEOUT: Duration = Duration::from_millis(500);
    let _ = tokio::time::timeout(IN_FLIGHT_DRAIN_TIMEOUT, async {
        while in_flight_calls.join_next().await.is_some() {}
    })
    .await;
    in_flight_calls.abort_all();
    while in_flight_calls.join_next().await.is_some() {}
    drop(disconnect_guard);
    drop(out_tx);
    match writer_task.await {
        Ok(Err(e)) => daemon_log!("conn #{conn}: {me} disconnected ({ended}; write failed: {e})"),
        _ => daemon_log!("conn #{conn}: {me} disconnected ({ended})"),
    }
    Ok(())
}
