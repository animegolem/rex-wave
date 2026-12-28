//! Pure-Tokio loopback HTTP/1.1 + SSE server for `rex-wave daemon --http`.
//!
//! Enforces loopback-only bind, bounded concurrent connections, loopback
//! `Host`, matching loopback `Origin`, `Sec-Fetch-Site: same-origin|none`,
//! CSRF header/content-type checks on mutating methods, authentication and
//! route validation *before* reading request bodies, policy-controlled
//! `Principal::Operator` fallback, Bearer token authentication, and
//! `404 Not Found` visibility masking.

mod routes;
mod security;
mod sse;
mod wire;

pub use rex_wave_api::http_guard::{is_loopback_host, is_matching_loopback_origin};
pub use security::{parse_http_principal, parse_http_room_ref};

use routes::{Route, dispatch_json_route, match_route};
use security::{authenticate_request, validate_security_headers};
use sse::handle_sse_events;
use wire::{
    BODY_READ_TIMEOUT, HEADER_READ_TIMEOUT, HttpError, ParsedRequest, read_http_body,
    read_http_head, wait_for_client_eof, write_error_response, write_json_response,
};

use rex_wave_api::SeatName;
use rex_wave_runtime::Router;
use rex_wave_transport::{Authenticator, PeerUidPolicy};
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::BufReader;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;

pub const DEFAULT_SSE_KEEPALIVE: Duration = Duration::from_secs(15);
pub const MAX_HTTP_CONNS: usize = 256;
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, Debug)]
pub struct HttpConfig {
    pub keepalive_interval: Duration,
}

impl Default for HttpConfig {
    fn default() -> Self {
        HttpConfig {
            keepalive_interval: DEFAULT_SSE_KEEPALIVE,
        }
    }
}

pub async fn bind_http(addr: SocketAddr) -> io::Result<TcpListener> {
    if !addr.ip().is_loopback() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("HTTP server refuses non-loopback bind address {addr}; use 127.0.0.1 or ::1"),
        ));
    }
    TcpListener::bind(addr).await
}

pub async fn serve_http(
    addr: SocketAddr,
    router: Arc<Router>,
    auth: Arc<dyn Authenticator>,
    operator: SeatName,
) -> io::Result<()> {
    let listener = bind_http(addr).await?;
    serve_http_listener(listener, router, auth, operator, HttpConfig::default()).await
}

pub async fn serve_http_listener(
    listener: TcpListener,
    router: Arc<Router>,
    auth: Arc<dyn Authenticator>,
    operator: SeatName,
    config: HttpConfig,
) -> io::Result<()> {
    let (_tx, rx) = watch::channel(false);
    serve_http_listener_with_shutdown(listener, router, auth, operator, config, rx).await
}

pub async fn serve_http_listener_with_shutdown(
    listener: TcpListener,
    router: Arc<Router>,
    auth: Arc<dyn Authenticator>,
    operator: SeatName,
    config: HttpConfig,
    shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    serve_http_listener_bounded(
        listener,
        router,
        auth,
        operator,
        config,
        MAX_HTTP_CONNS,
        shutdown,
    )
    .await
}

pub(crate) async fn serve_http_listener_bounded(
    listener: TcpListener,
    router: Arc<Router>,
    auth: Arc<dyn Authenticator>,
    operator: SeatName,
    config: HttpConfig,
    max_conns: usize,
    mut shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    let local = listener.local_addr()?;
    if !local.ip().is_loopback() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("HTTP listener must be loopback, got {local}"),
        ));
    }
    let permits = Arc::new(Semaphore::new(max_conns.max(1)));
    let mut conns = JoinSet::new();

    loop {
        while conns.try_join_next().is_some() {}
        if *shutdown.borrow() {
            break;
        }

        let permit = tokio::select! {
            biased;
            res = shutdown.changed() => {
                if res.is_err() || *shutdown.borrow() {
                    break;
                }
                continue;
            }
            acquired = permits.clone().acquire_owned() => match acquired {
                Ok(p) => p,
                Err(_) => break,
            },
        };

        let accepted = tokio::select! {
            biased;
            res = shutdown.changed() => {
                drop(permit);
                if res.is_err() || *shutdown.borrow() {
                    break;
                }
                continue;
            }
            pair = listener.accept() => pair,
        };

        let (stream, _) = match accepted {
            Ok(pair) => pair,
            Err(err) => {
                drop(permit);
                eprintln!("rex-wave http: accept failed: {err}");
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };

        let router = router.clone();
        let auth = auth.clone();
        let operator = operator.clone();
        let conn_shutdown = shutdown.clone();
        conns.spawn(async move {
            let _permit = permit;
            let _ = handle_connection(stream, router, auth, operator, config, conn_shutdown).await;
        });
    }

    let drain = tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, async {
        while conns.join_next().await.is_some() {}
    })
    .await;
    if drain.is_err() {
        conns.abort_all();
        while conns.join_next().await.is_some() {}
    }

    Ok(())
}

async fn handle_connection(
    stream: TcpStream,
    router: Arc<Router>,
    auth: Arc<dyn Authenticator>,
    operator: SeatName,
    config: HttpConfig,
    mut shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    let head = match tokio::time::timeout(HEADER_READ_TIMEOUT, read_http_head(&mut reader)).await {
        Ok(Ok(Some(head))) => head,
        Ok(Ok(None)) => return Ok(()),
        Ok(Err(err)) => return write_error_response(&mut write_half, &err).await,
        Err(_) => {
            return write_error_response(
                &mut write_half,
                &HttpError::new(
                    "408 Request Timeout",
                    "timeout",
                    "request headers timed out",
                ),
            )
            .await;
        }
    };

    // Validate security headers, auth, and route BEFORE allocating or reading
    // any request body so unauthenticated/invalid requests cannot trigger up to
    // 4 MiB body reads.
    if let Err(err) = validate_security_headers(head.method, &head.headers) {
        return write_error_response(&mut write_half, &err).await;
    }

    let (principal, worker_thread) = match authenticate_request(
        &head.headers,
        auth.as_ref(),
        &operator,
        auth.peer_uid_policy() == PeerUidPolicy::All,
    ) {
        Ok(pair) => pair,
        Err(err) => return write_error_response(&mut write_half, &err).await,
    };

    let route = match match_route(head.method, &head.path) {
        Ok(r) => r,
        Err(err) => return write_error_response(&mut write_half, &err).await,
    };

    if matches!(route, Route::Events) {
        return handle_sse_events(
            &mut reader,
            &mut write_half,
            &head,
            router,
            principal,
            worker_thread,
            config,
            shutdown,
        )
        .await;
    }

    let body_len = head.headers.content_length.unwrap_or(0);
    let body = match tokio::time::timeout(BODY_READ_TIMEOUT, read_http_body(&mut reader, body_len))
        .await
    {
        Ok(Ok(body)) => body,
        Ok(Err(err)) => return write_error_response(&mut write_half, &err).await,
        Err(_) => {
            return write_error_response(
                &mut write_half,
                &HttpError::new("408 Request Timeout", "timeout", "request body timed out"),
            )
            .await;
        }
    };

    let req = ParsedRequest { head, body };

    let is_blocking_wait = matches!(&route, Route::CallTool { tool } if tool == "wait");
    let result = if is_blocking_wait {
        tokio::select! {
            biased;
            res = dispatch_json_route(route, &req, router, principal, worker_thread) => res,
            () = wait_for_client_eof(&mut reader) => return Ok(()),
            _ = shutdown.changed() => return Ok(()),
        }
    } else {
        dispatch_json_route(route, &req, router, principal, worker_thread).await
    };

    match result {
        Ok((status, value)) => write_json_response(&mut write_half, status, &value).await,
        Err(err) => write_error_response(&mut write_half, &err).await,
    }
}
