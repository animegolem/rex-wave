use crate::wire::{self, AbortOnDrop, encode, read_frame, write_bytes, write_frame};
use crate::{Credential, Endpoint, HELLO_TIMEOUT, REDIAL_MAX, REDIAL_MIN, WATCH_BUFFER};
use rex_wave_api::*;
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::{mpsc, oneshot, watch};

/// Maximum queued unread frames per watch stream before that slow consumer is
/// disconnected with a transport error (preventing head-of-line blocking of
/// other watches and calls multiplexed on the same connection).
const MAX_WATCH_QUEUE: usize = 4096;

/// Outcome of [`RemoteClient::try_connect`], distinguishing an absent or stale
/// Unix socket (`ENOENT` / `ECONNREFUSED`) from handshake, timeout, or auth
/// errors once a listener accepted the connection.
#[derive(Clone, Debug)]
pub enum ConnectError {
    /// No daemon is listening at the endpoint (`NotFound` or `ConnectionRefused`).
    NotRunning { detail: String },
    /// A listener accepted (or the socket path failed with permission/invalid
    /// errors), or `Hello` / `Welcome` failed.
    Api(ApiError),
}

impl From<ConnectError> for ApiError {
    fn from(err: ConnectError) -> Self {
        match err {
            ConnectError::NotRunning { detail } => ApiError::Transport(detail),
            ConnectError::Api(api) => api,
        }
    }
}

/// Where and how to (re)dial. Kept for the life of a [`RemoteClient`].
struct Dialer {
    endpoint: Endpoint,
    credential: Credential,
    client_name: String,
}

impl Dialer {
    /// Connect, send `Hello`, await `Welcome`, preserving `NotRunning` when the
    /// Unix socket is absent (`ENOENT`) or stale (`ECONNREFUSED`).
    async fn try_dial(&self) -> Result<(Principal, OwnedReadHalf, OwnedWriteHalf), ConnectError> {
        let stream = match &self.endpoint {
            Endpoint::Unix(path) => {
                UnixStream::connect(path)
                    .await
                    .map_err(|e| match e.kind() {
                        io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused => {
                            ConnectError::NotRunning {
                                detail: e.to_string(),
                            }
                        }
                        _ => ConnectError::Api(ApiError::Transport(e.to_string())),
                    })?
            }
            Endpoint::WebSocket(_) => {
                return Err(ConnectError::Api(ApiError::Transport(
                    "websocket endpoint is not enabled".into(),
                )));
            }
        };
        let (mut reader, mut writer) = stream.into_split();
        write_frame(
            &mut writer,
            &wire::ClientFrame::Hello {
                credential: self.credential.clone(),
                client: self.client_name.clone(),
            },
        )
        .await
        .map_err(|e| ConnectError::Api(ApiError::Transport(e.to_string())))?;
        let welcome: wire::ServerFrame =
            tokio::time::timeout(HELLO_TIMEOUT, read_frame(&mut reader))
                .await
                .map_err(|_| ConnectError::Api(ApiError::Timeout))?
                .map_err(|e| ConnectError::Api(ApiError::Transport(e.to_string())))?
                .ok_or_else(|| {
                    ConnectError::Api(ApiError::Transport("server closed before welcome".into()))
                })?;
        match welcome {
            wire::ServerFrame::Welcome { result, .. } => {
                Ok((result.map_err(ConnectError::Api)?, reader, writer))
            }
            other => Err(ConnectError::Api(ApiError::Transport(format!(
                "expected welcome, got {other:?}"
            )))),
        }
    }

    /// Connect, send `Hello`, await `Welcome`.
    async fn dial(&self) -> Result<(Principal, OwnedReadHalf, OwnedWriteHalf), ApiError> {
        self.try_dial().await.map_err(ApiError::from)
    }
}

enum ClientReq {
    Call {
        cmd: WireCommand,
        reply: oneshot::Sender<Result<WireReply, ApiError>>,
    },
    Watch {
        interest: Interest,
        from: Cursor,
        reply: oneshot::Sender<Result<FrameStream, ApiError>>,
    },
    /// Sent by a dropped [`FrameStream`].
    Unwatch { id: u64 },
}

/// A client session that survives daemon restarts. Implements `api::Client`.
#[derive(Clone)]
pub struct RemoteClient {
    me: Principal,
    req_tx: mpsc::UnboundedSender<ClientReq>,
    connected: watch::Receiver<bool>,
    /// Why the session ended for good, once it has.
    closed: Arc<OnceLock<ApiError>>,
}

impl std::fmt::Debug for RemoteClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteClient")
            .field("me", &self.me)
            .field("connected", &self.connected())
            .finish()
    }
}

impl RemoteClient {
    /// Connect, send `Hello`, await `Welcome`, distinguishing an absent/stale
    /// daemon socket ([`ConnectError::NotRunning`]) from handshake or auth errors.
    pub async fn try_connect(
        endpoint: Endpoint,
        credential: Credential,
        client_name: &str,
    ) -> Result<Self, ConnectError> {
        let dialer = Arc::new(Dialer {
            endpoint,
            credential,
            client_name: client_name.to_owned(),
        });
        let (me, reader, writer) = dialer.try_dial().await?;
        let (req_tx, req_rx) = mpsc::unbounded_channel();
        let (connected_tx, connected) = watch::channel(true);
        let closed = Arc::new(OnceLock::new());
        let session = Connection {
            dialer,
            me: me.clone(),
            req_rx,
            unwatch_tx: req_tx.downgrade(),
            connected: connected_tx,
            closed: closed.clone(),
            next_id: 1,
            watches: BTreeMap::new(),
            generations: Generations::default(),
        };
        tokio::spawn(session.run(reader, writer));
        Ok(RemoteClient {
            me,
            req_tx,
            connected,
            closed,
        })
    }

    /// Connect, send `Hello`, await `Welcome`. Bound to one principal for life:
    /// a redial that authenticates as anyone else ends the session.
    pub async fn connect(
        endpoint: Endpoint,
        credential: Credential,
        client_name: &str,
    ) -> Result<Self, ApiError> {
        Self::try_connect(endpoint, credential, client_name)
            .await
            .map_err(ApiError::from)
    }

    /// Whether the socket is up right now. False while redialing.
    pub fn connected(&self) -> bool {
        *self.connected.borrow()
    }

    /// Follows [`RemoteClient::connected`], for status badges.
    pub fn watch_connection(&self) -> watch::Receiver<bool> {
        self.connected.clone()
    }

    fn request<T: Send>(
        &self,
        req: impl FnOnce(oneshot::Sender<Result<T, ApiError>>) -> ClientReq + Send,
    ) -> impl Future<Output = Result<T, ApiError>> + Send {
        let tx = self.req_tx.clone();
        let closed = self.closed.clone();
        async move {
            let gone = || {
                closed
                    .get()
                    .cloned()
                    .unwrap_or_else(|| ApiError::Transport("connection closed".into()))
            };
            let (reply, rx) = oneshot::channel();
            tx.send(req(reply)).map_err(|_| gone())?;
            rx.await.map_err(|_| gone())?
        }
    }
}

impl Client for RemoteClient {
    fn me(&self) -> &Principal {
        &self.me
    }

    fn call_wire(
        &self,
        cmd: WireCommand,
    ) -> impl Future<Output = Result<WireReply, ApiError>> + Send {
        self.request(|reply| ClientReq::Call { cmd, reply })
    }

    fn watch(
        &self,
        interest: Interest,
        from: Cursor,
    ) -> impl Future<Output = Result<FrameStream, ApiError>> + Send {
        self.request(|reply| ClientReq::Watch {
            interest,
            from,
            reply,
        })
    }
}

struct UnwatchGuard {
    id: u64,
    req_tx: mpsc::UnboundedSender<ClientReq>,
    armed: bool,
}

impl Drop for UnwatchGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = self.req_tx.send(ClientReq::Unwatch { id: self.id });
        }
    }
}

fn frame_stream(
    rx: mpsc::UnboundedReceiver<Result<Frame, ApiError>>,
    queued: Arc<AtomicUsize>,
    guard: UnwatchGuard,
) -> FrameStream {
    Box::pin(futures_util::stream::unfold(
        (rx, queued, guard),
        |(mut rx, queued, mut guard)| async move {
            match rx.recv().await {
                Some(item) => {
                    queued.fetch_sub(1, Ordering::Relaxed);
                    Some((item, (rx, queued, guard)))
                }
                None => {
                    guard.armed = false;
                    None
                }
            }
        },
    ))
}

/// Maps each connection's stage generations into one increasing sequence.
/// The daemon numbers generations per session, so after a redial they restart
/// at 1, and a caller that drops frames older than its newest generation (the
/// TUI does) would drop every frame from the new session.
#[derive(Default)]
struct Generations {
    offset: u64,
    high: u64,
}

impl Generations {
    /// Called as each connection starts.
    fn rebase(&mut self) {
        self.offset = self.high;
    }

    fn map(&mut self, generation: FocusGeneration) -> FocusGeneration {
        let mapped = generation.0 + self.offset;
        self.high = self.high.max(mapped);
        FocusGeneration(mapped)
    }
}

enum DeliverOutcome {
    Delivered,
    Closed,
    Lagged,
}

/// A watch the caller still holds, with what it takes to re-open it.
struct LiveWatch {
    interest: Interest,
    /// Where to resume: the caller has every frame up to here.
    resume: Cursor,
    tx: mpsc::UnboundedSender<Result<Frame, ApiError>>,
    queued: Arc<AtomicUsize>,
    caught_up: bool,
    /// The generation the caller saw in `StageFocused`; a re-opened stage
    /// watch keeps it.
    stage: Option<FocusGeneration>,
}

impl LiveWatch {
    fn deliver_frame(&self, frame: Frame) -> DeliverOutcome {
        if self.tx.is_closed() {
            return DeliverOutcome::Closed;
        }
        if self.queued.load(Ordering::Relaxed) >= MAX_WATCH_QUEUE {
            self.queued.fetch_add(1, Ordering::Relaxed);
            let _ = self.tx.send(Err(ApiError::Transport(format!(
                "watch consumer fell behind (>{MAX_WATCH_QUEUE} unread frames)"
            ))));
            return DeliverOutcome::Lagged;
        }
        self.queued.fetch_add(1, Ordering::Relaxed);
        if self.tx.send(Ok(frame)).is_err() {
            self.queued.fetch_sub(1, Ordering::Relaxed);
            DeliverOutcome::Closed
        } else {
            DeliverOutcome::Delivered
        }
    }

    fn deliver_error(self, err: ApiError) {
        self.queued.fetch_add(1, Ordering::Relaxed);
        let _ = self.tx.send(Err(err));
    }

    /// Record `frame` and return what the caller should see, or `None` for a
    /// frame the caller already has the meaning of (a re-opened watch's second
    /// `CaughtUp` or `StageFocused`).
    fn admit(&mut self, frame: Frame, generations: &mut Generations) -> Option<Frame> {
        match frame {
            Frame::StageFocused { generation, target } => {
                if self.stage.is_some() {
                    return None;
                }
                let generation = generations.map(generation);
                self.stage = Some(generation);
                Some(Frame::StageFocused { generation, target })
            }
            Frame::Stage { generation, inner } => {
                let generation = match self.stage {
                    Some(pinned) => pinned,
                    None => generations.map(generation),
                };
                let inner = self.track(*inner)?;
                Some(Frame::Stage {
                    generation,
                    inner: Box::new(inner),
                })
            }
            other => self.track(other),
        }
    }

    fn track(&mut self, frame: Frame) -> Option<Frame> {
        match &frame {
            Frame::Committed(env) => self.resume.advance(&env.stream, env.seq),
            Frame::CaughtUp { cursor } => {
                // `cursor` lists every stream that existed when this watch
                // started, so clear `from_head` before a redial can mistake a
                // stream created while down for one to skip.
                self.resume = cursor.clone().with_from_head(false);
                if std::mem::replace(&mut self.caught_up, true) {
                    return None;
                }
            }
            _ => {}
        }
        Some(frame)
    }
}

/// A watch sent to the daemon whose `WatchOpened` has not arrived.
struct Opening {
    reply: oneshot::Sender<Result<FrameStream, ApiError>>,
    watch: LiveWatch,
    stream: FrameStream,
}

enum ConnEvent {
    Read(io::Result<Option<wire::ServerFrame>>),
    WriteFailed(io::Error),
}

enum Redial {
    Connected(OwnedReadHalf, OwnedWriteHalf),
    Shutdown,
    Fatal(ApiError),
}

/// The task behind a [`RemoteClient`]: owns the socket, redials it, and keeps
/// watches open across redials.
struct Connection {
    dialer: Arc<Dialer>,
    me: Principal,
    req_rx: mpsc::UnboundedReceiver<ClientReq>,
    /// Weak, so this task ends once every client handle and stream is gone.
    unwatch_tx: mpsc::WeakUnboundedSender<ClientReq>,
    connected: watch::Sender<bool>,
    closed: Arc<OnceLock<ApiError>>,
    next_id: u64,
    watches: BTreeMap<u64, LiveWatch>,
    generations: Generations,
}

impl Connection {
    async fn run(mut self, mut reader: OwnedReadHalf, mut writer: OwnedWriteHalf) {
        let mut delay = REDIAL_MIN;
        loop {
            self.set_connected(true);
            let started = tokio::time::Instant::now();
            let Some(cause) = self.serve(reader, writer).await else {
                return;
            };
            if started.elapsed() >= REDIAL_MAX {
                delay = REDIAL_MIN;
            }
            self.set_connected(false);
            match self.redial(&cause, &mut delay).await {
                Redial::Connected(r, w) => (reader, writer) = (r, w),
                Redial::Shutdown => return,
                Redial::Fatal(e) => {
                    let _ = self.closed.set(e.clone());
                    for (_, w) in std::mem::take(&mut self.watches) {
                        w.deliver_error(e.clone());
                    }
                    return;
                }
            }
        }
    }

    /// Notify `watch_connection` receivers only on a real change.
    fn set_connected(&self, up: bool) {
        self.connected
            .send_if_modified(|was| std::mem::replace(was, up) != up);
    }

    fn take_id(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        id
    }

    /// Serve one socket until it drops (returning why) or every handle is
    /// gone (returning `None`).
    async fn serve(&mut self, reader: OwnedReadHalf, mut writer: OwnedWriteHalf) -> Option<String> {
        // `read_frame` is not cancel-safe: dropping it part-way through a frame
        // loses the bytes it has already taken off the socket, and every later
        // frame is then read from the wrong offset. Read on a task of its own
        // and select on the channel, whose `recv` can be dropped safely.
        let (ev_tx, mut ev_rx) = mpsc::channel(WATCH_BUFFER);
        let read_tx = ev_tx.clone();
        let mut reader = reader;
        let reader_task = tokio::spawn(async move {
            loop {
                let incoming = read_frame::<_, wire::ServerFrame>(&mut reader).await;
                let last = !matches!(incoming, Ok(Some(_)));
                if read_tx.send(ConnEvent::Read(incoming)).await.is_err() || last {
                    break;
                }
            }
        });
        let _reader = AbortOnDrop(reader_task.abort_handle());
        let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Vec<u8>>();
        let writer_task = tokio::spawn(async move {
            while let Some(bytes) = out_rx.recv().await {
                if let Err(e) = write_bytes(&mut writer, &bytes).await {
                    let _ = ev_tx.send(ConnEvent::WriteFailed(e)).await;
                    break;
                }
            }
        });
        let _writer = AbortOnDrop(writer_task.abort_handle());

        self.generations.rebase();
        // A session holds at most one stage watch. If the socket died before
        // `WatchEnded` arrived for a superseded stage, drop the older one now
        // so two `Watch` frames cannot race to claim the new session's slot.
        if let Some(&latest_stage) = self
            .watches
            .iter()
            .rev()
            .find_map(|(id, w)| matches!(w.interest, Interest::Stage { .. }).then_some(id))
        {
            self.watches.retain(|&id, w| {
                id == latest_stage || !matches!(w.interest, Interest::Stage { .. })
            });
        }
        for (&id, w) in &self.watches {
            let reopen = wire::ClientFrame::Watch {
                id,
                interest: w.interest.clone(),
                from: w.resume.clone(),
            };
            if let Ok(bytes) = encode(&reopen) {
                let _ = out_tx.send(bytes);
            }
        }

        let mut calls: HashMap<u64, oneshot::Sender<Result<WireReply, ApiError>>> = HashMap::new();
        let mut opening: HashMap<u64, Opening> = HashMap::new();
        let cause = loop {
            tokio::select! {
                req = self.req_rx.recv() => match req {
                    Some(req) => self.submit(req, &out_tx, &mut calls, &mut opening),
                    None => return None,
                },
                ev = ev_rx.recv() => match ev {
                    Some(ConnEvent::Read(Ok(Some(frame)))) => {
                        self.receive(frame, &out_tx, &mut calls, &mut opening);
                    }
                    Some(ConnEvent::Read(Ok(None))) | None => {
                        break "daemon closed the connection".to_owned();
                    }
                    Some(ConnEvent::Read(Err(e))) => break format!("reading from daemon: {e}"),
                    Some(ConnEvent::WriteFailed(e)) => break format!("writing to daemon: {e}"),
                },
            }
        };
        for (_, reply) in calls {
            let _ = reply.send(Err(ApiError::Transport(cause.clone())));
        }
        for (_, o) in opening {
            let _ = o.reply.send(Err(ApiError::Transport(cause.clone())));
        }
        Some(cause)
    }

    fn submit(
        &mut self,
        req: ClientReq,
        out_tx: &mpsc::UnboundedSender<Vec<u8>>,
        calls: &mut HashMap<u64, oneshot::Sender<Result<WireReply, ApiError>>>,
        opening: &mut HashMap<u64, Opening>,
    ) {
        match req {
            ClientReq::Call { cmd, reply } => {
                let id = self.take_id();
                match encode(&wire::ClientFrame::Call { id, cmd }) {
                    Ok(bytes) => {
                        calls.insert(id, reply);
                        let _ = out_tx.send(bytes);
                    }
                    Err(e) => {
                        let _ = reply.send(Err(ApiError::Transport(format!("encoding call: {e}"))));
                    }
                }
            }
            ClientReq::Watch {
                interest,
                from,
                reply,
            } => {
                let id = self.take_id();
                let frame = wire::ClientFrame::Watch {
                    id,
                    interest: interest.clone(),
                    from: from.clone(),
                };
                let bytes = match encode(&frame) {
                    Ok(bytes) => bytes,
                    Err(e) => {
                        let _ =
                            reply.send(Err(ApiError::Transport(format!("encoding watch: {e}"))));
                        return;
                    }
                };
                // The requester holds a sender until it hears back, so this
                // upgrade only fails if it has already given up.
                let Some(req_tx) = self.unwatch_tx.upgrade() else {
                    return;
                };
                let (tx, rx) = mpsc::unbounded_channel();
                let queued = Arc::new(AtomicUsize::new(0));
                let guard = UnwatchGuard {
                    id,
                    req_tx,
                    armed: true,
                };
                opening.insert(
                    id,
                    Opening {
                        reply,
                        watch: LiveWatch {
                            interest,
                            resume: from,
                            tx,
                            queued: queued.clone(),
                            caught_up: false,
                            stage: None,
                        },
                        stream: frame_stream(rx, queued, guard),
                    },
                );
                let _ = out_tx.send(bytes);
            }
            ClientReq::Unwatch { id } => {
                if self.watches.remove(&id).is_some()
                    && let Ok(bytes) = encode(&wire::ClientFrame::Unwatch { id })
                {
                    let _ = out_tx.send(bytes);
                }
            }
        }
    }

    fn receive(
        &mut self,
        frame: wire::ServerFrame,
        out_tx: &mpsc::UnboundedSender<Vec<u8>>,
        calls: &mut HashMap<u64, oneshot::Sender<Result<WireReply, ApiError>>>,
        opening: &mut HashMap<u64, Opening>,
    ) {
        match frame {
            wire::ServerFrame::Reply { id, result } => {
                if let Some(reply) = calls.remove(&id) {
                    let _ = reply.send(result);
                }
            }
            wire::ServerFrame::WatchOpened { id, result } => {
                if let Some(o) = opening.remove(&id) {
                    match result {
                        Ok(()) => {
                            self.watches.insert(id, o.watch);
                            let _ = o.reply.send(Ok(o.stream));
                        }
                        Err(e) => {
                            let _ = o.reply.send(Err(e));
                        }
                    }
                } else if let Err(e) = result
                    && let Some(w) = self.watches.remove(&id)
                {
                    // A re-opened watch the daemon now refuses.
                    w.deliver_error(e);
                }
            }
            wire::ServerFrame::Frame { id, frame } => {
                let Some(w) = self.watches.get_mut(&id) else {
                    return;
                };
                let Some(frame) = w.admit(frame, &mut self.generations) else {
                    return;
                };
                match w.deliver_frame(frame) {
                    DeliverOutcome::Delivered => {}
                    DeliverOutcome::Closed | DeliverOutcome::Lagged => {
                        self.watches.remove(&id);
                        if let Ok(bytes) = encode(&wire::ClientFrame::Unwatch { id }) {
                            let _ = out_tx.send(bytes);
                        }
                    }
                }
            }
            wire::ServerFrame::WatchEnded { id, error } => {
                if let Some(w) = self.watches.remove(&id)
                    && let Some(e) = error
                {
                    if let Ok(bytes) = encode(&wire::ClientFrame::Unwatch { id }) {
                        let _ = out_tx.send(bytes);
                    }
                    w.deliver_error(e);
                }
            }
            wire::ServerFrame::Welcome { .. } => {}
        }
    }

    /// Redial with backoff until connected as the same principal.
    async fn redial(&mut self, cause: &str, delay: &mut Duration) -> Redial {
        let dialer = self.dialer.clone();
        loop {
            let wait = *delay;
            *delay = (*delay * 2).min(REDIAL_MAX);
            if self
                .while_down(tokio::time::sleep(wait), cause)
                .await
                .is_none()
            {
                return Redial::Shutdown;
            }
            match self.while_down(dialer.dial(), cause).await {
                None => return Redial::Shutdown,
                Some(Ok((me, reader, writer))) if me == self.me => {
                    return Redial::Connected(reader, writer);
                }
                Some(Ok((me, ..))) => {
                    return Redial::Fatal(ApiError::Transport(format!(
                        "daemon now authenticates this client as {me}, not {}",
                        self.me
                    )));
                }
                Some(Err(e @ ApiError::Denied { .. })) => return Redial::Fatal(e),
                Some(Err(_)) => {}
            }
        }
    }

    /// Drive `fut` while the socket is down, refusing calls and new watches
    /// with `cause`. `None` once every handle is gone.
    async fn while_down<F: Future>(&mut self, fut: F, cause: &str) -> Option<F::Output> {
        tokio::pin!(fut);
        let refusal = || ApiError::Transport(format!("reconnecting to daemon ({cause})"));
        loop {
            tokio::select! {
                out = &mut fut => return Some(out),
                req = self.req_rx.recv() => match req? {
                    ClientReq::Call { reply, .. } => {
                        let _ = reply.send(Err(refusal()));
                    }
                    ClientReq::Watch { reply, .. } => {
                        let _ = reply.send(Err(refusal()));
                    }
                    ClientReq::Unwatch { id } => {
                        self.watches.remove(&id);
                    }
                },
            }
        }
    }
}
