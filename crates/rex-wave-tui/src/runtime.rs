//! Async terminal runtime, RAII terminal lifecycle guard, preemptible stage
//! loader, and explicit sidebar-watch state machine for `rex-wave-tui`.

use crate::kitty::{CellPx, KittyCompositor, encode, program_status};
use crate::sidebar::NodeKey;
use crate::stage::{HOVER_DEBOUNCE, Stage, StageTarget, plan_for};
use crate::{
    ConnectionState, Effect, MIN_SIDEBAR_WIDTH, Model, Msg, OpenedWatch, ROOM_PAGE_LIMIT, ReplyTag,
    WatchSlot, input, is_transport_error, max_sidebar_width, update, view,
};
use crossterm::{
    event::{
        self, DisableBracketedPaste, DisableMouseCapture, EnableBracketedPaste, EnableMouseCapture,
        Event as CtEvent, KeyEventKind, KeyboardEnhancementFlags, PopKeyboardEnhancementFlags,
        PushKeyboardEnhancementFlags,
    },
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use input::{Action, HitMap, Pane};
use ratatui::{Terminal, backend::CrosstermBackend};
use rex_wave_api::{
    board::BoardEnsure,
    read::{Page, SidebarTreeSnapshot},
    *,
};
use std::{
    io::{self, Write as _},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{mpsc, watch};

const TREE_WATCH_INITIAL_BACKOFF: Duration = Duration::from_millis(500);
const TREE_WATCH_MAX_BACKOFF: Duration = Duration::from_secs(5);
const TREE_WATCH_RAPID_CLOSE_WINDOW: Duration = Duration::from_millis(500);

/// RAII guard for raw mode, alternate screen, mouse capture, bracketed paste,
/// keyboard enhancement flags, and Kitty terminal cleanup. Restores the
/// terminal on every return path — including early errors and unwinds.
struct TerminalGuard {
    terminal: Terminal<CrosstermBackend<io::Stdout>>,
}

impl TerminalGuard {
    fn enter() -> io::Result<Self> {
        enable_raw_mode()?;
        let mut stdout = io::stdout();
        if let Err(err) = execute!(
            stdout,
            EnterAlternateScreen,
            EnableMouseCapture,
            EnableBracketedPaste
        ) {
            let _ = disable_raw_mode();
            return Err(err);
        }
        let _ = execute!(
            stdout,
            PushKeyboardEnhancementFlags(KeyboardEnhancementFlags::DISAMBIGUATE_ESCAPE_CODES)
        );
        let backend = CrosstermBackend::new(stdout);
        let terminal = match Terminal::new(backend) {
            Ok(t) => t,
            Err(err) => {
                let mut out = io::stdout();
                let _ = execute!(out, PopKeyboardEnhancementFlags);
                let _ = execute!(
                    out,
                    DisableBracketedPaste,
                    DisableMouseCapture,
                    LeaveAlternateScreen
                );
                let _ = out.flush();
                let _ = disable_raw_mode();
                return Err(err);
            }
        };
        let mut guard = Self { terminal };
        guard.terminal.clear()?;
        Ok(guard)
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let shutdown = KittyCompositor::new(CellPx::default()).shutdown_bytes();
        let out = self.terminal.backend_mut();
        let _ = out.write_all(&shutdown);
        let _ = execute!(out, PopKeyboardEnhancementFlags);
        let _ = execute!(
            out,
            DisableBracketedPaste,
            DisableMouseCapture,
            LeaveAlternateScreen
        );
        let _ = out.flush();
        let _ = disable_raw_mode();
    }
}

/// Explicit lifecycle state for the sidebar (`Interest::Sidebar`) watch slot.
/// Replaces the implicit `(Option<FrameStream>, bool)` pair and tracks backoff
/// when the stream fails to open or closes rapidly.
enum TreeWatchState {
    Closed,
    Opening,
    Live {
        stream: FrameStream,
        opened_at: tokio::time::Instant,
    },
}

async fn poll_tree_watch(state: &mut TreeWatchState) -> (Msg, bool) {
    let TreeWatchState::Live { stream, opened_at } = state else {
        return std::future::pending().await;
    };
    let rapid_close = opened_at.elapsed() < TREE_WATCH_RAPID_CLOSE_WINDOW;
    match std::future::poll_fn(|cx| stream.as_mut().poll_next(cx)).await {
        Some(Ok(frame)) => (
            Msg::Frame {
                watch: WatchSlot::Tree,
                frame,
            },
            false,
        ),
        Some(Err(err)) => {
            *state = TreeWatchState::Closed;
            (
                Msg::WatchClosed {
                    watch: WatchSlot::Tree,
                    error: Some(err),
                },
                rapid_close,
            )
        }
        None => {
            *state = TreeWatchState::Closed;
            (
                Msg::WatchClosed {
                    watch: WatchSlot::Tree,
                    error: None,
                },
                rapid_close,
            )
        }
    }
}

/// Polls an active `FrameStream` slot, clearing `*slot = None` immediately on
/// `None` or `Err` so a completed `Unfold` stream is never polled a second time.
pub async fn poll_watch_slot(slot: &mut Option<FrameStream>, watch: WatchSlot) -> Msg {
    let Some(stream) = slot.as_mut() else {
        return std::future::pending().await;
    };
    match std::future::poll_fn(|cx| stream.as_mut().poll_next(cx)).await {
        Some(Ok(frame)) => Msg::Frame { watch, frame },
        Some(Err(err)) => {
            *slot = None;
            Msg::WatchClosed {
                watch,
                error: Some(err),
            }
        }
        None => {
            *slot = None;
            Msg::WatchClosed { watch, error: None }
        }
    }
}

type StageLoadRequest = (u64, SidebarTreeSnapshot, StageTarget);

/// Serialized, preemptible background stage loader. Because the daemon owns one
/// `Interest::Stage` watch slot per session, running at most one `load_stage_target`
/// at a time and cancelling an in-flight load as soon as `retarget` publishes a newer
/// `seq` keeps the UI loop non-blocking without letting an older slow open steal the
/// server's stage watch slot after a newer target has settled.
pub struct StageLoader {
    tx: watch::Sender<Option<StageLoadRequest>>,
    latest_seq: Arc<AtomicU64>,
    handle: tokio::task::JoinHandle<()>,
}

impl StageLoader {
    pub fn new<C: Client + Clone + 'static>(client: C, msg_tx: mpsc::UnboundedSender<Msg>) -> Self {
        let (tx, mut rx) = watch::channel::<Option<StageLoadRequest>>(None);
        let latest_seq = Arc::new(AtomicU64::new(0));
        let seq_ref = latest_seq.clone();
        let handle = tokio::spawn(async move {
            loop {
                if rx.changed().await.is_err() {
                    break;
                }
                loop {
                    let Some((seq, overview, target)) = rx.borrow_and_update().clone() else {
                        break;
                    };
                    if matches!(target, StageTarget::Summary { .. })
                        || seq_ref.load(Ordering::Acquire) != seq
                    {
                        break;
                    }
                    let outcome = tokio::select! {
                        biased;
                        changed = rx.changed() => {
                            if changed.is_err() {
                                return;
                            }
                            continue;
                        }
                        out = load_stage_target_checked(&client, &overview, &target, &seq_ref, seq) => out,
                    };
                    if let Some((initial_res, watch_res)) = outcome
                        && seq_ref.load(Ordering::Acquire) == seq
                    {
                        let _ = msg_tx.send(Msg::StageWatchOpened {
                            seq,
                            watch: watch_res.map(|opt| opt.map(OpenedWatch)),
                        });
                        if let Some(result) = initial_res {
                            let _ = msg_tx.send(Msg::Reply {
                                tag: ReplyTag::StageInitial(seq),
                                result,
                            });
                        }
                    }
                    break;
                }
            }
        });
        Self {
            tx,
            latest_seq,
            handle,
        }
    }

    pub fn retarget(&self, seq: u64, overview: SidebarTreeSnapshot, target: StageTarget) {
        self.latest_seq.store(seq, Ordering::Release);
        let _ = self.tx.send(Some((seq, overview, target)));
    }
}

impl Drop for StageLoader {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

async fn load_stage_target_checked<C: Client>(
    client: &C,
    overview: &SidebarTreeSnapshot,
    target: &StageTarget,
    latest_seq: &AtomicU64,
    seq: u64,
) -> Option<(
    Option<Result<WireReply, ApiError>>,
    Result<Option<FrameStream>, ApiError>,
)> {
    if latest_seq.load(Ordering::Acquire) != seq {
        return None;
    }
    let out = load_stage_target_with_guard(client, overview, target, || {
        latest_seq.load(Ordering::Acquire) == seq
    })
    .await;
    (latest_seq.load(Ordering::Acquire) == seq).then_some(out)
}

/// Loads initial stage data and opens the matching server `Interest::Stage` watch.
/// For rooms, pages `Read` forward to the current head first and starts the watch
/// from the returned `Cursor` so rooms longer than one page never skip entries.
pub async fn load_stage_target<C: Client>(
    client: &C,
    overview: &SidebarTreeSnapshot,
    target: &StageTarget,
) -> (
    Option<Result<WireReply, ApiError>>,
    Result<Option<FrameStream>, ApiError>,
) {
    load_stage_target_with_guard(client, overview, target, || true).await
}

async fn load_stage_target_with_guard<C: Client, F: Fn() -> bool>(
    client: &C,
    overview: &SidebarTreeSnapshot,
    target: &StageTarget,
    still_current: F,
) -> (
    Option<Result<WireReply, ApiError>>,
    Result<Option<FrameStream>, ApiError>,
) {
    if let StageTarget::Room { room } = target {
        let stream_id = StreamId::Room { room: room.clone() };
        let mut after = Seq::ORIGIN;
        let mut all_entries = Vec::new();
        let mut cursor = Cursor::default();

        loop {
            if !still_current() {
                return (None, Ok(None));
            }
            let res = client
                .call_wire(WireCommand::Read(read::Read::stream(
                    stream_id.clone(),
                    after,
                    Some(ROOM_PAGE_LIMIT),
                )))
                .await;
            match res {
                Ok(WireReply::Read(page)) => {
                    let count = page.entries.len();
                    if let Some(last) = page.entries.last() {
                        after = last.seq;
                    }
                    cursor.advance(&stream_id, after);
                    all_entries.extend(page.entries);
                    if count < ROOM_PAGE_LIMIT as usize {
                        break;
                    }
                }
                Ok(other) => {
                    return (
                        Some(Err(ApiError::ReplyMismatch {
                            expected: "read".to_owned(),
                            got: format!("{other:?}"),
                        })),
                        Ok(None),
                    );
                }
                Err(e) => return (Some(Err(e)), Ok(None)),
            }
        }

        if !still_current() {
            return (None, Ok(None));
        }
        let watch_interest = target
            .to_watch_interest(overview, client.me())
            .expect("StageTarget::Room produces a stage watch interest");
        let watch_res = client.watch(watch_interest, cursor.clone()).await.map(Some);
        let total_count = all_entries.len();
        let initial = WireReply::Read(Page {
            entries: all_entries,
            cursor,
            timed_out: false,
            total_count,
            truncated: false,
        });
        return (Some(Ok(initial)), watch_res);
    }

    let plan = plan_for(target, overview, client.me());
    if !still_current() {
        return (None, Ok(None));
    }
    let watch_res = match plan.watch {
        Some((interest, cursor)) => client.watch(interest, cursor).await.map(Some),
        None => Ok(None),
    };
    if !still_current() {
        return (None, Ok(None));
    }
    let initial_res = match plan.initial {
        Some(WireCommand::BoardView(bv)) => {
            match client.call_wire(WireCommand::BoardView(bv.clone())).await {
                Err(ApiError::NotFound { .. }) => {
                    let _ = client
                        .call_wire(WireCommand::BoardEnsure(BoardEnsure {
                            board: bv.board.clone(),
                            lanes: None,
                        }))
                        .await;
                    Some(client.call_wire(WireCommand::BoardView(bv)).await)
                }
                other => Some(other),
            }
        }
        Some(cmd) => Some(client.call_wire(cmd).await),
        None => None,
    };
    (initial_res, watch_res)
}

/// Polls a transport connection watch receiver, clearing `*rx = None` once the
/// channel closes so the event loop never busy-spins on a closed watch.
pub async fn poll_connection(rx: &mut Option<watch::Receiver<bool>>) -> Msg {
    let Some(sub) = rx.as_mut() else {
        return std::future::pending().await;
    };
    match sub.changed().await {
        Ok(()) => Msg::ConnectionChanged(*sub.borrow_and_update()),
        Err(_) => {
            *rx = None;
            Msg::ConnectionClosed
        }
    }
}

pub async fn run<C: Client + Clone + 'static>(client: C) -> io::Result<()> {
    run_inner(client, None).await
}

pub async fn run_with_connection<C: Client + Clone + 'static>(
    client: C,
    connection: watch::Receiver<bool>,
) -> io::Result<()> {
    run_inner(client, Some(connection)).await
}

async fn run_inner<C: Client + Clone + 'static>(
    client: C,
    connection: Option<watch::Receiver<bool>>,
) -> io::Result<()> {
    let mut guard = TerminalGuard::enter()?;
    let compositor = KittyCompositor::new(CellPx::default());
    run_loop(&mut guard.terminal, client, connection, compositor).await
}

fn spawn_tree_watch<C: Client + Clone + 'static>(
    client: &C,
    msg_tx: &mpsc::UnboundedSender<Msg>,
    tree_watch: &mut TreeWatchState,
) {
    if matches!(tree_watch, TreeWatchState::Closed) {
        *tree_watch = TreeWatchState::Opening;
        let c = client.clone();
        let tx = msg_tx.clone();
        tokio::spawn(async move {
            let res = c.watch(Interest::Sidebar, Cursor::live()).await;
            let _ = tx.send(Msg::TreeWatchOpened(res.map(OpenedWatch)));
        });
    }
}

async fn run_loop<C: Client + Clone + 'static>(
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
    client: C,
    mut conn_rx: Option<watch::Receiver<bool>>,
    mut compositor: KittyCompositor,
) -> io::Result<()> {
    let initial_overview = match client
        .call_wire(WireCommand::Sidebar(read::Sidebar::default()))
        .await
    {
        Ok(WireReply::Sidebar(s)) => s,
        _ => SidebarTreeSnapshot::default(),
    };

    let mut model = Model::new(client.me().clone(), initial_overview);
    if let Some(rx) = conn_rx.as_mut() {
        model.has_connection_watch = true;
        model.connection = if *rx.borrow_and_update() {
            ConnectionState::Connected
        } else {
            ConnectionState::Reconnecting
        };
    }
    if let Ok(sz) = terminal.size() {
        model.term_cols = sz.width;
        model.term_rows = sz.height;
        model.sidebar_width = model
            .sidebar_width
            .clamp(MIN_SIDEBAR_WIDTH, max_sidebar_width(sz.width));
    }
    let mut hits = HitMap::default();
    let mut cards = Vec::new();

    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel::<CtEvent>();
    std::thread::spawn(move || {
        while let Ok(ev) = event::read() {
            if ev_tx.send(ev).is_err() {
                break;
            }
        }
    });

    let (msg_tx, mut msg_rx) = mpsc::unbounded_channel::<Msg>();
    let stage_loader = StageLoader::new(client.clone(), msg_tx.clone());

    let mut tree_watch_backoff = TREE_WATCH_INITIAL_BACKOFF;
    let mut tree_watch_retry_deadline: Option<tokio::time::Instant> = None;
    let mut tree_watch = match client.watch(Interest::Sidebar, Cursor::live()).await {
        Ok(stream) => TreeWatchState::Live {
            stream,
            opened_at: tokio::time::Instant::now(),
        },
        Err(e) => {
            if !model.has_connection_watch {
                model.connection = if is_transport_error(&e) {
                    ConnectionState::Reconnecting
                } else {
                    ConnectionState::Disconnected
                };
            }
            if model.connection != ConnectionState::Disconnected {
                tree_watch_retry_deadline = Some(tokio::time::Instant::now() + tree_watch_backoff);
                tree_watch_backoff = (tree_watch_backoff * 2).min(TREE_WATCH_MAX_BACKOFF);
            }
            model.last_error = Some(format!("sidebar watch: {e}"));
            TreeWatchState::Closed
        }
    };
    let mut stage_watch: Option<FrameStream> = None;
    let mut hover_deadline: Option<(tokio::time::Instant, NodeKey)> = None;
    let mut settings_poll_deadline: Option<tokio::time::Instant> = None;

    stage_loader.retarget(
        model.stage_req_seq,
        model.sidebar_snapshot.clone(),
        model.active_target.clone(),
    );

    let mut dirty = true;
    loop {
        if dirty {
            let usage_bar = if model.overlay.is_some() {
                None
            } else {
                model.stage.active_usage_bar()
            };
            let pre = compositor.prepare_pre_draw(model.graphics, usage_bar);
            terminal.backend_mut().write_all(&pre)?;
            terminal.draw(|frame| view(&model, frame, &mut hits, &mut cards))?;
            let post = compositor.finish_post_draw(
                model.graphics,
                &cards,
                &program_status(&model.sidebar_snapshot),
            );
            terminal.backend_mut().write_all(&post)?;
            terminal.backend_mut().flush()?;
            dirty = false;
        }

        if model.quit {
            break;
        }

        let in_settings = matches!(model.stage, Stage::Settings(_))
            && model.connection == ConnectionState::Connected;
        if in_settings {
            if settings_poll_deadline.is_none() {
                settings_poll_deadline = Some(tokio::time::Instant::now() + Duration::from_secs(2));
            }
        } else {
            settings_poll_deadline = None;
        }

        let mut tree_rapid_close = false;
        let incoming: Option<Msg> = tokio::select! {
            biased;
            m = poll_connection(&mut conn_rx) => Some(m),
            Some(ct_ev) = ev_rx.recv() => match ct_ev {
                CtEvent::Key(k) if k.kind == KeyEventKind::Press => {
                    input::key_action(k, model.focus, &model.sidebar.cursor).map(Msg::Action)
                }
                CtEvent::Paste(text) if model.focus == Pane::Composer => {
                    Some(Msg::Action(Action::Paste(text)))
                }
                CtEvent::Mouse(m) => input::mouse_action(m, &hits).map(Msg::Action),
                CtEvent::Resize(cols, rows) => {
                    compositor.invalidate_textures();
                    Some(Msg::Resize { cols, rows })
                }
                _ => None,
            },
            Some(m) = msg_rx.recv() => Some(m),
            (m, rapid) = poll_tree_watch(&mut tree_watch) => {
                tree_rapid_close = rapid;
                Some(m)
            }
            m = poll_watch_slot(&mut stage_watch, WatchSlot::Stage) => Some(m),
            key = wait_hover(&mut hover_deadline) => Some(Msg::HoverSettled(key)),
            () = wait_settings_poll(&mut settings_poll_deadline) => Some(Msg::SettingsPoll),
            () = wait_tree_watch_retry(&mut tree_watch_retry_deadline) => {
                if model.connection != ConnectionState::Disconnected {
                    spawn_tree_watch(&client, &msg_tx, &mut tree_watch);
                }
                None
            }
        };

        let Some(msg) = incoming else {
            continue;
        };

        let msg = match msg {
            Msg::StageWatchOpened {
                seq,
                watch: Ok(stream_opt),
            } => {
                if seq == model.stage_req_seq {
                    stage_watch = stream_opt.map(|w| w.0);
                }
                continue;
            }
            Msg::TreeWatchOpened(res) => match res {
                Ok(w) => {
                    tree_watch = TreeWatchState::Live {
                        stream: w.0,
                        opened_at: tokio::time::Instant::now(),
                    };
                    tree_watch_retry_deadline = None;
                    tree_watch_backoff = TREE_WATCH_INITIAL_BACKOFF;
                    if model
                        .last_error
                        .as_deref()
                        .is_some_and(|s| s.starts_with("sidebar watch"))
                    {
                        model.last_error = None;
                        dirty = true;
                    }
                    continue;
                }
                Err(err) => {
                    tree_watch = TreeWatchState::Closed;
                    if model.connection == ConnectionState::Connected
                        || (!model.has_connection_watch && is_transport_error(&err))
                    {
                        tree_watch_retry_deadline =
                            Some(tokio::time::Instant::now() + tree_watch_backoff);
                        tree_watch_backoff = (tree_watch_backoff * 2).min(TREE_WATCH_MAX_BACKOFF);
                    }
                    Msg::TreeWatchOpened(Err(err))
                }
            },
            Msg::ConnectionChanged(false) | Msg::ConnectionClosed => {
                tree_watch_retry_deadline = None;
                msg
            }
            other => other,
        };

        let effects = update(&mut model, msg);
        dirty = true;
        for effect in effects {
            match effect {
                Effect::Call { tag, cmd } => {
                    let c = client.clone();
                    let tx = msg_tx.clone();
                    tokio::spawn(async move {
                        let result = c.call_wire(cmd).await;
                        let _ = tx.send(Msg::Reply { tag, result });
                    });
                }
                Effect::CallBatch { cmds } => {
                    let c = client.clone();
                    let tx = msg_tx.clone();
                    tokio::spawn(async move {
                        let mut last = None;
                        for cmd in cmds {
                            let res = c.call_wire(cmd).await;
                            let failed = res.is_err();
                            last = Some(res);
                            if failed {
                                break;
                            }
                        }
                        if let Some(result) = last {
                            let _ = tx.send(Msg::Reply {
                                tag: ReplyTag::UserCommand,
                                result,
                            });
                        }
                    });
                }
                Effect::EnsureTreeWatch => {
                    if tree_rapid_close {
                        if tree_watch_retry_deadline.is_none() {
                            tree_watch_retry_deadline =
                                Some(tokio::time::Instant::now() + tree_watch_backoff);
                            tree_watch_backoff =
                                (tree_watch_backoff * 2).min(TREE_WATCH_MAX_BACKOFF);
                        }
                    } else {
                        tree_watch_retry_deadline = None;
                        spawn_tree_watch(&client, &msg_tx, &mut tree_watch);
                    }
                }
                Effect::Retarget(target) => {
                    stage_watch = None;
                    stage_loader.retarget(
                        model.stage_req_seq,
                        model.sidebar_snapshot.clone(),
                        target,
                    );
                }
                Effect::DebounceHover(key) => {
                    hover_deadline = Some((tokio::time::Instant::now() + HOVER_DEBOUNCE, key));
                }
                Effect::Terminal(term_out) => {
                    let bytes = encode(&term_out, CellPx::default(), None);
                    terminal.backend_mut().write_all(&bytes)?;
                }
                Effect::Quit => {
                    model.quit = true;
                }
            }
        }

        if model.quit {
            let _ = terminal.backend_mut().flush();
            break;
        }
    }

    Ok(())
}

async fn wait_hover(hover: &mut Option<(tokio::time::Instant, NodeKey)>) -> NodeKey {
    match *hover {
        Some((deadline, ref key)) => {
            let k = key.clone();
            tokio::time::sleep_until(deadline).await;
            *hover = None;
            k
        }
        None => std::future::pending().await,
    }
}

async fn wait_settings_poll(deadline: &mut Option<tokio::time::Instant>) {
    match *deadline {
        Some(target) => {
            tokio::time::sleep_until(target).await;
            *deadline = Some(tokio::time::Instant::now() + Duration::from_secs(2));
        }
        None => std::future::pending().await,
    }
}

async fn wait_tree_watch_retry(deadline: &mut Option<tokio::time::Instant>) {
    match *deadline {
        Some(target) => {
            tokio::time::sleep_until(target).await;
            *deadline = None;
        }
        None => std::future::pending().await,
    }
}
