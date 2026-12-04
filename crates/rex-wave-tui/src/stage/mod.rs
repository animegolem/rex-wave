//! Context-sensitive right-pane main stage driven by the focused or hovered
//! sidebar node, stamped with server `FocusGeneration`.

mod agent;
mod inbox;
mod kanban;
mod room;
mod settings;

pub use agent::AgentInspector;
pub(crate) use inbox::kind_label;
pub use inbox::{INBOX_CARD_HEIGHT, INBOX_CARD_STRIDE, InboxView};
pub use kanban::KanbanView;
pub use room::{RoomView, is_brief, sender_label};
pub use settings::SettingsView;

use crate::ConnectionState;
use crate::composer::Composer;
use crate::input::{HitMap, Target};
use crate::kitty::{CardPlacement, GraphicsMode};
use crate::richtext::display_width;
use crate::scroll::ScrollState;
use crate::sidebar::NodeKey;
use crate::theme::{
    C_ACCENT, C_AMBER, C_DIM, C_LAVENDER, C_MINT, C_PANEL_FOCUS, C_PANEL_IDLE, C_ROSE, C_TEXT,
    truncate_display,
};
use ratatui::{
    buffer::Buffer,
    layout::Rect,
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, BorderType, Borders, Paragraph, Widget},
};
use rex_wave_api::{
    board::{BoardId, BoardView, project_board, seat_board},
    config::{ConfigEvent, ConfigShow},
    notify::InboxList,
    read::{SidebarTreeSnapshot, ThreadContextUsage, ThreadPage},
    room::{RoomId, RoomRef},
    wave::{Activity, InteractionKind, PendingInteraction, WorkerPhase},
    *,
};
use std::cell::RefCell;
use std::time::Duration;

pub const HOVER_DEBOUNCE: Duration = Duration::from_millis(100);
pub const CONTEXT_BAR_COLS: u16 = 24;
pub(super) const FEED_INDENT: &str = "   ";
const COMPOSER_MAX_ROWS: u16 = 8;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StageTarget {
    Inbox,
    Kanban { board: Option<BoardId> },
    Room { room: RoomId },
    Agent { wave: WaveSlug, role: RoleName },
    Settings,
    Summary { key: NodeKey },
}

impl StageTarget {
    /// Converts this UI stage target into the wire [`rex_wave_api::StageTarget`],
    /// returning `None` for purely local summary panes.
    pub fn to_wire_target(
        &self,
        overview: &SidebarTreeSnapshot,
        me: &Principal,
    ) -> Option<rex_wave_api::StageTarget> {
        match self {
            StageTarget::Inbox => Some(rex_wave_api::StageTarget::Inbox),
            StageTarget::Kanban { board } => Some(rex_wave_api::StageTarget::Kanban {
                board: board
                    .clone()
                    .unwrap_or_else(|| default_board_id(overview, me)),
            }),
            StageTarget::Room { room } => Some(rex_wave_api::StageTarget::Room {
                room: RoomRef::Id { id: room.clone() },
            }),
            StageTarget::Agent { wave, role } => Some(rex_wave_api::StageTarget::Agent {
                wave: wave.clone(),
                role: role.clone(),
            }),
            StageTarget::Settings => Some(rex_wave_api::StageTarget::Settings),
            StageTarget::Summary { .. } => None,
        }
    }

    pub fn to_watch_interest(
        &self,
        overview: &SidebarTreeSnapshot,
        me: &Principal,
    ) -> Option<Interest> {
        self.to_wire_target(overview, me)
            .map(|target| Interest::Stage { target })
    }
}

pub fn target_for(key: &NodeKey) -> StageTarget {
    match key {
        NodeKey::Inbox => StageTarget::Inbox,
        NodeKey::Kanban => StageTarget::Kanban { board: None },
        NodeKey::Room(room) | NodeKey::Dm(room) => StageTarget::Room { room: room.clone() },
        NodeKey::Agent { wave, role } => StageTarget::Agent {
            wave: wave.clone(),
            role: role.clone(),
        },
        NodeKey::Settings => StageTarget::Settings,
        other => StageTarget::Summary { key: other.clone() },
    }
}

pub struct Plan {
    pub initial: Option<WireCommand>,
    pub watch: Option<(Interest, Cursor)>,
}

pub fn default_board_id(overview: &SidebarTreeSnapshot, me: &Principal) -> BoardId {
    if let Some(first) = overview.kanban.first() {
        return first.board.clone();
    }
    if let Some(proj) = overview
        .projects
        .iter()
        .find(|p| !p.archived)
        .or_else(|| overview.projects.first())
    {
        return project_board(&proj.project);
    }
    match me {
        Principal::Operator { seat } | Principal::Seat { seat } => seat_board(seat),
        Principal::Worker { wave, .. } => {
            BoardId::parse(format!("wave:{wave}")).expect("wave slug is printable")
        }
        Principal::System { .. } => BoardId::parse("seat:owner").expect("valid board id"),
    }
}

pub fn plan_for(target: &StageTarget, overview: &SidebarTreeSnapshot, me: &Principal) -> Plan {
    let watch = target
        .to_watch_interest(overview, me)
        .map(|interest| (interest, Cursor::live()));
    let initial = match target {
        StageTarget::Inbox => Some(WireCommand::InboxList(InboxList {
            include_done: false,
            limit: Some(100),
        })),
        StageTarget::Kanban { board } => {
            let board_id = board
                .clone()
                .unwrap_or_else(|| default_board_id(overview, me));
            Some(WireCommand::BoardView(BoardView {
                board: board_id,
                filter: None,
            }))
        }
        StageTarget::Room { room } => Some(WireCommand::Read(read::Read::stream(
            StreamId::Room { room: room.clone() },
            Seq::ORIGIN,
            Some(200),
        ))),
        StageTarget::Agent { wave, role } => Some(WireCommand::ThreadPage(ThreadPage {
            wave: wave.clone(),
            role: role.clone(),
            after: None,
            limit: Some(200),
        })),
        StageTarget::Settings => Some(WireCommand::ConfigShow(ConfigShow {})),
        StageTarget::Summary { .. } => None,
    };
    Plan { initial, watch }
}

pub enum Stage {
    Inbox(InboxView),
    Kanban(KanbanView),
    Room(RoomView),
    Agent(AgentInspector),
    Settings(SettingsView),
    Summary(NodeKey),
    Loading(StageTarget),
    Error { target: StageTarget, error: String },
}

/// Where one feed item (room message or agent event) landed in the last rendered layout,
/// in visual lines. Keyboard selection uses it to scroll the item into view.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ItemSpan {
    pub key: u64,
    pub top: u16,
    pub height: u16,
}

pub(super) fn reveal_item(scroll: &mut ScrollState, layout: &RefCell<Vec<ItemSpan>>, key: u64) {
    let found = layout.borrow().iter().find(|s| s.key == key).copied();
    if let Some(span) = found {
        scroll.reveal(span.top, span.height);
    }
}

pub(super) fn step_index(len: usize, current: Option<usize>, delta: i8) -> Option<usize> {
    if len == 0 {
        return None;
    }
    Some(match current {
        None => len - 1,
        Some(i) => (i as i64 + i64::from(delta)).clamp(0, len as i64 - 1) as usize,
    })
}

pub struct StageRenderCtx<'a> {
    pub overview: &'a SidebarTreeSnapshot,
    pub graphics: GraphicsMode,
    pub stage_focused: bool,
    pub composing: bool,
    pub connection: ConnectionState,
    pub last_error: Option<&'a str>,
    pub cursor_out: &'a std::cell::Cell<Option<(u16, u16)>>,
}

impl Stage {
    pub fn apply(&mut self, frame: &Frame) {
        if let Frame::Stage { inner, .. } = frame {
            self.apply(inner);
            return;
        }

        match (self, frame) {
            (Stage::Inbox(view), Frame::Committed(env)) => {
                if let Event::Inbox(ev) = &env.event {
                    view.page.head = view.page.head.max(env.seq);
                    inbox::apply_inbox_event(&mut view.page, ev, env.at);
                    let len = view.visible_items().len();
                    if len > 0 {
                        view.selected = view.selected.min(len - 1);
                    } else {
                        view.selected = 0;
                    }
                }
            }
            (Stage::Kanban(view), Frame::Committed(env)) => {
                if let Event::Board(ev) = &env.event {
                    view.snapshot.head = view.snapshot.head.max(env.seq.0);
                    kanban::apply_board_event(&mut view.snapshot, ev);
                    view.clamp_cursor();
                }
            }
            (Stage::Room(view), Frame::Committed(env)) => {
                if env.stream
                    == (StreamId::Room {
                        room: view.room.clone(),
                    })
                {
                    view.insert_entry(env.clone());
                }
            }
            (Stage::Agent(inspector), Frame::Agent { wave, role, event }) => {
                if wave == &inspector.wave && role == &inspector.role {
                    inspector.push_event(event.clone());
                }
            }
            (Stage::Settings(view), Frame::Committed(env)) => {
                if let Event::Config(ev) = &env.event {
                    if env.seq <= view.snapshot.head {
                        return;
                    }
                    view.snapshot.head = env.seq;
                    view.snapshot.config = ev.config().clone();
                    view.snapshot.effective_default_runner = view
                        .snapshot
                        .config
                        .runners
                        .default_runner
                        .or(view.base_default_runner);
                    match ev {
                        ConfigEvent::Updated { key, value, .. } => {
                            let shown = value.as_deref().unwrap_or("default");
                            let suffix = if rex_wave_api::config::is_restart_only_config_key(key) {
                                " (restart required)"
                            } else {
                                ""
                            };
                            view.status_banner = Some(format!("Saved {key} = {shown}{suffix}"));
                        }
                        ConfigEvent::SyncedFromFile { .. } => {
                            view.status_banner = Some("Reloaded from config.toml".to_owned());
                        }
                    }
                }
            }
            _ => {}
        }
    }

    pub fn active_usage_bar(&self) -> Option<(u16, &ThreadContextUsage)> {
        match self {
            Stage::Agent(a) => a.page.usage.as_ref().map(|u| (CONTEXT_BAR_COLS, u)),
            _ => None,
        }
    }

    pub fn render_with_ctx(
        &self,
        area: Rect,
        buf: &mut Buffer,
        hits: &mut HitMap,
        cards: &mut Vec<CardPlacement>,
        ctx: StageRenderCtx<'_>,
    ) {
        if area.width < 10 || area.height < 4 {
            return;
        }
        hits.push(area, Target::StageBody);

        match self {
            Stage::Inbox(view) => inbox::render_inbox(view, area, buf, hits, cards, &ctx),
            Stage::Kanban(view) => kanban::render_kanban(view, area, buf, hits, &ctx),
            Stage::Room(view) => room::render_room(view, area, buf, hits, &ctx),
            Stage::Agent(inspector) => agent::render_agent(inspector, area, buf, hits, &ctx),
            Stage::Settings(view) => settings::render_settings(view, area, buf, hits, &ctx),
            Stage::Summary(key) => render_summary(key, area, buf, &ctx),
            Stage::Loading(target) => render_loading(target, area, buf, &ctx),
            Stage::Error { target, error } => render_error(target, error, area, buf, &ctx),
        }

        if let Some(err) = ctx.last_error
            && area.height >= 2
            && area.width > 12
        {
            let banner = format!(
                " ✕ {} ",
                truncate_display(err, area.width.saturating_sub(8) as usize)
            );
            let w = (display_width(&banner) as u16).min(area.width.saturating_sub(4));
            let rect = Rect::new(area.x + 2, area.bottom() - 1, w, 1);
            Paragraph::new(Line::from(Span::styled(
                banner,
                Style::default().fg(C_ROSE).add_modifier(Modifier::BOLD),
            )))
            .render(rect, buf);
        }
    }
}

pub(super) fn draw_stage_frame(
    title: String,
    area: Rect,
    buf: &mut Buffer,
    ctx: &StageRenderCtx<'_>,
) -> Rect {
    let focused = ctx.stage_focused || ctx.composing;
    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(Style::default().fg(if focused { C_PANEL_FOCUS } else { C_PANEL_IDLE }))
        .title(Span::styled(
            format!(" {title} "),
            Style::default()
                .fg(if focused { C_ACCENT } else { C_TEXT })
                .add_modifier(Modifier::BOLD),
        ));
    let inner = block.inner(area);
    block.render(area, buf);

    let (status, status_fg) = match ctx.connection {
        ConnectionState::Connected => ("● connected", C_MINT),
        ConnectionState::Reconnecting => ("○ reconnecting", C_AMBER),
        ConnectionState::Disconnected => ("○ disconnected", C_ROSE),
    };
    let pill = Line::from(vec![
        Span::raw(" "),
        Span::styled(
            status,
            Style::default().fg(status_fg).add_modifier(Modifier::BOLD),
        ),
        Span::styled(" · ", Style::default().fg(C_DIM)),
        Span::styled(
            "?",
            Style::default().fg(C_LAVENDER).add_modifier(Modifier::BOLD),
        ),
        Span::styled(" help ", Style::default().fg(C_DIM)),
    ]);
    let pill_w = pill.width() as u16;
    let title_w = display_width(&title) as u16 + 4;
    if area.width > pill_w + title_w + 2 {
        let px = area.right().saturating_sub(pill_w + 2);
        Paragraph::new(pill).render(Rect::new(px, area.y, pill_w, 1), buf);
    }
    inner
}

pub fn project_display_name<'a>(
    overview: &'a SidebarTreeSnapshot,
    project: &'a BbProjectId,
) -> &'a str {
    overview
        .projects
        .iter()
        .find(|b| &b.project == project)
        .and_then(|b| b.name.as_deref())
        .map(str::trim)
        .filter(|n| !n.is_empty())
        .unwrap_or(project.as_str())
}

pub(super) fn board_display_label(board: &BoardId, overview: &SidebarTreeSnapshot) -> String {
    if let Some(proj_id) = board.as_str().strip_prefix("project:")
        && let Some(name) = overview
            .projects
            .iter()
            .find(|b| b.project.as_str() == proj_id)
            .and_then(|b| b.name.as_deref())
            .map(str::trim)
            .filter(|n| !n.is_empty())
    {
        return name.to_owned();
    }
    board.to_string()
}

/// Human label for a stage target (`#proj/room`, `@wave/role`, `Inbox`).
pub fn target_label(target: &StageTarget, overview: &SidebarTreeSnapshot) -> String {
    match target {
        StageTarget::Inbox => "Inbox".to_owned(),
        StageTarget::Kanban { board: Some(b) } => {
            format!("Kanban {}", board_display_label(b, overview))
        }
        StageTarget::Kanban { board: None } => "Kanban".to_owned(),
        StageTarget::Room { room } => room_label_in(room, overview),
        StageTarget::Agent { wave, role } => format!("@{wave}/{role}"),
        StageTarget::Settings => "Settings".to_owned(),
        StageTarget::Summary { key } => node_label_in(key, overview),
    }
}

pub(super) fn room_label_in(room: &RoomId, overview: &SidebarTreeSnapshot) -> String {
    match room {
        RoomId::Channel {
            scope: rex_wave_api::room::RoomScope::Global,
            name,
        } => format!("#{name}"),
        RoomId::Channel {
            scope: rex_wave_api::room::RoomScope::Project { project },
            name,
        } => format!("#{}/{name}", project_display_name(overview, project)),
        RoomId::Direct { pair } => {
            let (a, b) = pair.clone().into();
            format!("{a} ↔ {b}")
        }
    }
}

fn node_label_in(key: &NodeKey, overview: &SidebarTreeSnapshot) -> String {
    match key {
        NodeKey::Inbox => "Inbox".to_owned(),
        NodeKey::Kanban => "Kanban".to_owned(),
        NodeKey::Divider | NodeKey::FooterDivider => "Overview".to_owned(),
        NodeKey::ProjectsHeader => "Projects".to_owned(),
        NodeKey::Project(p) => format!("Project {}", project_display_name(overview, p)),
        NodeKey::Room(r) | NodeKey::Dm(r) => room_label_in(r, overview),
        NodeKey::Agent { wave, role } => format!("@{wave}/{role}"),
        NodeKey::ChannelsHeader => "Channels".to_owned(),
        NodeKey::DmsHeader => "Direct Messages".to_owned(),
        NodeKey::Settings => "Settings".to_owned(),
    }
}

/// One renderable feed item: a room message or an agent event.
pub(super) struct FeedItem {
    pub(super) key: u64,
    pub(super) clickable: bool,
    pub(super) lines: Vec<Line<'static>>,
}

pub(super) fn render_more_lines_badge(total: usize, start: usize, area: Rect, buf: &mut Buffer) {
    let below = total.saturating_sub(start + area.height as usize);
    if below > 0 && area.width > 20 {
        let more = format!(" ↓ {below} more lines ");
        let w = display_width(&more) as u16;
        Paragraph::new(Line::from(Span::styled(
            more,
            Style::default().fg(Color::Black).bg(C_DIM),
        )))
        .render(
            Rect::new(area.right().saturating_sub(w + 1), area.bottom() - 1, w, 1),
            buf,
        );
    }
}

/// Lays out `items`, records their visual-line spans, and paints the visible window.
pub(super) fn render_feed(
    items: Vec<FeedItem>,
    area: Rect,
    buf: &mut Buffer,
    hits: &mut HitMap,
    scroll: &ScrollState,
    layout: &RefCell<Vec<ItemSpan>>,
    message_hits: bool,
) {
    let mut rows: Vec<(u64, bool, Line<'static>)> = Vec::new();
    let mut spans = Vec::with_capacity(items.len());
    for item in items {
        spans.push(ItemSpan {
            key: item.key,
            top: rows.len().min(u16::MAX as usize) as u16,
            height: item.lines.len().min(u16::MAX as usize) as u16,
        });
        for line in item.lines {
            rows.push((item.key, item.clickable, line));
        }
    }
    *layout.borrow_mut() = spans;

    let start = scroll.resolve(rows.len(), area.height);
    let total = rows.len();
    for (off, (key, clickable, line)) in rows
        .into_iter()
        .skip(start)
        .take(area.height as usize)
        .enumerate()
    {
        let row_rect = Rect::new(area.x, area.y + off as u16, area.width, 1);
        if message_hits && clickable {
            hits.push(row_rect, Target::Message { seq: key });
        }
        Paragraph::new(line).render(row_rect, buf);
    }

    render_more_lines_badge(total, start, area, buf);
}

pub(super) fn with_gutter(
    mut line: Line<'static>,
    gutter: &Span<'static>,
    bg: Option<Color>,
) -> Line<'static> {
    line.spans.insert(0, gutter.clone());
    if let Some(bg) = bg {
        line.style = line.style.bg(bg);
        for span in &mut line.spans {
            span.style = span.style.bg(bg);
        }
    }
    line
}

pub(super) fn indent_lines(lines: Vec<Line<'static>>) -> Vec<Line<'static>> {
    lines
        .into_iter()
        .map(|mut l| {
            l.spans.insert(0, Span::raw(FEED_INDENT));
            l
        })
        .collect()
}

fn render_summary(key: &NodeKey, area: Rect, buf: &mut Buffer, ctx: &StageRenderCtx<'_>) {
    let (title, body) = match key {
        NodeKey::ProjectsHeader => (
            "Projects".to_owned(),
            format!(
                "  {} BB project(s) with active rooms and waves. Select a room or agent on the left.",
                ctx.overview.projects.len()
            ),
        ),
        NodeKey::Project(p) => {
            let display = project_display_name(ctx.overview, p);
            let counts = ctx
                .overview
                .projects
                .iter()
                .find(|b| &b.project == p)
                .map(|b| (b.channels.len(), b.waves.len()))
                .unwrap_or((0, 0));
            let id_prefix = if display == p.as_str() {
                String::new()
            } else {
                format!("{p} · ")
            };
            (
                format!("Project · {display}"),
                format!(
                    "  {id_prefix}{} channel(s), {} wave(s). Expand with l/Space; B opens this project's Kanban.",
                    counts.0, counts.1
                ),
            )
        }
        NodeKey::ChannelsHeader => (
            "Global Channels".to_owned(),
            format!("  {} global #channel(s).", ctx.overview.channels.len()),
        ),
        NodeKey::DmsHeader => (
            "Direct Messages".to_owned(),
            format!(
                "  {} active DM conversation(s).",
                ctx.overview.direct_messages.len()
            ),
        ),
        other => (
            node_label_in(other, ctx.overview),
            "  Select a leaf node to inspect.".to_owned(),
        ),
    };
    let inner = draw_stage_frame(title, area, buf, ctx);
    if inner.height >= 2 {
        Paragraph::new(Line::from(Span::styled(body, Style::default().fg(C_TEXT))))
            .render(Rect::new(inner.x, inner.y + 1, inner.width, 1), buf);
    }
}

fn render_loading(target: &StageTarget, area: Rect, buf: &mut Buffer, ctx: &StageRenderCtx<'_>) {
    let inner = draw_stage_frame("Loading".to_owned(), area, buf, ctx);
    if inner.height >= 1 {
        Paragraph::new(Line::from(Span::styled(
            format!("  ◌ Loading {}…", target_label(target, ctx.overview)),
            Style::default().fg(C_DIM),
        )))
        .render(Rect::new(inner.x, inner.y, inner.width, 1), buf);
    }
}

fn render_error(
    target: &StageTarget,
    error: &str,
    area: Rect,
    buf: &mut Buffer,
    ctx: &StageRenderCtx<'_>,
) {
    let inner = draw_stage_frame("Stage Error".to_owned(), area, buf, ctx);
    if inner.height >= 1 {
        Paragraph::new(Line::from(Span::styled(
            format!(
                "  ✕ {}: {}",
                target_label(target, ctx.overview),
                truncate_display(error, inner.width.saturating_sub(8) as usize)
            ),
            Style::default().fg(C_ROSE).add_modifier(Modifier::BOLD),
        )))
        .render(Rect::new(inner.x, inner.y, inner.width, 1), buf);
    }
    if inner.height >= 2
        && let StageTarget::Agent { wave, role } = target
        && let Some(worker_err) =
            find_worker_phase(ctx.overview, wave, role).and_then(WorkerPhase::error)
    {
        Paragraph::new(Line::from(Span::styled(
            format!(
                "  Worker error: {}",
                truncate_display(worker_err, inner.width.saturating_sub(18) as usize)
            ),
            Style::default().fg(C_ROSE),
        )))
        .render(Rect::new(inner.x, inner.y + 1, inner.width, 1), buf);
    }
}

/// Rows the composer box needs: a rule plus the wrapped draft (capped) while composing.
pub fn composer_height(composer: &Composer, width: u16, composing: bool, label: &str) -> u16 {
    if !composing {
        return 2;
    }
    let text_w = width.saturating_sub(display_width(label) as u16).max(1);
    let rows = composer.layout(text_w).rows.len() as u16;
    1 + rows.clamp(1, COMPOSER_MAX_ROWS)
}

/// Paints `label` and the wrapped draft into `area`, keeping the cursor row visible and
/// drawing the cursor as a reversed cell at its exact display position.
pub fn render_composer_rows(
    area: Rect,
    buf: &mut Buffer,
    label: &str,
    composer: &Composer,
) -> Option<(u16, u16)> {
    if area.height == 0 || area.width == 0 {
        return None;
    }
    let label_w = (display_width(label) as u16).min(area.width.saturating_sub(1));
    let text_w = area.width.saturating_sub(label_w).max(1);
    let layout = composer.layout(text_w);
    let (cur_row, cur_col) = layout.cursor;
    let first = cur_row.saturating_sub(area.height - 1);
    Paragraph::new(Line::from(Span::styled(
        label.to_owned(),
        Style::default().fg(C_MINT).add_modifier(Modifier::BOLD),
    )))
    .render(Rect::new(area.x, area.y, label_w, 1), buf);
    for (off, row) in layout
        .rows
        .iter()
        .skip(first as usize)
        .take(area.height as usize)
        .enumerate()
    {
        Paragraph::new(Line::from(Span::styled(
            row.clone(),
            Style::default().fg(Color::White),
        )))
        .render(
            Rect::new(area.x + label_w, area.y + off as u16, text_w, 1),
            buf,
        );
    }
    let cx = area.x + label_w + cur_col.min(text_w.saturating_sub(1));
    let cy = area.y + cur_row - first;
    if let Some(cell) = buf.cell_mut((cx, cy)) {
        if cell.symbol().trim().is_empty() {
            cell.set_symbol(" ");
        }
        cell.set_style(
            Style::default()
                .fg(Color::Black)
                .bg(C_ACCENT)
                .add_modifier(Modifier::BOLD),
        );
    }
    Some((cx, cy))
}

pub(super) fn render_composer_box(
    area: Rect,
    buf: &mut Buffer,
    hits: &mut HitMap,
    ctx: &StageRenderCtx<'_>,
    composer: &Composer,
    label: &str,
    hint: &str,
) {
    if area.height == 0 {
        return;
    }
    hits.push(area, Target::Composer);
    let rule = "─".repeat(area.width as usize);
    Paragraph::new(Line::from(Span::styled(
        rule,
        Style::default().fg(C_PANEL_IDLE),
    )))
    .render(Rect::new(area.x, area.y, area.width, 1), buf);
    if area.height >= 2 {
        let body = Rect::new(area.x, area.y + 1, area.width, area.height - 1);
        if ctx.composing {
            ctx.cursor_out
                .set(render_composer_rows(body, buf, label, composer));
        } else {
            Paragraph::new(Line::from(Span::styled(
                format!(" {hint}"),
                Style::default().fg(C_DIM),
            )))
            .render(Rect::new(body.x, body.y, body.width, 1), buf);
        }
    }
}

pub fn find_blocked_worker_for_room(
    overview: &SidebarTreeSnapshot,
    room: &RoomId,
) -> Option<(WaveSlug, RoleName, PendingInteraction)> {
    for proj in &overview.projects {
        for wave in &proj.waves {
            if &wave.room == room {
                for worker in &wave.workers {
                    if let WorkerPhase::Live {
                        activity: Activity::Blocked { interaction },
                        ..
                    } = &worker.phase
                    {
                        return Some((wave.wave.clone(), worker.role.clone(), interaction.clone()));
                    }
                }
            }
        }
    }
    None
}

pub(super) fn interaction_kind_tag(kind: &InteractionKind) -> &'static str {
    match kind {
        InteractionKind::Permission => "permission",
        InteractionKind::Question { .. } => "question",
        InteractionKind::Extension => "extension",
    }
}

pub(super) fn find_worker_phase<'a>(
    overview: &'a SidebarTreeSnapshot,
    wave: &WaveSlug,
    role: &RoleName,
) -> Option<&'a WorkerPhase> {
    overview
        .projects
        .iter()
        .flat_map(|p| p.waves.iter())
        .find(|w| &w.wave == wave)
        .and_then(|w| w.workers.iter().find(|wk| &wk.role == role))
        .map(|wk| &wk.phase)
}
