//! Left pane foldable org-tree sidebar (`Inbox`, `Kanban`, divider, `Projects`,
//! `Channels`, and `Direct Messages`).

use crate::input::{HitMap, Target};
use crate::richtext::display_width;
use crate::theme::{C_ACCENT, C_AMBER, C_DIM, C_MINT, C_PANEL_FOCUS, C_PANEL_IDLE, C_ROSE, C_TEXT};
use ratatui::{
    buffer::Buffer,
    layout::Rect,
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, BorderType, Borders, Paragraph, Widget},
};
use rex_wave_api::{
    ArchiveTarget, BbProjectId, RoleName, WaveSlug,
    read::{SidebarTreeSnapshot, WaveWorkerLeaf},
    room::RoomId,
    wave::{Activity, WaveOutcome, WorkerPhase},
};
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FoldLevel {
    AllCollapsed,
    ProjectsOpen,
    AllExpanded,
}

impl FoldLevel {
    const fn next(self) -> Self {
        match self {
            Self::AllCollapsed => Self::ProjectsOpen,
            Self::ProjectsOpen => Self::AllExpanded,
            Self::AllExpanded => Self::AllCollapsed,
        }
    }

    const fn expands(self, depth: u16) -> bool {
        match self {
            Self::AllCollapsed => false,
            Self::ProjectsOpen => depth < 2,
            Self::AllExpanded => true,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum NodeKey {
    Inbox,
    Kanban,
    Divider,
    ProjectsHeader,
    Project(BbProjectId),
    Room(RoomId),
    Agent { wave: WaveSlug, role: RoleName },
    ChannelsHeader,
    DmsHeader,
    Dm(RoomId),
    FooterDivider,
    Settings,
}

fn is_divider(key: &NodeKey) -> bool {
    matches!(key, NodeKey::Divider | NodeKey::FooterDivider)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Glyph {
    Working,
    Waiting,
    Blocked,
    Refused,
    Errored,
    Done,
}

impl Glyph {
    pub fn symbol(self) -> &'static str {
        match self {
            Self::Working => "●",
            Self::Waiting => "◌",
            Self::Blocked => "◐",
            Self::Refused => "⊘",
            Self::Errored => "✕",
            Self::Done => "✓",
        }
    }

    pub fn color(self) -> Color {
        match self {
            Self::Working => C_MINT,
            Self::Waiting => C_ACCENT,
            Self::Blocked => C_AMBER,
            Self::Refused => C_ROSE,
            Self::Errored => C_ROSE,
            Self::Done => C_DIM,
        }
    }
}

#[derive(Clone, Debug)]
pub struct SidebarNode {
    pub key: NodeKey,
    pub label: String,
    pub badge: Option<u32>,
    pub glyph: Option<Glyph>,
    pub tag: Option<String>,
    pub archived: bool,
    pub children: Vec<SidebarNode>,
}

#[derive(Clone, Debug)]
pub struct Row {
    pub key: NodeKey,
    pub depth: u16,
    pub prefix: String,
    pub fold: Option<bool>,
    pub node: SidebarNode,
}

#[derive(Clone, Debug, Default)]
pub struct FoldState {
    // Storing collapsed keys keeps newly discovered projects and waves expanded on first sight.
    collapsed: BTreeSet<NodeKey>,
}

impl FoldState {
    pub fn is_expanded(&self, key: &NodeKey) -> bool {
        !self.collapsed.contains(key)
    }

    pub fn set(&mut self, key: NodeKey, expanded: bool) {
        if expanded {
            self.collapsed.remove(&key);
        } else {
            self.collapsed.insert(key);
        }
    }

    pub fn toggle(&mut self, key: &NodeKey) {
        let next = !self.is_expanded(key);
        self.set(key.clone(), next);
    }
}

pub struct Sidebar {
    pub roots: Vec<SidebarNode>,
    pub folds: FoldState,
    pub cursor: NodeKey,
    pub hover: Option<NodeKey>,
    pub scroll: u16,
    viewport_rows: Cell<u16>,
    pub ctx_pct: BTreeMap<(WaveSlug, RoleName), u8>,
    pub show_archived: bool,
    auto_folded_waves: BTreeSet<WaveSlug>,
    fold_level: FoldLevel,
}

impl Sidebar {
    pub fn new(overview: &SidebarTreeSnapshot) -> Self {
        let mut sidebar = Self {
            roots: Vec::new(),
            folds: FoldState::default(),
            cursor: NodeKey::Inbox,
            hover: None,
            scroll: 0,
            viewport_rows: Cell::new(0),
            ctx_pct: BTreeMap::new(),
            show_archived: false,
            auto_folded_waves: BTreeSet::new(),
            fold_level: FoldLevel::AllExpanded,
        };
        sidebar.apply_auto_folds(overview);
        sidebar.roots = build_with_ctx(overview, &sidebar.ctx_pct, sidebar.show_archived);
        sidebar
    }

    /// Scrolls the sidebar viewport by `lines` while clamping to the visible
    /// row count so mouse-wheel scrolling never drifts into empty space.
    pub fn scroll_by(&mut self, lines: i16, fallback_viewport_rows: u16) {
        let rendered = self.viewport_rows.get();
        let vis_h = if rendered > 0 {
            rendered
        } else {
            fallback_viewport_rows
        }
        .max(1) as usize;
        let total = flatten(&self.roots, &self.folds).len();
        let max_scroll = total.saturating_sub(vis_h).min(u16::MAX as usize) as i32;
        let next = (i32::from(self.scroll) + i32::from(lines)).clamp(0, max_scroll);
        self.scroll = next as u16;
    }

    fn apply_auto_folds(&mut self, overview: &SidebarTreeSnapshot) {
        for proj in &overview.projects {
            for wave in &proj.waves {
                if wave.finished.is_some() && self.auto_folded_waves.insert(wave.wave.clone()) {
                    let cursor_in_wave = self.cursor == NodeKey::Room(wave.room.clone())
                        || matches!(&self.cursor, NodeKey::Agent { wave: w, .. } if w == &wave.wave);
                    if !cursor_in_wave {
                        self.folds.set(NodeKey::Room(wave.room.clone()), false);
                    }
                }
            }
        }
    }

    pub fn set_agent_ctx(
        &mut self,
        wave: WaveSlug,
        role: RoleName,
        pct: u8,
        overview: &SidebarTreeSnapshot,
    ) {
        if self.ctx_pct.insert((wave, role), pct.min(100)) != Some(pct.min(100)) {
            self.rebuild(overview);
        }
    }

    pub fn rebuild(&mut self, overview: &SidebarTreeSnapshot) {
        let prev_ancestors = ancestor_chain(&self.roots, &self.cursor).unwrap_or_default();
        self.apply_auto_folds(overview);
        self.roots = build_with_ctx(overview, &self.ctx_pct, self.show_archived);

        if find_node(&self.roots, &self.cursor).is_none() {
            self.cursor = prev_ancestors
                .into_iter()
                .rev()
                .find(|k| find_node(&self.roots, k).is_some())
                .unwrap_or(NodeKey::Inbox);
        }

        let visible = flatten(&self.roots, &self.folds);
        if !visible.iter().any(|r| r.key == self.cursor)
            && let Some(chain) = ancestor_chain(&self.roots, &self.cursor)
            && let Some(vis_anc) = chain
                .into_iter()
                .rev()
                .find(|k| visible.iter().any(|r| &r.key == k))
        {
            self.cursor = vis_anc;
        }
        if let Some(hover) = &self.hover
            && !visible.iter().any(|r| &r.key == hover)
        {
            self.hover = None;
        }
    }

    pub fn move_cursor(&mut self, delta: i32) {
        let focusable: Vec<NodeKey> = flatten(&self.roots, &self.folds)
            .into_iter()
            .filter(|r| !is_divider(&r.key))
            .map(|r| r.key)
            .collect();
        if focusable.is_empty() {
            return;
        }
        let cur_idx = focusable
            .iter()
            .position(|k| k == &self.cursor)
            .unwrap_or(0) as i32;
        let next_idx = (cur_idx + delta).clamp(0, focusable.len() as i32 - 1) as usize;
        self.cursor = focusable[next_idx].clone();
    }

    pub fn move_top(&mut self) {
        if let Some(first) = flatten(&self.roots, &self.folds)
            .into_iter()
            .find(|r| !is_divider(&r.key))
        {
            self.cursor = first.key;
            self.scroll = 0;
        }
    }

    pub fn move_bottom(&mut self) {
        if let Some(last) = flatten(&self.roots, &self.folds)
            .into_iter()
            .rfind(|r| !is_divider(&r.key))
        {
            self.cursor = last.key;
        }
    }

    /// Org-mode style global visibility cycle: everything folded, then sections and
    /// projects open with waves folded, then everything open.
    pub fn cycle_fold_all(&mut self, overview: &SidebarTreeSnapshot) {
        let mut foldables: Vec<(NodeKey, u16)> = Vec::new();
        collect_foldables(&self.roots, 0, &mut foldables);
        self.fold_level = self.fold_level.next();
        for (key, depth) in foldables {
            self.folds.set(key, self.fold_level.expands(depth));
        }
        self.rebuild(overview);
    }

    /// The BB project that owns `key`, if `key` is a project or sits under one.
    pub fn project_of(&self, key: &NodeKey) -> Option<BbProjectId> {
        if let NodeKey::Project(p) = key {
            return Some(p.clone());
        }
        ancestor_chain(&self.roots, key)?
            .into_iter()
            .find_map(|k| match k {
                NodeKey::Project(p) => Some(p),
                _ => None,
            })
    }

    pub fn fold_or_parent(&mut self) {
        if let Some(node) = find_node(&self.roots, &self.cursor)
            && is_foldable(node)
            && self.folds.is_expanded(&self.cursor)
        {
            self.folds.set(self.cursor.clone(), false);
            return;
        }
        if let Some(parent) = parent_of(&self.roots, &self.cursor) {
            self.cursor = parent;
        }
    }

    pub fn unfold_or_child(&mut self) {
        let Some(node) = find_node(&self.roots, &self.cursor).cloned() else {
            return;
        };
        if is_foldable(&node) && !self.folds.is_expanded(&self.cursor) {
            self.folds.set(self.cursor.clone(), true);
            return;
        }
        if let Some(first_child) = node.children.first() {
            self.cursor = first_child.key.clone();
        }
    }

    pub fn render_pane(&self, area: Rect, buf: &mut Buffer, hits: &mut HitMap, focused: bool) {
        if area.width < 6 || area.height < 3 {
            return;
        }
        hits.push(area, Target::SidebarBody);

        let mut title_spans = vec![Span::styled(
            " Org Tree ",
            Style::default()
                .fg(if focused { C_ACCENT } else { C_TEXT })
                .add_modifier(Modifier::BOLD),
        )];
        if self.show_archived {
            title_spans.push(Span::styled(
                "[archived] ",
                Style::default().fg(C_AMBER).add_modifier(Modifier::BOLD),
            ));
        }
        let block = Block::default()
            .borders(Borders::ALL)
            .border_type(BorderType::Rounded)
            .border_style(Style::default().fg(if focused { C_PANEL_FOCUS } else { C_PANEL_IDLE }))
            .title(Line::from(title_spans));
        let inner = block.inner(area);
        block.render(area, buf);

        let rows = flatten(&self.roots, &self.folds);
        let vis_h = inner.height as usize;
        self.viewport_rows.set(inner.height.max(1));
        if vis_h == 0 || rows.is_empty() {
            return;
        }

        let cursor_row_idx = rows.iter().position(|r| r.key == self.cursor).unwrap_or(0);
        let mut start = self.scroll as usize;
        if cursor_row_idx < start {
            start = cursor_row_idx;
        } else if cursor_row_idx >= start + vis_h {
            start = cursor_row_idx + 1 - vis_h;
        }
        start = start.min(rows.len().saturating_sub(vis_h));

        for (offset, row) in rows.iter().skip(start).take(vis_h).enumerate() {
            let y = inner.y + offset as u16;
            let row_rect = Rect::new(inner.x, y, inner.width, 1);

            if is_divider(&row.key) {
                let rule = "─".repeat(inner.width as usize);
                Paragraph::new(Line::from(Span::styled(
                    rule,
                    Style::default().fg(C_PANEL_IDLE),
                )))
                .render(row_rect, buf);
                continue;
            }

            let is_cursor = row.key == self.cursor;
            let is_hover = self.hover.as_ref() == Some(&row.key);
            let bg = if is_cursor && focused {
                Color::Rgb(34, 52, 78)
            } else if is_cursor {
                Color::Rgb(24, 38, 58)
            } else if is_hover {
                Color::Rgb(20, 30, 46)
            } else {
                Color::Reset
            };

            hits.push(row_rect, Target::Node(row.key.clone()));

            let mut spans: Vec<Span<'static>> = Vec::with_capacity(8);
            let mut fold_col_offset: Option<u16> = None;
            let mut col_used: u16 = 0;

            let lead = if row.depth == 0 && row.fold.is_none() {
                if is_cursor { "▸ " } else { "  " }
            } else {
                ""
            };
            if !lead.is_empty() {
                col_used = col_used.saturating_add(display_width(lead) as u16);
                spans.push(Span::styled(lead, Style::default().fg(C_ACCENT).bg(bg)));
            }

            if !row.prefix.is_empty() {
                col_used = col_used.saturating_add(display_width(&row.prefix) as u16);
                spans.push(Span::styled(
                    row.prefix.clone(),
                    Style::default().fg(C_DIM).bg(bg),
                ));
            }

            if let Some(expanded) = row.fold {
                fold_col_offset = Some(col_used);
                let arrow = if expanded { "▾ " } else { "▸ " };
                col_used += 2;
                spans.push(Span::styled(arrow, Style::default().fg(C_ACCENT).bg(bg)));
            }

            if let Some(g) = row.node.glyph {
                let sym = format!("{} ", g.symbol());
                col_used += 2;
                spans.push(Span::styled(
                    sym,
                    Style::default()
                        .fg(g.color())
                        .bg(bg)
                        .add_modifier(Modifier::BOLD),
                ));
            }

            let is_section = matches!(
                row.key,
                NodeKey::ProjectsHeader | NodeKey::ChannelsHeader | NodeKey::DmsHeader
            );
            let label_fg = if row.node.archived {
                if is_cursor {
                    Color::Rgb(172, 182, 204)
                } else {
                    C_DIM
                }
            } else if is_cursor {
                Color::White
            } else if is_section {
                C_DIM
            } else {
                C_TEXT
            };
            let label_mod = if row.node.archived {
                if is_cursor {
                    Modifier::BOLD
                } else {
                    Modifier::DIM
                }
            } else if is_cursor
                || is_section
                || matches!(
                    row.key,
                    NodeKey::Inbox | NodeKey::Kanban | NodeKey::Settings
                )
            {
                Modifier::BOLD
            } else {
                Modifier::empty()
            };
            col_used = col_used.saturating_add(display_width(&row.node.label) as u16);
            spans.push(Span::styled(
                row.node.label.clone(),
                Style::default().fg(label_fg).bg(bg).add_modifier(label_mod),
            ));

            if let Some(tag) = &row.node.tag {
                let tag_str = format!(" {tag}");
                col_used = col_used.saturating_add(display_width(&tag_str) as u16);
                let tag_color = if row.node.archived {
                    C_DIM
                } else if tag.contains('◐') {
                    C_AMBER
                } else if tag.contains('✕') || tag.contains('⊘') {
                    C_ROSE
                } else {
                    C_DIM
                };
                spans.push(Span::styled(tag_str, Style::default().fg(tag_color).bg(bg)));
            }

            if row.node.archived {
                let arch_str = " [archived]";
                col_used = col_used.saturating_add(display_width(arch_str) as u16);
                spans.push(Span::styled(
                    arch_str,
                    Style::default()
                        .fg(C_DIM)
                        .bg(bg)
                        .add_modifier(Modifier::DIM),
                ));
            }

            if let Some(badge) = row.node.badge
                && badge > 0
            {
                let badge_str = format!(" [{badge}]");
                let badge_w = display_width(&badge_str) as u16;
                let pad = inner.width.saturating_sub(col_used + badge_w);
                if pad > 0 {
                    spans.push(Span::styled(
                        " ".repeat(pad as usize),
                        Style::default().bg(bg),
                    ));
                }
                let badge_fg =
                    if row.key == NodeKey::Inbox && row.node.glyph == Some(Glyph::Blocked) {
                        C_AMBER
                    } else if row.key == NodeKey::Settings
                        && row.node.tag.as_deref().is_some_and(|t| t.contains('✕'))
                    {
                        C_ROSE
                    } else {
                        C_ACCENT
                    };
                spans.push(Span::styled(
                    badge_str,
                    Style::default()
                        .fg(badge_fg)
                        .bg(bg)
                        .add_modifier(Modifier::BOLD),
                ));
            } else if col_used < inner.width {
                spans.push(Span::styled(
                    " ".repeat((inner.width - col_used) as usize),
                    Style::default().bg(bg),
                ));
            }

            Paragraph::new(Line::from(spans)).render(row_rect, buf);

            if let Some(off) = fold_col_offset
                && off < inner.width
            {
                let w = 2.min(inner.width - off);
                hits.push(
                    Rect::new(inner.x + off, y, w, 1),
                    Target::Fold(row.key.clone()),
                );
            }
        }
    }
}

pub fn build_with_ctx(
    overview: &SidebarTreeSnapshot,
    ctx_pct: &BTreeMap<(WaveSlug, RoleName), u8>,
    show_archived: bool,
) -> Vec<SidebarNode> {
    let inbox_glyph = if overview.inbox.blocking > 0 {
        Some(Glyph::Blocked)
    } else {
        None
    };
    let inbox_tag = if overview.inbox.blocking > 0 {
        Some(format!("◐{}", overview.inbox.blocking))
    } else {
        None
    };
    let inbox = SidebarNode {
        key: NodeKey::Inbox,
        label: "Inbox".to_owned(),
        badge: (overview.inbox.unread > 0).then_some(overview.inbox.unread),
        glyph: inbox_glyph,
        tag: inbox_tag,
        archived: false,
        children: Vec::new(),
    };

    let open_tasks: u32 = overview.kanban.iter().map(|b| b.open).sum();
    let mine_tasks: u32 = overview.kanban.iter().map(|b| b.mine).sum();
    let kanban = SidebarNode {
        key: NodeKey::Kanban,
        label: "Kanban".to_owned(),
        badge: (open_tasks > 0).then_some(open_tasks),
        glyph: None,
        tag: (mine_tasks > 0).then(|| format!("@{mine_tasks}")),
        archived: false,
        children: Vec::new(),
    };

    let divider = SidebarNode {
        key: NodeKey::Divider,
        label: String::new(),
        badge: None,
        glyph: None,
        tag: None,
        archived: false,
        children: Vec::new(),
    };

    let project_children: Vec<SidebarNode> = overview
        .projects
        .iter()
        .filter(|proj| show_archived || !proj.archived)
        .map(|proj| {
            let mut room_nodes: Vec<SidebarNode> = proj
                .channels
                .iter()
                .filter(|ch| show_archived || !ch.archived)
                .map(|ch| SidebarNode {
                    key: NodeKey::Room(ch.room.clone()),
                    label: room_short_label(&ch.room),
                    badge: (ch.unread > 0).then_some(ch.unread),
                    glyph: None,
                    tag: (ch.mentions > 0).then(|| format!("@{}", ch.mentions)),
                    archived: ch.archived,
                    children: Vec::new(),
                })
                .collect();

            for wave_branch in proj
                .waves
                .iter()
                .filter(|wave| show_archived || !wave.archived)
            {
                let mut working_cnt = 0u32;
                let mut blocked_cnt = 0u32;
                let mut refused_cnt = 0u32;
                let mut errored_cnt = 0u32;
                let worker_nodes: Vec<SidebarNode> = wave_branch
                    .workers
                    .iter()
                    .map(|worker| {
                        let g = agent_glyph(worker);
                        match g {
                            Glyph::Working => working_cnt += 1,
                            Glyph::Blocked => blocked_cnt += 1,
                            Glyph::Refused => refused_cnt += 1,
                            Glyph::Errored => errored_cnt += 1,
                            _ => {}
                        }
                        let provider_full = worker.provider.to_string();
                        let provider = provider_badge(&provider_full);
                        let tag =
                            match ctx_pct.get(&(wave_branch.wave.clone(), worker.role.clone())) {
                                Some(pct) => format!("[{provider} · {pct}%]"),
                                None => format!("[{provider}]"),
                            };
                        SidebarNode {
                            key: NodeKey::Agent {
                                wave: wave_branch.wave.clone(),
                                role: worker.role.clone(),
                            },
                            label: worker.role.to_string(),
                            badge: None,
                            glyph: Some(g),
                            tag: Some(tag),
                            archived: false,
                            children: Vec::new(),
                        }
                    })
                    .collect();

                let mut wave_parts = Vec::new();
                if working_cnt > 0 {
                    wave_parts.push(format!("●{working_cnt}"));
                }
                if blocked_cnt > 0 {
                    wave_parts.push(format!("◐{blocked_cnt}"));
                }
                if refused_cnt > 0 {
                    wave_parts.push(format!("⊘{refused_cnt}"));
                }
                if errored_cnt > 0 {
                    wave_parts.push(format!("✕{errored_cnt}"));
                }
                let wave_tag = (!wave_parts.is_empty()).then(|| wave_parts.join(" "));
                let wave_glyph = wave_branch.finished.as_ref().map(|outcome| {
                    if matches!(outcome, WaveOutcome::Failed { .. }) || errored_cnt > 0 {
                        Glyph::Errored
                    } else if refused_cnt > 0 {
                        Glyph::Refused
                    } else {
                        Glyph::Done
                    }
                });
                room_nodes.push(SidebarNode {
                    key: NodeKey::Room(wave_branch.room.clone()),
                    label: wave_branch.wave.to_string(),
                    badge: (wave_branch.unread > 0).then_some(wave_branch.unread),
                    glyph: wave_glyph,
                    tag: wave_tag,
                    archived: wave_branch.archived,
                    children: worker_nodes,
                });
            }

            SidebarNode {
                key: NodeKey::Project(proj.project.clone()),
                label: proj
                    .name
                    .as_deref()
                    .map(str::trim)
                    .filter(|n| !n.is_empty())
                    .unwrap_or(proj.project.as_str())
                    .to_owned(),
                badge: None,
                glyph: None,
                tag: None,
                archived: proj.archived,
                children: room_nodes,
            }
        })
        .collect();

    let projects_header = SidebarNode {
        key: NodeKey::ProjectsHeader,
        label: "Projects".to_owned(),
        badge: None,
        glyph: None,
        tag: None,
        archived: false,
        children: project_children,
    };

    let channel_children: Vec<SidebarNode> = overview
        .channels
        .iter()
        .filter(|ch| show_archived || !ch.archived)
        .map(|ch| SidebarNode {
            key: NodeKey::Room(ch.room.clone()),
            label: room_short_label(&ch.room),
            badge: (ch.unread > 0).then_some(ch.unread),
            glyph: None,
            tag: (ch.mentions > 0).then(|| format!("@{}", ch.mentions)),
            archived: ch.archived,
            children: Vec::new(),
        })
        .collect();

    let channels_header = SidebarNode {
        key: NodeKey::ChannelsHeader,
        label: "Channels".to_owned(),
        badge: None,
        glyph: None,
        tag: None,
        archived: false,
        children: channel_children,
    };

    let dm_children: Vec<SidebarNode> = overview
        .direct_messages
        .iter()
        .filter(|dm| show_archived || !dm.archived)
        .map(|dm| SidebarNode {
            key: NodeKey::Dm(dm.room.clone()),
            label: dm.with.to_string(),
            badge: (dm.unread > 0).then_some(dm.unread),
            glyph: None,
            tag: None,
            archived: dm.archived,
            children: Vec::new(),
        })
        .collect();

    let dms_header = SidebarNode {
        key: NodeKey::DmsHeader,
        label: "Direct Messages".to_owned(),
        badge: None,
        glyph: None,
        tag: None,
        archived: false,
        children: dm_children,
    };

    let footer_divider = SidebarNode {
        key: NodeKey::FooterDivider,
        label: String::new(),
        badge: None,
        glyph: None,
        tag: None,
        archived: false,
        children: Vec::new(),
    };

    let mh = overview.mail_health;
    let settings_tag = if mh.degraded_couriers > 0 && mh.failed_deliveries > 0 {
        Some(format!(
            "✕ {} mail · {} deg",
            mh.failed_deliveries, mh.degraded_couriers
        ))
    } else if mh.degraded_couriers > 0 {
        Some(format!("✕ {} deg", mh.degraded_couriers))
    } else if mh.failed_deliveries > 0 {
        Some(format!("✕ {} mail", mh.failed_deliveries))
    } else {
        None
    };
    let settings_badge = {
        let total = mh.failed_deliveries.saturating_add(mh.degraded_couriers);
        (total > 0).then_some(total)
    };
    let settings = SidebarNode {
        key: NodeKey::Settings,
        label: "⚙ Settings".to_owned(),
        badge: settings_badge,
        glyph: None,
        tag: settings_tag,
        archived: false,
        children: Vec::new(),
    };

    vec![
        inbox,
        kanban,
        divider,
        projects_header,
        channels_header,
        dms_header,
        footer_divider,
        settings,
    ]
}

/// Resolves the archivable target and its current archived flag for a sidebar row.
pub fn archive_target_for(
    overview: &SidebarTreeSnapshot,
    key: &NodeKey,
) -> Option<(ArchiveTarget, bool)> {
    match key {
        NodeKey::Project(project) => overview
            .projects
            .iter()
            .find(|p| &p.project == project)
            .map(|p| {
                (
                    ArchiveTarget::Project {
                        project: p.project.clone(),
                    },
                    p.archived,
                )
            }),
        NodeKey::Room(room) => {
            if let Some(wave) = overview
                .projects
                .iter()
                .flat_map(|p| p.waves.iter())
                .find(|w| &w.room == room)
            {
                return Some((
                    ArchiveTarget::Wave {
                        wave: wave.wave.clone(),
                    },
                    wave.archived,
                ));
            }
            overview
                .projects
                .iter()
                .flat_map(|p| p.channels.iter())
                .chain(overview.channels.iter())
                .find(|ch| &ch.room == room)
                .map(|ch| {
                    (
                        ArchiveTarget::Room {
                            room: ch.room.clone(),
                        },
                        ch.archived,
                    )
                })
        }
        NodeKey::Dm(room) => overview
            .direct_messages
            .iter()
            .find(|dm| &dm.room == room)
            .map(|dm| {
                (
                    ArchiveTarget::Room {
                        room: dm.room.clone(),
                    },
                    dm.archived,
                )
            }),
        _ => None,
    }
}

pub fn agent_glyph(agent: &WaveWorkerLeaf) -> Glyph {
    if agent.phase.refusal().is_some() {
        return Glyph::Refused;
    }
    if agent.phase.error().is_some() {
        return Glyph::Errored;
    }
    match &agent.phase {
        WorkerPhase::Requested { .. } => Glyph::Working,
        WorkerPhase::Live { activity, .. } => match activity {
            Activity::Working => Glyph::Working,
            Activity::Parked { .. } | Activity::Idle => Glyph::Waiting,
            Activity::Blocked { .. } => Glyph::Blocked,
            Activity::Refused { .. } => Glyph::Refused,
            Activity::Errored { .. } => Glyph::Errored,
        },
        WorkerPhase::Retiring { .. } | WorkerPhase::Retired { .. } => Glyph::Done,
        WorkerPhase::Failed { .. } => Glyph::Errored,
    }
}

pub fn flatten(roots: &[SidebarNode], folds: &FoldState) -> Vec<Row> {
    let mut out = Vec::new();
    for root in roots {
        let foldable = is_foldable(root);
        let expanded = foldable && folds.is_expanded(&root.key);
        out.push(Row {
            key: root.key.clone(),
            depth: 0,
            prefix: String::new(),
            fold: foldable.then_some(expanded),
            node: root.clone(),
        });
        if expanded {
            let mut active_pipes = Vec::new();
            flatten_children(&root.children, folds, 1, &mut active_pipes, &mut out);
        }
    }
    out
}

fn flatten_children(
    children: &[SidebarNode],
    folds: &FoldState,
    depth: u16,
    active_pipes: &mut Vec<bool>,
    out: &mut Vec<Row>,
) {
    let len = children.len();
    for (idx, child) in children.iter().enumerate() {
        let has_more = idx + 1 < len;
        let mut prefix = String::new();
        for &pipe in active_pipes.iter() {
            prefix.push_str(if pipe { "│ " } else { "  " });
        }
        prefix.push_str(if has_more { "├─" } else { "└─" });
        prefix.push(' ');

        let foldable = is_foldable(child);
        let expanded = foldable && folds.is_expanded(&child.key);
        out.push(Row {
            key: child.key.clone(),
            depth,
            prefix,
            fold: foldable.then_some(expanded),
            node: child.clone(),
        });
        if expanded {
            active_pipes.push(has_more);
            flatten_children(&child.children, folds, depth + 1, active_pipes, out);
            active_pipes.pop();
        }
    }
}

fn collect_foldables(nodes: &[SidebarNode], depth: u16, out: &mut Vec<(NodeKey, u16)>) {
    for n in nodes {
        if is_foldable(n) {
            out.push((n.key.clone(), depth));
        }
        collect_foldables(&n.children, depth + 1, out);
    }
}

fn is_foldable(node: &SidebarNode) -> bool {
    !node.children.is_empty()
        || matches!(
            node.key,
            NodeKey::ProjectsHeader | NodeKey::ChannelsHeader | NodeKey::DmsHeader
        )
}

/// Compact provider badge: `bb:claude-code` -> `claude`, `t3:claudeAgent` -> `claude`,
/// `acp-opencode` -> `opencode`.
pub fn provider_badge(provider: &str) -> &str {
    let stripped = rex_wave_api::RunnerKind::strip_provider_prefix(provider)
        .map_or(provider, |(_, rest)| rest);
    let p = stripped.strip_prefix("acp-").unwrap_or(stripped);
    if p.eq_ignore_ascii_case("claudeAgent") {
        return "claude";
    }
    p.strip_suffix("-code").unwrap_or(p)
}

fn room_short_label(room: &RoomId) -> String {
    match room {
        RoomId::Channel { name, .. } => format!("#{name}"),
        RoomId::Direct { pair } => {
            let (a, b) = pair.clone().into();
            format!("{a}↔{b}")
        }
    }
}

fn find_node<'a>(nodes: &'a [SidebarNode], key: &NodeKey) -> Option<&'a SidebarNode> {
    for n in nodes {
        if &n.key == key {
            return Some(n);
        }
        if let Some(found) = find_node(&n.children, key) {
            return Some(found);
        }
    }
    None
}

fn parent_of(nodes: &[SidebarNode], key: &NodeKey) -> Option<NodeKey> {
    for n in nodes {
        if n.children.iter().any(|c| &c.key == key) {
            return Some(n.key.clone());
        }
        if let Some(p) = parent_of(&n.children, key) {
            return Some(p);
        }
    }
    None
}

fn ancestor_chain(nodes: &[SidebarNode], target: &NodeKey) -> Option<Vec<NodeKey>> {
    for n in nodes {
        if &n.key == target {
            return Some(Vec::new());
        }
        if let Some(mut sub) = ancestor_chain(&n.children, target) {
            let mut chain = vec![n.key.clone()];
            chain.append(&mut sub);
            return Some(chain);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_badges_shorten_known_prefixes_and_suffixes() {
        assert_eq!(provider_badge("claude-code"), "claude");
        assert_eq!(provider_badge("acp-opencode"), "opencode");
        assert_eq!(provider_badge("codex"), "codex");
        assert_eq!(provider_badge("acp-claude-code"), "claude");
        assert_eq!(provider_badge("gemini"), "gemini");
    }

    #[test]
    fn agent_glyph_preserves_error_across_retiring_and_retired() {
        let leaf = |phase| WaveWorkerLeaf {
            role: RoleName::parse("worker").unwrap(),
            provider: rex_wave_api::ProviderId::parse("codex").unwrap(),
            model: None,
            phase,
        };
        let tid = rex_wave_api::BbThreadId::parse("thr_1").unwrap();
        assert_eq!(
            agent_glyph(&leaf(WorkerPhase::Retiring {
                thread: tid.clone(),
                errored: Some("402 balance".into()),
                refused: None,
            })),
            Glyph::Errored
        );
        assert_eq!(
            agent_glyph(&leaf(WorkerPhase::Retired {
                thread: Some(tid.clone()),
                errored: Some("ServiceUnavailableError".into()),
                refused: None,
            })),
            Glyph::Errored
        );
        assert_eq!(
            agent_glyph(&leaf(WorkerPhase::Retiring {
                thread: tid.clone(),
                errored: None,
                refused: Some("cyber_safeguard".into()),
            })),
            Glyph::Refused
        );
        assert_eq!(
            agent_glyph(&leaf(WorkerPhase::Retired {
                thread: Some(tid.clone()),
                errored: None,
                refused: Some("refusal".into()),
            })),
            Glyph::Refused
        );
        assert_eq!(
            agent_glyph(&leaf(WorkerPhase::Retiring {
                thread: tid.clone(),
                errored: None,
                refused: None,
            })),
            Glyph::Done
        );
        assert_eq!(
            agent_glyph(&leaf(WorkerPhase::Retired {
                thread: Some(tid),
                errored: None,
                refused: None,
            })),
            Glyph::Done
        );
        assert_eq!(
            agent_glyph(&leaf(WorkerPhase::Failed {
                error: "spawn failed".into(),
            })),
            Glyph::Errored
        );
    }
}
