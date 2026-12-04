use super::{
    FEED_INDENT, FeedItem, ItemSpan, StageRenderCtx, composer_height, draw_stage_frame,
    find_blocked_worker_for_room, indent_lines, interaction_kind_tag, render_composer_box,
    render_feed, reveal_item, room_label_in, step_index, with_gutter,
};
use crate::composer::Composer;
use crate::input::{HitMap, Target};
use crate::richtext::{display_width, markdown_lines};
use crate::scroll::ScrollState;
use crate::theme::{
    C_ACCENT, C_AMBER, C_DIM, C_LAVENDER, C_MINT, C_ROSE, SEL_BG, markdown_palette,
    truncate_display,
};
use ratatui::{
    buffer::Buffer,
    layout::{Constraint, Direction, Layout, Rect},
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::{Paragraph, Widget},
};
use rex_wave_api::{
    read::SidebarTreeSnapshot,
    room::{RoomEvent, RoomId},
    *,
};
use std::cell::RefCell;
use std::collections::BTreeSet;

pub struct RoomView {
    pub room: RoomId,
    pub entries: Vec<Envelope>,
    pub cursor: Cursor,
    /// Click-selected promote range.
    pub selection: Option<(Seq, Seq)>,
    /// Keyboard message cursor (`j` / `k`).
    pub focused: Option<Seq>,
    /// WaveConductor briefs the operator expanded in place.
    pub expanded: BTreeSet<Seq>,
    pub composer: Composer,
    pub scroll: ScrollState,
    pub status_banner: Option<String>,
    pub layout: RefCell<Vec<ItemSpan>>,
}

impl RoomView {
    pub fn new(room: RoomId, mut entries: Vec<Envelope>, cursor: Cursor) -> Self {
        entries.sort_by_key(|e| e.seq);
        entries.dedup_by_key(|e| e.seq);
        Self {
            room,
            entries,
            cursor,
            selection: None,
            focused: None,
            expanded: BTreeSet::new(),
            composer: Composer::new(),
            scroll: ScrollState::follow(),
            status_banner: None,
            layout: RefCell::new(Vec::new()),
        }
    }

    fn posted_seqs(&self) -> Vec<Seq> {
        self.entries
            .iter()
            .filter(|e| matches!(e.event, Event::Room(RoomEvent::Posted { .. })))
            .map(|e| e.seq)
            .collect()
    }

    pub fn select_step(&mut self, delta: i8) {
        let seqs = self.posted_seqs();
        let cur = self.focused.and_then(|f| seqs.iter().position(|s| *s == f));
        if let Some(idx) = step_index(seqs.len(), cur, delta) {
            self.focused = Some(seqs[idx]);
            reveal_item(&mut self.scroll, &self.layout, seqs[idx].0);
        }
    }

    pub fn focused_entry(&self) -> Option<&Envelope> {
        let f = self.focused?;
        self.entries
            .binary_search_by_key(&f, |e| e.seq)
            .ok()
            .and_then(|i| self.entries.get(i))
    }

    pub fn is_collapsed_brief(&self, env: &Envelope) -> bool {
        is_brief(env) && !self.expanded.contains(&env.seq)
    }

    pub fn toggle_focused_brief(&mut self) -> bool {
        let Some(env) = self.focused_entry() else {
            return false;
        };
        if !is_brief(env) {
            return false;
        }
        let seq = env.seq;
        if !self.expanded.remove(&seq) {
            self.expanded.insert(seq);
        }
        true
    }

    /// Title and raw body for the pager overlay.
    pub fn pager_for_focused(&self) -> Option<(String, String)> {
        let env = self.focused_entry()?;
        let Event::Room(RoomEvent::Posted { body, .. }) = &env.event else {
            return None;
        };
        Some((
            format!("#{} {}", env.seq.0, sender_label(&env.by, &self.room)),
            body.as_str().to_owned(),
        ))
    }

    /// Inserts one envelope while maintaining `entries` sorted and deduplicated by `seq`
    /// in O(1) for the common monotonic tail-append case and O(log N) lookup otherwise.
    pub fn insert_entry(&mut self, env: Envelope) {
        match self.entries.last() {
            None => {
                self.cursor.advance(&env.stream, env.seq);
                self.entries.push(env);
            }
            Some(last) if env.seq > last.seq => {
                self.cursor.advance(&env.stream, env.seq);
                self.entries.push(env);
            }
            Some(_) => {
                if let Err(pos) = self.entries.binary_search_by_key(&env.seq, |e| e.seq) {
                    self.cursor.advance(&env.stream, env.seq);
                    self.entries.insert(pos, env);
                }
            }
        }
    }

    pub fn merge_entries(&mut self, incoming: Vec<Envelope>, cursor: Cursor) {
        for env in incoming {
            self.insert_entry(env);
        }
        let room_stream = StreamId::Room {
            room: self.room.clone(),
        };
        self.cursor.advance(&room_stream, cursor.at(&room_stream));
    }

    pub fn effective_promote_range(&self) -> Option<SeqRange> {
        if let Some((a, b)) = self.selection {
            return SeqRange::new(a.min(b), a.max(b)).ok();
        }
        let posted: Vec<Seq> = self
            .entries
            .iter()
            .filter(|e| matches!(e.event, Event::Room(RoomEvent::Posted { .. })))
            .map(|e| e.seq)
            .collect();
        let first = *posted.first()?;
        let last = *posted.last()?;
        SeqRange::new(first, last).ok()
    }

    pub fn toggle_select_seq(&mut self, seq: Seq) {
        if seq.0 == 0 {
            return;
        }
        self.selection = match self.selection {
            None => Some((seq, seq)),
            Some((a, b)) if a == b && a != seq => Some((a.min(seq), a.max(seq))),
            Some(_) => Some((seq, seq)),
        };
    }
}

/// Inside a wave's own `#wave-<slug>` room, `@<slug>/<role>` shortens to `@<role>`.
pub fn sender_label(by: &Principal, room: &RoomId) -> String {
    if let Principal::Worker { wave, role } = by
        && let RoomId::Channel { name, .. } = room
        && name.as_str().strip_prefix("wave-") == Some(wave.as_str())
    {
        return format!("@{role}");
    }
    by.to_string()
}

pub fn is_brief(env: &Envelope) -> bool {
    if !matches!(
        env.by,
        Principal::System {
            part: SystemPart::WaveConductor
        }
    ) {
        return false;
    }
    let Event::Room(RoomEvent::Posted { body, idem, .. }) = &env.event else {
        return false;
    };
    if let Some(key) = idem {
        return key.as_str().contains(":brief:");
    }
    body.as_str().trim_start().starts_with('@')
}

fn brief_role(env: &Envelope, body: &str) -> String {
    if let Event::Room(RoomEvent::Posted {
        idem: Some(key), ..
    }) = &env.event
        && let Some((_, after)) = key.as_str().split_once(":brief:")
        && let Some(role) = after.split(':').next()
        && !role.is_empty()
    {
        return format!("@{role}");
    }
    body.split_whitespace()
        .next()
        .filter(|w| w.starts_with('@') && w.len() > 1)
        .map(|w| w.trim_end_matches([':', ',', '.']).to_owned())
        .unwrap_or_else(|| "@worker".to_owned())
}

fn format_room_title(room: &RoomId, overview: &SidebarTreeSnapshot) -> String {
    match room {
        RoomId::Direct { .. } => format!("Direct Message · {}", room_label_in(room, overview)),
        RoomId::Channel { .. } => format!("Room · {}", room_label_in(room, overview)),
    }
}

pub(super) fn render_room(
    view: &RoomView,
    area: Rect,
    buf: &mut Buffer,
    hits: &mut HitMap,
    ctx: &StageRenderCtx<'_>,
) {
    let room_label = format_room_title(&view.room, ctx.overview);
    let inner = draw_stage_frame(room_label, area, buf, ctx);
    if inner.height < 4 || inner.width < 16 {
        return;
    }

    let blocked_worker = find_blocked_worker_for_room(ctx.overview, &view.room);
    let banner_h = u16::from(blocked_worker.is_some());
    let composer_h = composer_height(&view.composer, inner.width, ctx.composing, " Message > ");
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(1),
            Constraint::Length(banner_h),
            Constraint::Min(2),
            Constraint::Length(composer_h),
        ])
        .split(inner);

    let toolbar = chunks[0];
    let banner_area = chunks[1];
    let feed_area = chunks[2];
    let composer_area = chunks[3];

    let promote_label = match view.effective_promote_range() {
        Some(r) => format!(
            " [P] Promote #{}..#{} to Canon Letter ",
            r.first().0,
            r.last().0
        ),
        None => " [P] Promote to Canon Letter ".to_owned(),
    };
    let promote_w = display_width(&promote_label) as u16;
    Paragraph::new(Line::from(vec![
        Span::styled(
            promote_label,
            Style::default().fg(C_LAVENDER).add_modifier(Modifier::BOLD),
        ),
        Span::raw(" "),
        Span::styled(
            view.status_banner.as_deref().unwrap_or(""),
            Style::default().fg(C_MINT),
        ),
    ]))
    .render(toolbar, buf);
    hits.push(
        Rect::new(toolbar.x, toolbar.y, promote_w.min(toolbar.width), 1),
        Target::PromoteButton,
    );

    if let Some((wave, role, interaction)) = blocked_worker {
        let approve_txt = "[a] Approve";
        let deny_txt = "[d] Deny";
        let head = format!(
            " ◐ @{role} blocked ({}) · ",
            interaction_kind_tag(&interaction.kind)
        );
        let a_len = display_width(approve_txt) as u16;
        let d_len = display_width(deny_txt) as u16;
        let buttons_w = a_len + 2 + d_len + 3;
        let sum_avail =
            (banner_area.width as usize).saturating_sub(display_width(&head) + buttons_w as usize);
        let prefix = format!(
            "{head}{}  ",
            truncate_display(&interaction.summary, sum_avail)
        );
        let p_len = display_width(&prefix) as u16;
        Paragraph::new(Line::from(vec![
            Span::styled(
                prefix,
                Style::default().fg(C_AMBER).add_modifier(Modifier::BOLD),
            ),
            Span::styled(
                approve_txt,
                Style::default().fg(C_MINT).add_modifier(Modifier::BOLD),
            ),
            Span::raw("  "),
            Span::styled(
                deny_txt,
                Style::default().fg(C_ROSE).add_modifier(Modifier::BOLD),
            ),
        ]))
        .render(banner_area, buf);
        if p_len + a_len <= banner_area.width {
            hits.push(
                Rect::new(banner_area.x + p_len, banner_area.y, a_len, 1),
                Target::AgentDecision {
                    wave: wave.clone(),
                    role: role.clone(),
                    interaction: interaction.id.clone(),
                    approve: true,
                },
            );
        }
        if p_len + a_len + 2 + d_len <= banner_area.width {
            hits.push(
                Rect::new(banner_area.x + p_len + a_len + 2, banner_area.y, d_len, 1),
                Target::AgentDecision {
                    wave,
                    role,
                    interaction: interaction.id,
                    approve: false,
                },
            );
        }
    }

    let items = room_feed(view, feed_area.width);
    render_feed(
        items,
        feed_area,
        buf,
        hits,
        &view.scroll,
        &view.layout,
        true,
    );

    render_composer_box(
        composer_area,
        buf,
        hits,
        ctx,
        &view.composer,
        " Message > ",
        "[i] compose  [j/k] select  [enter] read / expand  [P] promote  [?] keys",
    );
}

fn room_feed(view: &RoomView, width: u16) -> Vec<FeedItem> {
    let pal = markdown_palette();
    let content_w = width.saturating_sub(1);
    let mut items = Vec::new();
    for env in &view.entries {
        let Event::Room(ev) = &env.event else {
            continue;
        };
        match ev {
            RoomEvent::Posted { body, .. } => {
                let focused = view.focused == Some(env.seq);
                let in_sel = view
                    .selection
                    .is_some_and(|(a, b)| env.seq >= a.min(b) && env.seq <= a.max(b));
                let gutter = if focused {
                    Span::styled(
                        "▌",
                        Style::default().fg(C_ACCENT).add_modifier(Modifier::BOLD),
                    )
                } else {
                    Span::raw(" ")
                };
                let seq_span = Span::styled(format!("#{} ", env.seq.0), Style::default().fg(C_DIM));
                let sender = sender_label(&env.by, &view.room);
                let sender_style = Style::default().fg(C_ACCENT).add_modifier(Modifier::BOLD);
                let mut lines: Vec<Line<'static>> = Vec::new();
                if view.is_collapsed_brief(env) {
                    let summary = format!(
                        "▸ {} · brief for {} [Enter to expand]",
                        env.by,
                        brief_role(env, body.as_str())
                    );
                    let avail =
                        (content_w as usize).saturating_sub(display_width(&seq_span.content));
                    lines.push(Line::from(vec![
                        seq_span,
                        Span::styled(
                            truncate_display(&summary, avail),
                            Style::default().fg(C_DIM).add_modifier(Modifier::ITALIC),
                        ),
                    ]));
                } else {
                    let head_w = display_width(&seq_span.content) + display_width(&sender) + 2;
                    let inline_w = (content_w as usize).saturating_sub(head_w) as u16;
                    let inline = markdown_lines(body.as_str(), inline_w, &pal);
                    let one_line = !body.as_str().trim().contains('\n') && inline.len() <= 1;
                    if one_line && inline_w >= 8 {
                        let mut spans = vec![
                            seq_span,
                            Span::styled(sender, sender_style),
                            Span::styled(": ", Style::default().fg(C_DIM)),
                        ];
                        if let Some(first) = inline.into_iter().next() {
                            spans.extend(first.spans);
                        }
                        lines.push(Line::from(spans));
                    } else {
                        let mut head = vec![seq_span, Span::styled(sender, sender_style)];
                        if is_brief(env) {
                            head.push(Span::styled(
                                "  ▾ brief [Space to collapse]",
                                Style::default().fg(C_DIM),
                            ));
                        }
                        lines.push(Line::from(head));
                        let body_w = content_w.saturating_sub(FEED_INDENT.len() as u16);
                        lines.extend(indent_lines(markdown_lines(body.as_str(), body_w, &pal)));
                    }
                }
                let bg = in_sel.then_some(SEL_BG);
                items.push(FeedItem {
                    key: env.seq.0,
                    clickable: true,
                    lines: lines
                        .into_iter()
                        .map(|l| with_gutter(l, &gutter, bg))
                        .collect(),
                });
            }
            RoomEvent::TopicSet { topic } => items.push(FeedItem {
                key: 0,
                clickable: false,
                lines: vec![Line::from(Span::styled(
                    format!(
                        "      ── topic: {} ──",
                        truncate_display(topic, width.saturating_sub(20) as usize)
                    ),
                    Style::default().fg(C_DIM),
                ))],
            }),
            RoomEvent::Opened { .. }
            | RoomEvent::MemberJoined { .. }
            | RoomEvent::MemberLeft { .. }
            | RoomEvent::Labeled { .. }
            | RoomEvent::TaskClaimed { .. }
            | RoomEvent::TaskHeartbeat { .. }
            | RoomEvent::TaskTransitioned { .. }
            | RoomEvent::TaskUpdated { .. } => {}
        }
    }
    items
}
