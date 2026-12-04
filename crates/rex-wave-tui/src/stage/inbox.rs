use super::{StageRenderCtx, draw_stage_frame};
use crate::input::{HitMap, Target};
use crate::kitty::{CardPlacement, CardTone};
use crate::richtext::display_width;
use crate::theme::{
    C_ACCENT, C_AMBER, C_DIM, C_LAVENDER, C_MINT, C_PANEL_IDLE, C_ROSE, C_TEXT, truncate_display,
};
use ratatui::{
    buffer::Buffer,
    layout::{Constraint, Direction, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Paragraph, Widget},
};
use rex_wave_api::{
    UnixMs,
    notify::{InboxEvent, InboxPage, Notification, NotifyKind, NotifyState},
};

pub const INBOX_CARD_HEIGHT: u16 = 4;
pub const INBOX_CARD_STRIDE: u16 = 5;

pub struct InboxView {
    pub page: InboxPage,
    pub selected: usize,
    pub scroll: u16,
}

impl InboxView {
    pub fn new(page: InboxPage) -> Self {
        Self {
            page,
            selected: 0,
            scroll: 0,
        }
    }

    pub fn visible_items(&self) -> Vec<&Notification> {
        self.page
            .items
            .iter()
            .filter(|n| !matches!(n.state, NotifyState::Done | NotifyState::Dismissed))
            .collect()
    }

    pub fn max_scroll(&self, viewport_rows: u16) -> u16 {
        let count = self.visible_items().len();
        if count == 0 {
            return 0;
        }
        let avail = viewport_rows.max(INBOX_CARD_HEIGHT) as usize;
        let total_height = count
            .saturating_mul(INBOX_CARD_STRIDE as usize)
            .saturating_sub(1);
        total_height.saturating_sub(avail).min(u16::MAX as usize) as u16
    }

    pub fn scroll_by(&mut self, lines: i16, viewport_rows: u16) {
        let max = i32::from(self.max_scroll(viewport_rows));
        let next = (i32::from(self.scroll) + i32::from(lines)).clamp(0, max);
        self.scroll = next as u16;
    }

    pub fn keep_selected_visible(&mut self, viewport_rows: u16) {
        let count = self.visible_items().len();
        if count == 0 {
            self.selected = 0;
            self.scroll = 0;
            return;
        }
        self.selected = self.selected.min(count - 1);
        let avail = viewport_rows.max(INBOX_CARD_HEIGHT);
        let card_top = (self.selected as u16).saturating_mul(INBOX_CARD_STRIDE);
        let card_bottom = card_top.saturating_add(INBOX_CARD_HEIGHT);
        if card_top < self.scroll {
            self.scroll = card_top;
        } else if card_bottom > self.scroll.saturating_add(avail) {
            self.scroll = card_bottom.saturating_sub(avail);
        }
        self.scroll = self.scroll.min(self.max_scroll(viewport_rows));
    }
}

pub(super) fn render_inbox(
    view: &InboxView,
    area: Rect,
    buf: &mut Buffer,
    hits: &mut HitMap,
    cards: &mut Vec<CardPlacement>,
    ctx: &StageRenderCtx<'_>,
) {
    let items = view.visible_items();
    let title = format!(
        "Inbox · {} active ({} unread)",
        items.len(),
        view.page.unread
    );
    let inner = draw_stage_frame(title, area, buf, ctx);
    if inner.height < 2 || inner.width < 12 {
        return;
    }

    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Min(2), Constraint::Length(1)])
        .split(inner);
    let viewport = chunks[0];
    let footer = chunks[1];

    Paragraph::new(Line::from(vec![
        Span::styled(
            " [j/k]",
            Style::default().fg(C_ACCENT).add_modifier(Modifier::BOLD),
        ),
        Span::styled(" select  ", Style::default().fg(C_DIM)),
        Span::styled(
            "[a]",
            Style::default().fg(C_MINT).add_modifier(Modifier::BOLD),
        ),
        Span::styled(" approve  ", Style::default().fg(C_DIM)),
        Span::styled(
            "[d]",
            Style::default().fg(C_ROSE).add_modifier(Modifier::BOLD),
        ),
        Span::styled(" deny  ", Style::default().fg(C_DIM)),
        Span::styled(
            "[r]",
            Style::default().fg(C_ACCENT).add_modifier(Modifier::BOLD),
        ),
        Span::styled(" read  ", Style::default().fg(C_DIM)),
        Span::styled(
            "[x/X]",
            Style::default().fg(C_AMBER).add_modifier(Modifier::BOLD),
        ),
        Span::styled(" dismiss / all of kind  ", Style::default().fg(C_DIM)),
        Span::styled(
            "[?]",
            Style::default().fg(C_LAVENDER).add_modifier(Modifier::BOLD),
        ),
        Span::styled(" keys", Style::default().fg(C_DIM)),
    ]))
    .render(footer, buf);

    if items.is_empty() {
        Paragraph::new(Line::from(Span::styled(
            "  Inbox zero. All waves and rooms are clear.",
            Style::default().fg(C_DIM),
        )))
        .render(
            Rect::new(
                viewport.x,
                viewport.y + 1.min(viewport.height - 1),
                viewport.width,
                1,
            ),
            buf,
        );
        return;
    }

    const CARD_H: i32 = INBOX_CARD_HEIGHT as i32;
    const CARD_STRIDE: i32 = INBOX_CARD_STRIDE as i32;
    let card_x = viewport.x + 1;
    let card_w = viewport.width.saturating_sub(2);
    if card_w < 8 {
        return;
    }

    let scroll = view.scroll as i32;
    let vp_top = viewport.y as i32;
    let vp_bottom = viewport.bottom() as i32;
    let use_z_backdrop = ctx.graphics.uses_backdrop();

    for (idx, item) in items.iter().enumerate() {
        let virtual_top = vp_top + (idx as i32) * CARD_STRIDE - scroll;
        let virtual_bottom = virtual_top + CARD_H;
        let tone = card_tone(&item.draft.kind);

        if use_z_backdrop {
            if virtual_bottom <= vp_top || virtual_top >= vp_bottom {
                continue;
            }
            let clamped_y = virtual_top.max(0) as u16;
            let pre_clipped_top = (0 - virtual_top).max(0) as u16;
            let card_rect = Rect::new(card_x, clamped_y, card_w, CARD_H as u16);
            cards.push(CardPlacement {
                image: tone.image_id(),
                placement: (idx + 1) as u32,
                card: card_rect,
                viewport,
                tone,
                pre_clipped_top,
            });
        } else if virtual_bottom <= vp_top || virtual_top >= vp_bottom {
            continue;
        }

        let is_selected = idx == view.selected;
        let sel_marker = if is_selected { "▸ " } else { "  " };
        let header_color = match tone {
            CardTone::Approval => C_AMBER,
            CardTone::Mention => C_ACCENT,
            CardTone::Mail => C_LAVENDER,
            CardTone::Neutral => C_TEXT,
        };

        let vis_start_row = (vp_top - virtual_top).max(0) as usize;
        let vis_end_row = (vp_bottom - virtual_top).clamp(0, CARD_H) as usize;
        if vis_end_row <= vis_start_row {
            continue;
        }

        let vis_rect = Rect::new(
            card_x,
            (virtual_top + vis_start_row as i32) as u16,
            card_w,
            (vis_end_row - vis_start_row) as u16,
        );
        hits.push(vis_rect, Target::Card { id: item.id });

        let kind_badge = kind_label(&item.draft.kind);
        let is_seen = item.state == NotifyState::Seen;
        let state_prefix = if is_seen { "✓ " } else { "" };
        let title_fg = if is_seen { C_DIM } else { Color::White };
        // Rule A: Every cell inside a `z=-1` card keeps `Color::Reset` background so SGR 48;2 never hides the RGBA backdrop.
        let line0 = Line::from(vec![
            Span::styled(
                sel_marker,
                Style::default()
                    .fg(C_ACCENT)
                    .bg(Color::Reset)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::styled(
                format!("[{kind_badge}] "),
                Style::default()
                    .fg(header_color)
                    .bg(Color::Reset)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::styled(state_prefix, Style::default().fg(C_MINT).bg(Color::Reset)),
            Span::styled(
                truncate_display(&item.draft.title, card_w.saturating_sub(18) as usize),
                Style::default()
                    .fg(title_fg)
                    .bg(Color::Reset)
                    .add_modifier(if is_seen {
                        Modifier::empty()
                    } else {
                        Modifier::BOLD
                    }),
            ),
        ]);
        let line1 = Line::from(vec![
            Span::styled("  ", Style::default().bg(Color::Reset)),
            Span::styled(
                truncate_display(&item.draft.preview, card_w.saturating_sub(4) as usize),
                Style::default().fg(C_TEXT).bg(Color::Reset),
            ),
        ]);

        let mut action_spans: Vec<Span<'static>> =
            vec![Span::styled("  ", Style::default().bg(Color::Reset))];
        let mut button_hit_offsets: Vec<(u16, u16, usize)> = Vec::new();
        let mut cur_col: u16 = 2;
        if item.draft.actions.is_empty() {
            action_spans.push(Span::styled(
                format!("rank {} · {:?}", item.rank.0, item.state),
                Style::default().fg(C_DIM).bg(Color::Reset),
            ));
        } else {
            for (a_idx, act) in item.draft.actions.iter().enumerate() {
                let btn_label = match act.key {
                    Some(k) => format!("[{k}] {}", act.label),
                    None => format!("[{}]", act.label),
                };
                let btn_w = display_width(&btn_label) as u16;
                let btn_fg = match act.key {
                    Some('a') => C_MINT,
                    Some('d') => C_ROSE,
                    _ => C_ACCENT,
                };
                if cur_col + btn_w < card_w {
                    button_hit_offsets.push((cur_col, btn_w, a_idx));
                    action_spans.push(Span::styled(
                        btn_label,
                        Style::default()
                            .fg(btn_fg)
                            .bg(Color::Reset)
                            .add_modifier(Modifier::BOLD),
                    ));
                    action_spans.push(Span::styled("   ", Style::default().bg(Color::Reset)));
                    cur_col += btn_w + 3;
                }
            }
        }
        let line2 = Line::from(action_spans);
        let line3 = if use_z_backdrop {
            Line::from(Span::styled("", Style::default().bg(Color::Reset)))
        } else {
            let rule = "─".repeat(card_w.saturating_sub(2) as usize);
            Line::from(Span::styled(
                format!(" {rule}"),
                Style::default().fg(C_PANEL_IDLE).bg(Color::Reset),
            ))
        };

        let card_lines = [line0, line1, line2, line3];
        for (r, card_line) in card_lines
            .iter()
            .enumerate()
            .take(vis_end_row)
            .skip(vis_start_row)
        {
            let screen_y = (virtual_top + r as i32) as u16;
            let row_rect = Rect::new(card_x, screen_y, card_w, 1);
            for cx in card_x..card_x + card_w {
                if let Some(cell) = buf.cell_mut((cx, screen_y)) {
                    cell.set_bg(Color::Reset);
                }
            }
            Paragraph::new(card_line.clone()).render(row_rect, buf);
            if r == 2 {
                for &(off_x, w, a_idx) in &button_hit_offsets {
                    hits.push(
                        Rect::new(card_x + off_x, screen_y, w, 1),
                        Target::CardButton {
                            id: item.id,
                            index: a_idx,
                        },
                    );
                }
            }
        }
    }
}

pub(super) fn apply_inbox_event(page: &mut InboxPage, ev: &InboxEvent, at: UnixMs) {
    match ev {
        InboxEvent::Raised { id, rank, draft } => {
            if let Some(existing) = page.items.iter_mut().find(|n| n.id == *id) {
                existing.rank = *rank;
                existing.draft = draft.clone();
            } else {
                page.items.push(Notification {
                    id: *id,
                    at,
                    rank: *rank,
                    state: NotifyState::Unread,
                    draft: draft.clone(),
                });
            }
        }
        InboxEvent::Updated { id, rank, draft } => {
            if let Some(existing) = page.items.iter_mut().find(|n| n.id == *id) {
                existing.rank = *rank;
                existing.draft = draft.clone();
            }
        }
        InboxEvent::StateSet { ids, state } => {
            for item in &mut page.items {
                if ids.contains(&item.id) {
                    item.state = *state;
                }
            }
        }
        InboxEvent::CursorAdvanced { room, upto } => {
            match page.cursors.iter_mut().find(|(r, _)| r == room) {
                Some((_, q)) if *q < *upto => *q = *upto,
                Some(_) => {}
                None => page.cursors.push((room.clone(), *upto)),
            }
        }
        InboxEvent::ArchivedSet { .. } => {}
    }
    page.items
        .sort_by(|a, b| b.rank.cmp(&a.rank).then_with(|| b.at.cmp(&a.at)));
    page.unread = page
        .items
        .iter()
        .filter(|n| n.state == NotifyState::Unread)
        .count() as u32;
}

fn card_tone(kind: &NotifyKind) -> CardTone {
    match kind {
        NotifyKind::Interaction { .. }
        | NotifyKind::WorkerRefused { .. }
        | NotifyKind::WorkerStuck { .. } => CardTone::Approval,
        NotifyKind::Mention { .. } | NotifyKind::DirectMessage { .. } => CardTone::Mention,
        NotifyKind::Mail { .. }
        | NotifyKind::LetterBanked { .. }
        | NotifyKind::MailUnrung { .. }
        | NotifyKind::MailDeliveryFailed { .. } => CardTone::Mail,
        NotifyKind::WaveFinished { .. }
        | NotifyKind::CardAssigned { .. }
        | NotifyKind::Reminder { .. }
        | NotifyKind::TransportDown { .. }
        | NotifyKind::OrgConflict { .. } => CardTone::Neutral,
    }
}

pub(crate) fn kind_label(kind: &NotifyKind) -> &'static str {
    match kind {
        NotifyKind::Interaction { .. } => "APPROVAL",
        NotifyKind::WorkerRefused { .. } => "REFUSED",
        NotifyKind::WorkerStuck { .. } => "STUCK",
        NotifyKind::Mention { .. } => "MENTION",
        NotifyKind::DirectMessage { .. } => "DM",
        NotifyKind::Mail { .. } => "MAIL",
        NotifyKind::LetterBanked { .. } => "CANON",
        NotifyKind::WaveFinished { .. } => "WAVE",
        NotifyKind::CardAssigned { .. } => "TASK",
        NotifyKind::Reminder { .. } => "BELL",
        NotifyKind::MailUnrung { .. } => "UNRUNG",
        NotifyKind::TransportDown { .. } => "TRANSPORT",
        NotifyKind::OrgConflict { .. } => "ORG",
        NotifyKind::MailDeliveryFailed { .. } => "DELIVERY",
    }
}
