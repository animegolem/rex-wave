use super::{StageRenderCtx, board_display_label, draw_stage_frame, render_composer_rows};
use crate::composer::Composer;
use crate::input::{HitMap, Target};
use crate::theme::{C_ACCENT, C_AMBER, C_DIM, C_MINT, C_PANEL_IDLE, C_ROSE, truncate_display};
use ratatui::{
    buffer::Buffer,
    layout::{Constraint, Direction, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, BorderType, Borders, Paragraph, Widget},
};
use rex_wave_api::board::{Assign, BoardEvent, BoardSnapshot, Card, LaneCards, LaneName, Priority};

pub struct KanbanView {
    pub snapshot: BoardSnapshot,
    pub cursor: (usize, usize),
    pub composer: Composer,
}

impl KanbanView {
    pub fn new(mut snapshot: BoardSnapshot) -> Self {
        if snapshot.lanes.is_empty() {
            snapshot.lanes = ["todo", "doing", "review", "done"]
                .into_iter()
                .map(|name| LaneCards {
                    lane: LaneName::parse(name).expect("valid default lane"),
                    cards: Vec::new(),
                })
                .collect();
        }
        Self {
            snapshot,
            cursor: (0, 0),
            composer: Composer::new(),
        }
    }

    pub fn clamp_cursor(&mut self) {
        if self.snapshot.lanes.is_empty() {
            self.cursor = (0, 0);
            return;
        }
        self.cursor.0 = self.cursor.0.min(self.snapshot.lanes.len() - 1);
        let cards_len = self.snapshot.lanes[self.cursor.0].cards.len();
        self.cursor.1 = if cards_len == 0 {
            0
        } else {
            self.cursor.1.min(cards_len - 1)
        };
    }

    pub fn selected_card(&self) -> Option<&Card> {
        self.snapshot
            .lanes
            .get(self.cursor.0)
            .and_then(|l| l.cards.get(self.cursor.1))
    }

    pub fn next_lane_for_move(&self) -> Option<LaneName> {
        if self.snapshot.lanes.len() < 2 {
            return None;
        }
        let next_idx = (self.cursor.0 + 1) % self.snapshot.lanes.len();
        Some(self.snapshot.lanes[next_idx].lane.clone())
    }
}

pub(super) fn render_kanban(
    view: &KanbanView,
    area: Rect,
    buf: &mut Buffer,
    hits: &mut HitMap,
    ctx: &StageRenderCtx<'_>,
) {
    let total_cards: usize = view.snapshot.lanes.iter().map(|l| l.cards.len()).sum();
    let title = format!(
        "Kanban · {} ({total_cards} cards)",
        board_display_label(&view.snapshot.board, ctx.overview)
    );
    let inner = draw_stage_frame(title, area, buf, ctx);
    if inner.height < 4 || inner.width < 16 {
        return;
    }

    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Min(3), Constraint::Length(2)])
        .split(inner);
    let lanes_area = chunks[0];
    let bottom_area = chunks[1];

    let lane_count = view.snapshot.lanes.len().max(1);
    let constraints: Vec<Constraint> = (0..lane_count)
        .map(|_| Constraint::Ratio(1, lane_count as u32))
        .collect();
    let cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints(constraints)
        .split(lanes_area);

    for (l_idx, lane) in view.snapshot.lanes.iter().enumerate() {
        let col_area = cols[l_idx];
        if col_area.width < 6 || col_area.height < 3 {
            continue;
        }
        let lane_focused = l_idx == view.cursor.0;
        let border_fg = if lane_focused { C_ACCENT } else { C_PANEL_IDLE };
        let col_block = Block::default()
            .borders(Borders::ALL)
            .border_type(BorderType::Rounded)
            .border_style(Style::default().fg(border_fg))
            .title(Span::styled(
                format!(" {} ({}) ", lane.lane, lane.cards.len()),
                Style::default()
                    .fg(if lane_focused { Color::White } else { C_DIM })
                    .add_modifier(Modifier::BOLD),
            ));
        let col_inner = col_block.inner(col_area);
        col_block.render(col_area, buf);

        let mut y = col_inner.y;
        for (c_idx, card) in lane.cards.iter().enumerate() {
            if y + 1 >= col_inner.bottom() {
                break;
            }
            let is_sel = lane_focused && c_idx == view.cursor.1;
            let card_h = 2.min(col_inner.bottom() - y);
            let card_rect = Rect::new(col_inner.x, y, col_inner.width, card_h);
            hits.push(
                card_rect,
                Target::KanbanCard {
                    lane: l_idx,
                    card: c_idx,
                },
            );

            let bg = if is_sel {
                Color::Rgb(30, 48, 72)
            } else {
                Color::Reset
            };
            let prio_span = match card.priority {
                Priority::Blocking => Span::styled(
                    "!BLK ",
                    Style::default()
                        .fg(C_ROSE)
                        .bg(bg)
                        .add_modifier(Modifier::BOLD),
                ),
                Priority::High => Span::styled(
                    "HIGH ",
                    Style::default()
                        .fg(C_AMBER)
                        .bg(bg)
                        .add_modifier(Modifier::BOLD),
                ),
                Priority::Normal => Span::raw(""),
                Priority::Low => Span::styled("low ", Style::default().fg(C_DIM).bg(bg)),
            };
            let head = Line::from(vec![
                Span::styled(
                    if is_sel { "▸" } else { " " },
                    Style::default()
                        .fg(C_ACCENT)
                        .bg(bg)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::styled(
                    format!("#{} ", card.no.0),
                    Style::default().fg(C_ACCENT).bg(bg),
                ),
                prio_span,
                Span::styled(
                    truncate_display(
                        card.title.as_str(),
                        col_inner.width.saturating_sub(6) as usize,
                    ),
                    Style::default()
                        .fg(Color::White)
                        .bg(bg)
                        .add_modifier(if is_sel {
                            Modifier::BOLD
                        } else {
                            Modifier::empty()
                        }),
                ),
            ]);
            Paragraph::new(head)
                .style(Style::default().bg(bg))
                .render(Rect::new(col_inner.x, y, col_inner.width, 1), buf);

            if card_h >= 2 {
                let meta = match &card.assignee {
                    Some(who) => format!("  {who}"),
                    None => "  unassigned".to_owned(),
                };
                Paragraph::new(Line::from(Span::styled(
                    truncate_display(&meta, col_inner.width as usize),
                    Style::default().fg(C_DIM).bg(bg),
                )))
                .style(Style::default().bg(bg))
                .render(Rect::new(col_inner.x, y + 1, col_inner.width, 1), buf);
            }
            y += card_h + 1;
        }
    }

    hits.push(bottom_area, Target::Composer);
    if ctx.composing {
        let lane_name = view
            .snapshot
            .lanes
            .get(view.cursor.0)
            .map(|l| l.lane.as_str())
            .unwrap_or("todo");
        ctx.cursor_out.set(render_composer_rows(
            bottom_area,
            buf,
            &format!(" New task ({lane_name}) > "),
            &view.composer,
        ));
    } else {
        Paragraph::new(Line::from(vec![
            Span::styled(
                " [h/l or [/]]",
                Style::default().fg(C_ACCENT).add_modifier(Modifier::BOLD),
            ),
            Span::styled(" lane  ", Style::default().fg(C_DIM)),
            Span::styled(
                "[j/k]",
                Style::default().fg(C_ACCENT).add_modifier(Modifier::BOLD),
            ),
            Span::styled(" card  ", Style::default().fg(C_DIM)),
            Span::styled(
                "[m]",
                Style::default().fg(C_MINT).add_modifier(Modifier::BOLD),
            ),
            Span::styled(" move card  ", Style::default().fg(C_DIM)),
            Span::styled(
                "[n]",
                Style::default().fg(C_AMBER).add_modifier(Modifier::BOLD),
            ),
            Span::styled(" new task", Style::default().fg(C_DIM)),
        ]))
        .render(
            Rect::new(bottom_area.x, bottom_area.y, bottom_area.width, 1),
            buf,
        );
    }
}

pub(super) fn apply_board_event(snap: &mut BoardSnapshot, ev: &BoardEvent) {
    match ev {
        BoardEvent::Opened { board, lanes } => {
            snap.board = board.clone();
            snap.lanes = lanes
                .iter()
                .map(|l| LaneCards {
                    lane: l.clone(),
                    cards: Vec::new(),
                })
                .collect();
        }
        BoardEvent::CardCreated { card } => {
            for lane in &mut snap.lanes {
                lane.cards.retain(|c| c.no != card.no);
            }
            if let Some(lane) = snap.lanes.iter_mut().find(|l| l.lane == card.lane) {
                lane.cards.push(card.clone());
            } else {
                snap.lanes.push(LaneCards {
                    lane: card.lane.clone(),
                    cards: vec![card.clone()],
                });
            }
        }
        BoardEvent::CardPatched {
            no,
            revision,
            patch,
        } => {
            let mut found: Option<Card> = None;
            for lane in &mut snap.lanes {
                if let Some(pos) = lane.cards.iter().position(|c| c.no == *no) {
                    let mut c = lane.cards.remove(pos);
                    c.revision = *revision;
                    if let Some(t) = &patch.title {
                        c.title = t.clone();
                    }
                    if let Some(l) = &patch.lane {
                        c.lane = l.clone();
                    }
                    if let Some(a) = &patch.assignee {
                        c.assignee = match a {
                            Assign::To { who } => Some(who.clone()),
                            Assign::Clear => None,
                        };
                    }
                    if let Some(p) = patch.priority {
                        c.priority = p;
                    }
                    if let Some(d) = patch.due_ms {
                        c.due_ms = Some(d);
                    }
                    for add in &patch.labels_add {
                        if !c.labels.contains(add) {
                            c.labels.push(add.clone());
                        }
                    }
                    c.labels.retain(|l| !patch.labels_remove.contains(l));
                    for link in &patch.links_add {
                        if !c.links.contains(link) {
                            c.links.push(link.clone());
                        }
                    }
                    found = Some(c);
                    break;
                }
            }
            if let Some(card) = found {
                let target_lane =
                    if let Some(l) = snap.lanes.iter_mut().find(|l| l.lane == card.lane) {
                        l
                    } else {
                        snap.lanes.push(LaneCards {
                            lane: card.lane.clone(),
                            cards: Vec::new(),
                        });
                        snap.lanes.last_mut().expect("just pushed")
                    };
                let idx = patch
                    .position
                    .map(|p| (p as usize).min(target_lane.cards.len()))
                    .unwrap_or(target_lane.cards.len());
                target_lane.cards.insert(idx, card);
            }
        }
        BoardEvent::CardArchived { no, .. } => {
            for lane in &mut snap.lanes {
                lane.cards.retain(|c| c.no != *no);
            }
        }
    }
}
