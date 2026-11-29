use super::{
    CONTEXT_BAR_COLS, FEED_INDENT, FeedItem, ItemSpan, StageRenderCtx, composer_height,
    draw_stage_frame, find_worker_phase, indent_lines, interaction_kind_tag, render_composer_box,
    render_feed, reveal_item, step_index, with_gutter,
};
use crate::composer::Composer;
use crate::input::{HitMap, Target};
use crate::kitty::{Badge, CONTEXT_BAR_IMAGE};
use crate::richtext::{Palette, display_width, markdown_lines};
use crate::scroll::ScrollState;
use crate::theme::{
    C_ACCENT, C_AMBER, C_DIM, C_LAVENDER, C_MINT, C_PANEL_IDLE, C_ROSE, C_TEXT, markdown_palette,
    truncate_display,
};
use ratatui::{
    buffer::Buffer,
    layout::{Constraint, Direction, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Paragraph, Widget},
};
use rex_wave_api::{
    read::{AgentEvent, AgentEventKind, ContextCategoryKind, ThreadPageView},
    wave::{Activity, PendingInteraction, WorkerPhase},
    *,
};
use std::cell::RefCell;

#[derive(Clone, Copy, PartialEq, Eq)]
struct CoalesceKey {
    len: usize,
    last_seq: Option<BbSeq>,
    epoch: u64,
}

pub struct AgentInspector {
    pub wave: WaveSlug,
    pub role: RoleName,
    pub page: ThreadPageView,
    pub composer: Composer,
    pub scroll: ScrollState,
    /// Keyboard turn cursor (`j` / `k`).
    pub focused: Option<BbSeq>,
    pub layout: RefCell<Vec<ItemSpan>>,
    events_epoch: u64,
    coalesced_cache: RefCell<Option<(CoalesceKey, Vec<AgentEvent>)>>,
}

fn is_readable_event(ev: &AgentEvent) -> bool {
    matches!(
        ev.kind,
        AgentEventKind::UserMessage { .. }
            | AgentEventKind::AssistantText { .. }
            | AgentEventKind::ToolCall { .. }
            | AgentEventKind::ToolResult { .. }
    )
}

impl AgentInspector {
    pub fn new(wave: WaveSlug, role: RoleName, mut page: ThreadPageView) -> Self {
        page.events.sort_by_key(|e| e.seq);
        page.events.dedup_by_key(|e| e.seq);
        Self {
            wave,
            role,
            page,
            composer: Composer::new(),
            scroll: ScrollState::follow(),
            focused: None,
            layout: RefCell::new(Vec::new()),
            events_epoch: 0,
            coalesced_cache: RefCell::new(None),
        }
    }

    pub fn replace_page(&mut self, mut page: ThreadPageView) {
        page.events.sort_by_key(|e| e.seq);
        page.events.dedup_by_key(|e| e.seq);
        self.page = page;
        self.invalidate_cache();
    }

    pub fn push_event(&mut self, event: AgentEvent) {
        if let AgentEventKind::Usage { usage } = &event.kind {
            self.page.usage = Some(usage.clone());
        }
        match &event.kind {
            AgentEventKind::TurnStarted => {
                self.page.activity = Activity::Working;
                self.page.pending = None;
            }
            AgentEventKind::TurnEnded => {
                self.page.activity = Activity::Idle;
                self.page.pending = None;
            }
            _ => {}
        }
        match self.page.events.last() {
            None => {
                self.page.events.push(event);
                self.invalidate_cache();
            }
            Some(last) if event.seq > last.seq => {
                self.page.events.push(event);
                self.invalidate_cache();
            }
            Some(_) => {
                if let Err(pos) = self.page.events.binary_search_by_key(&event.seq, |e| e.seq) {
                    self.page.events.insert(pos, event);
                    self.invalidate_cache();
                }
            }
        }
    }

    fn invalidate_cache(&mut self) {
        self.events_epoch = self.events_epoch.wrapping_add(1);
        *self.coalesced_cache.borrow_mut() = None;
    }

    fn coalesces_assistant_deltas(&self) -> bool {
        matches!(
            self.page.thread.runner_kind(),
            rex_wave_api::RunnerKind::Acp | rex_wave_api::RunnerKind::Codex
        )
    }

    fn current_cache_key(&self) -> CoalesceKey {
        CoalesceKey {
            len: self.page.events.len(),
            last_seq: self.page.events.last().map(|e| e.seq),
            epoch: self.events_epoch,
        }
    }

    fn with_display_events<R>(&self, f: impl FnOnce(&[AgentEvent]) -> R) -> R {
        if !self.coalesces_assistant_deltas() {
            return f(&self.page.events);
        }
        let key = self.current_cache_key();
        {
            let mut cache = self.coalesced_cache.borrow_mut();
            let needs_rebuild = cache.as_ref().is_none_or(|(k, _)| *k != key);
            if needs_rebuild {
                let mut out: Vec<AgentEvent> = Vec::with_capacity(self.page.events.len());
                for ev in &self.page.events {
                    if let AgentEventKind::AssistantText { text } = &ev.kind
                        && let Some(last) = out.last_mut()
                        && let AgentEventKind::AssistantText { text: prev } = &mut last.kind
                    {
                        prev.push_str(text);
                        last.at = ev.at;
                        continue;
                    }
                    out.push(ev.clone());
                }
                *cache = Some((key, out));
            }
        }
        let cache = self.coalesced_cache.borrow();
        let (_, slice) = cache.as_ref().expect("coalesced cache populated");
        f(slice)
    }

    /// Returns events with consecutive ACP/Codex `agent_message_chunk` items coalesced
    /// for display while keeping `self.page.events` immutable and preserving
    /// discrete BB / T3 `AssistantText` snapshots unchanged.
    pub fn display_events(&self) -> std::borrow::Cow<'_, [AgentEvent]> {
        if !self.coalesces_assistant_deltas() {
            return std::borrow::Cow::Borrowed(&self.page.events);
        }
        self.with_display_events(|slice| std::borrow::Cow::Owned(slice.to_vec()))
    }

    /// The worker's most recent assistant output, pinned and highlighted in the log.
    pub fn latest_text_seq(&self) -> Option<BbSeq> {
        self.with_display_events(|events| {
            events
                .iter()
                .rev()
                .find(|e| matches!(e.kind, AgentEventKind::AssistantText { .. }))
                .map(|e| e.seq)
        })
    }

    pub fn select_step(&mut self, delta: i8) {
        let seqs: Vec<BbSeq> = self.with_display_events(|events| {
            events
                .iter()
                .filter(|e| is_readable_event(e))
                .map(|e| e.seq)
                .collect()
        });
        let cur = self.focused.and_then(|f| seqs.iter().position(|s| *s == f));
        if let Some(idx) = step_index(seqs.len(), cur, delta) {
            self.focused = Some(seqs[idx]);
            reveal_item(&mut self.scroll, &self.layout, seqs[idx].0);
        }
    }

    /// Markdown for the whole turn holding `seq`: everything after the previous
    /// `TurnEnded` up to the next one.
    pub fn turn_pager(&self, seq: BbSeq) -> Option<(String, String)> {
        self.with_display_events(|events| {
            let idx = events.iter().position(|e| e.seq == seq)?;
            let start = events[..idx]
                .iter()
                .rposition(|e| matches!(e.kind, AgentEventKind::TurnEnded))
                .map_or(0, |i| i + 1);
            let end = events[idx..]
                .iter()
                .position(|e| matches!(e.kind, AgentEventKind::TurnEnded))
                .map_or(events.len(), |p| idx + p);
            let mut body = String::new();
            for ev in &events[start..end] {
                match &ev.kind {
                    AgentEventKind::UserMessage { text } => {
                        body.push_str(&format!("## User · #{}\n\n{text}\n\n", ev.seq.0));
                    }
                    AgentEventKind::AssistantText { text } => {
                        body.push_str(&format!("## Assistant · #{}\n\n{text}\n\n", ev.seq.0));
                    }
                    AgentEventKind::ToolCall { name, summary } => {
                        body.push_str(&format!("- **call** `{name}` {summary}\n"));
                    }
                    AgentEventKind::ToolResult { name, ok, summary } => {
                        let tag = if *ok { "ok" } else { "error" };
                        body.push_str(&format!("- **{tag}** `{name}` {summary}\n"));
                    }
                    _ => {}
                }
            }
            Some((
                format!("Turn · @{}/{} · #{}", self.wave, self.role, seq.0),
                body.trim_end().to_owned(),
            ))
        })
    }

    pub fn context_pct(&self) -> Option<u8> {
        let u = self.page.usage.as_ref()?;
        if u.model_context_window == 0 {
            return Some(0);
        }
        Some(((u.used_tokens.saturating_mul(100)) / u.model_context_window).min(100) as u8)
    }

    pub fn active_pending(&self) -> Option<&PendingInteraction> {
        if let Some(p) = &self.page.pending {
            return Some(p);
        }
        if let Activity::Blocked { interaction } = &self.page.activity {
            return Some(interaction);
        }
        None
    }
}

pub(super) fn render_agent(
    inspector: &AgentInspector,
    area: Rect,
    buf: &mut Buffer,
    hits: &mut HitMap,
    ctx: &StageRenderCtx<'_>,
) {
    let title = format!("Agent Inspector · @{}/{}", inspector.wave, inspector.role);
    let inner = draw_stage_frame(title, area, buf, ctx);
    if inner.height < 6 || inner.width < 20 {
        return;
    }

    let phase = find_worker_phase(ctx.overview, &inspector.wave, &inspector.role);
    let refusal_detail = agent_refusal_detail(phase, &inspector.page.activity);
    let error_detail = agent_error_detail(phase, &inspector.page.activity);
    let error_h = u16::from(refusal_detail.is_some() || error_detail.is_some());
    let pending = inspector.active_pending();
    let pending_h = if pending.is_some() { 2 } else { 0 };
    let composer_h = composer_height(&inspector.composer, inner.width, ctx.composing, " Steer > ");
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(4),
            Constraint::Length(error_h),
            Constraint::Length(pending_h),
            Constraint::Min(2),
            Constraint::Length(composer_h),
        ])
        .split(inner);

    let ctx_area = chunks[0];
    let error_area = chunks[1];
    let pending_area = chunks[2];
    let log_area = chunks[3];
    let composer_area = chunks[4];

    let (act_label, act_color) = agent_status_badge(phase, &inspector.page.activity);
    let line0 = Line::from(vec![
        Span::styled(
            format!(" {act_label} "),
            Style::default().fg(act_color).add_modifier(Modifier::BOLD),
        ),
        Span::styled(
            format!(" thread={} ", inspector.page.thread),
            Style::default().fg(C_DIM),
        ),
    ]);
    Paragraph::new(line0).render(Rect::new(ctx_area.x, ctx_area.y, ctx_area.width, 1), buf);

    if let Some(usage) = &inspector.page.usage {
        let pct = if usage.model_context_window > 0 {
            ((usage.used_tokens.saturating_mul(100)) / usage.model_context_window).min(100)
        } else {
            0
        };
        let est = if usage.estimated { "~" } else { "" };
        let cost = match usage.cost_usd {
            Some(c) => format!(" · ${c:.2}"),
            None => String::new(),
        };
        let compact = match usage.auto_compact_at_tokens {
            Some(c) => format!(" · compact@{}", fmt_tokens(c)),
            None => String::new(),
        };

        let bar_y = ctx_area.y + 1;
        let bar_x = ctx_area.x + 1;
        let bar_cols = CONTEXT_BAR_COLS.min(ctx_area.width.saturating_sub(4));
        if ctx.graphics.uses_placeholder() && bar_cols > 0 {
            let badge = Badge {
                image: CONTEXT_BAR_IMAGE,
                cols: bar_cols,
            };
            badge.write_row(buf, bar_x, bar_y, bar_cols);
        } else if bar_cols > 0 {
            let filled = ((pct as u16 * bar_cols) / 100).min(bar_cols);
            let bar_str = format!(
                "{}{}",
                "█".repeat(filled as usize),
                "░".repeat((bar_cols - filled) as usize)
            );
            Paragraph::new(Line::from(Span::styled(
                bar_str,
                Style::default().fg(C_MINT),
            )))
            .render(Rect::new(bar_x, bar_y, bar_cols, 1), buf);
        }

        let summary_x = bar_x + bar_cols + 2;
        if summary_x < ctx_area.right() {
            let stats = format!(
                "{est}{} / {} ({pct}%){cost}{compact}",
                fmt_tokens(usage.used_tokens),
                fmt_tokens(usage.model_context_window)
            );
            Paragraph::new(Line::from(Span::styled(
                truncate_display(&stats, (ctx_area.right() - summary_x) as usize),
                Style::default()
                    .fg(Color::White)
                    .add_modifier(Modifier::BOLD),
            )))
            .render(
                Rect::new(summary_x, bar_y, ctx_area.right() - summary_x, 1),
                buf,
            );
        }

        let mut cat_spans: Vec<Span<'static>> = vec![Span::raw(" ")];
        for cat in &usage.categories {
            let col = match cat.kind {
                ContextCategoryKind::Used => C_MINT,
                ContextCategoryKind::Reserved => C_AMBER,
                ContextCategoryKind::Deferred => C_LAVENDER,
                ContextCategoryKind::Free => C_DIM,
            };
            cat_spans.push(Span::styled(
                format!("{}: {}  ", cat.label, fmt_tokens(cat.tokens)),
                Style::default().fg(col),
            ));
        }
        Paragraph::new(Line::from(cat_spans)).render(
            Rect::new(ctx_area.x, ctx_area.y + 2, ctx_area.width, 1),
            buf,
        );
    } else {
        Paragraph::new(Line::from(Span::styled(
            " Context usage not yet reported by BB",
            Style::default().fg(C_DIM),
        )))
        .render(
            Rect::new(ctx_area.x, ctx_area.y + 1, ctx_area.width, 1),
            buf,
        );
    }

    let sep = "─".repeat(ctx_area.width as usize);
    Paragraph::new(Line::from(Span::styled(
        sep,
        Style::default().fg(C_PANEL_IDLE),
    )))
    .render(
        Rect::new(ctx_area.x, ctx_area.y + 3, ctx_area.width, 1),
        buf,
    );

    if let Some((label, detail_text)) = refusal_detail
        .map(|r| (" ⊘ Refused: ", r))
        .or_else(|| error_detail.map(|e| (" ✕ Error: ", e)))
        && error_area.height >= 1
    {
        let max_err = (error_area.width as usize).saturating_sub(display_width(label));
        Paragraph::new(Line::from(vec![
            Span::styled(
                label,
                Style::default().fg(C_ROSE).add_modifier(Modifier::BOLD),
            ),
            Span::styled(
                truncate_display(detail_text, max_err),
                Style::default().fg(Color::White),
            ),
        ]))
        .render(error_area, buf);
    }

    if let Some(inter) = pending
        && pending_area.height >= 2
    {
        Paragraph::new(Line::from(vec![
            Span::styled(
                format!(
                    " ◐ Pending {} ({}): ",
                    interaction_kind_tag(&inter.kind),
                    inter.id
                ),
                Style::default().fg(C_AMBER).add_modifier(Modifier::BOLD),
            ),
            Span::styled(
                truncate_display(
                    &inter.summary,
                    pending_area.width.saturating_sub(32) as usize,
                ),
                Style::default().fg(Color::White),
            ),
        ]))
        .render(
            Rect::new(pending_area.x, pending_area.y, pending_area.width, 1),
            buf,
        );

        let btn_y = pending_area.y + 1;
        let approve_lbl = "[a] Approve (AllowOnce)";
        let deny_lbl = "[d] Deny";
        let a_w = display_width(approve_lbl) as u16;
        let d_w = display_width(deny_lbl) as u16;
        Paragraph::new(Line::from(vec![
            Span::raw("   "),
            Span::styled(
                approve_lbl,
                Style::default().fg(C_MINT).add_modifier(Modifier::BOLD),
            ),
            Span::raw("   "),
            Span::styled(
                deny_lbl,
                Style::default().fg(C_ROSE).add_modifier(Modifier::BOLD),
            ),
        ]))
        .render(Rect::new(pending_area.x, btn_y, pending_area.width, 1), buf);

        if 3 + a_w <= pending_area.width {
            hits.push(
                Rect::new(pending_area.x + 3, btn_y, a_w, 1),
                Target::AgentDecision {
                    wave: inspector.wave.clone(),
                    role: inspector.role.clone(),
                    interaction: inter.id.clone(),
                    approve: true,
                },
            );
        }
        if 3 + a_w + 3 + d_w <= pending_area.width {
            hits.push(
                Rect::new(pending_area.x + 3 + a_w + 3, btn_y, d_w, 1),
                Target::AgentDecision {
                    wave: inspector.wave.clone(),
                    role: inspector.role.clone(),
                    interaction: inter.id.clone(),
                    approve: false,
                },
            );
        }
    }

    let items = agent_feed(inspector, log_area.width);
    render_feed(
        items,
        log_area,
        buf,
        hits,
        &inspector.scroll,
        &inspector.layout,
        false,
    );

    render_composer_box(
        composer_area,
        buf,
        hits,
        ctx,
        &inspector.composer,
        " Steer > ",
        "[i] steer  [j/k] select turn  [enter] read turn  [a/d] resolve  [?] keys",
    );
}

fn agent_feed(inspector: &AgentInspector, width: u16) -> Vec<FeedItem> {
    let pal = markdown_palette();
    let content_w = width.saturating_sub(1);
    inspector.with_display_events(|display| {
        let latest = display
            .iter()
            .rev()
            .find(|e| matches!(e.kind, AgentEventKind::AssistantText { .. }))
            .map(|e| e.seq);
        display
            .iter()
            .map(|ev| {
                let focused = inspector.focused == Some(ev.seq);
                let is_latest = latest == Some(ev.seq);
                let gutter = if focused {
                    Span::styled(
                        "▌",
                        Style::default().fg(C_ACCENT).add_modifier(Modifier::BOLD),
                    )
                } else if is_latest {
                    Span::styled("┃", Style::default().fg(C_MINT))
                } else {
                    Span::raw(" ")
                };
                let mut lines = format_agent_event(ev, content_w, &pal, is_latest);
                lines = lines
                    .into_iter()
                    .map(|l| with_gutter(l, &gutter, None))
                    .collect();
                FeedItem {
                    key: ev.seq.0,
                    clickable: false,
                    lines,
                }
            })
            .collect()
    })
}

fn agent_refusal_detail<'a>(
    phase: Option<&'a WorkerPhase>,
    activity: &'a Activity,
) -> Option<&'a str> {
    phase
        .and_then(WorkerPhase::refusal)
        .or_else(|| activity.refusal())
}

fn agent_error_detail<'a>(
    phase: Option<&'a WorkerPhase>,
    activity: &'a Activity,
) -> Option<&'a str> {
    phase
        .and_then(WorkerPhase::error)
        .or_else(|| activity.error())
}

fn agent_status_badge(phase: Option<&WorkerPhase>, activity: &Activity) -> (&'static str, Color) {
    match phase {
        Some(WorkerPhase::Retired {
            errored, refused, ..
        }) => {
            if refused.is_some() || activity.refusal().is_some() {
                ("⊘ RETIRED (REFUSED)", C_ROSE)
            } else if errored.is_some() || activity.error().is_some() {
                ("✕ RETIRED (ERRORED)", C_ROSE)
            } else {
                ("✓ RETIRED", C_DIM)
            }
        }
        Some(WorkerPhase::Retiring {
            errored, refused, ..
        }) => {
            if refused.is_some() || activity.refusal().is_some() {
                ("⊘ RETIRING (REFUSED)", C_ROSE)
            } else if errored.is_some() || activity.error().is_some() {
                ("✕ RETIRING (ERRORED)", C_ROSE)
            } else {
                ("✓ RETIRING", C_DIM)
            }
        }
        Some(WorkerPhase::Failed { .. }) => ("✕ FAILED", C_ROSE),
        _ => activity_badge(activity),
    }
}

fn activity_badge(activity: &Activity) -> (&'static str, Color) {
    match activity {
        Activity::Working => ("● WORKING", C_MINT),
        Activity::Parked { .. } => ("◌ PARKED (wait)", C_ACCENT),
        Activity::Idle => ("◌ IDLE", C_DIM),
        Activity::Blocked { .. } => ("◐ BLOCKED", C_AMBER),
        Activity::Refused { .. } => ("⊘ REFUSED", C_ROSE),
        Activity::Errored { .. } => ("✕ ERRORED", C_ROSE),
    }
}

fn format_agent_event(
    ev: &AgentEvent,
    width: u16,
    pal: &Palette,
    is_latest: bool,
) -> Vec<Line<'static>> {
    let seq_span = Span::styled(format!("{:>4} ", ev.seq.0), Style::default().fg(C_DIM));
    let one = |spans: Vec<Span<'static>>| vec![Line::from(spans)];
    let max_body = width.saturating_sub(18) as usize;
    let block = |tag: Span<'static>, text: &str| {
        let mut lines = vec![Line::from(vec![seq_span.clone(), tag])];
        let body_w = width.saturating_sub(FEED_INDENT.len() as u16);
        lines.extend(indent_lines(markdown_lines(text, body_w, pal)));
        lines
    };
    match &ev.kind {
        AgentEventKind::UserMessage { text } => block(
            Span::styled(
                "USER",
                Style::default().fg(C_ACCENT).add_modifier(Modifier::BOLD),
            ),
            text,
        ),
        AgentEventKind::AssistantText { text } => block(
            Span::styled(
                if is_latest {
                    "TEXT ★ latest output"
                } else {
                    "TEXT"
                },
                Style::default().fg(C_MINT).add_modifier(Modifier::BOLD),
            ),
            text,
        ),
        AgentEventKind::ToolCall { name, summary } => one(vec![
            seq_span,
            Span::styled(
                "CALL  ",
                Style::default().fg(C_LAVENDER).add_modifier(Modifier::BOLD),
            ),
            Span::styled(
                format!("{name} "),
                Style::default()
                    .fg(Color::White)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::styled(
                truncate_display(summary, max_body.saturating_sub(display_width(name) + 1)),
                Style::default().fg(C_DIM),
            ),
        ]),
        AgentEventKind::ToolResult { name, ok, summary } => one(vec![
            seq_span,
            Span::styled(
                if *ok { "✓ OK  " } else { "✕ ERR " },
                Style::default()
                    .fg(if *ok { C_MINT } else { C_ROSE })
                    .add_modifier(Modifier::BOLD),
            ),
            Span::styled(format!("{name} "), Style::default().fg(C_TEXT)),
            Span::styled(
                truncate_display(summary, max_body.saturating_sub(display_width(name) + 1)),
                Style::default().fg(C_DIM),
            ),
        ]),
        AgentEventKind::TurnStarted => one(vec![
            seq_span,
            Span::styled("── turn started ──", Style::default().fg(C_DIM)),
        ]),
        AgentEventKind::TurnEnded => one(vec![
            seq_span,
            Span::styled("── turn ended ──", Style::default().fg(C_DIM)),
        ]),
        AgentEventKind::Usage { usage } => one(vec![
            seq_span,
            Span::styled("CTX   ", Style::default().fg(C_AMBER)),
            Span::styled(
                format!(
                    "{} / {} tokens",
                    fmt_tokens(usage.used_tokens),
                    fmt_tokens(usage.model_context_window)
                ),
                Style::default().fg(C_DIM),
            ),
        ]),
        AgentEventKind::Other { bb_type } => one(vec![
            seq_span,
            Span::styled(format!("EVENT {bb_type}"), Style::default().fg(C_DIM)),
        ]),
    }
}

fn fmt_tokens(n: u64) -> String {
    if n >= 1_000_000 {
        format!("{:.1}M", n as f64 / 1_000_000.0)
    } else if n >= 1_000 {
        format!("{:.1}k", n as f64 / 1_000.0)
    } else {
        n.to_string()
    }
}
