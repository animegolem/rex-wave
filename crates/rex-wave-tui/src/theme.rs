//! Shared color palette, Markdown styling, and Unicode display-width truncation
//! helpers used across the sidebar, main stage, and modal overlays.

use crate::richtext::{Palette, char_width, display_width};
use ratatui::style::{Color, Modifier, Style};

pub const C_ACCENT: Color = Color::Rgb(86, 194, 255);
pub const C_MINT: Color = Color::Rgb(74, 232, 176);
pub const C_AMBER: Color = Color::Rgb(255, 190, 74);
pub const C_ROSE: Color = Color::Rgb(255, 107, 138);
pub const C_LAVENDER: Color = Color::Rgb(186, 148, 255);
pub const C_DIM: Color = Color::Rgb(126, 138, 164);
pub const C_TEXT: Color = Color::Rgb(232, 238, 249);
pub const C_BG: Color = Color::Rgb(14, 18, 28);
pub const C_PANEL_FOCUS: Color = Color::Rgb(94, 204, 255);
pub const C_PANEL_IDLE: Color = Color::Rgb(54, 64, 86);
pub const SEL_BG: Color = Color::Rgb(30, 44, 68);

pub fn markdown_palette() -> Palette {
    Palette {
        text: Style::default().fg(C_TEXT),
        heading: Style::default().fg(C_ACCENT).add_modifier(Modifier::BOLD),
        bold: Style::default()
            .fg(Color::White)
            .add_modifier(Modifier::BOLD),
        code: Style::default().fg(C_LAVENDER),
        code_block: Style::default().fg(C_MINT),
        fence: Style::default().fg(C_DIM),
        mention: Style::default().fg(C_AMBER).add_modifier(Modifier::BOLD),
        quote: Style::default().fg(C_DIM).add_modifier(Modifier::ITALIC),
    }
}

/// Flattens line breaks and truncates `s` to at most `max_cols` terminal display
/// columns (counting wide CJK/emoji cells as 2), appending `…` when truncated.
pub fn truncate_display(s: &str, max_cols: usize) -> String {
    if max_cols == 0 {
        return String::new();
    }
    let clean: String = s
        .chars()
        .map(|c| if c == '\n' || c == '\r' { ' ' } else { c })
        .collect();
    if display_width(&clean) <= max_cols {
        return clean;
    }
    let limit = max_cols.saturating_sub(1);
    let mut out = String::new();
    let mut used = 0usize;
    for ch in clean.chars() {
        let w = char_width(ch);
        if used + w > limit {
            break;
        }
        out.push(ch);
        used += w;
    }
    out.push('…');
    out
}
