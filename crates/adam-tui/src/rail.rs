//! Port of eve's `cli/dev/tui/rail.ts`.
//!
//! The shared atoms of the transcript's rail grammar. Persistent sections (tool rows, subagent
//! sections, the todo panel) all hang their marks at the same two-cell tool column and elide
//! overflow with the same counted row — one definition keeps the alignment a checked fact
//! instead of a set of parallel comments.

use ratatui::text::Span;

use crate::theme::Theme;

/// The two-cell indent that puts a section's mark at the prose text column (the character after
/// the `│`/`▲` gutter marks).
pub const TOOL_COLUMN_LEAD: &str = "  ";

/// The dim `… (N more)` elision label used by every capped region (eve's `elisionText`).
#[must_use]
pub fn elision_text(hidden: usize, theme: &Theme) -> Span<'static> {
    theme.dim(format!("{} ({hidden} more)", theme.glyph.ellipsis))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn elision_uses_the_theme_ellipsis() {
        assert_eq!(
            elision_text(3, &Theme::new()).content.as_ref(),
            "… (3 more)"
        );
        assert_eq!(
            elision_text(3, &Theme::plain()).content.as_ref(),
            "... (3 more)"
        );
    }

    #[test]
    fn tool_column_lead_is_two_cells() {
        assert_eq!(TOOL_COLUMN_LEAD.len(), 2);
    }
}
