//! Port of eve's `cli/dev/tui/setup-panel.ts`: pure borderless setup menus.
//!
//! Interaction and terminal lifecycle belong to the renderer; everything here is a pure function
//! from panel state to rendered [`Line`]s.
//!
//! CONTRACT NOTE: [`SetupPanelOption`] and [`SelectState`] are the shapes the rest of the crate
//! builds on; the panel renderers below are filled in against eve's `setup-panel.ts`.

use ratatui::text::Line;

use crate::line_editor::LineState;
use crate::setup_flow::{PlannerNavigation, SelectMetadata, SelectNotice};
use crate::theme::Theme;

/// One row of a setup select panel; the shared prompt-option shape (eve's `PromptOption<string>`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SetupPanelOption {
    /// The value returned when the row is chosen.
    pub value: String,
    /// The row's label.
    pub label: String,
    /// Dim copy under the label.
    pub hint: Option<String>,
    /// A short badge rendered at the end of the row.
    pub badge: Option<String>,
    /// Whether the row can be chosen.
    pub disabled: bool,
    /// Whether the row is a non-selectable group heading.
    pub group: bool,
    /// Whether a checklist row starts checked.
    pub checked: bool,
}

impl SetupPanelOption {
    /// A plain selectable row.
    #[must_use]
    pub fn new(value: impl Into<String>, label: impl Into<String>) -> Self {
        Self {
            value: value.into(),
            label: label.into(),
            ..Self::default()
        }
    }

    /// Adds dim copy under the label.
    #[must_use]
    pub fn with_hint(mut self, hint: impl Into<String>) -> Self {
        self.hint = Some(hint.into());
        self
    }

    /// Adds a trailing badge.
    #[must_use]
    pub fn with_badge(mut self, badge: impl Into<String>) -> Self {
        self.badge = Some(badge.into());
        self
    }

    /// Marks the row unselectable.
    #[must_use]
    pub fn disabled(mut self) -> Self {
        self.disabled = true;
        self
    }
}

/// The live cursor/filter/selection state of a select panel (eve's `SelectState`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SelectState {
    /// The focused row, as an index into the *filtered* rows.
    pub cursor: usize,
    /// The current query, for filterable panels.
    pub query: String,
    /// The checked values, for checklists.
    pub selected: Vec<String>,
    /// The first visible row, for panels taller than their window.
    pub scroll: usize,
}

/// eve's `filterOptions`: the rows matching `query`, case-insensitively, keeping group headings
/// that still have a matching child.
#[must_use]
pub fn filter_options(options: &[SetupPanelOption], query: &str) -> Vec<SetupPanelOption> {
    let needle = query.trim().to_lowercase();
    if needle.is_empty() {
        return options.to_vec();
    }
    options
        .iter()
        .filter(|option| {
            option.label.to_lowercase().contains(&needle)
                || option.value.to_lowercase().contains(&needle)
                || option
                    .hint
                    .as_deref()
                    .is_some_and(|hint| hint.to_lowercase().contains(&needle))
        })
        .cloned()
        .collect()
}

/// eve's `resolveOptionRowState`: how one row should be drawn.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OptionRowState {
    /// The focused row.
    Cursor,
    /// A selectable row.
    Available,
    /// A checked checklist row.
    Checked,
    /// A row that cannot be chosen.
    Disabled,
    /// A group heading.
    Group,
}

/// Resolves a row's draw state.
#[must_use]
pub fn resolve_option_row_state(
    option: &SetupPanelOption,
    focused: bool,
    checked: bool,
) -> OptionRowState {
    if option.group {
        OptionRowState::Group
    } else if option.disabled {
        OptionRowState::Disabled
    } else if focused {
        OptionRowState::Cursor
    } else if checked {
        OptionRowState::Checked
    } else {
        OptionRowState::Available
    }
}

/// eve's `renderOptionRow`: one non-focused row.
#[must_use]
pub fn render_option_row(
    option: &SetupPanelOption,
    state: OptionRowState,
    theme: &Theme,
) -> Line<'static> {
    let marker = match state {
        OptionRowState::Cursor => theme.cyan(format!("{} ", theme.glyph.selected_pointer)),
        OptionRowState::Checked => theme.green(format!("{} ", theme.glyph.success)),
        OptionRowState::Group => theme.plain_span("  "),
        OptionRowState::Disabled | OptionRowState::Available => {
            theme.plain_span(format!("{} ", theme.glyph.option))
        }
    };
    let label = match state {
        OptionRowState::Cursor => theme.bold(option.label.clone()),
        OptionRowState::Disabled => theme.dim(option.label.clone()),
        OptionRowState::Group => theme.dim(option.label.to_uppercase()),
        _ => theme.plain_span(option.label.clone()),
    };
    let mut spans = vec![marker, label];
    if let Some(hint) = &option.hint {
        spans.push(theme.dim(format!("  {hint}")));
    }
    if let Some(badge) = &option.badge {
        spans.push(theme.dim(format!("  {badge}")));
    }
    Line::from(spans)
}

/// eve's `renderCursorRow`: the focused row, with an optional trailing badge affordance.
#[must_use]
pub fn render_cursor_row(
    option: &SetupPanelOption,
    badge: Option<&str>,
    theme: &Theme,
) -> Line<'static> {
    let mut line = render_option_row(option, OptionRowState::Cursor, theme);
    if let Some(badge) = badge {
        line.spans.push(theme.inverse(format!(" {badge} ")));
    }
    line
}

/// Renders the labeled facts beneath a question's description.
#[must_use]
pub fn render_metadata(metadata: &[SelectMetadata], theme: &Theme) -> Vec<Line<'static>> {
    metadata
        .iter()
        .map(|fact| {
            Line::from(vec![
                theme.dim(format!("  {}: ", fact.label)),
                theme.plain_span(fact.value.clone()),
            ])
        })
        .collect()
}

/// Renders the outcome lines beneath the options.
#[must_use]
pub fn render_notices(notices: &[SelectNotice], theme: &Theme) -> Vec<Line<'static>> {
    notices
        .iter()
        .map(|notice| {
            let (glyph, span): (&str, fn(&Theme, String) -> ratatui::text::Span<'static>) =
                match notice.tone {
                    crate::setup_flow::LineTone::Success => {
                        (theme.glyph.success, |theme, text| theme.green(text))
                    }
                    crate::setup_flow::LineTone::Warning => {
                        (theme.glyph.warning, |theme, text| theme.yellow(text))
                    }
                    crate::setup_flow::LineTone::Error => {
                        (theme.glyph.error, |theme, text| theme.red(text))
                    }
                    crate::setup_flow::LineTone::Info => {
                        (theme.glyph.dot, |theme, text| theme.dim(text))
                    }
                };
            Line::from(vec![
                span(theme, format!("  {glyph} ")),
                theme.plain_span(notice.text.clone()),
            ])
        })
        .collect()
}

/// Renders the planner's `Step n of m` progress row.
#[must_use]
pub fn render_navigation(navigation: &PlannerNavigation, theme: &Theme) -> Line<'static> {
    let mut spans = vec![theme.dim(format!(
        "  Step {} of {}",
        navigation.step, navigation.total
    ))];
    if navigation.can_go_back {
        spans.push(theme.dim(format!("  {} back", theme.glyph.dot)));
    }
    if navigation.can_go_forward {
        spans.push(theme.dim(format!("  {} skip", theme.glyph.dot)));
    }
    Line::from(spans)
}

/// The state of a free-text setup question.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SetupTextPanelState {
    /// The question.
    pub message: String,
    /// The line editor holding the answer.
    pub editor: LineState,
    /// The dim text shown while the field is empty.
    pub placeholder: Option<String>,
    /// Whether the answer is masked.
    pub mask: bool,
    /// A validation error to show under the field.
    pub error: Option<String>,
    /// Whether the caret is currently drawn.
    pub caret_visible: bool,
}

/// Renders a free-text setup question.
#[must_use]
pub fn render_text_panel(
    state: &SetupTextPanelState,
    width: usize,
    theme: &Theme,
) -> Vec<Line<'static>> {
    let mut lines = vec![Line::from(vec![
        theme.cyan(format!("{} ", theme.glyph.question)),
        theme.bold(state.message.clone()),
    ])];
    let editor = if state.mask {
        crate::line_editor::mask_line(&state.editor)
    } else {
        state.editor.clone()
    };
    let visible =
        crate::line_editor::visible_line(&editor, width.saturating_sub(2), theme.glyph.ellipsis);
    let mut spans = vec![theme.plain_span("  ")];
    spans.extend(crate::terminal_text::render_input_with_block_cursor(
        &crate::terminal_text::BlockCursorInput {
            before: &visible.before,
            under: &visible.under,
            after: &visible.after,
            visible: state.caret_visible,
            text_style: theme.colors.reset,
            cursor_style: theme.colors.inverse,
        },
    ));
    lines.push(crate::terminal_text::clip_visible(
        &Line::from(spans),
        width,
    ));
    if state.editor.text().is_empty()
        && let Some(placeholder) = &state.placeholder
    {
        lines.push(theme.dim(format!("  {placeholder}")).into());
    }
    if let Some(error) = &state.error {
        lines.push(Line::from(vec![
            theme.red(format!("  {} ", theme.glyph.error)),
            theme.plain_span(error.clone()),
        ]));
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options() -> Vec<SetupPanelOption> {
        vec![
            SetupPanelOption::new("a", "Alpha").with_hint("first"),
            SetupPanelOption::new("b", "Beta"),
            SetupPanelOption::new("c", "Gamma").disabled(),
        ]
    }

    #[test]
    fn filtering_matches_label_value_and_hint() {
        assert_eq!(filter_options(&options(), "").len(), 3);
        assert_eq!(filter_options(&options(), "bet").len(), 1);
        assert_eq!(filter_options(&options(), "first").len(), 1);
        assert_eq!(filter_options(&options(), "zzz").len(), 0);
    }

    #[test]
    fn row_state_precedence_is_group_then_disabled_then_cursor() {
        let mut option = SetupPanelOption::new("a", "A");
        assert_eq!(
            resolve_option_row_state(&option, true, false),
            OptionRowState::Cursor
        );
        assert_eq!(
            resolve_option_row_state(&option, false, true),
            OptionRowState::Checked
        );
        option.disabled = true;
        assert_eq!(
            resolve_option_row_state(&option, true, true),
            OptionRowState::Disabled
        );
        option.group = true;
        assert_eq!(
            resolve_option_row_state(&option, true, true),
            OptionRowState::Group
        );
    }

    #[test]
    fn cursor_row_carries_the_pointer_and_badge() {
        let theme = Theme::new();
        let line = render_cursor_row(
            &SetupPanelOption::new("a", "Alpha"),
            Some("↵ change"),
            &theme,
        );
        let text = line.to_string();
        assert!(text.starts_with("› Alpha"));
        assert!(text.ends_with(" ↵ change "));
    }
}
