//! Port of eve's `cli/dev/tui/question-panel.ts`: pure rendering for the HITL question panel —
//! the overlay the agent's `ask_question` tool opens above the input area.
//!
//! A full-width rule separates it from the transcript, options render as numbered rows with
//! their descriptions always visible, and the trailing "Type your own answer" row carries an
//! inline elbow editor that receives focus the moment the cursor rests on it (the provider-key
//! grammar from the setup panel). The renderer hosts lifecycle and keys; this module only paints
//! rows.

use ratatui::text::{Line, Span};

use crate::line_editor::{LineState, visible_line};
use crate::terminal_text::{
    BlockCursorInput, clip_visible, render_input_with_block_cursor, wrap_visible_line,
};
use crate::theme::Theme;

const FREEFORM_ROW_LABEL: &str = "Type your own answer";

/// One offered answer (the fields of eve's `AgentTUIInputOption`, from `runner.ts`, that this
/// panel reads: `id` and `style` are carried by the wire option but this file's rendering only
/// touches `label`/`description`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuestionPanelOption {
    /// The option's id, returned to the tool when chosen.
    pub id: String,
    /// The row's label.
    pub label: String,
    /// Supporting copy, always shown under the row.
    pub description: Option<String>,
    /// Row emphasis; unused by this panel's own rendering, kept for parity with the wire shape.
    pub style: QuestionOptionStyle,
}

impl QuestionPanelOption {
    /// A plain option with no description.
    #[must_use]
    pub fn new(id: impl Into<String>, label: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            description: None,
            style: QuestionOptionStyle::default(),
        }
    }

    /// Adds supporting copy shown under the row.
    #[must_use]
    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }
}

/// Row emphasis carried by an option (eve's `AgentTUIInputOption["style"]`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum QuestionOptionStyle {
    /// The ordinary look.
    #[default]
    Default,
    /// The recommended answer.
    Primary,
    /// A destructive answer.
    Danger,
}

/// The question panel's live state (eve's `QuestionPanelState`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuestionPanelState {
    /// The model-authored prompt; may span paragraphs.
    pub prompt: String,
    /// The offered answers.
    pub options: Vec<QuestionPanelOption>,
    /// Row index under the cursor; `options.len()` is the freeform row.
    pub cursor: usize,
    /// Whether the trailing freeform row exists.
    pub allow_freeform: bool,
    /// The freeform row's inline editor; focused while the cursor rests on it.
    pub editor: LineState,
    /// Whether the caret is currently drawn.
    pub caret_visible: bool,
}

/// eve's `selectedRow`: rows under the cursor paint like the setup panel's selected option.
fn selected_row_spans(text: &str, theme: &Theme) -> Vec<Span<'static>> {
    vec![
        theme.bold(format!(" {} {text}", theme.glyph.selected_pointer)),
        theme.plain_span(" "),
        theme.dim(theme.glyph.enter.to_string()),
    ]
}

/// eve's `renderQuestionPanel`.
#[must_use]
pub fn render_question_panel(
    state: &QuestionPanelState,
    theme: &Theme,
    width: usize,
) -> Vec<Line<'static>> {
    let mut rows: Vec<Line<'static>> = Vec::new();

    // The prompt is model-authored and can span paragraphs. Embedded newlines MUST split before
    // width-wrapping: a row that secretly holds newlines occupies more terminal rows than the
    // live region accounts for, leaking a duplicate frame into scrollback on every repaint.
    let wrap_width = width.saturating_sub(2).max(8);
    for logical in state.prompt.replace("\r\n", "\n").split('\n') {
        let logical_line = Line::from(theme.bold(logical.to_string()));
        for wrapped in wrap_visible_line(&logical_line, wrap_width) {
            let mut spans = vec![theme.plain_span("  ")];
            spans.extend(wrapped.spans);
            rows.push(Line::from(spans));
        }
    }
    rows.push(Line::default());

    for (index, option) in state.options.iter().enumerate() {
        rows.extend(option_rows(
            &option.label,
            option.description.as_deref(),
            index,
            state,
            theme,
        ));
    }
    if state.allow_freeform {
        let index = state.options.len();
        let focused = state.cursor == index;
        rows.extend(option_rows(FREEFORM_ROW_LABEL, None, index, state, theme));
        if focused || !state.editor.text().is_empty() {
            let mut spans = vec![
                theme.plain_span("        "),
                theme.dim(theme.glyph.elbow.to_string()),
                theme.plain_span(" "),
            ];
            spans.extend(freeform_editor_body(state, focused, theme, width));
            rows.push(Line::from(spans));
        }
    }

    // One quiet hint; arrow/enter affordances are carried by the cursor row itself. The overlay
    // suppresses the footer's status hint row entirely.
    rows.push(Line::default());
    rows.push(Line::from(vec![
        theme.plain_span("  "),
        theme.dim("Esc to dismiss"),
    ]));

    rows.iter().map(|row| clip_visible(row, width)).collect()
}

/// eve's `optionRows`. Both variants put the number at column 5 and the label at column 8 — the
/// selected row's extra cells are its pointer and padding, so moving the cursor never shifts the
/// text horizontally.
fn option_rows(
    label: &str,
    description: Option<&str>,
    index: usize,
    state: &QuestionPanelState,
    theme: &Theme,
) -> Vec<Line<'static>> {
    let numbered = format!("{}. {label}", index + 1);
    let mut rows = Vec::new();
    if state.cursor == index {
        let mut spans = vec![theme.plain_span("  ")];
        spans.extend(selected_row_spans(&numbered, theme));
        rows.push(Line::from(spans));
    } else {
        rows.push(Line::from(vec![
            theme.plain_span("     "),
            theme.dim(format!("{}.", index + 1)),
            theme.plain_span(format!(" {label}")),
        ]));
    }
    if let Some(description) = description
        && !description.is_empty()
    {
        rows.push(Line::from(vec![
            theme.plain_span("        "),
            theme.dim(description.to_string()),
        ]));
    }
    rows
}

/// eve's `freeformEditorBody`.
fn freeform_editor_body(
    state: &QuestionPanelState,
    focused: bool,
    theme: &Theme,
    width: usize,
) -> Vec<Span<'static>> {
    // Reserve the elbow gutter plus the block cursor's trailing cell.
    let budget = width.saturating_sub(12).max(4);
    let preserved = visible_line(&state.editor, budget, theme.glyph.ellipsis);
    if !focused {
        return vec![theme.dim(format!(
            "{}{}{}",
            preserved.before, preserved.under, preserved.after
        ))];
    }
    render_input_with_block_cursor(&BlockCursorInput {
        before: &preserved.before,
        under: &preserved.under,
        after: &preserved.after,
        visible: state.caret_visible,
        text_style: theme.colors.reset,
        cursor_style: theme.colors.inverse,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::line_editor::empty_line;
    use crate::theme::{CreateThemeOptions, create_theme};

    fn theme() -> Theme {
        create_theme(CreateThemeOptions {
            color: false,
            unicode: true,
        })
    }

    fn render(
        cursor: usize,
        allow_freeform: bool,
        editor: LineState,
        caret_visible: bool,
    ) -> Vec<String> {
        let state = QuestionPanelState {
            prompt: "What type of options would you like to see?".to_string(),
            options: vec![
                QuestionPanelOption::new("tools", "Available Tools")
                    .with_description("See 4 tools I can use"),
                QuestionPanelOption::new("services", "Connected Services"),
            ],
            cursor,
            allow_freeform,
            editor,
            caret_visible,
        };
        render_question_panel(&state, &theme(), 60)
            .into_iter()
            .map(|line| line.to_string())
            .collect()
    }

    #[test]
    fn opens_with_a_borderless_prompt_and_closes_on_the_dismiss_hint() {
        let rows = render(0, true, empty_line(), true);

        assert_eq!(rows[0], "  What type of options would you like to see?");
        assert!(rows.contains(&"  What type of options would you like to see?".to_string()));
        assert!(
            rows.iter()
                .any(|row| row.contains("1. Available Tools") && row.contains("›"))
        );
        assert!(rows.contains(&"        See 4 tools I can use".to_string()));
        assert!(rows.contains(&"     2. Connected Services".to_string()));
        assert_eq!(rows[1], "");
        assert_eq!(rows.last().unwrap(), "  Esc to dismiss");
    }

    #[test]
    fn marks_only_the_cursor_row_with_the_pointer_and_enter_badge() {
        let rows = render(1, true, empty_line(), true);
        let selected = rows
            .iter()
            .find(|row| row.contains("Connected Services"))
            .unwrap();
        assert!(selected.contains(" › 2. Connected Services "));
        assert!(selected.contains("↵"));
        assert!(
            !rows
                .iter()
                .find(|row| row.contains("Available Tools"))
                .unwrap()
                .contains('›')
        );
    }

    #[test]
    fn keeps_every_rows_number_and_label_in_the_same_columns_as_the_cursor_moves() {
        // eve's test compares `indexOf` results, which count UTF-16 code units — one per
        // character for the BMP glyphs this panel uses. `str::find` returns a *byte* offset, and
        // the multi-byte `›` pointer would otherwise inflate the selected row's column past the
        // unselected row's, even though both lay the label out at the same visual column; count
        // characters instead to match eve's notion of "column".
        let columns_of = |rows: &[String]| -> Vec<usize> {
            rows.iter()
                .filter(|row| row.contains("Connected Services"))
                .map(|row| {
                    let byte_index = row.find("2. Connected Services").unwrap();
                    row[..byte_index].chars().count()
                })
                .collect()
        };
        assert_eq!(
            columns_of(&render(1, true, empty_line(), true)),
            columns_of(&render(0, true, empty_line(), true))
        );
    }

    #[test]
    fn shows_the_elbow_editor_only_while_the_freeform_row_is_focused_or_drafted() {
        assert!(
            !render(0, true, empty_line(), true)
                .iter()
                .any(|row| row.contains('⎿'))
        );

        let focused = render(2, true, empty_line(), true);
        assert!(focused.iter().any(|row| row.contains('⎿')));

        // A draft typed then abandoned stays visible under the row.
        let drafted = render(0, true, LineState::with_cursor("custom", 6), true);
        let elbow_row = drafted.iter().find(|row| row.contains('⎿')).unwrap();
        assert!(elbow_row.contains("custom"));
    }

    #[test]
    fn splits_a_multi_paragraph_prompt_into_real_rows_before_wrapping() {
        let state = QuestionPanelState {
            prompt: "Pick an idea:\n\n- **Coding** – learn a framework\n- **Data** – analytics"
                .to_string(),
            options: vec![QuestionPanelOption::new("a", "Coding")],
            cursor: 0,
            allow_freeform: false,
            editor: empty_line(),
            caret_visible: true,
        };
        let rows: Vec<String> = render_question_panel(&state, &theme(), 60)
            .into_iter()
            .map(|line| line.to_string())
            .collect();

        // Every prompt paragraph is its own row — a row secretly holding newlines breaks the
        // live region's row accounting and leaks duplicate frames into scrollback on repaint.
        assert!(rows.contains(&"  Pick an idea:".to_string()));
        assert!(rows.contains(&"  - **Coding** – learn a framework".to_string()));
        assert!(rows.contains(&"  - **Data** – analytics".to_string()));
        assert!(rows.iter().all(|row| !row.contains('\n')));
    }

    #[test]
    fn clips_every_row_to_the_panel_width() {
        for row in render(0, true, empty_line(), true) {
            assert!(row.chars().count() <= 60);
        }
    }
}
