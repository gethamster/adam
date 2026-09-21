//! The one option-row painter shared by every picker (eve `setup/cli/option-row.ts`).
//!
//! One glyph column encodes the row's state and the icon changes on hover —
//! the cursor never occupies its own column. Callers supply colors through
//! [`crate::cli::colors::PromptColors`]; the layout and state logic live here
//! so glyphs, state styling, and hint alignment never drift between the plain
//! CLI and (later) `adam-tui`.

use crate::cli::colors::PromptColors;
use crate::prompter::{OptionAccent, PromptOption};

/// The glyphs the row painter draws (eve `RowGlyphs`). adam always renders
/// with [`UNICODE_ROW_GLYPHS`]; the type stays so a future theme can supply
/// its own set, mirroring how eve's dev TUI passes theme-derived glyphs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowGlyphs {
    /// Hollow cursor marker for an inert row.
    pub pointer: &'static str,
    /// Filled cursor marker for an actionable row.
    pub selected_pointer: &'static str,
    /// Completed / checked marker.
    pub success: &'static str,
    /// Available, un-hovered marker.
    pub placeholder: &'static str,
    /// Separator before an inline hint.
    pub dot: &'static str,
    /// Attention marker for an unavailable option with actionable guidance.
    pub warning: &'static str,
}

/// Canonical unicode glyphs; the CLI prompts render with these.
pub const UNICODE_ROW_GLYPHS: RowGlyphs = RowGlyphs {
    pointer: "\u{203a}",
    selected_pointer: "\u{203a}",
    success: "\u{2713}",
    placeholder: " ",
    dot: "\u{b7}",
    warning: "\u{26a0}",
};

/// Resolved render state for one option row (eve `OptionRowState`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OptionRowState {
    Available {
        checked: bool,
    },
    Completed,
    Disabled {
        reason: Option<String>,
        reason_tone: Option<OptionAccent>,
    },
    Locked {
        reason: Option<String>,
    },
}

/// Inputs to [`render_option_row`].
pub struct OptionRowInput<'a> {
    pub colors: &'a dyn PromptColors,
    pub glyphs: RowGlyphs,
    pub label: &'a str,
    /// Inline annotation shown whenever the row is in view.
    pub hint: Option<&'a str>,
    /// Inline annotation shown only while the cursor is on this row.
    pub focus_hint: Option<&'a str>,
    pub is_cursor: bool,
    pub state: OptionRowState,
    /// Whether an un-hovered, selectable row draws the placeholder glyph.
    pub placeholder: bool,
    /// Spaces inserted before the hint's dot so hints tab-align to a shared column.
    pub hint_padding: Option<i64>,
    /// Accent for an available row. `Warning` keeps an attention row yellow at
    /// rest and under the cursor highlight.
    pub accent: Option<OptionAccent>,
}

/// Resolves legacy option flags into one render state. The public
/// [`PromptOption`] shape remains ergonomic for callers, while contradictory
/// row semantics fail at this boundary instead of producing a glyph from one
/// flag and a label from another.
///
/// # Panics
///
/// Panics when more than one of `disabled`, `completed`, `locked` is set —
/// eve throws for the same contradiction.
pub fn resolve_option_row_state(option: &PromptOption, checked: bool) -> OptionRowState {
    let semantic_state_count =
        u8::from(option.disabled) + u8::from(option.completed) + u8::from(option.locked);
    assert!(
        semantic_state_count <= 1,
        "An option row cannot combine disabled, completed, or locked states."
    );
    if option.disabled {
        return OptionRowState::Disabled {
            reason: option.disabled_reason.clone(),
            reason_tone: option.disabled_reason_tone,
        };
    }
    if option.completed {
        return OptionRowState::Completed;
    }
    if option.locked {
        return OptionRowState::Locked {
            reason: option.locked_reason.clone(),
        };
    }
    OptionRowState::Available { checked }
}

struct OptionRowPresentation {
    glyph: String,
    label: String,
}

fn parenthetical(reason: Option<&str>) -> String {
    match reason {
        Some(reason) => format!(" ({reason})"),
        None => String::new(),
    }
}

fn unfocused_glyph(input: &OptionRowInput<'_>) -> String {
    if input.placeholder {
        input.colors.dim(input.glyphs.placeholder)
    } else {
        " ".to_string()
    }
}

fn disabled_label(
    label: &str,
    reason: Option<&str>,
    reason_tone: Option<OptionAccent>,
    colors: &dyn PromptColors,
    glyphs: RowGlyphs,
) -> String {
    if reason_tone == Some(OptionAccent::Warning) {
        let warning = match reason {
            Some(reason) => format!(" {} {reason}", glyphs.warning),
            None => String::new(),
        };
        return format!("{}{}", colors.dim(label), colors.yellow(&warning));
    }
    colors.dim(&format!("{label}{}", parenthetical(reason)))
}

fn option_row_presentation(input: &OptionRowInput<'_>) -> OptionRowPresentation {
    let c = input.colors;
    let glyphs = input.glyphs;
    match &input.state {
        OptionRowState::Available { checked } => {
            if input.is_cursor {
                // A checked row keeps its check under the cursor — the
                // highlight says "active", not "press to activate".
                let glyph = if *checked {
                    glyphs.success
                } else {
                    glyphs.selected_pointer
                };
                OptionRowPresentation {
                    glyph: glyph.to_string(),
                    label: input.label.to_string(),
                }
            } else {
                let glyph = if *checked {
                    c.green(glyphs.success)
                } else {
                    unfocused_glyph(input)
                };
                let label = if input.accent == Some(OptionAccent::Warning) {
                    c.yellow(input.label)
                } else {
                    input.label.to_string()
                };
                OptionRowPresentation { glyph, label }
            }
        }
        OptionRowState::Completed => {
            let glyph = if input.is_cursor {
                c.dim(glyphs.pointer)
            } else {
                c.green(glyphs.success)
            };
            OptionRowPresentation {
                glyph,
                label: c.dim(input.label),
            }
        }
        OptionRowState::Disabled {
            reason,
            reason_tone,
        } => {
            let glyph = if input.is_cursor {
                c.dim(glyphs.pointer)
            } else {
                unfocused_glyph(input)
            };
            let label = disabled_label(input.label, reason.as_deref(), *reason_tone, c, glyphs);
            OptionRowPresentation { glyph, label }
        }
        OptionRowState::Locked { reason } => OptionRowPresentation {
            glyph: c.dim(&c.green(glyphs.success)),
            label: c.dim(&format!(
                "{}{}",
                input.label,
                parenthetical(reason.as_deref())
            )),
        },
    }
}

/// Paints a row with the shared leading cell and optional cursor highlight.
pub fn render_cursor_row(
    text: &str,
    selected: bool,
    colors: &dyn PromptColors,
    accent: Option<OptionAccent>,
) -> String {
    if !selected {
        return format!(" {text}");
    }
    let painted = format!(" {text}");
    if accent == Some(OptionAccent::Warning) {
        colors.yellow(&painted)
    } else {
        colors.bold(&painted)
    }
}

/// Prefixes a continuation line so its text starts in the option label column.
pub fn render_option_row_continuation(text: &str) -> String {
    format!("   {text}")
}

/// Paints one option row as `glyph label · hint`. The glyph reflects state
/// with hover taking precedence for focusable rows: available rows use the
/// active pointer, completed and disabled rows use an inert pointer, and
/// locked rows retain their mandatory-selection check. The hint rides the
/// same dot-aligned column for every row, whether it is persistent or
/// cursor-only.
pub fn render_option_row(input: OptionRowInput<'_>) -> String {
    let c = input.colors;
    let glyphs = input.glyphs;
    let presentation = option_row_presentation(&input);
    let selected = input.is_cursor && matches!(input.state, OptionRowState::Available { .. });

    let mut hint_text = input.hint;
    if input.is_cursor && input.focus_hint.is_some() {
        hint_text = input.focus_hint;
    }
    let hint = match hint_text {
        Some(text) => {
            let separator_width = (input.hint_padding.unwrap_or(0) + 1).max(0) as usize;
            c.dim(&format!(
                "{}{} {text}",
                " ".repeat(separator_width),
                glyphs.dot
            ))
        }
        None => String::new(),
    };
    let content = format!("{} {}", presentation.glyph, presentation.label);
    let row = render_cursor_row(&content, selected, c, input.accent);
    format!("{row}{hint}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::colors::PromptColors;

    // eve's `option-row.test.ts` fixture is a bare `RowColors` object that
    // never defines `bold` (the field is optional there); `renderCursorRow`
    // falls back to the identity function when it is absent. adam's
    // `PromptColors` has no optional methods, so this double reproduces that
    // fallback explicitly by making `bold` the identity, matching every
    // expected string in this module's ported tests (none of them contain a
    // `<b>` tag). `crate::cli::prompt_ui`'s own tests use a *different*
    // double that does wrap `bold`, matching eve's `prompt-ui.test.ts`
    // fixture, which does supply one.
    struct TaggedColors;

    macro_rules! tag {
        ($name:ident, $open:literal) => {
            fn $name(&self, text: &str) -> String {
                format!("<{}>{text}</{}>", $open, $open)
            }
        };
    }

    impl PromptColors for TaggedColors {
        tag!(dim, "dim");
        fn bold(&self, text: &str) -> String {
            text.to_string()
        }
        tag!(red, "red");
        tag!(green, "green");
        tag!(yellow, "yellow");
        tag!(blue, "blue");
        tag!(cyan, "cyan");
        tag!(gray, "gray");
        tag!(inverse, "inverse");
        tag!(hidden, "hidden");
        tag!(strikethrough, "strike");
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "test-only positional mirror of OptionRowInput's fields, used by dozens of assertions below; wrapping it in another struct would just move the noise"
    )]
    fn row(
        label: &str,
        state: OptionRowState,
        is_cursor: bool,
        hint: Option<&str>,
        focus_hint: Option<&str>,
        placeholder: bool,
        hint_padding: Option<i64>,
        accent: Option<OptionAccent>,
    ) -> String {
        render_option_row(OptionRowInput {
            colors: &TaggedColors,
            glyphs: UNICODE_ROW_GLYPHS,
            label,
            hint,
            focus_hint,
            is_cursor,
            state,
            placeholder,
            hint_padding,
            accent,
        })
    }

    fn available(checked: bool) -> OptionRowState {
        OptionRowState::Available { checked }
    }

    #[test]
    fn owns_continuation_indentation_at_the_option_label_column() {
        let option = row(
            "Option",
            available(false),
            false,
            None,
            None,
            false,
            None,
            None,
        );
        let continuation = render_option_row_continuation("Hint");
        assert_eq!(continuation, "   Hint");
        assert_eq!(continuation.find("Hint"), option.find("Option"));
    }

    #[test]
    fn highlights_the_cursor_row_in_inverse_blue_and_keeps_its_hint_outside() {
        assert_eq!(
            row(
                "Yes",
                available(false),
                true,
                Some("Create a project"),
                None,
                false,
                None,
                None
            ),
            " \u{203a} Yes<dim> \u{b7} Create a project</dim>"
        );
    }

    #[test]
    fn keeps_the_hint_column_fixed_when_selection_adds_trailing_padding() {
        fn visible(text: &str) -> String {
            let mut out = String::new();
            let mut in_tag = false;
            for ch in text.chars() {
                match ch {
                    '<' => in_tag = true,
                    '>' => in_tag = false,
                    _ if !in_tag => out.push(ch),
                    _ => {}
                }
            }
            out
        }
        let unselected = visible(&row(
            "Slack",
            available(false),
            false,
            Some("persistent"),
            None,
            false,
            None,
            None,
        ));
        let selected = visible(&row(
            "Slack",
            available(false),
            true,
            Some("persistent"),
            None,
            false,
            None,
            None,
        ));
        // Character position, not byte offset: the selected row's pointer glyph ("\u{203a}") is
        // multiple UTF-8 bytes wide but a single display column, same as the unselected row's
        // one-byte space — `str::find` compares byte offsets and would see a difference neither
        // a terminal nor eve's UTF-16-code-unit `indexOf` this test ports would.
        assert_eq!(
            selected.chars().position(|c| c == '\u{b7}'),
            unselected.chars().position(|c| c == '\u{b7}')
        );
    }

    #[test]
    fn an_un_hovered_available_row_is_a_blank_glyph_and_a_plain_label() {
        assert_eq!(
            row("No", available(false), false, None, None, false, None, None),
            "   No"
        );
    }

    #[test]
    fn a_warning_accent_stays_yellow_under_the_cursor_highlight() {
        assert_eq!(
            row(
                "Configure provider",
                available(false),
                false,
                None,
                None,
                false,
                None,
                Some(OptionAccent::Warning)
            ),
            "   <yellow>Configure provider</yellow>"
        );
        assert_eq!(
            row(
                "Configure provider",
                available(false),
                true,
                None,
                None,
                false,
                None,
                Some(OptionAccent::Warning)
            ),
            "<yellow> \u{203a} Configure provider</yellow>"
        );
    }

    #[test]
    fn an_un_hovered_available_row_shows_the_placeholder_dot_when_asked() {
        assert_eq!(
            row(
                "Slack",
                available(false),
                false,
                None,
                None,
                true,
                None,
                None
            ),
            " <dim> </dim> Slack"
        );
    }

    #[test]
    fn a_checked_row_off_the_cursor_shows_a_green_check_single_column_no_checkbox() {
        assert_eq!(
            row(
                "Slack",
                available(true),
                false,
                None,
                None,
                false,
                None,
                None
            ),
            " <green>\u{2713}</green> Slack"
        );
    }

    #[test]
    fn hovering_a_checked_row_keeps_its_check_inside_the_highlight() {
        assert_eq!(
            row(
                "Web Chat",
                available(true),
                true,
                None,
                None,
                false,
                None,
                None
            ),
            " \u{2713} Web Chat"
        );
    }

    #[test]
    fn a_completed_row_under_the_cursor_reads_as_inert_a_dim_pointer_and_dim_label() {
        assert_eq!(
            row(
                "Web Chat",
                OptionRowState::Completed,
                true,
                None,
                Some("Already installed"),
                false,
                None,
                None
            ),
            " <dim>\u{203a}</dim> <dim>Web Chat</dim><dim> \u{b7} Already installed</dim>"
        );
    }

    #[test]
    fn a_completed_row_off_the_cursor_keeps_its_green_check() {
        assert_eq!(
            row(
                "Web Chat",
                OptionRowState::Completed,
                false,
                None,
                None,
                false,
                None,
                None
            ),
            " <green>\u{2713}</green> <dim>Web Chat</dim>"
        );
    }

    #[test]
    fn a_locked_row_uses_a_dimmed_check_and_reason() {
        assert_eq!(
            row(
                "Terminal UI",
                OptionRowState::Locked {
                    reason: Some("always available".to_string())
                },
                false,
                None,
                None,
                false,
                None,
                None
            ),
            " <dim><green>\u{2713}</green></dim> <dim>Terminal UI (always available)</dim>"
        );
    }

    #[test]
    fn disabled_rows_dim_the_label_and_reason_no_strikethrough() {
        assert_eq!(
            row(
                "Slack",
                OptionRowState::Disabled {
                    reason: Some("needs a Vercel project".to_string()),
                    reason_tone: None
                },
                false,
                None,
                None,
                false,
                None,
                None
            ),
            "   <dim>Slack (needs a Vercel project)</dim>"
        );
    }

    #[test]
    fn an_un_hovered_disabled_menu_row_keeps_the_placeholder_glyph() {
        assert_eq!(
            row(
                "Slack",
                OptionRowState::Disabled {
                    reason: Some("needs a Vercel project".to_string()),
                    reason_tone: None
                },
                false,
                None,
                None,
                true,
                None,
                None
            ),
            " <dim> </dim> <dim>Slack (needs a Vercel project)</dim>"
        );
    }

    #[test]
    fn a_disabled_row_under_the_cursor_reads_as_inert_a_dim_pointer_not_the_placeholder() {
        assert_eq!(
            row(
                "Waiting",
                OptionRowState::Disabled {
                    reason: None,
                    reason_tone: None
                },
                true,
                None,
                None,
                true,
                None,
                None
            ),
            " <dim>\u{203a}</dim> <dim>Waiting</dim>"
        );
    }

    #[test]
    fn warning_toned_disabled_rows_keep_the_label_dim_and_show_a_yellow_alert_annotation() {
        assert_eq!(
            row(
                "Slack",
                OptionRowState::Disabled {
                    reason: Some("Requires Vercel account, see /model".to_string()),
                    reason_tone: Some(OptionAccent::Warning)
                },
                false,
                None,
                None,
                false,
                None,
                None
            ),
            "   <dim>Slack</dim><yellow> \u{26a0} Requires Vercel account, see /model</yellow>"
        );
    }

    #[test]
    fn a_hint_tab_aligns_behind_a_padded_label_column() {
        assert_eq!(
            row(
                "Slack",
                available(false),
                false,
                Some("creates a slackbot"),
                None,
                true,
                Some(6),
                None
            ),
            " <dim> </dim> Slack<dim>       \u{b7} creates a slackbot</dim>"
        );
    }

    #[test]
    fn a_persistent_hint_shows_on_any_row_a_focus_hint_only_under_the_cursor() {
        assert_eq!(
            row(
                "Slack",
                available(false),
                false,
                Some("persistent"),
                None,
                false,
                None,
                None
            ),
            "   Slack<dim> \u{b7} persistent</dim>"
        );
        assert_eq!(
            row(
                "Slack",
                available(false),
                false,
                None,
                Some("only on hover"),
                false,
                None,
                None
            ),
            "   Slack"
        );
        assert_eq!(
            row(
                "Slack",
                available(false),
                true,
                None,
                Some("only on hover"),
                false,
                None,
                None
            ),
            " \u{203a} Slack<dim> \u{b7} only on hover</dim>"
        );
    }

    #[test]
    #[should_panic(expected = "cannot combine disabled, completed, or locked states")]
    fn rejects_contradictory_semantic_option_states_at_the_rendering_boundary() {
        let option = PromptOption {
            disabled: true,
            completed: true,
            locked: true,
            ..PromptOption::new("x", "X")
        };
        resolve_option_row_state(&option, false);
    }
}
