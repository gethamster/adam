//! Port of eve's `setup/cli/option-row.ts`: the one option-row painter shared by every picker.
//!
//! eve shares this module between its plain CLI prompts and the dev TUI's flow panel. adam's
//! plain-CLI copy lives in `adam-setup` (`cli/option_row.rs`, ANSI strings); `adam-tui` may not
//! depend on `adam-setup`, so this is the TUI's copy, composing `ratatui` [`Span`]s from the
//! [`Theme`] instead of ANSI strings. The layout and state logic are eve's line for line.
//!
//! One glyph column encodes the row's state and the icon changes on hover — the cursor never
//! occupies its own column.

use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};

use crate::setup_panel::{OptionAccent, SetupPanelOption};
use crate::theme::Theme;

/// The glyphs the row painter draws (eve's `RowGlyphs`); the TUI passes theme-derived values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

/// eve's `OptionRowState`: one resolved render state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OptionRowState {
    /// Selectable.
    Available {
        /// Whether the row is marked.
        checked: bool,
    },
    /// Completed work: focusable, not selectable.
    Completed,
    /// Unavailable.
    Disabled {
        /// Why.
        reason: Option<String>,
        /// `Warning` renders the reason as a yellow alert.
        reason_tone: Option<OptionAccent>,
    },
    /// Mandatory and always selected.
    Locked {
        /// Why.
        reason: Option<String>,
    },
}

/// eve's `resolveOptionRowState`: resolves legacy option flags into one render state.
///
/// # Panics
///
/// Panics when more than one of `disabled`, `completed`, `locked` is set — eve throws for the
/// same contradiction.
#[must_use]
pub fn resolve_option_row_state(option: &SetupPanelOption, checked: bool) -> OptionRowState {
    let count = u8::from(option.disabled) + u8::from(option.completed) + u8::from(option.locked);
    assert!(
        count <= 1,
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

/// Inputs to [`render_option_row`] (eve's `OptionRowInput`).
pub struct OptionRowInput<'a> {
    /// Colors come from the theme.
    pub theme: &'a Theme,
    /// The glyph set.
    pub glyphs: RowGlyphs,
    /// The label.
    pub label: &'a str,
    /// Inline annotation shown whenever the row is in view (already styled spans; dimmed here).
    pub hint: Option<Vec<Span<'static>>>,
    /// Inline annotation shown only while the cursor is on this row.
    pub focus_hint: Option<Vec<Span<'static>>>,
    /// Whether the cursor rests here.
    pub is_cursor: bool,
    /// The resolved state.
    pub state: OptionRowState,
    /// Whether an un-hovered, selectable row draws the placeholder glyph.
    pub placeholder: bool,
    /// Spaces inserted before the hint's dot so hints tab-align to a shared column.
    pub hint_padding: usize,
    /// Accent for an available row.
    pub accent: Option<OptionAccent>,
}

/// Applies `style` to `span` unless the span opted out of it with a matching `sub_modifier`
/// (eve's `solidWithinDim`: restores normal intensity for a span nested inside a dim hint).
#[must_use]
pub fn wrap_span(span: Span<'static>, style: Style) -> Span<'static> {
    let mut add = style.add_modifier;
    add.remove(span.style.sub_modifier);
    let mut patched = span.style;
    patched.add_modifier.insert(add);
    if patched.fg.is_none() {
        patched.fg = style.fg;
    }
    if patched.bg.is_none() {
        patched.bg = style.bg;
    }
    Span::styled(span.content, patched)
}

/// Applies `style` to every span (eve wrapping an already-colored string in another color).
#[must_use]
pub fn wrap_spans(spans: Vec<Span<'static>>, style: Style) -> Vec<Span<'static>> {
    spans
        .into_iter()
        .map(|span| wrap_span(span, style))
        .collect()
}

/// Marks `span` as rendered at normal intensity inside a dim wrapper.
#[must_use]
pub fn solid(span: Span<'static>) -> Span<'static> {
    let mut style = span.style;
    style.sub_modifier.insert(Modifier::DIM);
    Span::styled(span.content, style)
}

fn unfocused_glyph(input: &OptionRowInput<'_>) -> Span<'static> {
    if input.placeholder {
        input.theme.dim(input.glyphs.placeholder)
    } else {
        Span::raw(" ")
    }
}

fn parenthetical(reason: Option<&str>) -> String {
    reason
        .map(|reason| format!(" ({reason})"))
        .unwrap_or_default()
}

fn disabled_label(
    label: &str,
    reason: Option<&str>,
    reason_tone: Option<OptionAccent>,
    theme: &Theme,
    glyphs: RowGlyphs,
) -> Vec<Span<'static>> {
    if reason_tone == Some(OptionAccent::Warning) {
        let warning = reason
            .map(|reason| format!(" {} {reason}", glyphs.warning))
            .unwrap_or_default();
        return vec![theme.dim(label), theme.yellow(warning)];
    }
    vec![theme.dim(format!("{label}{}", parenthetical(reason)))]
}

fn presentation(input: &OptionRowInput<'_>) -> (Span<'static>, Vec<Span<'static>>) {
    let theme = input.theme;
    let glyphs = input.glyphs;
    match &input.state {
        OptionRowState::Available { checked } => {
            if input.is_cursor {
                // A checked row keeps its check under the cursor — the highlight says "active",
                // not "press to activate".
                let glyph = if *checked {
                    glyphs.success
                } else {
                    glyphs.selected_pointer
                };
                (Span::raw(glyph), vec![Span::raw(input.label.to_string())])
            } else {
                let glyph = if *checked {
                    theme.green(glyphs.success)
                } else {
                    unfocused_glyph(input)
                };
                let label = if input.accent == Some(OptionAccent::Warning) {
                    theme.yellow(input.label)
                } else {
                    Span::raw(input.label.to_string())
                };
                (glyph, vec![label])
            }
        }
        OptionRowState::Completed => {
            let glyph = if input.is_cursor {
                theme.dim(glyphs.pointer)
            } else {
                theme.green(glyphs.success)
            };
            (glyph, vec![theme.dim(input.label)])
        }
        OptionRowState::Disabled {
            reason,
            reason_tone,
        } => {
            let glyph = if input.is_cursor {
                theme.dim(glyphs.pointer)
            } else {
                unfocused_glyph(input)
            };
            (
                glyph,
                disabled_label(input.label, reason.as_deref(), *reason_tone, theme, glyphs),
            )
        }
        OptionRowState::Locked { reason } => (
            wrap_span(theme.green(glyphs.success), theme.colors.dim),
            vec![theme.dim(format!(
                "{}{}",
                input.label,
                parenthetical(reason.as_deref())
            ))],
        ),
    }
}

/// Merges adjacent spans that share a style (one SGR run, as eve's single wrapper call emits).
fn merge_runs(spans: Vec<Span<'static>>) -> Vec<Span<'static>> {
    let mut merged: Vec<Span<'static>> = Vec::with_capacity(spans.len());
    for span in spans {
        if let Some(last) = merged.last_mut()
            && last.style == span.style
        {
            let mut text = last.content.to_string();
            text.push_str(&span.content);
            *last = Span::styled(text, span.style);
            continue;
        }
        merged.push(span);
    }
    merged
}

/// eve's `renderCursorRow`: paints a row with the shared leading cell and optional cursor
/// highlight.
#[must_use]
pub fn render_cursor_row(
    content: Vec<Span<'static>>,
    selected: bool,
    theme: &Theme,
    accent: Option<OptionAccent>,
) -> Vec<Span<'static>> {
    let mut spans = vec![Span::raw(" ")];
    spans.extend(content);
    if !selected {
        return spans;
    }
    let style = if accent == Some(OptionAccent::Warning) {
        theme.colors.yellow
    } else {
        theme.colors.bold
    };
    merge_runs(wrap_spans(spans, style))
}

/// eve's `renderOptionRowContinuation`: prefixes a continuation line so its text starts in the
/// option label column.
#[must_use]
pub fn render_option_row_continuation(text: &str) -> String {
    format!("   {text}")
}

/// eve's `renderOptionRow`: paints one option row as `glyph label · hint`.
#[must_use]
pub fn render_option_row(input: OptionRowInput<'_>) -> Line<'static> {
    let theme = input.theme;
    let (glyph, label) = presentation(&input);
    let selected = input.is_cursor && matches!(input.state, OptionRowState::Available { .. });

    let hint_text = if input.is_cursor && input.focus_hint.is_some() {
        input.focus_hint.clone()
    } else {
        input.hint.clone()
    };
    let mut hint: Vec<Span<'static>> = Vec::new();
    if let Some(text) = hint_text {
        let separator = " ".repeat(input.hint_padding + 1);
        hint.push(theme.dim(format!("{separator}{} ", input.glyphs.dot)));
        hint.extend(wrap_spans(text, theme.colors.dim));
    }
    let mut content = vec![glyph, Span::raw(" ")];
    content.extend(label);
    let mut row = render_cursor_row(content, selected, theme, input.accent);
    row.extend(merge_runs(hint));
    Line::from(row)
}
