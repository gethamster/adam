//! The shared prompt renderer (eve `setup/cli/prompt-ui.ts`).
//!
//! Everything here is pure formatting: rails, bullets, corners, the
//! single-select / multi-select / searchable-select bodies, and the
//! opener/outro/cancellation banners. [`crate::prompter::plain::PlainPrompter`]
//! is the only caller that owns a live terminal; this module never touches
//! I/O.
//!
//! eve's `PromptColors.white` has no adam equivalent in
//! [`crate::cli::colors::PromptColors`] (adam's palette omits a dedicated
//! white, since the "initial/active" rail is meant to read as the terminal's
//! own default foreground). Every `white(...)` call in the eve source is
//! ported as [`PromptColors::reset`], which is the identity passthrough for
//! that same "no tint yet" rail state.

use crate::cli::colors::PromptColors;
use crate::cli::option_row::{
    OptionRowInput, UNICODE_ROW_GLYPHS, render_cursor_row, render_option_row,
    render_option_row_continuation, resolve_option_row_state,
};
use crate::prompter::{PlannerNavigation, PromptOption};

/// Terminal lifecycle state accepted by the shared prompt renderer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PromptState {
    Initial,
    Active,
    Submit,
    Cancel,
    Error,
}

/// Vertical rail glyph used by the onboarding-style terminal UI.
pub const RAIL: &str = "\u{2502}";
/// Closing corner glyph used by the onboarding-style terminal UI.
pub const CORNER: &str = "\u{2514}";

const BULLET_OPEN: &str = "\u{25b3}";
const BULLET_FILLED: &str = "\u{25b2}";

/// Which end of the leading rail a prompt renders (eve's `leadingRail?: "white" | "green"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LeadingRail {
    #[default]
    Reset,
    Green,
}

fn leading_rail(state: LeadingRail, colors: &dyn PromptColors) -> String {
    match state {
        LeadingRail::Green => colors.green(RAIL),
        LeadingRail::Reset => colors.reset(RAIL),
    }
}

/// Renders the lifecycle marker shown at the prompt header.
pub fn bullet_for(state: PromptState, colors: &dyn PromptColors) -> String {
    match state {
        PromptState::Initial | PromptState::Active => colors.green(BULLET_OPEN),
        PromptState::Submit => colors.green(BULLET_FILLED),
        PromptState::Cancel => colors.gray(BULLET_FILLED),
        PromptState::Error => colors.red(BULLET_FILLED),
    }
}

/// Renders a rail with color determined by the prompt lifecycle state.
pub fn rail_for(state: PromptState, colors: &dyn PromptColors) -> String {
    match state {
        PromptState::Initial | PromptState::Active => colors.reset(RAIL),
        PromptState::Submit => colors.green(RAIL),
        PromptState::Cancel => colors.gray(RAIL),
        PromptState::Error => colors.red(RAIL),
    }
}

/// Renders a closing corner with color determined by the prompt lifecycle state.
pub fn corner_for(state: PromptState, colors: &dyn PromptColors) -> String {
    match state {
        PromptState::Initial | PromptState::Active => colors.reset(CORNER),
        PromptState::Submit => colors.green(CORNER),
        PromptState::Cancel => colors.gray(CORNER),
        PromptState::Error => colors.red(CORNER),
    }
}

/// Formats the rail-and-title header common to onboarding prompts.
pub fn format_prompt_header(
    state: PromptState,
    message: &str,
    colors: &dyn PromptColors,
    leading: LeadingRail,
) -> String {
    format!(
        "{}\n{}  {message}\n",
        leading_rail(leading, colors),
        bullet_for(state, colors)
    )
}

/// Renders a resolved prompt as one line: the question dimmed and moved to
/// the front as a label, followed by the chosen answer. Replaces the
/// two-line "bullet + question" then "rail + answer" submit layout so
/// completed steps read compactly while keeping the bullet and leading rail
/// that anchor the step in the vertical chain. `answer` is expected to
/// already carry its own styling; the empty case drops the trailing space.
pub fn format_prompt_submission(
    state: PromptState,
    message: &str,
    answer: &str,
    colors: &dyn PromptColors,
    leading: LeadingRail,
) -> String {
    let tail = if answer.is_empty() {
        String::new()
    } else {
        format!(" {answer}")
    };
    format!(
        "{}\n{}  {}{tail}",
        leading_rail(leading, colors),
        bullet_for(state, colors),
        colors.dim(message)
    )
}

/// Formats the banner that opens an onboarding-style interaction.
pub fn format_prompt_opener(title: &str, subtitle: &str, colors: &dyn PromptColors) -> String {
    let logo = colors.bold(&colors.reset("\u{25b2}"));
    format!(
        "\n{logo}   {}\n    {}\n{}\n",
        colors.bold(title),
        colors.dim(subtitle),
        colors.reset(RAIL)
    )
}

/// Formats the successful closing message for an onboarding-style interaction.
pub fn format_prompt_outro(message: &str, colors: &dyn PromptColors) -> String {
    let indented = message.replace('\n', "\n   ");
    format!(
        "{}\n{}  {indented}\n",
        colors.green(RAIL),
        colors.green("\u{25cf}")
    )
}

/// Formats the cancellation closing message for an onboarding-style interaction.
pub fn format_prompt_cancellation(message: &str, colors: &dyn PromptColors) -> String {
    let indented = message.replace('\n', "\n   ");
    format!(
        "{}\n{}  {}\n",
        colors.red(RAIL),
        colors.red("\u{25cf}"),
        colors.red(&indented)
    )
}

/// Word-wraps `line` to `width` visible columns; `None` disables wrapping
/// (eve passes `output: undefined`, which leaves `wrapTextWithPrefix` a
/// no-op). Ported minimally: adam has no terminal-width-aware `Writable`
/// abstraction at this layer, so wrapping is available for callers that know
/// their column budget (e.g. [`crate::cli::rail_log`]) and skipped otherwise.
fn wrap_text_with_prefix(line: &str, prefix: &str, width: Option<usize>) -> String {
    let Some(width) = width else {
        return format!("{prefix}{line}");
    };
    let prefix_width = unicode_width::UnicodeWidthStr::width(prefix);
    let budget = width.saturating_sub(prefix_width).max(1);
    let mut rows = Vec::new();
    let mut current = String::new();
    let mut current_width = 0usize;
    for word in line.split(' ') {
        let word_width = unicode_width::UnicodeWidthStr::width(word);
        let candidate_width = if current.is_empty() {
            word_width
        } else {
            current_width + 1 + word_width
        };
        if !current.is_empty() && candidate_width > budget {
            rows.push(std::mem::take(&mut current));
            current_width = 0;
        }
        if !current.is_empty() {
            current.push(' ');
            current_width += 1;
        }
        current.push_str(word);
        current_width += word_width;
    }
    rows.push(current);
    rows.iter()
        .map(|row| format!("{prefix}{row}"))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Formats receipt text under the successful rail and wraps it to the active
/// terminal width when one is known.
pub fn format_rail_line(text: &str, colors: &dyn PromptColors, width: Option<usize>) -> String {
    if text.is_empty() {
        return format!("{}\n", colors.green(RAIL));
    }
    let prefix = format!("{}  ", colors.green(RAIL));
    let body = text
        .split('\n')
        .map(|line| {
            if line.is_empty() {
                colors.green(RAIL)
            } else {
                wrap_text_with_prefix(line, &prefix, width)
            }
        })
        .collect::<Vec<_>>()
        .join("\n");
    format!("{body}\n")
}

/// Widest label among the options, for tab-aligning the inline hint column.
fn label_column_width(options: &[PromptOption]) -> i64 {
    options
        .iter()
        .map(|option| option.label.chars().count() as i64)
        .max()
        .unwrap_or(0)
}

/// Maps a [`PromptOption`] onto the shared single-column row painter.
fn option_row(
    option: &PromptOption,
    colors: &dyn PromptColors,
    is_cursor: bool,
    is_checked: bool,
    placeholder: bool,
    hint_padding: i64,
) -> String {
    render_option_row(OptionRowInput {
        colors,
        glyphs: UNICODE_ROW_GLYPHS,
        label: &option.label,
        hint: option.hint.as_deref(),
        focus_hint: option.focus_hint.as_deref(),
        accent: option.accent,
        is_cursor,
        state: resolve_option_row_state(option, is_checked),
        placeholder,
        hint_padding: Some(hint_padding),
    })
}

/// The dimmed description line shown beneath the cursor row, when it has one.
fn description_line(
    option: &PromptOption,
    is_cursor: bool,
    rail: &str,
    colors: &dyn PromptColors,
) -> String {
    if is_cursor
        && !option.disabled
        && let Some(description) = &option.description
    {
        return format!(
            "\n{rail}  {}",
            render_option_row_continuation(&colors.dim(description))
        );
    }
    String::new()
}

/// Appends a status note to the corner glyph, mirroring how errors trail the corner.
fn corner_with_note(corner: &str, note: Option<&str>) -> String {
    match note {
        Some(note) => format!("{corner}  {note}"),
        None => corner.to_string(),
    }
}

/// Inputs to [`render_select_prompt`].
pub struct SelectPromptInput<'a> {
    pub colors: &'a dyn PromptColors,
    pub cursor: usize,
    /// Status note tucked onto the corner line while active (e.g. a quit hint).
    pub footer_note: Option<&'a str>,
    pub leading_rail: LeadingRail,
    pub message: &'a str,
    pub options: &'a [PromptOption],
    pub state: PromptState,
}

/// Renders the shared single-select interaction used by channel setup
/// (eve `renderSelectPrompt`).
pub fn render_select_prompt(input: SelectPromptInput<'_>) -> String {
    let rail = rail_for(input.state, input.colors);
    let head = format_prompt_header(input.state, input.message, input.colors, input.leading_rail);
    let row = input.options.get(input.cursor);

    match input.state {
        PromptState::Submit => {
            let answer = row.map(|row| row.label.as_str()).unwrap_or("");
            format_prompt_submission(
                input.state,
                input.message,
                answer,
                input.colors,
                input.leading_rail,
            )
        }
        PromptState::Cancel => {
            let label = row
                .map(|row| input.colors.strikethrough(&input.colors.dim(&row.label)))
                .unwrap_or_default();
            format!("{head}{rail}  {label}\n{rail}")
        }
        PromptState::Initial | PromptState::Active | PromptState::Error => {
            let width = label_column_width(input.options);
            let rows = input
                .options
                .iter()
                .enumerate()
                .map(|(index, option)| {
                    let is_cursor = index == input.cursor;
                    let row = option_row(
                        option,
                        input.colors,
                        is_cursor,
                        false,
                        false,
                        width - option.label.chars().count() as i64,
                    );
                    format!(
                        "{row}{}",
                        description_line(option, is_cursor, &rail, input.colors)
                    )
                })
                .collect::<Vec<_>>()
                .join(&format!("\n{rail}  "));
            let corner =
                corner_with_note(&corner_for(input.state, input.colors), input.footer_note);
            format!("{head}{rail}  {rows}\n{corner}\n")
        }
    }
}

/// Renders the virtual Submit row that closes every multi-select list. It
/// has no checkbox — its bold label sits in the checkbox column, trails a
/// green check, and uses the shared cursor highlight; enter confirms the
/// checklist only from here. The label reads "Skip" while an optional
/// checklist has nothing picked (the caller computes that), so an empty
/// confirm is honest about what it does. Callers put a blank rail line
/// above it to set it apart from the options.
pub fn render_submit_row(
    is_cursor: bool,
    colors: &dyn PromptColors,
    label: Option<&str>,
) -> String {
    let label = label.unwrap_or("Submit");
    let bold = colors.bold(label);
    let content = if is_cursor {
        format!("{} {bold}", UNICODE_ROW_GLYPHS.selected_pointer)
    } else {
        format!("  {}", colors.dim(&bold))
    };
    let row = render_cursor_row(&content, is_cursor, colors, None);
    format!("{row} {}", colors.green(UNICODE_ROW_GLYPHS.success))
}

/// Inputs to [`render_multiselect_prompt`].
pub struct MultiselectPromptInput<'a> {
    pub colors: &'a dyn PromptColors,
    pub cursor: usize,
    pub error: Option<&'a str>,
    /// Status note tucked onto the corner line while active (e.g. a quit hint).
    pub footer_note: Option<&'a str>,
    pub leading_rail: LeadingRail,
    pub message: &'a str,
    pub options: &'a [PromptOption],
    pub selected_values: &'a [String],
    pub state: PromptState,
    /// Submit-row label, e.g. "Skip" while an optional checklist is empty.
    pub submit_label: Option<&'a str>,
}

fn render_multiselect_rows(
    colors: &dyn PromptColors,
    cursor: usize,
    options: &[PromptOption],
    rail: &str,
    selected_values: &[String],
    submit_label: Option<&str>,
) -> String {
    let selected_set: std::collections::HashSet<&str> =
        selected_values.iter().map(String::as_str).collect();
    let width = label_column_width(options);
    let rows = options
        .iter()
        .enumerate()
        .map(|(index, option)| {
            let is_cursor = index == cursor;
            let row = option_row(
                option,
                colors,
                is_cursor,
                selected_set.contains(option.value.as_str()),
                true,
                width - option.label.chars().count() as i64,
            );
            format!("{row}{}", description_line(option, is_cursor, rail, colors))
        })
        .collect::<Vec<_>>()
        .join(&format!("\n{rail}  "));
    let submit = render_submit_row(cursor == options.len(), colors, submit_label);
    format!("{rows}\n{rail}\n{rail}  {submit}")
}

/// Renders the shared multi-select interaction used when adding channels
/// (eve `renderMultiselectPrompt`).
pub fn render_multiselect_prompt(input: MultiselectPromptInput<'_>) -> String {
    let rail = rail_for(input.state, input.colors);
    let head = format_prompt_header(input.state, input.message, input.colors, input.leading_rail);
    let selected_set: std::collections::HashSet<&str> =
        input.selected_values.iter().map(String::as_str).collect();
    // No key legend: the Submit row carries the confirm affordance. Only a
    // list with nothing left to pick explains itself.
    let empty_notice = if input.options.iter().any(|option| !option.disabled) {
        String::new()
    } else {
        format!(
            "\n{rail}\n{rail}  {}",
            input.colors.dim("(no channels available to add)")
        )
    };

    match input.state {
        PromptState::Submit => {
            let answer = if selected_set.is_empty() {
                input.colors.dim("(none selected)")
            } else {
                input
                    .options
                    .iter()
                    .filter(|option| selected_set.contains(option.value.as_str()))
                    .map(|option| option.label.clone())
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            format_prompt_submission(
                input.state,
                input.message,
                &answer,
                input.colors,
                input.leading_rail,
            )
        }
        PromptState::Cancel => {
            format!(
                "{head}{rail}  {}\n{rail}",
                input.colors.strikethrough(&input.colors.dim("cancelled"))
            )
        }
        PromptState::Error => {
            let rows = render_multiselect_rows(
                input.colors,
                input.cursor,
                input.options,
                &rail,
                input.selected_values,
                input.submit_label,
            );
            format!(
                "{}\n{rail}  {rows}{empty_notice}\n{}  {}\n",
                head.trim_end(),
                corner_for(input.state, input.colors),
                input.colors.red(input.error.unwrap_or(""))
            )
        }
        PromptState::Initial | PromptState::Active => {
            let rows = render_multiselect_rows(
                input.colors,
                input.cursor,
                input.options,
                &rail,
                input.selected_values,
                input.submit_label,
            );
            let corner =
                corner_with_note(&corner_for(input.state, input.colors), input.footer_note);
            format!("{head}{rail}  {rows}{empty_notice}\n{corner}\n")
        }
    }
}

/// Default number of option rows shown at once by the searchable picker.
const SEARCHABLE_VIEW_SIZE: usize = 8;

/// Mode-aware help line for the searchable picker, listing only relevant
/// keys. A multi-select keeps just the filter hint — its Submit row already
/// carries the confirm affordance.
fn searchable_help_line(rail: &str, colors: &dyn PromptColors, multiple: bool) -> String {
    let mut parts = vec![(colors.cyan("type"), " to filter")];
    if !multiple {
        parts.push((colors.cyan("enter"), " to select"));
    }
    let body = parts
        .into_iter()
        .map(|(key, label)| format!("{key}{}", colors.dim(label)))
        .collect::<Vec<_>>()
        .join(&colors.dim(" \u{b7} "));
    format!("\n{rail}  {}{body}{}", colors.dim("("), colors.dim(")"))
}

/// Inputs to [`render_searchable_select`]. Single-select marks the
/// highlighted row with the cursor arrow and submits it on enter;
/// multi-select adds the checkbox column, toggles rows with space or enter,
/// and confirms from the pinned Submit row (cursor index `options.len()`).
/// `options` is the already-filtered visible list (with `cursor` indexing
/// it); `submit_display` is the precomputed answer shown once a choice is made.
pub struct SearchableSelectInput<'a> {
    pub colors: &'a dyn PromptColors,
    pub state: PromptState,
    pub leading_rail: LeadingRail,
    pub message: &'a str,
    pub multiple: bool,
    pub filter: &'a str,
    pub placeholder: Option<&'a str>,
    pub options: &'a [PromptOption],
    pub cursor: usize,
    pub selected_values: &'a [String],
    pub submit_display: &'a str,
    pub footer_note: Option<&'a str>,
    pub error: Option<&'a str>,
    pub view_size: Option<usize>,
    /// Submit-row label, e.g. "Skip" while an optional checklist is empty.
    pub submit_label: Option<&'a str>,
}

/// Renders the type-ahead select interaction (eve `renderSearchableSelect`):
/// a filter line, a scrolling window of options, and a mode-aware help line.
pub fn render_searchable_select(input: SearchableSelectInput<'_>) -> String {
    let colors = input.colors;
    let rail = rail_for(input.state, colors);
    let head = format_prompt_header(input.state, input.message, colors, input.leading_rail);

    if input.state == PromptState::Submit {
        return format_prompt_submission(
            input.state,
            input.message,
            input.submit_display,
            colors,
            input.leading_rail,
        );
    }
    if input.state == PromptState::Cancel {
        let tail = if input.filter.trim().is_empty() {
            String::new()
        } else {
            format!("\n{rail}")
        };
        return format!(
            "{head}{rail}  {}{tail}",
            colors.strikethrough(&colors.dim(input.filter))
        );
    }

    let selected_set: std::collections::HashSet<&str> =
        input.selected_values.iter().map(String::as_str).collect();
    // With no filter, a leading run of `featured` options sizes the viewport
    // so the default view shows just the curated shortlist; scrolling past
    // it (or typing) moves the window into the full list. The "up/down N
    // options" footer advertises the rest.
    let mut featured_lead = 0usize;
    while input
        .options
        .get(featured_lead)
        .is_some_and(|option| option.featured)
    {
        featured_lead += 1;
    }
    let base_view_size = input.view_size.unwrap_or(SEARCHABLE_VIEW_SIZE);
    let view_size = if input.filter.is_empty() && featured_lead > 0 {
        featured_lead.min(base_view_size)
    } else {
        base_view_size
    };
    // In a multi-select, the index one past the options is the Submit row; a
    // single-select cursor past the end is stale and re-homes to the top.
    let on_submit_row = input.multiple && input.cursor >= input.options.len();
    let cursor = if !on_submit_row && input.cursor >= input.options.len() {
        0
    } else {
        input.cursor
    };

    let filter_input = if !input.filter.is_empty() {
        format!("{}{}", input.filter, colors.inverse(" "))
    } else if let Some(placeholder) = input.placeholder {
        colors.dim(placeholder)
    } else {
        colors.inverse(" ")
    };

    let start = cursor
        .saturating_sub(view_size / 2)
        .min(input.options.len().saturating_sub(view_size));
    let end = (start + view_size).min(input.options.len());
    let window = &input.options[start..end];

    let width = label_column_width(window);
    let option_lines = if window.is_empty() {
        colors.dim("(no matches)")
    } else {
        window
            .iter()
            .enumerate()
            .map(|(index, option)| {
                let is_cursor = !on_submit_row && index + start == cursor;
                let row = option_row(
                    option,
                    colors,
                    is_cursor,
                    input.multiple && selected_set.contains(option.value.as_str()),
                    // Search gates the placeholder dot off, matching the dev TUI.
                    false,
                    width - option.label.chars().count() as i64,
                );
                format!(
                    "{row}{}",
                    description_line(option, is_cursor, &rail, colors)
                )
            })
            .collect::<Vec<_>>()
            .join(&format!("\n{rail}  "))
    };

    let submit_line = if input.multiple {
        format!(
            "\n{rail}\n{rail}  {}",
            render_submit_row(on_submit_row, colors, input.submit_label)
        )
    } else {
        String::new()
    };

    let more_footer = if input.options.len() > window.len() {
        format!(
            "\n{rail}  {}",
            colors.dim(&format!(
                "\u{2191}\u{2193} {} options, showing {}\u{2013}{}",
                input.options.len(),
                start + 1,
                end
            ))
        )
    } else {
        String::new()
    };

    let help = searchable_help_line(&rail, colors, input.multiple);
    let body = format!(
        "{rail}  {} {filter_input}\n{rail}  {option_lines}{submit_line}{more_footer}{help}",
        colors.dim(" ")
    );

    if input.state == PromptState::Error {
        return format!(
            "{}\n{body}\n{}  {}\n",
            head.trim_end(),
            corner_for(input.state, colors),
            colors.red(input.error.unwrap_or(""))
        );
    }
    let corner = corner_with_note(&corner_for(input.state, colors), input.footer_note);
    format!("{head}{body}\n{corner}\n")
}

/// Renders `nav`'s progress rail as one line beneath the prompt header,
/// listing every step with the active one bold and completed ones checked.
/// This is an adam addition (eve's cli layer has no batch-planner concept):
/// it exists so [`crate::cli::select`] and [`crate::cli::select_component`]
/// can surface [`PlannerNavigation`] without inventing their own formats.
pub fn render_planner_navigation(
    nav: &PlannerNavigation,
    colors: &dyn PromptColors,
    rail: &str,
) -> String {
    let steps = nav
        .steps
        .iter()
        .enumerate()
        .map(|(index, step)| {
            let label = match step.count {
                Some(count) => format!("{} ({count})", step.label),
                None => step.label.clone(),
            };
            if index == nav.active_step {
                colors.bold(&label)
            } else if step.complete {
                format!(
                    "{} {}",
                    colors.green(UNICODE_ROW_GLYPHS.success),
                    colors.dim(&label)
                )
            } else {
                colors.dim(&label)
            }
        })
        .collect::<Vec<_>>()
        .join(&colors.dim(" \u{2192} "));
    format!("{rail}  {steps}\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Identity;
    macro_rules! id {
        ($name:ident) => {
            fn $name(&self, text: &str) -> String {
                text.to_string()
            }
        };
    }
    impl PromptColors for Identity {
        id!(dim);
        id!(bold);
        id!(red);
        id!(green);
        id!(yellow);
        id!(blue);
        id!(cyan);
        id!(gray);
        id!(inverse);
        id!(hidden);
        id!(strikethrough);
    }

    struct Styled;
    impl PromptColors for Styled {
        fn dim(&self, text: &str) -> String {
            format!("<dim>{text}</dim>")
        }
        fn bold(&self, text: &str) -> String {
            format!("<b>{text}</b>")
        }
        fn red(&self, text: &str) -> String {
            text.to_string()
        }
        fn green(&self, text: &str) -> String {
            format!("<green>{text}</green>")
        }
        fn yellow(&self, text: &str) -> String {
            format!("<yellow>{text}</yellow>")
        }
        fn blue(&self, text: &str) -> String {
            format!("<blue>{text}</blue>")
        }
        fn cyan(&self, text: &str) -> String {
            format!("<cyan>{text}</cyan>")
        }
        fn gray(&self, text: &str) -> String {
            text.to_string()
        }
        fn inverse(&self, text: &str) -> String {
            format!("<inverse>{text}</inverse>")
        }
        fn hidden(&self, text: &str) -> String {
            text.to_string()
        }
        fn strikethrough(&self, text: &str) -> String {
            format!("<strike>{text}</strike>")
        }
    }

    fn opt(value: &str, label: &str) -> PromptOption {
        PromptOption::new(value, label)
    }

    #[test]
    fn format_rail_line_keeps_each_explicit_newline_attached_to_the_rail() {
        let text = [
            "",
            "Agent created: test00",
            "  \u{2022} Project path:    /Users/rconti/wrk/test00",
            "  \u{2022} Model:           anthropic/claude-haiku-4.5",
            "  \u{2022} Channels:        web",
        ]
        .join("\n");
        let expected = [
            "\u{2502}",
            "\u{2502}  Agent created: test00",
            "\u{2502}    \u{2022} Project path:    /Users/rconti/wrk/test00",
            "\u{2502}    \u{2022} Model:           anthropic/claude-haiku-4.5",
            "\u{2502}    \u{2022} Channels:        web",
            "",
        ]
        .join("\n");
        assert_eq!(format_rail_line(&text, &Identity, None), expected);
    }

    #[test]
    fn render_select_prompt_marks_the_highlighted_option_with_a_subtle_arrow_and_dims_its_hint() {
        let options = [
            PromptOption {
                hint: Some("Create or link a project".to_string()),
                ..opt("true", "Yes")
            },
            opt("false", "No"),
        ];
        let rendered = render_select_prompt(SelectPromptInput {
            colors: &Styled,
            cursor: 0,
            footer_note: None,
            leading_rail: LeadingRail::Reset,
            message: "Deploy this agent to Vercel?",
            options: &options,
            state: PromptState::Active,
        });
        assert!(
            rendered.contains("<b> \u{203a} Yes</b><dim> \u{b7} Create or link a project</dim>")
        );
        assert!(!rendered.contains('\u{2713}'));
        assert!(!rendered.contains('\u{25fb}'));
        assert!(!rendered.contains('\u{25fc}'));
    }

    #[test]
    fn render_select_prompt_moves_the_dimmed_question_to_the_front_of_the_chosen_answer_on_submit()
    {
        let options = [PromptOption {
            hint: Some("Create or link a project".to_string()),
            ..opt("true", "Yes")
        }];
        let rendered = render_select_prompt(SelectPromptInput {
            colors: &Styled,
            cursor: 0,
            footer_note: None,
            leading_rail: LeadingRail::Reset,
            message: "Deploy this agent to Vercel?",
            options: &options,
            state: PromptState::Submit,
        });
        assert!(rendered.contains("<dim>Deploy this agent to Vercel?</dim> Yes"));
    }

    #[test]
    fn render_select_prompt_omits_the_inline_hint_from_the_chosen_answer_on_submit() {
        let options = [PromptOption {
            hint: Some("Create or link a project".to_string()),
            ..opt("true", "Yes")
        }];
        let rendered = render_select_prompt(SelectPromptInput {
            colors: &Styled,
            cursor: 0,
            footer_note: None,
            leading_rail: LeadingRail::Reset,
            message: "Deploy this agent to Vercel?",
            options: &options,
            state: PromptState::Submit,
        });
        assert!(!rendered.contains("Create or link a project"));
    }

    #[test]
    fn render_select_prompt_shows_the_highlighted_options_description_on_the_line_below_dimmed() {
        let options = [
            PromptOption {
                description: Some("Fastest path to production".to_string()),
                ..opt("true", "Yes")
            },
            PromptOption {
                description: Some("Set up locally and wire yourself".to_string()),
                ..opt("false", "No")
            },
        ];
        let rendered = render_select_prompt(SelectPromptInput {
            colors: &Styled,
            cursor: 1,
            footer_note: None,
            leading_rail: LeadingRail::Reset,
            message: "Deploy this agent to Vercel?",
            options: &options,
            state: PromptState::Active,
        });
        assert!(rendered.contains(
            "<b> \u{203a} No</b>\n\u{2502}     <dim>Set up locally and wire yourself</dim>"
        ));
        assert!(!rendered.contains("Fastest path to production"));
    }

    #[test]
    fn render_select_prompt_hides_the_description_once_a_choice_is_submitted_leaving_only_the_label()
     {
        let options = [
            PromptOption {
                description: Some("Fastest path to production".to_string()),
                ..opt("true", "Yes")
            },
            PromptOption {
                description: Some("Set up locally and wire yourself".to_string()),
                ..opt("false", "No")
            },
        ];
        let rendered = render_select_prompt(SelectPromptInput {
            colors: &Styled,
            cursor: 1,
            footer_note: None,
            leading_rail: LeadingRail::Reset,
            message: "Deploy this agent to Vercel?",
            options: &options,
            state: PromptState::Submit,
        });
        assert!(rendered.contains("<dim>Deploy this agent to Vercel?</dim> No"));
        assert!(!rendered.contains("Set up locally and wire yourself"));
    }

    #[test]
    fn render_select_prompt_tucks_a_footer_note_onto_the_corner_line_while_active() {
        let options = [opt("a", "A")];
        let rendered = render_select_prompt(SelectPromptInput {
            colors: &Identity,
            cursor: 0,
            footer_note: Some("Press Esc again to quit"),
            leading_rail: LeadingRail::Reset,
            message: "Pick a model",
            options: &options,
            state: PromptState::Active,
        });
        assert!(rendered.contains("\u{2514}  Press Esc again to quit"));
    }

    #[test]
    fn render_select_prompt_omits_the_footer_note_when_none_is_given() {
        let options = [opt("a", "A")];
        let rendered = render_select_prompt(SelectPromptInput {
            colors: &Identity,
            cursor: 0,
            footer_note: None,
            leading_rail: LeadingRail::Reset,
            message: "Pick a model",
            options: &options,
            state: PromptState::Active,
        });
        assert!(rendered.trim_end().ends_with('\u{2514}'));
    }

    #[test]
    fn render_multiselect_prompt_collapses_the_selected_labels_onto_the_dimmed_question_on_submit()
    {
        let options = [opt("web", "Web Chat"), opt("slack", "Slack")];
        let selected = vec!["web".to_string(), "slack".to_string()];
        let rendered = render_multiselect_prompt(MultiselectPromptInput {
            colors: &Styled,
            cursor: 0,
            error: None,
            footer_note: None,
            leading_rail: LeadingRail::Reset,
            message: "Select channels",
            options: &options,
            selected_values: &selected,
            state: PromptState::Submit,
            submit_label: None,
        });
        assert!(rendered.contains("<dim>Select channels</dim> Web Chat, Slack"));
    }

    #[test]
    fn render_multiselect_prompt_keeps_the_empty_selection_note_dimmed_and_inline() {
        let options = [opt("linear", "Linear")];
        let rendered = render_multiselect_prompt(MultiselectPromptInput {
            colors: &Styled,
            cursor: 0,
            error: None,
            footer_note: None,
            leading_rail: LeadingRail::Reset,
            message: "Select connections",
            options: &options,
            selected_values: &[],
            state: PromptState::Submit,
            submit_label: None,
        });
        assert!(rendered.contains("<dim>Select connections</dim> <dim>(none selected)</dim>"));
    }

    #[test]
    fn render_multiselect_prompt_tucks_a_footer_note_onto_the_corner_line_while_active() {
        let options = [opt("web", "Web Chat")];
        let rendered = render_multiselect_prompt(MultiselectPromptInput {
            colors: &Identity,
            cursor: 0,
            error: None,
            footer_note: Some("Press Esc again to quit"),
            leading_rail: LeadingRail::Reset,
            message: "Select channels",
            options: &options,
            selected_values: &[],
            state: PromptState::Active,
            submit_label: None,
        });
        assert!(rendered.contains("\u{2514}  Press Esc again to quit"));
    }

    #[test]
    fn render_multiselect_prompt_hover_takes_the_icon_column_a_selected_row_off_the_cursor_shows_a_check()
     {
        let options = [opt("web", "Web Chat"), opt("slack", "Slack")];
        let selected = vec!["slack".to_string()];
        let rendered = render_multiselect_prompt(MultiselectPromptInput {
            colors: &Styled,
            cursor: 0,
            error: None,
            footer_note: None,
            leading_rail: LeadingRail::Reset,
            message: "Select channels",
            options: &options,
            selected_values: &selected,
            state: PromptState::Active,
            submit_label: None,
        });
        assert!(rendered.contains(" \u{203a} Web Chat"));
        assert!(rendered.contains("<green>\u{2713}</green> Slack"));
        assert!(!rendered.contains("space"));
        assert!(!rendered.contains("to confirm"));
    }

    #[test]
    fn render_multiselect_prompt_appends_a_submit_row_after_the_options_dimmed_until_the_cursor_reaches_it()
     {
        let options = [opt("web", "Web Chat"), opt("slack", "Slack")];
        let render = |cursor: usize| {
            render_multiselect_prompt(MultiselectPromptInput {
                colors: &Styled,
                cursor,
                error: None,
                footer_note: None,
                leading_rail: LeadingRail::Reset,
                message: "Select channels",
                options: &options,
                selected_values: &[],
                state: PromptState::Active,
                submit_label: None,
            })
        };
        assert!(
            render(0).contains(
                "\u{2502}\n\u{2502}     <dim><b>Submit</b></dim> <green>\u{2713}</green>"
            )
        );
        assert!(render(2).contains("<b> \u{203a} <b>Submit</b></b> <green>\u{2713}</green>"));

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
        let unselected_text = visible(&render(0));
        let selected_text = visible(&render(2));
        let unselected = unselected_text
            .split('\n')
            .find(|line| line.contains("Submit"));
        let selected = selected_text
            .split('\n')
            .find(|line| line.contains("Submit"));
        // Character position, not byte offset: the selected row's pointer glyph ("\u{203a}") is
        // multiple UTF-8 bytes wide but a single display column, same as the unselected row's
        // one-byte space — `str::find` compares byte offsets and would see a difference neither
        // a terminal nor eve's UTF-16-code-unit `indexOf` this test ports would.
        assert_eq!(
            selected.and_then(|line| line.chars().position(|c| c == '\u{2713}')),
            unselected.and_then(|line| line.chars().position(|c| c == '\u{2713}'))
        );
    }

    #[test]
    fn render_multiselect_prompt_labels_the_submit_row_with_the_caller_computed_label() {
        let options = [opt("linear", "Linear")];
        let rendered = render_multiselect_prompt(MultiselectPromptInput {
            colors: &Styled,
            cursor: 0,
            error: None,
            footer_note: None,
            leading_rail: LeadingRail::Reset,
            message: "Select connections",
            options: &options,
            selected_values: &[],
            state: PromptState::Active,
            submit_label: Some("Skip"),
        });
        assert!(rendered.contains("<dim><b>Skip</b></dim> <green>\u{2713}</green>"));
        assert!(!rendered.contains("Submit"));
    }

    #[test]
    fn render_multiselect_prompt_renders_a_locked_row_as_a_dimmed_always_on_box_beside_toggleable_rows()
     {
        let options = [
            opt("web", "Web Chat"),
            PromptOption {
                locked: true,
                locked_reason: Some("always available".to_string()),
                ..opt("tui", "Terminal UI")
            },
        ];
        let selected = vec!["tui".to_string()];
        let rendered = render_multiselect_prompt(MultiselectPromptInput {
            colors: &Styled,
            cursor: 0,
            error: None,
            footer_note: None,
            leading_rail: LeadingRail::Reset,
            message: "Select channels",
            options: &options,
            selected_values: &selected,
            state: PromptState::Active,
            submit_label: None,
        });
        assert!(rendered.contains(" \u{203a} Web Chat"));
        assert!(rendered.contains(
            "<dim><green>\u{2713}</green></dim> <dim>Terminal UI (always available)</dim>"
        ));
    }

    #[test]
    fn format_prompt_submission_renders_the_leading_rail_bullet_dimmed_question_then_answer() {
        assert_eq!(
            format_prompt_submission(
                PromptState::Submit,
                "What is your agent named?",
                "test00",
                &Styled,
                LeadingRail::Green
            ),
            "<green>\u{2502}</green>\n<green>\u{25b2}</green>  <dim>What is your agent named?</dim> test00"
        );
    }

    #[test]
    fn format_prompt_submission_drops_the_trailing_space_when_there_is_no_answer() {
        assert_eq!(
            format_prompt_submission(
                PromptState::Submit,
                "What is your agent named?",
                "",
                &Styled,
                LeadingRail::Reset
            ),
            "\u{2502}\n<green>\u{25b2}</green>  <dim>What is your agent named?</dim>"
        );
    }

    fn project_options() -> [PromptOption; 2] {
        [opt("alpha", "alpha"), opt("beta", "beta")]
    }

    #[test]
    fn render_searchable_select_single_select_arrow_on_the_cursor_row_no_checkbox_and_a_no_space_help_line()
     {
        let options = project_options();
        let selected = vec!["alpha".to_string()];
        let rendered = render_searchable_select(SearchableSelectInput {
            colors: &Styled,
            state: PromptState::Active,
            leading_rail: LeadingRail::Reset,
            message: "Vercel project to link",
            multiple: false,
            filter: "",
            placeholder: Some("type to filter projects"),
            options: &options,
            cursor: 0,
            selected_values: &selected,
            submit_display: "",
            footer_note: None,
            error: None,
            view_size: None,
            submit_label: None,
        });
        assert!(rendered.contains(" \u{203a} alpha"));
        assert!(rendered.contains("<cyan>enter</cyan><dim> to select</dim>"));
        assert!(!rendered.contains("space"));
        assert!(!rendered.contains('\u{25fb}'));
        assert!(!rendered.contains("Submit"));
    }

    #[test]
    fn render_searchable_select_multi_select_checkboxes_a_pinned_submit_row_and_only_a_filter_hint()
    {
        let options = project_options();
        let selected = vec!["beta".to_string()];
        let rendered = render_searchable_select(SearchableSelectInput {
            colors: &Styled,
            state: PromptState::Active,
            leading_rail: LeadingRail::Reset,
            message: "Select connections",
            multiple: true,
            filter: "",
            placeholder: None,
            options: &options,
            cursor: 0,
            selected_values: &selected,
            submit_display: "",
            footer_note: None,
            error: None,
            view_size: None,
            submit_label: None,
        });
        assert!(rendered.contains(" \u{203a} alpha"));
        assert!(rendered.contains("<green>\u{2713}</green> beta"));
        assert!(rendered.contains("<dim><b>Submit</b></dim> <green>\u{2713}</green>"));
        assert!(rendered.contains("<cyan>type</cyan><dim> to filter</dim>"));
        assert!(!rendered.contains("space"));
        assert!(!rendered.contains("to confirm"));
    }

    #[test]
    fn render_searchable_select_multi_select_the_cursor_one_past_the_options_highlights_the_submit_row()
     {
        let options = project_options();
        let selected = vec!["beta".to_string()];
        let rendered = render_searchable_select(SearchableSelectInput {
            colors: &Styled,
            state: PromptState::Active,
            leading_rail: LeadingRail::Reset,
            message: "Select connections",
            multiple: true,
            filter: "",
            placeholder: None,
            options: &options,
            cursor: options.len(),
            selected_values: &selected,
            submit_display: "",
            footer_note: None,
            error: None,
            view_size: None,
            submit_label: None,
        });
        assert!(rendered.contains("<b> \u{203a} <b>Submit</b></b> <green>\u{2713}</green>"));
        assert!(!rendered.contains(" \u{203a} alpha"));
    }

    #[test]
    fn render_searchable_select_a_leading_featured_run_sizes_the_default_viewport_scrolling_reaches_the_rest()
     {
        let catalog = [
            PromptOption {
                featured: true,
                ..opt("sonnet", "Sonnet")
            },
            PromptOption {
                featured: true,
                ..opt("opus", "Opus")
            },
            opt("glm", "GLM"),
            opt("grok", "Grok"),
        ];
        let render = |cursor: usize, filter: &str| {
            render_searchable_select(SearchableSelectInput {
                colors: &Styled,
                state: PromptState::Active,
                leading_rail: LeadingRail::Reset,
                message: "Which model?",
                multiple: false,
                filter,
                placeholder: None,
                options: &catalog,
                cursor,
                selected_values: &[],
                submit_display: "",
                footer_note: None,
                error: None,
                view_size: None,
                submit_label: None,
            })
        };
        let initial = render(0, "");
        assert!(initial.contains("Sonnet"));
        assert!(initial.contains("Opus"));
        assert!(!initial.contains("GLM"));
        assert!(initial.contains("4 options, showing 1\u{2013}2"));
        assert!(render(3, "").contains("Grok"));
        assert!(render(0, "g").contains("GLM"));
    }

    #[test]
    fn render_searchable_select_folds_to_the_dimmed_question_and_chosen_answer_on_submit() {
        let options = project_options();
        let selected = vec!["beta".to_string()];
        let rendered = render_searchable_select(SearchableSelectInput {
            colors: &Styled,
            state: PromptState::Submit,
            leading_rail: LeadingRail::Reset,
            message: "Vercel project to link",
            multiple: false,
            filter: "",
            placeholder: None,
            options: &options,
            cursor: 1,
            selected_values: &selected,
            submit_display: "beta",
            footer_note: None,
            error: None,
            view_size: None,
            submit_label: None,
        });
        assert!(rendered.contains("<dim>Vercel project to link</dim> beta"));
    }
}
