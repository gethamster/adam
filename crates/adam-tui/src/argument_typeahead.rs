//! Port of eve's `cli/dev/tui/argument-typeahead.ts`: the dynamic drawer a command with a live
//! argument catalog (`/model`, `/login`, `/add`, `/loglevel`) opens once its name is complete.
//!
//! Unlike [`crate::command_typeahead`]'s command-name dropdown (a static list known up front),
//! this one filters a catalog the renderer fetched asynchronously (eve's `argumentSuggestions`
//! option) — see [`crate::terminal_renderer::TerminalRenderer`]'s own doc for the fetch-once,
//! cache-per-command-name, 500ms-delayed-"Loading…" wiring around this module's pure functions.

use ratatui::text::{Line, Span};

use crate::prompt_commands::PromptCommandSpec;
use crate::terminal_text::{clip_visible, strip_terminal_controls};
use crate::theme::Theme;

/// One offered argument value, optionally cascading into a further round of suggestions once
/// chosen (eve's `PromptArgumentSuggestion`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PromptArgumentSuggestion {
    /// The value completed into the draft.
    pub value: String,
    /// The row's label.
    pub label: String,
    /// Dim copy trailing the label.
    pub hint: Option<String>,
    /// Follow-up values offered after this exact value is chosen (eve's model-then-reasoning
    /// cascade).
    pub next: Vec<PromptArgumentSuggestion>,
}

impl PromptArgumentSuggestion {
    /// A plain suggestion with no hint or follow-up.
    #[must_use]
    pub fn new(value: impl Into<String>, label: impl Into<String>) -> Self {
        Self {
            value: value.into(),
            label: label.into(),
            hint: None,
            next: Vec::new(),
        }
    }

    fn sanitized(&self) -> Self {
        Self {
            value: strip_terminal_controls(&self.value),
            label: strip_terminal_controls(&self.label),
            hint: self.hint.as_deref().map(strip_terminal_controls),
            next: self.next.iter().map(Self::sanitized).collect(),
        }
    }
}

/// The active token's parsed position, before it is matched against a catalog (eve's
/// `ArgumentTypeaheadQuery`).
#[derive(Clone, Debug, PartialEq, Eq)]
struct ArgumentTypeaheadQuery {
    command: String,
    argument: String,
    completed: Vec<String>,
    argument_start: usize,
}

/// The live argument drawer's state (eve's `ArgumentTypeaheadState`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ArgumentTypeaheadState {
    /// The command name (without the slash) this drawer completes an argument for.
    pub command: String,
    /// The argument token currently being typed.
    pub argument: String,
    /// Complete arguments before the one currently being typed.
    pub completed: Vec<String>,
    /// Offset of the current argument in the composer draft.
    pub argument_start: usize,
    /// Rows currently matching `argument`.
    pub suggestions: Vec<PromptArgumentSuggestion>,
    /// Which row the cursor rests on.
    pub selected_index: usize,
}

fn typeahead_command<'a>(
    commands: &'a [PromptCommandSpec],
    name: &str,
) -> Option<&'a PromptCommandSpec> {
    commands
        .iter()
        .find(|spec| spec.name == name && spec.typeahead.is_some())
}

/// The noun shown in "Loading …" while `command`'s catalog fetches.
#[must_use]
pub fn argument_typeahead_loading_label(commands: &[PromptCommandSpec], command: &str) -> String {
    typeahead_command(commands, command)
        .and_then(|spec| spec.typeahead)
        .map_or_else(
            || "suggestions".to_string(),
            |t| t.loading_label.to_string(),
        )
}

/// Parses the active token in an inline command drawer (eve's `argumentTypeaheadQuery`). The
/// command grammar deliberately uses literal spaces, matching slash-command dispatch.
fn argument_typeahead_query(
    commands: &[PromptCommandSpec],
    text: &str,
) -> Option<ArgumentTypeaheadQuery> {
    let text = text.strip_prefix('/')?;
    let command_end = text.find(' ')?;
    let spec = typeahead_command(commands, &text[..command_end])?;
    let max_arguments = spec.typeahead?.max_arguments;

    let rest = &text[command_end..];
    if rest.contains('\n') {
        return None;
    }
    let mut tokens: Vec<(usize, &str)> = Vec::new();
    let mut cursor = command_end;
    let bytes = text.as_bytes();
    while cursor < text.len() {
        while cursor < text.len() && bytes[cursor] == b' ' {
            cursor += 1;
        }
        if cursor == text.len() {
            break;
        }
        let start = cursor;
        while cursor < text.len() && bytes[cursor] != b' ' {
            cursor += 1;
        }
        tokens.push((start, &text[start..cursor]));
    }
    let ends_with_space = text.ends_with(' ');
    let argument_count = tokens.len() + usize::from(ends_with_space);
    if argument_count > max_arguments {
        return None;
    }
    let active = tokens.last();
    let mut completed: Vec<String> = tokens
        .iter()
        .map(|(_, value)| (*value).to_string())
        .collect();
    if !ends_with_space && active.is_some() {
        completed.pop();
    }
    Some(ArgumentTypeaheadQuery {
        command: spec.name.to_string(),
        argument: if ends_with_space {
            String::new()
        } else {
            active.map_or_else(String::new, |(_, value)| (*value).to_string())
        },
        completed,
        argument_start: if ends_with_space {
            text.len()
        } else {
            active.map_or(text.len(), |(start, _)| *start)
        },
    })
}

/// Reads the command name a draft's argument drawer would key its catalog fetch on, or `None`
/// when the draft is not (yet) a typeahead command's argument (eve's `argumentTypeaheadQuery`,
/// narrowed to the one field callers need before a catalog exists).
#[must_use]
pub fn argument_typeahead_command(commands: &[PromptCommandSpec], text: &str) -> Option<String> {
    argument_typeahead_query(commands, text).map(|query| query.command)
}

/// Filters catalog entries case-insensitively across their visible labels, values and hints (eve's
/// `argumentTypeaheadFor`). `previous`'s selection is preserved by value across a re-filter.
#[must_use]
pub fn argument_typeahead_for(
    commands: &[PromptCommandSpec],
    text: &str,
    catalog: &[PromptArgumentSuggestion],
    previous: Option<&ArgumentTypeaheadState>,
) -> Option<ArgumentTypeaheadState> {
    let query = argument_typeahead_query(commands, text)?;
    let root: Vec<PromptArgumentSuggestion> = catalog
        .iter()
        .map(PromptArgumentSuggestion::sanitized)
        .collect();
    let candidates: &[PromptArgumentSuggestion] = if query.completed.is_empty() {
        &root
    } else {
        root.iter()
            .find(|suggestion| suggestion.value == query.completed[0])
            .map_or(&[][..], |suggestion| &suggestion.next)
    };
    let needle = query.argument.to_lowercase();
    let suggestions: Vec<PromptArgumentSuggestion> = candidates
        .iter()
        .filter(|suggestion| {
            suggestion.value.to_lowercase().contains(&needle)
                || suggestion.label.to_lowercase().contains(&needle)
                || suggestion
                    .hint
                    .as_deref()
                    .is_some_and(|hint| hint.to_lowercase().contains(&needle))
        })
        .cloned()
        .collect();
    let selected = previous.and_then(|previous| previous.suggestions.get(previous.selected_index));
    let selected_index = selected
        .and_then(|selected| {
            suggestions
                .iter()
                .position(|item| item.value == selected.value)
        })
        .unwrap_or(0);
    Some(ArgumentTypeaheadState {
        command: query.command,
        argument: query.argument,
        completed: query.completed,
        argument_start: query.argument_start,
        suggestions,
        selected_index,
    })
}

/// Moves the cursor by `delta` rows, wrapping; a no-op with no suggestions (eve's
/// `moveArgumentTypeaheadSelection`).
#[must_use]
pub fn move_argument_typeahead_selection(
    state: &ArgumentTypeaheadState,
    delta: isize,
) -> ArgumentTypeaheadState {
    if state.suggestions.is_empty() {
        return state.clone();
    }
    let len = state.suggestions.len() as isize;
    let index = (state.selected_index as isize + delta).rem_euclid(len);
    ArgumentTypeaheadState {
        selected_index: usize::try_from(index).unwrap_or(0),
        ..state.clone()
    }
}

/// The row under the cursor, if any (eve's `selectedArgumentSuggestion`).
#[must_use]
pub fn selected_argument_suggestion(
    state: &ArgumentTypeaheadState,
) -> Option<&PromptArgumentSuggestion> {
    state.suggestions.get(state.selected_index)
}

/// Replaces only the active argument, retaining completed preceding tokens (eve's
/// `argumentTypeaheadCompletion`).
#[must_use]
pub fn argument_typeahead_completion(
    state: &ArgumentTypeaheadState,
    suggestion: &PromptArgumentSuggestion,
) -> String {
    let mut tokens = state.completed.clone();
    tokens.push(suggestion.value.clone());
    format!("/{} {}", state.command, tokens.join(" "))
}

/// Paints canonical catalog values under the command's active argument column (eve's
/// `renderArgumentSuggestions`).
#[must_use]
pub fn render_argument_suggestions(
    state: &ArgumentTypeaheadState,
    theme: &Theme,
    width: usize,
) -> Vec<Line<'static>> {
    let view_size = state.suggestions.len().min(8);
    let start = state
        .selected_index
        .saturating_sub(view_size / 2)
        .min(state.suggestions.len().saturating_sub(view_size));
    state.suggestions[start..start + view_size]
        .iter()
        .enumerate()
        .map(|(offset, suggestion)| {
            let value = if start + offset == state.selected_index {
                theme.bold(suggestion.value.clone())
            } else {
                theme.dim(suggestion.value.clone())
            };
            let indent = " ".repeat(state.argument_start + 2);
            let line = Line::from(vec![Span::raw(indent), value]);
            clip_visible(&line, width)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::prompt_commands::all_prompt_commands;
    use crate::theme::{CreateThemeOptions, create_theme};

    fn commands() -> Vec<PromptCommandSpec> {
        all_prompt_commands().into_iter().copied().collect()
    }

    fn catalog() -> Vec<PromptArgumentSuggestion> {
        vec![
            PromptArgumentSuggestion::new("openai/gpt-5", "GPT-5"),
            PromptArgumentSuggestion {
                value: "openai/gpt-6-sol".into(),
                label: "openai/gpt-6-sol".into(),
                hint: None,
                next: vec![PromptArgumentSuggestion::new("high", "high")],
            },
        ]
    }

    #[test]
    fn matches_a_typeahead_command_with_a_trailing_space() {
        let query = argument_typeahead_command(&commands(), "/model ");
        assert_eq!(query.as_deref(), Some("model"));
        assert_eq!(argument_typeahead_command(&commands(), "/reset "), None);
        assert_eq!(argument_typeahead_command(&commands(), "/model"), None);
    }

    #[test]
    fn filters_the_catalog_by_the_active_argument() {
        let state = argument_typeahead_for(&commands(), "/model gpt-5", &catalog(), None).unwrap();
        assert_eq!(state.suggestions.len(), 1);
        assert_eq!(state.suggestions[0].value, "openai/gpt-5");
    }

    #[test]
    fn descends_into_a_suggestions_next_catalog_once_its_value_is_completed() {
        let state =
            argument_typeahead_for(&commands(), "/model openai/gpt-6-sol ", &catalog(), None)
                .unwrap();
        assert_eq!(
            state.suggestions,
            vec![PromptArgumentSuggestion::new("high", "high")]
        );
    }

    #[test]
    fn completion_keeps_completed_tokens_and_appends_the_chosen_value() {
        let state = argument_typeahead_for(&commands(), "/model gpt", &catalog(), None).unwrap();
        let suggestion = selected_argument_suggestion(&state).unwrap();
        assert_eq!(
            argument_typeahead_completion(&state, suggestion),
            "/model openai/gpt-5"
        );
    }

    #[test]
    fn renders_the_cursor_row_bold_and_others_dim() {
        let theme = create_theme(CreateThemeOptions {
            color: false,
            unicode: true,
        });
        let state = argument_typeahead_for(&commands(), "/model gpt-5", &catalog(), None).unwrap();
        let rows = render_argument_suggestions(&state, &theme, 80);
        assert_eq!(rows.len(), 1);
        assert!(rows[0].to_string().contains("openai/gpt-5"));
    }
}
