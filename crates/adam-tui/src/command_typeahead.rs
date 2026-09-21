//! Port of eve's `cli/dev/tui/command-typeahead.ts`.
//!
//! Pure state and rendering for the prompt's slash-command typeahead: the filtered suggestion
//! list shown above the input while the draft looks like the start of a command. The renderer
//! owns keys and lifecycle; this module owns which commands match, which row is highlighted, and
//! what the rows look like — so the whole interaction is unit-testable without a TTY.

use ratatui::text::{Line, Span};

use crate::prompt_commands::{PROMPT_COMMANDS, PromptCommandSpec};
use crate::terminal_text::{clip_visible, visible_length};
use crate::theme::Theme;

/// The typeahead keeps the list scannable; extra matches window around the cursor. Derived from
/// the registry so a bare `/` never scrolls a command (e.g. `/exit`) out of view — windowing is
/// for longer future lists.
const MAX_VISIBLE_SUGGESTIONS: usize = PROMPT_COMMANDS.len();

/// The prompt's `/`-typeahead state (eve's `CommandTypeaheadState`).
#[derive(Clone, Debug, PartialEq)]
pub struct CommandTypeaheadState {
    /// The prompt text the matches were derived from.
    pub query: String,
    /// Commands whose name or an alias prefixes the query's token.
    pub matches: Vec<PromptCommandSpec>,
    /// The highlighted row.
    pub selected_index: usize,
    /// Esc pressed; the list stays hidden until the query text changes.
    pub dismissed: bool,
}

/// eve's `typeaheadFor`: derives the typeahead for `text`, carrying the highlight and dismissal
/// over from `previous`.
///
/// Commands match while the draft is a lone `/`-token (no whitespace yet) prefixing a name or
/// alias; an exact match stays in the list so the highlight confirms what Enter will run. The
/// previous highlight survives narrowing by identity, not index; dismissal survives only while
/// the text is unchanged, so caret moves keep it and any edit reopens.
#[must_use]
pub fn typeahead_for(
    commands: &[PromptCommandSpec],
    text: &str,
    previous: Option<&CommandTypeaheadState>,
) -> CommandTypeaheadState {
    let matches = matching_commands(commands, text);
    let carried = previous
        .and_then(|state| state.matches.get(state.selected_index))
        .copied();
    let carried_index =
        carried.and_then(|spec| matches.iter().position(|candidate| *candidate == spec));
    CommandTypeaheadState {
        query: text.to_string(),
        selected_index: carried_index.unwrap_or(0),
        dismissed: previous.is_some_and(|state| state.dismissed && state.query == text),
        matches,
    }
}

fn matching_commands(commands: &[PromptCommandSpec], text: &str) -> Vec<PromptCommandSpec> {
    if !text.starts_with('/') || text.chars().any(char::is_whitespace) {
        return Vec::new();
    }
    let rest = &text[1..];
    commands
        .iter()
        .filter(|spec| {
            std::iter::once(spec.name)
                .chain(spec.aliases.iter().copied())
                .any(|token| token.starts_with(rest))
        })
        .copied()
        .collect()
}

/// eve's `isTypeaheadOpen`: true when the list should render and own the up/down/tab/enter keys.
#[must_use]
pub fn is_typeahead_open(state: &CommandTypeaheadState) -> bool {
    !state.matches.is_empty() && !state.dismissed
}

/// eve's `moveTypeaheadSelection`: moves the highlight one row, wrapping at both ends. `delta`
/// is `1` or `-1`, matching eve's literal-union parameter.
#[must_use]
pub fn move_typeahead_selection(
    state: &CommandTypeaheadState,
    delta: i32,
) -> CommandTypeaheadState {
    let count = state.matches.len();
    if count == 0 {
        return state.clone();
    }
    let selected =
        (state.selected_index as i64 + i64::from(delta)).rem_euclid(count as i64) as usize;
    CommandTypeaheadState {
        selected_index: selected,
        ..state.clone()
    }
}

/// eve's `dismissTypeahead`: hides the list until the input text changes.
#[must_use]
pub fn dismiss_typeahead(state: &CommandTypeaheadState) -> CommandTypeaheadState {
    if state.dismissed {
        state.clone()
    } else {
        CommandTypeaheadState {
            dismissed: true,
            ..state.clone()
        }
    }
}

/// eve's `selectedTypeaheadCommand`: the highlighted command, when the list has one.
#[must_use]
pub fn selected_typeahead_command(state: &CommandTypeaheadState) -> Option<PromptCommandSpec> {
    state.matches.get(state.selected_index).copied()
}

/// eve's `typeaheadCompletion`.
///
/// The editor text accepting `spec` produces: the canonical invocation, plus a trailing space
/// when the command takes an argument so the caret lands ready for typing it.
#[must_use]
pub fn typeahead_completion(spec: &PromptCommandSpec) -> String {
    if spec.takes_argument {
        format!("/{} ", spec.name)
    } else {
        format!("/{}", spec.name)
    }
}

/// eve's `inlineCommandHint`.
///
/// When the draft is a complete command name or alias with exactly one match, the dropdown
/// collapses into an inline hint trailing the prompt row. Returns the command's argument shape to
/// paint dim after the input — an empty string for argument-less commands, which still collapse
/// the list — or `None` when the list should render normally (partial draft, multiple matches, or
/// a dismissed list).
#[must_use]
pub fn inline_command_hint(state: &CommandTypeaheadState) -> Option<String> {
    if state.dismissed || state.matches.len() != 1 {
        return None;
    }
    let spec = &state.matches[0];
    let typed = state
        .query
        .strip_prefix('/')
        .unwrap_or(state.query.as_str());
    if spec.name != typed && !spec.aliases.contains(&typed) {
        return None;
    }
    Some(spec.argument_hint.unwrap_or_default().to_string())
}

/// eve's `renderCommandSuggestions`.
///
/// Paints the suggestion rows (the select-question grammar): the highlight carries the cursor
/// glyph and bold name, every row shows its aliases and description dim, and overflow windows
/// around the highlight. The argument hint is held back for the inline exact-match view
/// ([`inline_command_hint`]) — it only earns space once a single command is committed to.
#[must_use]
pub fn render_command_suggestions(
    state: &CommandTypeaheadState,
    theme: &Theme,
    width: usize,
) -> Vec<Line<'static>> {
    let count = state.matches.len();
    let view_size = count.min(MAX_VISIBLE_SUGGESTIONS);
    if view_size == 0 {
        return Vec::new();
    }
    let half = (view_size / 2) as i64;
    let max_start = (count - view_size) as i64;
    let raw_start = state.selected_index as i64 - half;
    let start = raw_start.min(max_start).max(0) as usize;
    let end = (start + view_size).min(count);
    let visible = &state.matches[start..end];

    let column = visible
        .iter()
        .map(|spec| visible_length(&invocation(spec)))
        .max()
        .unwrap_or(0)
        + 2;

    visible
        .iter()
        .enumerate()
        .map(|(offset, spec)| {
            let is_cursor = start + offset == state.selected_index;
            let name = format!("/{}", spec.name);
            let selection = if is_cursor {
                theme.bold(format!(" {} {name}", theme.glyph.selected_pointer))
            } else {
                Span::raw(format!("   {name}"))
            };
            let inv = invocation(spec);
            let detail = inv[name.len()..].to_string();
            let pad = column.saturating_sub(visible_length(&inv));
            let line = Line::from(vec![
                selection,
                theme.dim(detail),
                Span::raw(" ".repeat(pad)),
                theme.dim(spec.description),
            ]);
            clip_visible(&line, width)
        })
        .collect()
}

fn invocation(spec: &PromptCommandSpec) -> String {
    let aliases: String = spec
        .aliases
        .iter()
        .map(|alias| format!(" (/{alias})"))
        .collect();
    format!("/{}{aliases}", spec.name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::theme::CreateThemeOptions;
    use crate::theme::create_theme;

    /// A small, stable slice of the real registry, in the same relative order eve's test
    /// fixtures used (`help`, `model`, `deploy`, `exit`) — `PromptCommandSpec`'s `build` and
    /// `targets` fields are private to `prompt_commands`, so tests here exercise the live
    /// registry instead of hand-rolled fixtures.
    fn test_commands() -> Vec<PromptCommandSpec> {
        ["help", "model", "deploy", "exit"]
            .iter()
            .map(|name| {
                *PROMPT_COMMANDS
                    .iter()
                    .find(|spec| spec.name == *name)
                    .expect("fixture command exists in the registry")
            })
            .collect()
    }

    fn plain_theme() -> Theme {
        create_theme(CreateThemeOptions {
            color: false,
            unicode: true,
        })
    }

    #[test]
    fn matches_every_command_on_a_bare_slash() {
        let commands = test_commands();
        let state = typeahead_for(&commands, "/", None);
        assert_eq!(state.matches.len(), commands.len());
        assert!(is_typeahead_open(&state));
    }

    #[test]
    fn narrows_by_name_prefix() {
        let commands = test_commands();
        let state = typeahead_for(&commands, "/mo", None);
        assert_eq!(
            state.matches.iter().map(|m| m.name).collect::<Vec<_>>(),
            vec!["model"]
        );
    }

    #[test]
    fn matches_aliases_and_keeps_an_exact_match_open() {
        let commands = test_commands();
        assert_eq!(
            typeahead_for(&commands, "/q", None)
                .matches
                .iter()
                .map(|m| m.name)
                .collect::<Vec<_>>(),
            vec!["exit"]
        );
        let exact = typeahead_for(&commands, "/exit", None);
        assert_eq!(
            exact.matches.iter().map(|m| m.name).collect::<Vec<_>>(),
            vec!["exit"]
        );
        assert!(is_typeahead_open(&exact));
    }

    #[test]
    fn offers_nothing_for_plain_text_arguments_or_empty_input() {
        let commands = test_commands();
        assert!(typeahead_for(&commands, "hello", None).matches.is_empty());
        assert!(
            typeahead_for(&commands, "/model x", None)
                .matches
                .is_empty()
        );
        assert!(typeahead_for(&commands, "", None).matches.is_empty());
        assert!(typeahead_for(&commands, "/nope", None).matches.is_empty());
    }

    #[test]
    fn preserves_the_highlighted_command_while_narrowing() {
        let commands = test_commands();
        let mut state = typeahead_for(&commands, "/", None);
        state = move_typeahead_selection(&move_typeahead_selection(&state, 1), 1);
        assert_eq!(
            selected_typeahead_command(&state).map(|c| c.name),
            Some("deploy")
        );
        state = typeahead_for(&commands, "/de", Some(&state));
        assert_eq!(
            selected_typeahead_command(&state).map(|c| c.name),
            Some("deploy")
        );
        assert_eq!(state.selected_index, 0);
    }

    #[test]
    fn resets_the_highlight_when_the_previous_selection_drops_out() {
        let commands = test_commands();
        let mut state = move_typeahead_selection(&typeahead_for(&commands, "/", None), 1);
        assert_eq!(
            selected_typeahead_command(&state).map(|c| c.name),
            Some("model")
        );
        state = typeahead_for(&commands, "/e", Some(&state));
        assert_eq!(
            selected_typeahead_command(&state).map(|c| c.name),
            Some("exit")
        );
        assert_eq!(state.selected_index, 0);
    }

    #[test]
    fn dismissal_closes_the_list_and_survives_same_text_re_derivation() {
        let commands = test_commands();
        let dismissed = dismiss_typeahead(&typeahead_for(&commands, "/", None));
        assert!(!is_typeahead_open(&dismissed));
        let repaint = typeahead_for(&commands, "/", Some(&dismissed));
        assert!(!is_typeahead_open(&repaint));
    }

    #[test]
    fn dismissal_reopens_once_the_text_changes() {
        let commands = test_commands();
        let dismissed = dismiss_typeahead(&typeahead_for(&commands, "/", None));
        let edited = typeahead_for(&commands, "/m", Some(&dismissed));
        assert!(is_typeahead_open(&edited));
    }

    #[test]
    fn inline_hint_returns_the_argument_shape_for_a_complete_arg_taking_command() {
        let commands = test_commands();
        assert_eq!(
            inline_command_hint(&typeahead_for(&commands, "/model", None)),
            Some("[provider/model]".to_string())
        );
    }

    #[test]
    fn inline_hint_returns_empty_string_for_a_complete_argument_less_command() {
        let commands = test_commands();
        assert_eq!(
            inline_command_hint(&typeahead_for(&commands, "/help", None)),
            Some(String::new())
        );
    }

    #[test]
    fn inline_hint_matches_a_complete_alias() {
        let commands = test_commands();
        assert_eq!(
            inline_command_hint(&typeahead_for(&commands, "/quit", None)),
            Some(String::new())
        );
    }

    #[test]
    fn inline_hint_stays_none_for_partial_drafts_multiple_matches_and_dismissed_lists() {
        let commands = test_commands();
        assert_eq!(
            inline_command_hint(&typeahead_for(&commands, "/mod", None)),
            None
        );
        assert_eq!(
            inline_command_hint(&typeahead_for(&commands, "/", None)),
            None
        );
        assert_eq!(
            inline_command_hint(&dismiss_typeahead(&typeahead_for(
                &commands, "/model", None
            ))),
            None
        );
    }

    #[test]
    fn move_selection_wraps_at_both_ends() {
        let commands = test_commands();
        let state = typeahead_for(&commands, "/", None);
        assert_eq!(
            move_typeahead_selection(&state, -1).selected_index,
            commands.len() - 1
        );
        let last = CommandTypeaheadState {
            selected_index: commands.len() - 1,
            ..state
        };
        assert_eq!(move_typeahead_selection(&last, 1).selected_index, 0);
    }

    #[test]
    fn completion_appends_a_trailing_space_only_for_argument_taking_commands() {
        let commands = test_commands();
        let help = commands.iter().find(|c| c.name == "help").unwrap();
        let model = commands.iter().find(|c| c.name == "model").unwrap();
        assert_eq!(typeahead_completion(help), "/help");
        assert_eq!(typeahead_completion(model), "/model ");
    }

    #[test]
    fn render_marks_the_highlighted_row_and_shows_aliases_and_descriptions_not_hints() {
        let commands = test_commands();
        let state = move_typeahead_selection(&typeahead_for(&commands, "/", None), 1);
        let colored = create_theme(CreateThemeOptions {
            color: true,
            unicode: true,
        });
        let rendered = render_command_suggestions(&state, &colored, 80);
        assert_eq!(rendered.len(), commands.len());
        let rows: Vec<String> = rendered
            .iter()
            .map(std::string::ToString::to_string)
            .collect();
        assert!(rows[0].starts_with("   /help"));
        assert!(rows[1].starts_with(" › /model "));
        assert!(rows[1].contains(colored.glyph.selected_pointer));
        assert!(!rows[0].contains(colored.glyph.selected_pointer));
        assert!(rows[1].contains("/model"));
        assert!(rows[1].contains("Choose a model, speed, and reasoning"));
        // The argument hint is held back for the inline exact-match view.
        assert!(!rows[1].contains("[provider/model]"));
        assert!(rows[3].contains("/exit (/quit)"));
    }

    /// The visible column (terminal cells, not bytes) at which `needle` starts in `haystack` —
    /// the glyph column swaps a 3-byte `›` for 3 plain-ASCII spaces, so a byte offset would see
    /// them as different widths even though both occupy one terminal cell.
    fn visible_column_of(haystack: &str, needle: &str) -> Option<usize> {
        haystack
            .find(needle)
            .map(|byte_index| visible_length(&haystack[..byte_index]))
    }

    #[test]
    fn render_keeps_aliases_and_descriptions_fixed_when_the_selected_label_gains_padding() {
        let commands = test_commands();
        let theme = plain_theme();
        let initial = typeahead_for(&commands, "/", None);
        let next = move_typeahead_selection(&initial, 1);
        let help_selected: Vec<String> = render_command_suggestions(&initial, &theme, 80)
            .iter()
            .map(std::string::ToString::to_string)
            .collect();
        let help_unselected: Vec<String> = render_command_suggestions(&next, &theme, 80)
            .iter()
            .map(std::string::ToString::to_string)
            .collect();
        assert_eq!(
            visible_column_of(&help_selected[0], "Show available commands"),
            visible_column_of(&help_unselected[0], "Show available commands")
        );

        let exit_selected: Vec<String> =
            render_command_suggestions(&move_typeahead_selection(&initial, -1), &theme, 80)
                .iter()
                .map(std::string::ToString::to_string)
                .collect();
        assert_eq!(
            visible_column_of(&exit_selected[3], "(/quit)"),
            visible_column_of(&help_unselected[3], "(/quit)")
        );
    }

    #[test]
    fn render_windows_long_lists_around_the_highlight() {
        let theme = plain_theme();
        // `PromptCommandSpec`'s private fields keep tests from inventing synthetic commands, so
        // overflow is exercised by feeding the matcher the real registry plus one repeated
        // entry: `PROMPT_COMMANDS.len() + 1` candidates, just like eve's synthetic list length.
        let mut many: Vec<PromptCommandSpec> = PROMPT_COMMANDS.to_vec();
        many.push(PROMPT_COMMANDS[0]);
        let mut state = typeahead_for(&many, "/", None);
        state.selected_index = many.len() - 1;

        let rows = render_command_suggestions(&state, &theme, 80);
        assert_eq!(rows.len(), PROMPT_COMMANDS.len());
        let texts: Vec<String> = rows.iter().map(std::string::ToString::to_string).collect();
        let cursor_rows = texts
            .iter()
            .filter(|row| row.contains(theme.glyph.selected_pointer))
            .count();
        assert_eq!(cursor_rows, 1, "exactly one row is highlighted");
        assert!(texts.last().unwrap().contains(theme.glyph.selected_pointer));
    }

    #[test]
    fn render_shows_the_first_window_of_the_command_registry_on_a_bare_slash() {
        let theme = plain_theme();
        let state = typeahead_for(PROMPT_COMMANDS, "/", None);
        let rows = render_command_suggestions(&state, &theme, 80);
        assert_eq!(rows.len(), PROMPT_COMMANDS.len());
        assert!(rows[0].to_string().contains("/model"));
    }

    #[test]
    fn render_clips_rows_to_the_terminal_width() {
        let commands = test_commands();
        let theme = plain_theme();
        let state = typeahead_for(&commands, "/", None);
        for row in render_command_suggestions(&state, &theme, 24) {
            assert!(crate::terminal_text::line_width(&row) <= 24);
        }
    }

    #[test]
    fn render_shows_the_real_registry_on_a_bare_slash_with_model_leading() {
        let theme = plain_theme();
        let state = typeahead_for(PROMPT_COMMANDS, "/", None);
        let rows = render_command_suggestions(&state, &theme, 80);
        let first = rows[0].to_string();
        assert!(first.contains("/model"));
        assert!(first.contains(theme.glyph.selected_pointer));
    }
}
