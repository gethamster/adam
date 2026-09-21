//! The pure select interaction state machine (eve `setup/cli/select-state.ts`).
//!
//! Filtering, the cursor, toggling, locked/disabled rows, and the trailing
//! Submit row all live here as a reducer with no I/O, so it is shared
//! unchanged between the plain CLI's interactive driver
//! ([`crate::cli::select_component`]) and `adam-tui`.
//!
//! eve backspaces one grapheme cluster via `Intl.Segmenter`
//! (`previousGraphemeBoundary`); adam has no grapheme-segmentation crate in
//! this workspace and the brief forbids adding one, so backspace here removes
//! one `char` (one Unicode scalar value). Rust strings never split a scalar
//! value mid-byte the way JavaScript's UTF-16 offsets can split a surrogate
//! pair, so this matches eve exactly for every single-scalar grapheme
//! (letters, most symbols, most emoji) and only differs for multi-scalar
//! clusters (combining marks, ZWJ emoji sequences), which are not exercised
//! by the ported test suite.

use std::collections::HashSet;

use crate::prompter::PromptOption;

/// Snapshot of the select interaction, advanced by [`reduce_select`].
/// `cursor` indexes the visible (filtered) list; `selected` holds the marked
/// values for a multi-select (a single-select reads the cursor's option at
/// submit instead).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectState {
    pub filter: String,
    pub cursor: usize,
    pub selected: HashSet<String>,
}

/// A virtual row appended to local matches for a non-empty type-ahead query.
pub trait SearchActionOption: Send + Sync {
    fn label(&self, query: &str) -> String;
}

impl<F: Fn(&str) -> String + Send + Sync> SearchActionOption for F {
    fn label(&self, query: &str) -> String {
        self(query)
    }
}

const SEARCH_ACTION_PREFIX: &str = "\0search-action:";

/// Encodes the query behind a virtual search action for picker transport.
pub fn search_action_value(query: &str) -> String {
    format!("{SEARCH_ACTION_PREFIX}{query}")
}

/// Reads a query from a virtual search action value.
pub fn search_action_query(value: &str) -> Option<&str> {
    value.strip_prefix(SEARCH_ACTION_PREFIX)
}

/// Keyboard intents the select reducer understands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SelectEvent {
    Char(String),
    Backspace,
    Clear,
    Up,
    Down,
    Toggle,
}

/// Inputs that stay fixed across a single select session.
pub struct SelectContext<'a> {
    /// Selectable entries, including any disabled ones (the cursor skips them).
    pub options: &'a [PromptOption],
    /// Optional virtual row appended to local matches for a non-empty query.
    pub search_action: Option<&'a dyn SearchActionOption>,
    /// Appends a virtual Submit row after the visible options. The cursor
    /// can land on it (index `visible.len()`, see [`submit_row_index`]) but
    /// it carries no value: `Toggle` ignores it and
    /// [`selected_value_at_cursor`] reads `None`. Multi-selects use it as
    /// the explicit confirm target.
    pub submit_row: bool,
}

impl<'a> SelectContext<'a> {
    pub fn new(options: &'a [PromptOption]) -> Self {
        Self {
            options,
            search_action: None,
            submit_row: false,
        }
    }
}

/// Cursor index of the virtual Submit row: one past the visible options.
pub fn submit_row_index(visible: &[PromptOption]) -> usize {
    visible.len()
}

/// Case-insensitive substring match across an option's label, value, hints,
/// and keywords. An empty query returns every option, so the cursor can
/// always scroll the full list; `featured` only shapes the searchable
/// picker's default viewport, not which rows exist.
pub fn filter_options(
    options: &[PromptOption],
    filter: &str,
    search_action: Option<&dyn SearchActionOption>,
) -> Vec<PromptOption> {
    let query = filter.trim();
    if query.is_empty() {
        return options.to_vec();
    }
    let normalized_query = query.to_lowercase();
    let matches = |option: &&PromptOption| {
        !option.trailing_action
            && (option.label.to_lowercase().contains(&normalized_query)
                || option.value.to_lowercase().contains(&normalized_query)
                || option
                    .hint
                    .as_deref()
                    .is_some_and(|hint| hint.to_lowercase().contains(&normalized_query))
                || option
                    .focus_hint
                    .as_deref()
                    .is_some_and(|hint| hint.to_lowercase().contains(&normalized_query))
                || option
                    .keywords
                    .iter()
                    .any(|keyword| keyword.to_lowercase().contains(&normalized_query)))
    };
    let mut result: Vec<PromptOption> = options.iter().filter(matches).cloned().collect();
    if let Some(search_action) = search_action {
        result.push(PromptOption::new(
            search_action_value(query),
            search_action.label(query),
        ));
    }
    result.extend(
        options
            .iter()
            .filter(|option| option.trailing_action)
            .cloned(),
    );
    result
}

/// A row the cursor can land on: neither disabled nor locked.
fn is_focusable(option: &PromptOption) -> bool {
    !option.disabled && !option.locked
}

/// A focused row the user can select or toggle.
fn is_actionable(option: &PromptOption) -> bool {
    is_focusable(option) && !option.completed
}

/// First focusable index in a visible list. Falls back to the Submit row
/// when every entry is non-interactive and one exists, otherwise to 0.
fn first_focusable_index(visible: &[PromptOption], submit_row: bool) -> usize {
    match visible.iter().position(is_focusable) {
        Some(index) => index,
        None => {
            if submit_row {
                submit_row_index(visible)
            } else {
                0
            }
        }
    }
}

/// Moves the cursor by `delta`, wrapping and skipping non-focusable entries.
/// With a Submit row, the index one past the options is part of the cycle.
fn step_cursor(visible: &[PromptOption], cursor: usize, delta: i64, submit_row: bool) -> usize {
    let total = visible.len() + usize::from(submit_row);
    if total == 0 {
        return cursor;
    }
    let total_i = total as i64;
    let mut next = cursor as i64;
    for _ in 0..total {
        next = (next + delta).rem_euclid(total_i);
        if submit_row && next as usize == submit_row_index(visible) {
            return next as usize;
        }
        if let Some(option) = visible.get(next as usize)
            && is_focusable(option)
        {
            return next as usize;
        }
    }
    cursor
}

/// Advances the interaction state for a single keypress.
///
/// Editing the query (`Char`/`Backspace`) re-homes the cursor onto the first
/// selectable match but leaves marked values intact, so a multi-select keeps
/// its picks while the list is filtered. `Toggle` (space) marks or unmarks
/// the highlighted entry; navigation skips disabled rows.
pub fn reduce_select(
    state: &SelectState,
    event: &SelectEvent,
    context: &SelectContext<'_>,
) -> SelectState {
    let submit_row = context.submit_row;
    match event {
        SelectEvent::Char(char) => {
            let filter = format!("{}{char}", state.filter);
            let visible = filter_options(context.options, &filter, context.search_action);
            SelectState {
                filter,
                cursor: first_focusable_index(&visible, submit_row),
                selected: state.selected.clone(),
            }
        }
        SelectEvent::Backspace => {
            if state.filter.is_empty() {
                return state.clone();
            }
            let mut chars: Vec<char> = state.filter.chars().collect();
            chars.pop();
            let filter: String = chars.into_iter().collect();
            let visible = filter_options(context.options, &filter, context.search_action);
            SelectState {
                filter,
                cursor: first_focusable_index(&visible, submit_row),
                selected: state.selected.clone(),
            }
        }
        SelectEvent::Clear => {
            if state.filter.is_empty() {
                return state.clone();
            }
            let filter = String::new();
            let visible = filter_options(context.options, &filter, context.search_action);
            SelectState {
                filter,
                cursor: first_focusable_index(&visible, submit_row),
                selected: state.selected.clone(),
            }
        }
        SelectEvent::Up | SelectEvent::Down => {
            let visible = filter_options(context.options, &state.filter, context.search_action);
            let delta = if matches!(event, SelectEvent::Up) {
                -1
            } else {
                1
            };
            let cursor = step_cursor(&visible, state.cursor, delta, submit_row);
            if cursor == state.cursor {
                state.clone()
            } else {
                SelectState {
                    cursor,
                    ..state.clone()
                }
            }
        }
        SelectEvent::Toggle => {
            let visible = filter_options(context.options, &state.filter, context.search_action);
            let Some(option) = visible.get(state.cursor) else {
                return state.clone();
            };
            if !is_actionable(option) {
                return state.clone();
            }
            let mut selected = state.selected.clone();
            if selected.contains(&option.value) {
                selected.remove(&option.value);
            } else {
                selected.insert(option.value.clone());
            }
            SelectState {
                selected,
                ..state.clone()
            }
        }
    }
}

/// Inputs to [`initial_select_state`].
#[derive(Default)]
pub struct InitialSelectStateInput<'a> {
    pub filter: Option<&'a str>,
    pub default_value: Option<&'a str>,
    pub initial_values: &'a [String],
    pub search_action: Option<&'a dyn SearchActionOption>,
    pub submit_row: bool,
}

/// Computes the starting state. The cursor lands on `default_value` when it
/// matches a focusable entry, otherwise on the first focusable entry.
/// `initial_values` seed a multi-select's marked set, as do any `locked`
/// options: locked rows are mandatory, so they start selected and the
/// reducer refuses to unmark them.
pub fn initial_select_state(
    options: &[PromptOption],
    input: InitialSelectStateInput<'_>,
) -> SelectState {
    let filter = input.filter.unwrap_or("").to_string();
    let visible = filter_options(options, &filter, input.search_action);
    let mut cursor = first_focusable_index(&visible, input.submit_row);
    if let Some(default_value) = input.default_value
        && let Some(index) = visible
            .iter()
            .position(|option| is_focusable(option) && option.value == default_value)
    {
        cursor = index;
    }
    let mut selected: HashSet<String> = input.initial_values.iter().cloned().collect();
    for option in options.iter().filter(|option| option.locked) {
        selected.insert(option.value.clone());
    }
    SelectState {
        filter,
        cursor,
        selected,
    }
}

/// Value of the highlighted actionable entry, or `None` otherwise.
pub fn selected_value_at_cursor(visible: &[PromptOption], cursor: usize) -> Option<String> {
    visible
        .get(cursor)
        .filter(|option| is_actionable(option))
        .map(|option| option.value.clone())
}

/// Marked values, ordered to match the option list rather than toggle order.
pub fn ordered_selection(options: &[PromptOption], selected: &HashSet<String>) -> Vec<String> {
    options
        .iter()
        .filter(|option| selected.contains(&option.value))
        .map(|option| option.value.clone())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opt(value: &str, label: &str) -> PromptOption {
        PromptOption::new(value, label)
    }

    fn options() -> Vec<PromptOption> {
        vec![
            PromptOption {
                hint: Some("Anthropic".to_string()),
                ..opt("anthropic/claude", "Claude")
            },
            PromptOption {
                hint: Some("OpenAI".to_string()),
                ..opt("openai/gpt", "GPT")
            },
            PromptOption {
                hint: Some("Google".to_string()),
                ..opt("google/gemini", "Gemini")
            },
        ]
    }

    fn initial() -> SelectState {
        SelectState {
            filter: String::new(),
            cursor: 0,
            selected: HashSet::new(),
        }
    }

    mod filter_options_tests {
        use super::*;

        #[test]
        fn returns_every_option_for_an_empty_filter() {
            let options = options();
            assert_eq!(filter_options(&options, "", None).len(), 3);
            assert_eq!(filter_options(&options, "   ", None).len(), 3);
        }

        #[test]
        fn matches_case_insensitively_against_label_value_and_hint() {
            let options = options();
            assert_eq!(
                filter_options(&options, "CLAUDE", None)
                    .iter()
                    .map(|o| o.value.clone())
                    .collect::<Vec<_>>(),
                vec!["anthropic/claude"]
            );
            assert_eq!(
                filter_options(&options, "openai", None)
                    .iter()
                    .map(|o| o.value.clone())
                    .collect::<Vec<_>>(),
                vec!["openai/gpt"]
            );
            assert_eq!(
                filter_options(&options, "google", None)
                    .iter()
                    .map(|o| o.value.clone())
                    .collect::<Vec<_>>(),
                vec!["google/gemini"]
            );
        }

        #[test]
        fn matches_focus_only_hints() {
            let options = vec![PromptOption {
                completed: true,
                focus_hint: Some("Already installed".to_string()),
                ..opt("web", "Web Chat")
            }];
            assert_eq!(filter_options(&options, "installed", None), options);
        }

        #[test]
        fn matches_hidden_keywords_without_filtering_out_trailing_actions() {
            let option = PromptOption {
                keywords: vec!["iMessage".to_string(), "SMS".to_string()],
                ..opt("blooio", "Blooio")
            };
            let done = PromptOption {
                trailing_action: true,
                keywords: vec!["iMessage".to_string()],
                ..opt("done", "Done")
            };
            let list = vec![option.clone(), done.clone()];
            assert_eq!(
                filter_options(&list, " IMESSAGE ", None),
                vec![option.clone(), done.clone()]
            );
            assert_eq!(
                filter_options(&list, "sms", None),
                vec![option, done.clone()]
            );
            assert_eq!(filter_options(&list, "email", None), vec![done]);
        }

        #[test]
        fn returns_nothing_when_no_option_matches() {
            let mut list = options();
            let done = PromptOption {
                trailing_action: true,
                ..opt("done", "Done")
            };
            list.push(done.clone());
            assert_eq!(filter_options(&list, "zzz", None), vec![done]);
        }

        #[test]
        fn appends_the_search_action_after_local_matches() {
            let list = vec![
                opt("veto", "veto"),
                PromptOption {
                    trailing_action: true,
                    ..opt("done", "Done")
                },
            ];
            let action = |query: &str| format!("Search for '{query}'");
            let visible = filter_options(&list, "v", Some(&action));
            assert_eq!(
                visible.iter().map(|o| o.label.clone()).collect::<Vec<_>>(),
                vec!["veto", "Search for 'v'", "Done"]
            );
            assert_eq!(search_action_query(&visible[1].value), Some("v"));
        }

        #[test]
        fn keeps_featured_options_out_of_filtering_an_empty_query_still_returns_the_full_list() {
            let options = vec![
                PromptOption {
                    featured: true,
                    ..opt("anthropic/claude", "Claude")
                },
                opt("openai/gpt", "GPT"),
                opt("google/gemini", "Gemini"),
            ];
            assert_eq!(filter_options(&options, "", None).len(), 3);
            assert_eq!(
                filter_options(&options, "g", None)
                    .iter()
                    .map(|o| o.value.clone())
                    .collect::<Vec<_>>(),
                vec!["openai/gpt", "google/gemini"]
            );
        }

        #[test]
        fn matches_queries_containing_spaces() {
            let options = vec![opt("a", "Claude Sonnet 5"), opt("b", "Claude Opus 4.8")];
            assert_eq!(
                filter_options(&options, "claude s", None)
                    .iter()
                    .map(|o| o.value.clone())
                    .collect::<Vec<_>>(),
                vec!["a"]
            );
        }
    }

    mod reduce_select_tests {
        use super::*;

        #[test]
        fn appends_typed_characters_and_re_homes_the_cursor() {
            let options = options();
            let context = SelectContext::new(&options);
            let next = reduce_select(
                &SelectState {
                    cursor: 2,
                    ..initial()
                },
                &SelectEvent::Char("g".to_string()),
                &context,
            );
            assert_eq!(next.filter, "g");
            assert_eq!(next.cursor, 0);
        }

        #[test]
        fn keeps_marked_values_while_the_query_changes() {
            let options = options();
            let context = SelectContext::new(&options);
            let marked = SelectState {
                filter: String::new(),
                cursor: 0,
                selected: ["openai/gpt".to_string()].into_iter().collect(),
            };
            let next = reduce_select(&marked, &SelectEvent::Char("x".to_string()), &context);
            assert_eq!(
                next.selected,
                ["openai/gpt".to_string()].into_iter().collect()
            );
        }

        #[test]
        fn backspaces_one_grapheme_and_ignores_an_empty_filter() {
            let options = options();
            let context = SelectContext::new(&options);
            assert_eq!(
                reduce_select(&initial(), &SelectEvent::Backspace, &context),
                initial()
            );
            let state = SelectState {
                filter: "\u{1f600}".to_string(),
                cursor: 0,
                selected: HashSet::new(),
            };
            assert_eq!(
                reduce_select(&state, &SelectEvent::Backspace, &context).filter,
                ""
            );
        }

        #[test]
        fn wraps_the_cursor_across_the_visible_list() {
            let options = options();
            let context = SelectContext::new(&options);
            assert_eq!(
                reduce_select(&initial(), &SelectEvent::Up, &context).cursor,
                2
            );
            assert_eq!(
                reduce_select(
                    &SelectState {
                        cursor: 2,
                        ..initial()
                    },
                    &SelectEvent::Down,
                    &context
                )
                .cursor,
                0
            );
        }

        #[test]
        fn skips_disabled_entries_while_navigating() {
            let options = vec![
                opt("a", "A"),
                PromptOption {
                    disabled: true,
                    ..opt("b", "B")
                },
                opt("c", "C"),
            ];
            let context = SelectContext::new(&options);
            assert_eq!(
                reduce_select(
                    &SelectState {
                        cursor: 0,
                        ..initial()
                    },
                    &SelectEvent::Down,
                    &context
                )
                .cursor,
                2
            );
            assert_eq!(
                reduce_select(
                    &SelectState {
                        cursor: 0,
                        ..initial()
                    },
                    &SelectEvent::Up,
                    &context
                )
                .cursor,
                2
            );
        }

        #[test]
        fn lets_the_cursor_focus_completed_entries() {
            let options = vec![
                PromptOption {
                    completed: true,
                    ..opt("installed", "Installed")
                },
                opt("available", "Available"),
            ];
            let context = SelectContext::new(&options);
            assert_eq!(
                reduce_select(
                    &SelectState {
                        cursor: 1,
                        ..initial()
                    },
                    &SelectEvent::Up,
                    &context
                )
                .cursor,
                0
            );
        }

        #[test]
        fn does_not_move_the_cursor_when_nothing_is_visible() {
            let options = options();
            let context = SelectContext::new(&options);
            let state = SelectState {
                filter: "zzz".to_string(),
                ..initial()
            };
            assert_eq!(reduce_select(&state, &SelectEvent::Down, &context), state);
        }

        #[test]
        fn toggles_the_highlighted_entry_into_and_out_of_the_marked_set() {
            let options = options();
            let context = SelectContext::new(&options);
            let marked = reduce_select(
                &SelectState {
                    cursor: 1,
                    ..initial()
                },
                &SelectEvent::Toggle,
                &context,
            );
            assert_eq!(
                marked.selected,
                ["openai/gpt".to_string()].into_iter().collect()
            );
            assert_eq!(
                reduce_select(&marked, &SelectEvent::Toggle, &context).selected,
                HashSet::new()
            );
        }

        #[test]
        fn does_not_toggle_a_disabled_entry() {
            let options = vec![PromptOption {
                disabled: true,
                ..opt("a", "A")
            }];
            let context = SelectContext::new(&options);
            assert_eq!(
                reduce_select(&initial(), &SelectEvent::Toggle, &context)
                    .selected
                    .len(),
                0
            );
        }

        #[test]
        fn does_not_toggle_a_completed_entry() {
            let options = vec![PromptOption {
                completed: true,
                ..opt("installed", "Installed")
            }];
            let context = SelectContext::new(&options);
            assert_eq!(
                reduce_select(&initial(), &SelectEvent::Toggle, &context)
                    .selected
                    .len(),
                0
            );
        }

        #[test]
        fn skips_locked_entries_while_navigating() {
            let options = vec![
                opt("a", "A"),
                PromptOption {
                    locked: true,
                    ..opt("b", "B")
                },
                opt("c", "C"),
            ];
            let context = SelectContext::new(&options);
            assert_eq!(
                reduce_select(
                    &SelectState {
                        cursor: 0,
                        ..initial()
                    },
                    &SelectEvent::Down,
                    &context
                )
                .cursor,
                2
            );
            assert_eq!(
                reduce_select(
                    &SelectState {
                        cursor: 0,
                        ..initial()
                    },
                    &SelectEvent::Up,
                    &context
                )
                .cursor,
                2
            );
        }

        #[test]
        fn does_not_unmark_a_locked_entry() {
            let options = vec![PromptOption {
                locked: true,
                ..opt("a", "A")
            }];
            let context = SelectContext::new(&options);
            let seeded = SelectState {
                filter: String::new(),
                cursor: 0,
                selected: ["a".to_string()].into_iter().collect(),
            };
            assert_eq!(
                reduce_select(&seeded, &SelectEvent::Toggle, &context).selected,
                ["a".to_string()].into_iter().collect()
            );
        }

        #[test]
        fn includes_the_submit_row_in_the_navigation_cycle_when_enabled() {
            let options = options();
            let context = SelectContext {
                options: &options,
                search_action: None,
                submit_row: true,
            };
            assert_eq!(
                reduce_select(
                    &SelectState {
                        cursor: 2,
                        ..initial()
                    },
                    &SelectEvent::Down,
                    &context
                )
                .cursor,
                3
            );
            assert_eq!(
                reduce_select(
                    &SelectState {
                        cursor: 3,
                        ..initial()
                    },
                    &SelectEvent::Down,
                    &context
                )
                .cursor,
                0
            );
            assert_eq!(
                reduce_select(
                    &SelectState {
                        cursor: 0,
                        ..initial()
                    },
                    &SelectEvent::Up,
                    &context
                )
                .cursor,
                3
            );
        }

        #[test]
        fn ignores_toggle_on_the_submit_row() {
            let options = options();
            let context = SelectContext {
                options: &options,
                search_action: None,
                submit_row: true,
            };
            let state = SelectState {
                filter: String::new(),
                cursor: 3,
                selected: ["openai/gpt".to_string()].into_iter().collect(),
            };
            assert_eq!(
                reduce_select(&state, &SelectEvent::Toggle, &context).selected,
                ["openai/gpt".to_string()].into_iter().collect()
            );
        }

        #[test]
        fn re_homes_onto_the_submit_row_when_a_filter_hides_every_option() {
            let options = options();
            let context = SelectContext {
                options: &options,
                search_action: None,
                submit_row: true,
            };
            let next = reduce_select(&initial(), &SelectEvent::Char("z".to_string()), &context);
            assert_eq!(next.cursor, 0);
            assert_eq!(
                selected_value_at_cursor(
                    &filter_options(&options, &next.filter, None),
                    next.cursor
                ),
                None
            );
        }
    }

    mod initial_select_state_tests {
        use super::*;

        #[test]
        fn homes_the_cursor_on_a_matching_default() {
            let options = options();
            let state = initial_select_state(
                &options,
                InitialSelectStateInput {
                    default_value: Some("google/gemini"),
                    ..Default::default()
                },
            );
            assert_eq!(
                state,
                SelectState {
                    filter: String::new(),
                    cursor: 2,
                    selected: HashSet::new()
                }
            );
        }

        #[test]
        fn falls_back_to_the_first_selectable_entry_without_a_default() {
            let options = vec![
                PromptOption {
                    disabled: true,
                    ..opt("a", "A")
                },
                opt("b", "B"),
            ];
            let state = initial_select_state(&options, InitialSelectStateInput::default());
            assert_eq!(state.cursor, 1);
        }

        #[test]
        fn seeds_the_marked_set_from_initial_values() {
            let options = options();
            let values = ["openai/gpt".to_string()];
            let state = initial_select_state(
                &options,
                InitialSelectStateInput {
                    initial_values: &values,
                    ..Default::default()
                },
            );
            assert_eq!(
                state.selected,
                ["openai/gpt".to_string()].into_iter().collect()
            );
        }

        #[test]
        fn seeds_locked_options_as_selected_and_skips_them_with_the_cursor() {
            let options = vec![
                opt("a", "A"),
                PromptOption {
                    locked: true,
                    ..opt("b", "B")
                },
            ];
            let state = initial_select_state(&options, InitialSelectStateInput::default());
            assert_eq!(state.selected, ["b".to_string()].into_iter().collect());
            assert_eq!(state.cursor, 0);
        }

        #[test]
        fn homes_onto_the_submit_row_when_every_option_is_disabled() {
            let options = vec![
                PromptOption {
                    disabled: true,
                    ..opt("a", "A")
                },
                PromptOption {
                    disabled: true,
                    ..opt("b", "B")
                },
            ];
            let state = initial_select_state(
                &options,
                InitialSelectStateInput {
                    submit_row: true,
                    ..Default::default()
                },
            );
            assert_eq!(state.cursor, 2);
        }

        #[test]
        fn merges_locked_options_with_initial_values() {
            let options = vec![
                opt("a", "A"),
                PromptOption {
                    locked: true,
                    ..opt("b", "B")
                },
            ];
            let values = ["a".to_string()];
            let state = initial_select_state(
                &options,
                InitialSelectStateInput {
                    initial_values: &values,
                    ..Default::default()
                },
            );
            let mut sorted: Vec<String> = state.selected.into_iter().collect();
            sorted.sort();
            assert_eq!(sorted, vec!["a".to_string(), "b".to_string()]);
        }
    }

    #[test]
    fn reads_the_highlighted_value_or_none_when_it_is_not_actionable() {
        let options = options();
        assert_eq!(
            selected_value_at_cursor(&options, 1),
            Some("openai/gpt".to_string())
        );
        assert_eq!(
            selected_value_at_cursor(
                &[PromptOption {
                    disabled: true,
                    ..opt("a", "A")
                }],
                0
            ),
            None
        );
        assert_eq!(
            selected_value_at_cursor(
                &[PromptOption {
                    locked: true,
                    ..opt("a", "A")
                }],
                0
            ),
            None
        );
        assert_eq!(
            selected_value_at_cursor(
                &[PromptOption {
                    completed: true,
                    ..opt("a", "A")
                }],
                0
            ),
            None
        );
    }

    #[test]
    fn orders_the_marked_set_to_match_the_option_list() {
        let options = options();
        let selected: HashSet<String> =
            ["google/gemini".to_string(), "anthropic/claude".to_string()]
                .into_iter()
                .collect();
        assert_eq!(
            ordered_selection(&options, &selected),
            vec!["anthropic/claude".to_string(), "google/gemini".to_string()]
        );
    }
}
