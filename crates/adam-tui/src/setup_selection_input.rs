//! Port of eve's `cli/dev/tui/setup-selection-input.ts`: the shared navigation grammar and key
//! reducer behind every setup select (single, stacked, task-list, search, multi, searchable-multi).
//!
//! eve's file leans on `#setup/cli/select-state.js` for the underlying cursor/filter/selection
//! machinery (`SelectState`, `reduceSelect`, `filterOptions`, ...). That module is not one of the
//! files assigned to this port and nothing else in `adam-tui` yet carries its full behaviour —
//! `crate::setup_panel::SelectState`/`SetupPanelOption` are a *simpler* pair built for
//! `setup-panel.ts`'s own needs and lack the `completed`/`locked`/`trailingAction`/`keywords`
//! fields this reducer's parity depends on (see `setup-selection-input.test.ts`'s `completed`
//! row and locked-row expectations). So this module ports eve's `select-state.ts` inline, under
//! an `Selection`-prefixed vocabulary (`SelectionOption`, `SelectionState`, ...) that stays
//! distinct from `setup_panel`'s menu atoms rather than colliding with them.

use std::collections::HashSet;
use std::sync::Arc;

use crate::line_editor::previous_grapheme_boundary;
use crate::setup_flow::NavigationDirection;
use crate::stream_format::{TerminalKey, TextFraming};

// ---------------------------------------------------------------------------------------------
// Port of eve's `setup/cli/select-state.ts` (a dependency of this file, not itself assigned here)
// ---------------------------------------------------------------------------------------------

/// A selectable row: eve's `PromptOption<string>`, shared with the panel painter.
pub type SelectionOption = crate::setup_panel::SetupPanelOption;

/// The live cursor/filter/selection state of a select interaction (eve's `SelectState`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SelectionState {
    /// The current query.
    pub filter: String,
    /// The focused row, as an index into the *visible* (filtered) rows; `visible.len()` is the
    /// virtual Submit row when one exists.
    pub cursor: usize,
    /// The marked values, for a multi-select.
    pub selected: HashSet<String>,
}

/// A virtual row appended to local matches for a non-empty type-ahead query (eve's
/// `SearchActionOption`).
#[derive(Clone)]
pub struct SearchActionOption {
    label_fn: Arc<dyn Fn(&str) -> String + Send + Sync>,
}

impl SearchActionOption {
    /// Builds a search action whose row label is computed from the live query.
    #[must_use]
    pub fn new(label_fn: impl Fn(&str) -> String + Send + Sync + 'static) -> Self {
        Self {
            label_fn: Arc::new(label_fn),
        }
    }

    /// The row's label for `query`.
    #[must_use]
    pub fn label(&self, query: &str) -> String {
        (self.label_fn)(query)
    }
}

impl std::fmt::Debug for SearchActionOption {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("SearchActionOption").finish()
    }
}

const SEARCH_ACTION_PREFIX: &str = "\0search-action:";

/// eve's `searchActionValue`: encodes a query behind a virtual search action for picker
/// transport.
#[must_use]
pub fn search_action_value(query: &str) -> String {
    format!("{SEARCH_ACTION_PREFIX}{query}")
}

/// eve's `searchActionQuery`: reads a query from a virtual search action value.
#[must_use]
pub fn search_action_query(value: &str) -> Option<&str> {
    value.strip_prefix(SEARCH_ACTION_PREFIX)
}

/// eve's `submitRowIndex`: the cursor index of the virtual Submit row, one past the visible
/// options.
#[must_use]
pub fn submit_row_index(visible: &[SelectionOption]) -> usize {
    visible.len()
}

/// eve's `filterOptions`: case-insensitive substring match across an option's label, value,
/// hint, focus hint and keywords. An empty query returns every option.
#[must_use]
pub fn filter_selection_options(
    options: &[SelectionOption],
    filter: &str,
    search_action: Option<&SearchActionOption>,
) -> Vec<SelectionOption> {
    let query = filter.trim();
    if query.is_empty() {
        return options.to_vec();
    }
    let needle = query.to_lowercase();
    let matches_needle = |option: &SelectionOption| -> bool {
        option.label.to_lowercase().contains(&needle)
            || option.value.to_lowercase().contains(&needle)
            || option
                .hint
                .as_deref()
                .is_some_and(|hint| hint.to_lowercase().contains(&needle))
            || option
                .focus_hint
                .as_deref()
                .is_some_and(|hint| hint.to_lowercase().contains(&needle))
            || option
                .keywords
                .iter()
                .any(|keyword| keyword.to_lowercase().contains(&needle))
    };
    let mut matches: Vec<SelectionOption> = options
        .iter()
        .filter(|option| !option.trailing_action && matches_needle(option))
        .cloned()
        .collect();
    if let Some(action) = search_action {
        matches.push(SelectionOption {
            value: search_action_value(query),
            label: action.label(query),
            ..SelectionOption::default()
        });
    }
    matches.extend(
        options
            .iter()
            .filter(|option| option.trailing_action)
            .cloned(),
    );
    matches
}

/// A row the cursor can land on: neither disabled nor locked.
fn is_focusable(option: &SelectionOption) -> bool {
    !option.disabled && !option.locked
}

/// A focused row the user can select or toggle.
fn is_actionable(option: &SelectionOption) -> bool {
    is_focusable(option) && !option.completed
}

/// First focusable index in a visible list; falls back to the Submit row when every entry is
/// non-interactive and one exists, otherwise to 0.
fn first_focusable_index(visible: &[SelectionOption], submit_row: bool) -> usize {
    match visible.iter().position(is_focusable) {
        Some(index) => index,
        None if submit_row => submit_row_index(visible),
        None => 0,
    }
}

/// Moves the cursor by `delta`, wrapping and skipping non-focusable entries. With a Submit row,
/// the index one past the options is part of the cycle.
fn step_cursor(
    visible: &[SelectionOption],
    cursor: usize,
    delta: isize,
    submit_row: bool,
) -> usize {
    let total = visible.len() + usize::from(submit_row);
    if total == 0 {
        return cursor;
    }
    let mut next = cursor;
    for _ in 0..total {
        next = (next as isize + delta).rem_euclid(total as isize) as usize;
        if submit_row && next == submit_row_index(visible) {
            return next;
        }
        if let Some(option) = visible.get(next)
            && is_focusable(option)
        {
            return next;
        }
    }
    cursor
}

/// Keyboard intents the select reducer understands (eve's `SelectEvent`).
#[derive(Clone, Debug)]
pub enum SelectionEvent {
    /// A printable character typed into the filter.
    Char(char),
    /// Deletes the last grapheme of the filter.
    Backspace,
    /// Deletes the previous readline-style word of the filter.
    DeleteWordBackward,
    /// Clears the filter entirely.
    Clear,
    /// Moves the cursor up.
    Up,
    /// Moves the cursor down.
    Down,
    /// Marks or unmarks the highlighted row.
    Toggle,
}

/// Inputs that stay fixed across a single select session (eve's `SelectContext`).
#[derive(Clone, Copy)]
pub struct SelectionContext<'a> {
    /// Selectable entries, including any disabled ones (the cursor skips them).
    pub options: &'a [SelectionOption],
    /// Optional virtual row appended to local matches for a non-empty query.
    pub search_action: Option<&'a SearchActionOption>,
    /// Appends a virtual Submit row after the visible options.
    pub submit_row: bool,
}

fn move_cursor(
    state: &SelectionState,
    context: &SelectionContext<'_>,
    delta: isize,
) -> SelectionState {
    let visible = filter_selection_options(context.options, &state.filter, context.search_action);
    let cursor = step_cursor(&visible, state.cursor, delta, context.submit_row);
    if cursor == state.cursor {
        state.clone()
    } else {
        SelectionState {
            cursor,
            ..state.clone()
        }
    }
}

fn set_filter(
    state: &SelectionState,
    context: &SelectionContext<'_>,
    filter: String,
) -> SelectionState {
    let visible = filter_selection_options(context.options, &filter, context.search_action);
    let cursor = first_focusable_index(&visible, context.submit_row);
    SelectionState {
        filter,
        cursor,
        selected: state.selected.clone(),
    }
}

/// eve's `reduceSelect`: advances the interaction state for a single keypress.
///
/// Editing the query (`Char`/`Backspace`) re-homes the cursor onto the first selectable match but
/// leaves marked values intact, so a multi-select keeps its picks while the list is filtered.
/// `Toggle` (space) marks or unmarks the highlighted entry; navigation skips disabled rows.
#[must_use]
pub fn reduce_selection(
    state: &SelectionState,
    event: SelectionEvent,
    context: &SelectionContext<'_>,
) -> SelectionState {
    match event {
        SelectionEvent::Char(char) => {
            let mut filter = state.filter.clone();
            filter.push(char);
            set_filter(state, context, filter)
        }
        SelectionEvent::Backspace => {
            if state.filter.is_empty() {
                return state.clone();
            }
            let boundary = previous_grapheme_boundary(&state.filter, state.filter.len());
            set_filter(state, context, state.filter[..boundary].to_string())
        }
        SelectionEvent::DeleteWordBackward => {
            if state.filter.is_empty() {
                return state.clone();
            }
            let line = crate::line_editor::line_of(state.filter.as_str());
            let start = crate::line_editor::move_word_backward(&line).cursor();
            set_filter(state, context, state.filter[..start].to_string())
        }
        SelectionEvent::Clear => {
            if state.filter.is_empty() {
                return state.clone();
            }
            set_filter(state, context, String::new())
        }
        SelectionEvent::Up => move_cursor(state, context, -1),
        SelectionEvent::Down => move_cursor(state, context, 1),
        SelectionEvent::Toggle => {
            let visible =
                filter_selection_options(context.options, &state.filter, context.search_action);
            let Some(option) = visible.get(state.cursor) else {
                return state.clone();
            };
            if !is_actionable(option) {
                return state.clone();
            }
            let mut selected = state.selected.clone();
            if !selected.remove(&option.value) {
                selected.insert(option.value.clone());
            }
            SelectionState {
                selected,
                ..state.clone()
            }
        }
    }
}

/// Inputs to [`initial_selection_state`] (eve's `initialSelectState` parameter object).
#[derive(Default)]
pub struct InitialSelectionStateInput<'a> {
    /// The rows.
    pub options: &'a [SelectionOption],
    /// The starting query.
    pub filter: &'a str,
    /// The row selected when the cursor doesn't otherwise land on one.
    pub default_value: Option<&'a str>,
    /// Values that seed a multi-select's marked set.
    pub initial_values: &'a [String],
    /// Optional virtual row appended to local matches for a non-empty query.
    pub search_action: Option<&'a SearchActionOption>,
    /// Whether a virtual Submit row is appended after the visible options.
    pub submit_row: bool,
}

/// eve's `initialSelectState`: the cursor lands on `default_value` when it matches a focusable
/// entry, otherwise on the first focusable entry. `initial_values` seed a multi-select's marked
/// set, as do any locked options — locked rows are mandatory, so they start selected and the
/// reducer refuses to unmark them.
#[must_use]
pub fn initial_selection_state(input: InitialSelectionStateInput<'_>) -> SelectionState {
    let filter = input.filter.to_string();
    let visible = filter_selection_options(input.options, &filter, input.search_action);
    let mut cursor = first_focusable_index(&visible, input.submit_row);
    if let Some(default_value) = input.default_value
        && let Some(index) = visible
            .iter()
            .position(|option| is_focusable(option) && option.value == default_value)
    {
        cursor = index;
    }
    let mut selected: HashSet<String> = input.initial_values.iter().cloned().collect();
    selected.extend(
        input
            .options
            .iter()
            .filter(|option| option.locked)
            .map(|option| option.value.clone()),
    );
    SelectionState {
        filter,
        cursor,
        selected,
    }
}

/// eve's `selectValueAtCursor`: the value of the highlighted actionable entry, or `None`
/// otherwise.
#[must_use]
pub fn selection_value_at_cursor(visible: &[SelectionOption], cursor: usize) -> Option<String> {
    visible
        .get(cursor)
        .filter(|option| is_actionable(option))
        .map(|option| option.value.clone())
}

/// eve's `orderedSelection`: marked values, ordered to match the option list rather than toggle
/// order.
#[must_use]
pub fn ordered_selection(options: &[SelectionOption], selected: &HashSet<String>) -> Vec<String> {
    options
        .iter()
        .filter(|option| selected.contains(&option.value))
        .map(|option| option.value.clone())
        .collect()
}

// ---------------------------------------------------------------------------------------------
// Port of eve's `cli/dev/tui/setup-selection-input.ts`
// ---------------------------------------------------------------------------------------------

/// Shared navigation grammar for setup selects, actions, and editable selects (eve's
/// `SetupSelectionIntent`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetupSelectionIntent {
    /// Esc or Ctrl+C.
    Cancel,
    /// Arrow keys, Ctrl+P/Ctrl+N, or (outside a searchable field) vim's j/k.
    Move(MoveDirection),
    /// Ctrl+R.
    Repaint,
    /// Enter.
    Submit,
}

/// Which way a [`SetupSelectionIntent::Move`] goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MoveDirection {
    /// Up / Ctrl+P / `k`.
    Up,
    /// Down / Ctrl+N / `j`.
    Down,
}

/// eve's `setupSelectionIntent`: maps terminal keys to the intents every setup selection surface
/// shares. `text_navigation` enables the vim-style `j`/`k` fallback for surfaces where those
/// characters aren't live filter input (non-searchable selects).
#[must_use]
pub fn setup_selection_intent(
    key: &TerminalKey,
    text_navigation: bool,
) -> Option<SetupSelectionIntent> {
    if text_navigation
        && let TerminalKey::Text {
            value,
            framing: TextFraming::Unframed,
        } = key
    {
        if value == "k" {
            return Some(SetupSelectionIntent::Move(MoveDirection::Up));
        }
        if value == "j" {
            return Some(SetupSelectionIntent::Move(MoveDirection::Down));
        }
    }

    match key {
        TerminalKey::CtrlC | TerminalKey::Escape => Some(SetupSelectionIntent::Cancel),
        TerminalKey::Up | TerminalKey::CtrlP => Some(SetupSelectionIntent::Move(MoveDirection::Up)),
        TerminalKey::Down | TerminalKey::CtrlN => {
            Some(SetupSelectionIntent::Move(MoveDirection::Down))
        }
        TerminalKey::CtrlR => Some(SetupSelectionIntent::Repaint),
        TerminalKey::Enter => Some(SetupSelectionIntent::Submit),
        _ => None,
    }
}

/// The result of [`reduce_setup_select_input`] (eve's `SetupSelectInputResult`).
#[derive(Clone, Debug, PartialEq)]
pub enum SetupSelectInputResult {
    /// The user backed out.
    Cancel,
    /// The panel should redraw without changing state.
    Repaint,
    /// The select's live state advanced.
    Update {
        /// The new state.
        select: SelectionState,
    },
    /// The user chose these values.
    Submit {
        /// The chosen values, in option order.
        values: Vec<String>,
    },
    /// A message the panel should show without changing state.
    Error {
        /// The message.
        message: String,
    },
    /// The user moved through an enclosing batch-planner journey (Left/Right) instead of
    /// answering. Only reachable when [`SetupSelectInputState::navigation`] allows that
    /// direction (eve computes this in `terminal-renderer.ts`'s `#readSetupSelect` ahead of
    /// calling `reduceSetupSelectInput`; this port folds it into the reducer itself so the
    /// whole key grammar stays in one pure, unit-testable function).
    Navigate {
        /// Which way.
        direction: NavigationDirection,
        /// The values selected at the time (empty for a single-select surface).
        values: Vec<String>,
    },
    /// The key does not apply to this surface.
    Ignore,
}

/// Which directions an enclosing batch-planner journey currently allows this select to move,
/// via the Left/Right keys (eve's `plannerStep.activeStep`/`firstNavigableStep`/`steps.length`
/// bounds check, computed by the caller and passed in as two booleans).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SetupSelectNavigation {
    /// Left arrow steps back.
    pub can_go_back: bool,
    /// Right arrow skips forward.
    pub can_go_forward: bool,
}

/// Which of the six setup select surfaces `reduce_setup_select_input` is driving (eve's
/// `SetupSingleSelectInput`/`SetupMultiSelectInput` discriminants).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetupSelectInputKind {
    /// A plain list.
    Single,
    /// Rows stacked with their descriptions.
    Stacked,
    /// Rows rendered as a checklist of tasks.
    TaskList,
    /// A filterable list.
    Search,
    /// A checklist.
    Multi {
        /// Whether at least one row must be checked before Enter submits.
        required: bool,
        /// When set, Enter (and Space) always toggles the row under the cursor instead of
        /// requiring the cursor to reach the Submit row first.
        planner_navigation: bool,
    },
    /// A filterable checklist.
    SearchableMulti {
        /// Whether at least one row must be checked before Enter submits.
        required: bool,
        /// When set, Enter (and Space) always toggles the row under the cursor instead of
        /// requiring the cursor to reach the Submit row first.
        planner_navigation: bool,
    },
}

impl SetupSelectInputKind {
    /// eve's `isMultiSelect`.
    #[must_use]
    pub fn is_multi_select(self) -> bool {
        matches!(self, Self::Multi { .. } | Self::SearchableMulti { .. })
    }

    /// eve's `isSearchableSelect`.
    #[must_use]
    pub fn is_searchable_select(self) -> bool {
        matches!(self, Self::Search | Self::SearchableMulti { .. })
    }

    fn planner_navigation(self) -> bool {
        match self {
            Self::Multi {
                planner_navigation, ..
            }
            | Self::SearchableMulti {
                planner_navigation, ..
            } => planner_navigation,
            _ => false,
        }
    }

    fn required(self) -> bool {
        match self {
            Self::Multi { required, .. } | Self::SearchableMulti { required, .. } => required,
            _ => false,
        }
    }
}

/// The full input to [`reduce_setup_select_input`] (eve's `SetupSelectInputState`).
pub struct SetupSelectInputState<'a> {
    /// The key that was pressed.
    pub key: TerminalKey,
    /// The rows.
    pub options: &'a [SelectionOption],
    /// Optional virtual row appended to local matches for a non-empty query.
    pub search_action: Option<&'a SearchActionOption>,
    /// The live selection state.
    pub select: SelectionState,
    /// Which surface is being driven.
    pub kind: SetupSelectInputKind,
    /// Batch-planner navigation bounds, if this select sits inside a multi-step journey.
    /// `None` when the select is not part of a planner (Left/Right then fall through to the
    /// ordinary grammar, same as eve when `opts.navigation` is absent).
    pub navigation: Option<SetupSelectNavigation>,
}

fn updated_select(
    input: &SetupSelectInputState<'_>,
    event: SelectionEvent,
) -> SetupSelectInputResult {
    let context = SelectionContext {
        options: input.options,
        search_action: input.search_action,
        submit_row: input.kind.is_multi_select() && !input.kind.planner_navigation(),
    };
    SetupSelectInputResult::Update {
        select: reduce_selection(&input.select, event, &context),
    }
}

fn submit_setup_select(input: &SetupSelectInputState<'_>) -> SetupSelectInputResult {
    let visible = if input.kind.is_searchable_select() {
        filter_selection_options(input.options, &input.select.filter, input.search_action)
    } else {
        input.options.to_vec()
    };
    if input.kind.is_multi_select() {
        if input.kind.planner_navigation() {
            return updated_select(input, SelectionEvent::Toggle);
        }
        if input.select.cursor != submit_row_index(&visible) {
            return updated_select(input, SelectionEvent::Toggle);
        }
        if input.kind.required() && input.select.selected.is_empty() {
            return SetupSelectInputResult::Error {
                message: "Select at least one option, then submit.".to_string(),
            };
        }
        return SetupSelectInputResult::Submit {
            values: ordered_selection(input.options, &input.select.selected),
        };
    }

    if let Some(value) = selection_value_at_cursor(&visible, input.select.cursor) {
        return SetupSelectInputResult::Submit {
            values: vec![value],
        };
    }
    if visible
        .get(input.select.cursor)
        .is_some_and(|option| option.completed)
    {
        return SetupSelectInputResult::Ignore;
    }
    SetupSelectInputResult::Error {
        message: "Type to match an option, then press enter.".to_string(),
    }
}

fn edit_setup_select(input: &SetupSelectInputState<'_>) -> SetupSelectInputResult {
    match &input.key {
        TerminalKey::AltBackspace => {
            if input.kind.is_searchable_select() {
                updated_select(input, SelectionEvent::DeleteWordBackward)
            } else {
                SetupSelectInputResult::Ignore
            }
        }
        TerminalKey::Backspace => {
            if input.kind.is_searchable_select() {
                updated_select(input, SelectionEvent::Backspace)
            } else {
                SetupSelectInputResult::Ignore
            }
        }
        TerminalKey::Text { value, framing } => {
            if *framing == TextFraming::Unframed && input.kind.is_multi_select() && value == " " {
                return updated_select(input, SelectionEvent::Toggle);
            }
            if !input.kind.is_searchable_select() {
                return SetupSelectInputResult::Ignore;
            }
            let mut select = input.select.clone();
            let context = SelectionContext {
                options: input.options,
                search_action: input.search_action,
                submit_row: input.kind.is_multi_select() && !input.kind.planner_navigation(),
            };
            for char in value.replace('\n', " ").chars() {
                if char >= ' ' && char != '\u{7f}' {
                    select = reduce_selection(&select, SelectionEvent::Char(char), &context);
                }
            }
            SetupSelectInputResult::Update { select }
        }
        _ => SetupSelectInputResult::Ignore,
    }
}

/// eve's `reduceSetupSelectInput`: the pure key transition for a setup select. Rendering and
/// lifecycle stay outside.
#[must_use]
pub fn reduce_setup_select_input(input: &SetupSelectInputState<'_>) -> SetupSelectInputResult {
    // eve's `plannerDirection` bounds check, computed ahead of `reduceSetupSelectInput` in
    // `terminal-renderer.ts`'s `#readSetupSelect`; this port folds it into the reducer itself
    // (see `SetupSelectInputResult::Navigate`'s doc) so the whole grammar is one pure function.
    if let Some(navigation) = input.navigation {
        let direction = match input.key {
            TerminalKey::Left if navigation.can_go_back => Some(NavigationDirection::Back),
            TerminalKey::Right if navigation.can_go_forward => Some(NavigationDirection::Forward),
            _ => None,
        };
        if let Some(direction) = direction {
            let values = if input.kind.is_multi_select() {
                ordered_selection(input.options, &input.select.selected)
            } else {
                Vec::new()
            };
            return SetupSelectInputResult::Navigate { direction, values };
        }
    }

    let intent = setup_selection_intent(&input.key, !input.kind.is_searchable_select());
    match intent {
        Some(SetupSelectionIntent::Cancel) => {
            if matches!(input.key, TerminalKey::Escape)
                && input.kind.is_searchable_select()
                && !input.select.filter.is_empty()
            {
                return updated_select(input, SelectionEvent::Clear);
            }
            SetupSelectInputResult::Cancel
        }
        Some(SetupSelectionIntent::Repaint) => SetupSelectInputResult::Repaint,
        Some(SetupSelectionIntent::Move(direction)) => updated_select(
            input,
            match direction {
                MoveDirection::Up => SelectionEvent::Up,
                MoveDirection::Down => SelectionEvent::Down,
            },
        ),
        Some(SetupSelectionIntent::Submit) => submit_setup_select(input),
        None => edit_setup_select(input),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(value: &str) -> TerminalKey {
        TerminalKey::Text {
            value: value.to_string(),
            framing: TextFraming::Unframed,
        }
    }

    fn pasted(value: &str) -> TerminalKey {
        TerminalKey::Text {
            value: value.to_string(),
            framing: TextFraming::BracketedPaste,
        }
    }

    fn options(values: &[(&str, &str)]) -> Vec<SelectionOption> {
        values
            .iter()
            .map(|(value, label)| SelectionOption::new(*value, *label))
            .collect()
    }

    fn init(options: &[SelectionOption]) -> SelectionState {
        initial_selection_state(InitialSelectionStateInput {
            options,
            ..Default::default()
        })
    }

    #[test]
    fn shares_cancellation_navigation_repaint_and_submit_semantics() {
        assert_eq!(
            setup_selection_intent(&TerminalKey::Escape, false),
            Some(SetupSelectionIntent::Cancel)
        );
        assert_eq!(
            setup_selection_intent(&TerminalKey::CtrlC, false),
            Some(SetupSelectionIntent::Cancel)
        );
        assert_eq!(
            setup_selection_intent(&TerminalKey::Up, false),
            Some(SetupSelectionIntent::Move(MoveDirection::Up))
        );
        assert_eq!(
            setup_selection_intent(&TerminalKey::Down, false),
            Some(SetupSelectionIntent::Move(MoveDirection::Down))
        );
        assert_eq!(
            setup_selection_intent(&TerminalKey::CtrlP, false),
            Some(SetupSelectionIntent::Move(MoveDirection::Up))
        );
        assert_eq!(
            setup_selection_intent(&TerminalKey::CtrlN, false),
            Some(SetupSelectionIntent::Move(MoveDirection::Down))
        );
        assert_eq!(
            setup_selection_intent(&text("k"), true),
            Some(SetupSelectionIntent::Move(MoveDirection::Up))
        );
        assert_eq!(
            setup_selection_intent(&text("j"), true),
            Some(SetupSelectionIntent::Move(MoveDirection::Down))
        );
        assert_eq!(
            setup_selection_intent(&TerminalKey::CtrlR, false),
            Some(SetupSelectionIntent::Repaint)
        );
        assert_eq!(
            setup_selection_intent(&TerminalKey::Enter, false),
            Some(SetupSelectionIntent::Submit)
        );
    }

    #[test]
    fn upstream_terminal_editing_deletes_search_word_and_preserves_marks() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let key = crate::stream_format::terminal_key_from_event(KeyEvent::new(
            KeyCode::Backspace,
            KeyModifiers::ALT,
        ));
        let options = options(&[("claude", "Claude Sonnet"), ("other", "Other")]);
        let selected = HashSet::from(["other".to_string()]);
        for kind in [
            SetupSelectInputKind::Search,
            SetupSelectInputKind::SearchableMulti {
                required: false,
                planner_navigation: false,
            },
        ] {
            let result = reduce_setup_select_input(&SetupSelectInputState {
                key: key.clone(),
                options: &options,
                search_action: None,
                select: SelectionState {
                    filter: "claude sonnet".into(),
                    cursor: 1,
                    selected: selected.clone(),
                },
                kind,
                navigation: None,
            });
            let SetupSelectInputResult::Update { select } = result else {
                panic!("expected searchable edit")
            };
            assert_eq!(select.filter, "claude ");
            assert_eq!(select.cursor, 0);
            assert_eq!(select.selected, selected);
        }
        assert_eq!(
            reduce_setup_select_input(&SetupSelectInputState {
                key,
                options: &options,
                search_action: None,
                select: init(&options),
                kind: SetupSelectInputKind::Single,
                navigation: None,
            }),
            SetupSelectInputResult::Ignore
        );
    }

    #[test]
    fn leaves_text_editing_keys_to_the_active_selection_surface() {
        assert_eq!(setup_selection_intent(&text("a"), false), None);
        assert_eq!(setup_selection_intent(&TerminalKey::Backspace, false), None);
    }

    #[test]
    fn submits_single_selects_and_ignores_completed_rows() {
        let options = vec![
            SelectionOption::new("done", "Done").completed(),
            SelectionOption::new("web", "Web Chat"),
        ];
        let completed = init(&options);
        assert_eq!(
            reduce_setup_select_input(&SetupSelectInputState {
                key: TerminalKey::Enter,
                options: &options,
                search_action: None,
                select: completed.clone(),
                kind: SetupSelectInputKind::Single,
                navigation: None,
            }),
            SetupSelectInputResult::Ignore
        );

        assert_eq!(
            reduce_setup_select_input(&SetupSelectInputState {
                navigation: None,
                key: TerminalKey::Enter,
                options: &options,
                search_action: None,
                select: SelectionState {
                    cursor: 1,
                    ..completed
                },
                kind: SetupSelectInputKind::Single,
            }),
            SetupSelectInputResult::Submit {
                values: vec!["web".to_string()]
            }
        );
    }

    #[test]
    fn requires_a_marked_value_before_submitting_a_required_multi_select() {
        let options = options(&[("web", "Web Chat")]);
        let select = initial_selection_state(InitialSelectionStateInput {
            options: &options,
            submit_row: true,
            ..Default::default()
        });
        assert_eq!(
            reduce_setup_select_input(&SetupSelectInputState {
                navigation: None,
                key: TerminalKey::Enter,
                options: &options,
                search_action: None,
                select: SelectionState {
                    cursor: 1,
                    ..select
                },
                kind: SetupSelectInputKind::Multi {
                    required: true,
                    planner_navigation: false,
                },
            }),
            SetupSelectInputResult::Error {
                message: "Select at least one option, then submit.".to_string()
            }
        );
    }

    #[test]
    fn uses_jk_navigation_only_for_non_searchable_selections() {
        let opts = options(&[("first", "First"), ("second", "Second")]);
        let initial = init(&opts);
        let moved = reduce_setup_select_input(&SetupSelectInputState {
            key: text("j"),
            options: &opts,
            search_action: None,
            select: initial.clone(),
            kind: SetupSelectInputKind::Single,
            navigation: None,
        });
        let SetupSelectInputResult::Update {
            select: moved_select,
        } = moved
        else {
            panic!("expected update");
        };
        assert_eq!(moved_select.cursor, 1);

        let back = reduce_setup_select_input(&SetupSelectInputState {
            key: text("k"),
            options: &opts,
            search_action: None,
            select: moved_select,
            kind: SetupSelectInputKind::Single,
            navigation: None,
        });
        let SetupSelectInputResult::Update {
            select: back_select,
        } = back
        else {
            panic!("expected update");
        };
        assert_eq!(back_select.cursor, 0);

        let searched = reduce_setup_select_input(&SetupSelectInputState {
            key: text("j"),
            options: &opts,
            search_action: None,
            select: initial,
            kind: SetupSelectInputKind::Search,
            navigation: None,
        });
        let SetupSelectInputResult::Update {
            select: searched_select,
        } = searched
        else {
            panic!("expected update");
        };
        assert_eq!(searched_select.filter, "j");
    }

    #[test]
    fn uses_enter_to_toggle_a_planner_checklist() {
        let opts = options(&[("web", "Web Chat")]);
        let toggled = reduce_setup_select_input(&SetupSelectInputState {
            navigation: None,
            key: TerminalKey::Enter,
            options: &opts,
            search_action: None,
            select: init(&opts),
            kind: SetupSelectInputKind::SearchableMulti {
                required: false,
                planner_navigation: true,
            },
        });
        let SetupSelectInputResult::Update { select } = toggled else {
            panic!("expected update");
        };
        assert!(select.selected.contains("web"));
    }

    #[test]
    fn also_uses_space_to_toggle_a_planner_checklist() {
        let opts = options(&[("web", "Web Chat")]);
        let toggled = reduce_setup_select_input(&SetupSelectInputState {
            navigation: None,
            key: text(" "),
            options: &opts,
            search_action: None,
            select: init(&opts),
            kind: SetupSelectInputKind::SearchableMulti {
                required: false,
                planner_navigation: true,
            },
        });
        let SetupSelectInputResult::Update { select } = toggled else {
            panic!("expected update");
        };
        assert!(select.selected.contains("web"));
    }

    #[test]
    fn applies_filter_text_and_submits_the_visible_match() {
        let opts = options(&[("web", "Web Chat"), ("slack", "Slack")]);
        let initial = init(&opts);
        let filtered = reduce_setup_select_input(&SetupSelectInputState {
            key: text("s"),
            options: &opts,
            search_action: None,
            select: initial,
            kind: SetupSelectInputKind::Search,
            navigation: None,
        });
        let SetupSelectInputResult::Update {
            select: filtered_select,
        } = filtered
        else {
            panic!("expected update");
        };
        assert_eq!(filtered_select.filter, "s");
        assert_eq!(
            reduce_setup_select_input(&SetupSelectInputState {
                key: TerminalKey::Enter,
                options: &opts,
                search_action: None,
                select: filtered_select,
                kind: SetupSelectInputKind::Search,
                navigation: None,
            }),
            SetupSelectInputResult::Submit {
                values: vec!["slack".to_string()]
            }
        );
    }

    #[test]
    fn clears_a_searchable_filter_with_escape_before_cancelling_the_panel() {
        let opts = options(&[("recent", "recent-agent"), ("older", "older-agent")]);
        let searched = initial_selection_state(InitialSelectionStateInput {
            options: &opts,
            filter: "older",
            ..Default::default()
        });

        let cleared = reduce_setup_select_input(&SetupSelectInputState {
            key: TerminalKey::Escape,
            options: &opts,
            search_action: None,
            select: searched,
            kind: SetupSelectInputKind::Search,
            navigation: None,
        });
        let SetupSelectInputResult::Update { select } = cleared else {
            panic!("expected update");
        };
        assert_eq!(select.filter, "");
        assert_eq!(select.cursor, 0);

        assert_eq!(
            reduce_setup_select_input(&SetupSelectInputState {
                key: TerminalKey::Escape,
                options: &opts,
                search_action: None,
                select: init(&opts),
                kind: SetupSelectInputKind::Search,
                navigation: None,
            }),
            SetupSelectInputResult::Cancel
        );
    }

    #[test]
    fn applies_bracketed_paste_text_to_searchable_fields() {
        let opts = options(&[("new-york", "New York"), ("boston", "Boston")]);
        let result = reduce_setup_select_input(&SetupSelectInputState {
            key: pasted("Boston"),
            options: &opts,
            search_action: None,
            select: init(&opts),
            kind: SetupSelectInputKind::Search,
            navigation: None,
        });
        let SetupSelectInputResult::Update { select } = result else {
            panic!("expected update");
        };
        assert_eq!(select.filter, "Boston");
    }

    #[test]
    fn does_not_turn_pasted_jk_into_navigation() {
        let opts = options(&[("first", "First"), ("second", "Second")]);
        assert_eq!(
            reduce_setup_select_input(&SetupSelectInputState {
                key: pasted("j"),
                options: &opts,
                search_action: None,
                select: init(&opts),
                kind: SetupSelectInputKind::Single,
                navigation: None,
            }),
            SetupSelectInputResult::Ignore
        );
    }

    #[test]
    fn does_not_turn_a_pasted_space_into_a_multi_select_toggle() {
        let opts = options(&[("web", "Web Chat")]);
        let select = initial_selection_state(InitialSelectionStateInput {
            options: &opts,
            submit_row: true,
            ..Default::default()
        });
        assert_eq!(
            reduce_setup_select_input(&SetupSelectInputState {
                navigation: None,
                key: pasted(" "),
                options: &opts,
                search_action: None,
                select,
                kind: SetupSelectInputKind::Multi {
                    required: false,
                    planner_navigation: false,
                },
            }),
            SetupSelectInputResult::Ignore
        );
    }

    #[test]
    fn filters_by_hint_focus_hint_and_keywords() {
        let opts = vec![
            SelectionOption {
                value: "a".into(),
                label: "Alpha".into(),
                hint: Some("first letter".into()),
                ..Default::default()
            },
            SelectionOption {
                value: "b".into(),
                label: "Beta".into(),
                keywords: vec!["second".into()],
                ..Default::default()
            },
        ];
        assert_eq!(filter_selection_options(&opts, "first", None).len(), 1);
        assert_eq!(filter_selection_options(&opts, "second", None).len(), 1);
        assert_eq!(filter_selection_options(&opts, "", None).len(), 2);
    }

    #[test]
    fn locked_rows_start_selected_and_resist_toggling() {
        let opts = vec![SelectionOption::new("required", "Required").locked()];
        let state = init(&opts);
        assert!(state.selected.contains("required"));
        let context = SelectionContext {
            options: &opts,
            search_action: None,
            submit_row: false,
        };
        let toggled = reduce_selection(&state, SelectionEvent::Toggle, &context);
        assert!(toggled.selected.contains("required"));
    }

    #[test]
    fn search_action_row_appends_after_local_matches_and_round_trips_its_query() {
        let opts = options(&[("web", "Web Chat")]);
        let action = SearchActionOption::new(|query| format!("Search for \"{query}\""));
        let visible = filter_selection_options(&opts, "zzz", Some(&action));
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0].label, "Search for \"zzz\"");
        assert_eq!(search_action_query(&visible[0].value), Some("zzz"));
        assert_eq!(search_action_query("web"), None);
    }

    // -----------------------------------------------------------------------------------------
    // Batch-planner navigation (Left/Right through `SetupSelectNavigation`)
    // -----------------------------------------------------------------------------------------

    #[test]
    fn left_navigates_back_when_the_journey_allows_it() {
        let opts = options(&[("a", "A"), ("b", "B")]);
        let state = init(&opts);
        let result = reduce_setup_select_input(&SetupSelectInputState {
            key: TerminalKey::Left,
            options: &opts,
            search_action: None,
            select: state,
            kind: SetupSelectInputKind::Single,
            navigation: Some(SetupSelectNavigation {
                can_go_back: true,
                can_go_forward: false,
            }),
        });
        assert_eq!(
            result,
            SetupSelectInputResult::Navigate {
                direction: NavigationDirection::Back,
                values: Vec::new(),
            }
        );
    }

    #[test]
    fn right_navigates_forward_and_carries_the_live_multi_select_values() {
        let opts = options(&[("a", "A"), ("b", "B")]);
        let mut state = init(&opts);
        state.selected.insert("a".to_string());
        let result = reduce_setup_select_input(&SetupSelectInputState {
            key: TerminalKey::Right,
            options: &opts,
            search_action: None,
            select: state,
            kind: SetupSelectInputKind::Multi {
                required: false,
                planner_navigation: true,
            },
            navigation: Some(SetupSelectNavigation {
                can_go_back: true,
                can_go_forward: true,
            }),
        });
        assert_eq!(
            result,
            SetupSelectInputResult::Navigate {
                direction: NavigationDirection::Forward,
                values: vec!["a".to_string()],
            }
        );
    }

    #[test]
    fn navigation_out_of_bounds_falls_through_to_the_ordinary_grammar() {
        let opts = options(&[("a", "A"), ("b", "B")]);
        let state = init(&opts);
        // Left at the first navigable step (can_go_back: false) is not a navigate: it falls
        // through to whatever the ordinary select grammar does with a key it doesn't recognize
        // (ignored, since Left isn't part of `setupSelectionIntent`).
        let result = reduce_setup_select_input(&SetupSelectInputState {
            key: TerminalKey::Left,
            options: &opts,
            search_action: None,
            select: state,
            kind: SetupSelectInputKind::Single,
            navigation: Some(SetupSelectNavigation {
                can_go_back: false,
                can_go_forward: true,
            }),
        });
        assert_eq!(result, SetupSelectInputResult::Ignore);
    }

    #[test]
    fn no_navigation_capability_leaves_left_right_unhandled() {
        let opts = options(&[("a", "A")]);
        let state = init(&opts);
        let result = reduce_setup_select_input(&SetupSelectInputState {
            key: TerminalKey::Right,
            options: &opts,
            search_action: None,
            select: state,
            kind: SetupSelectInputKind::Single,
            navigation: None,
        });
        assert_eq!(result, SetupSelectInputResult::Ignore);
    }
}
