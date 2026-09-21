//! The interactive select driver (eve `setup/cli/select-component.ts`).
//!
//! eve's `SelectComponent` extends `@clack/core`'s `Prompt`, which owns raw
//! terminal mode, key parsing, and the render loop; it adapts key events to
//! [`crate::cli::select_state::reduce_select`] transitions and tracks the
//! resolved value. adam has no `@clack/core` equivalent, so this module
//! splits that one class in two:
//!
//! - [`SelectComponent`]: the pure state and key-routing logic — exactly
//!   what eve's `select-component.test.ts` exercises — with no I/O, so it is
//!   testable (and shareable with `adam-tui`) without a tty.
//! - [`run_select_component`]: the real terminal loop (`crossterm` raw mode
//!   plus `event::read`), which drives [`SelectComponent`] and renders
//!   through [`crate::cli::prompt_ui`]. It is eve's `runSelectComponent`, but
//!   it owns the render loop itself instead of delegating to `Prompt`.

use std::collections::HashSet;
use std::sync::Arc;

use crate::cli::colors::PromptColors;
use crate::cli::prompt_ui::{
    self, LeadingRail, MultiselectPromptInput, PromptState, SearchableSelectInput,
    SelectPromptInput, render_planner_navigation,
};
use crate::cli::select_option_codec::create_select_option_codec;
use crate::cli::select_state::{
    InitialSelectStateInput, SearchActionOption, SelectContext, SelectEvent, SelectState,
    filter_options, initial_select_state, ordered_selection, search_action_query,
    selected_value_at_cursor, submit_row_index,
};
use crate::prompter::plain::PromptOut;
use crate::prompter::quit_guard::{
    QuitGuardAction, QuitGuardEvent, QuitGuardState, initial_quit_guard_state, quit_hint_note,
    reduce_quit_guard,
};
use crate::prompter::{MultiSelectOptions, PromptOption, SearchAction, SingleSelectOptions};
use crate::{SetupError, SetupResult};

/// A prompt's live status note (e.g. the two-stage quit guard), read on each
/// render.
pub trait SelectGuard {
    fn note(&self) -> Option<String>;
}

/// Custom driver backing every select picker. It adapts key events to
/// [`crate::cli::select_state::reduce_select`] transitions and tracks the
/// resolved value: the highlighted option for single-select, the marked set
/// for multi-select. Filtering, multi-selection, and the cursor arrow are
/// all driven by the `search` and `multiple` flags, so one component covers
/// every picker.
pub struct SelectComponent {
    pub options: Vec<PromptOption>,
    pub multiple: bool,
    pub search: bool,
    pub search_action: Option<Arc<dyn SearchActionOption>>,
    pub required: bool,
    pub filter: String,
    pub option_cursor: usize,
    pub selected_set: HashSet<String>,
}

impl SelectComponent {
    pub fn new(input: SelectComponentInput) -> Self {
        Self {
            options: input.options,
            multiple: input.multiple,
            search: input.search,
            search_action: input.search_action,
            required: input.required,
            filter: input.initial.filter,
            option_cursor: input.initial.cursor,
            selected_set: input.initial.selected,
        }
    }

    fn context(&self) -> SelectContext<'_> {
        SelectContext {
            options: &self.options,
            search_action: self.search_action.as_deref(),
            submit_row: self.multiple,
        }
    }

    pub fn visible_options(&self) -> Vec<PromptOption> {
        filter_options(&self.options, &self.filter, self.search_action.as_deref())
    }

    /// True when the multi-select cursor sits on the trailing Submit row.
    pub fn on_submit_row(&self) -> bool {
        self.multiple && self.option_cursor == submit_row_index(&self.visible_options())
    }

    /// Submit-row label: "Skip" while an optional checklist has nothing
    /// picked, "Submit" as soon as one row is marked. Locked rows are
    /// mandatory rather than chosen, so they do not count as a pick; a
    /// required checklist always says "Submit" since an empty confirm cannot
    /// resolve it.
    pub fn submit_label(&self) -> &'static str {
        if self.required {
            return "Submit";
        }
        let locked: HashSet<&str> = self
            .options
            .iter()
            .filter(|option| option.locked)
            .map(|option| option.value.as_str())
            .collect();
        let picked = self
            .selected_set
            .iter()
            .any(|value| !locked.contains(value.as_str()));
        if picked { "Submit" } else { "Skip" }
    }

    /// Enter resolves an actionable single-select row; completed rows are
    /// focus-only. A multi-select resolves only from its Submit row — on any
    /// option row it toggles instead, so enter can never accidentally skip
    /// the checklist.
    pub fn should_submit(&mut self) -> bool {
        if !self.multiple {
            let visible = self.visible_options();
            return visible
                .get(self.option_cursor)
                .map(|option| !option.completed)
                .unwrap_or(true);
        }
        if self.on_submit_row() {
            return true;
        }
        self.apply(SelectEvent::Toggle);
        false
    }

    /// Values that should render as chosen: the marked set, or the cursor
    /// for single.
    pub fn selected_values(&self) -> Vec<String> {
        if self.multiple {
            return ordered_selection(&self.options, &self.selected_set);
        }
        selected_value_at_cursor(&self.visible_options(), self.option_cursor)
            .into_iter()
            .collect()
    }

    /// The folded answer shown once the prompt resolves.
    pub fn submit_display(&self, colors: &dyn PromptColors) -> String {
        if self.multiple {
            let labels: Vec<String> = self
                .options
                .iter()
                .filter(|option| self.selected_set.contains(&option.value))
                .map(|option| option.label.clone())
                .collect();
            return if labels.is_empty() {
                colors.dim("(none selected)")
            } else {
                labels.join(", ")
            };
        }
        match selected_value_at_cursor(&self.visible_options(), self.option_cursor) {
            Some(value) => self.label_for_value(&value),
            None => String::new(),
        }
    }

    pub fn label_for_value(&self, value: &str) -> String {
        if let Some(query) = search_action_query(value)
            && let Some(search_action) = &self.search_action
        {
            return search_action.label(query);
        }
        self.options
            .iter()
            .find(|option| option.value == value)
            .map(|option| option.label.clone())
            .unwrap_or_else(|| value.to_string())
    }

    pub fn submit_error(&self) -> Option<String> {
        if self.multiple {
            return if self.required && self.selected_set.is_empty() {
                Some("Select at least one option, then press enter.".to_string())
            } else {
                None
            };
        }
        if selected_value_at_cursor(&self.visible_options(), self.option_cursor).is_none() {
            Some("Type to match an option, then press enter.".to_string())
        } else {
            None
        }
    }

    fn apply(&mut self, event: SelectEvent) {
        let state = SelectState {
            filter: self.filter.clone(),
            cursor: self.option_cursor,
            selected: self.selected_set.clone(),
        };
        let next = crate::cli::select_state::reduce_select(&state, &event, &self.context());
        self.filter = next.filter;
        self.option_cursor = next.cursor;
        self.selected_set = next.selected;
    }

    /// Routes one key event (eve's `this.on("key", ...)`). `key` is the raw
    /// character (empty for non-printable keys); `name` is the parsed key
    /// name (`"space"`, `"backspace"`, or a printable key's own name).
    pub fn on_key(&mut self, key: &str, name: &str) {
        if self.multiple && name == "space" {
            self.apply(SelectEvent::Toggle);
            return;
        }
        if !self.search {
            return;
        }
        if name == "backspace" || key == "\u{7f}" || key == "\u{8}" {
            self.apply(SelectEvent::Backspace);
            return;
        }
        // Space is a filter character too — only a multi-select reserves it
        // for toggling (handled above, before this point).
        if let Some(char) = key.chars().next()
            && key.chars().count() == 1
            && char >= ' '
            && char != '\u{7f}'
        {
            self.apply(SelectEvent::Char(char.to_string()));
        }
    }

    /// Routes one directional cursor event (eve's `this.on("cursor", ...)`).
    pub fn on_cursor(&mut self, direction: CursorDirection) {
        match direction {
            CursorDirection::Up | CursorDirection::Left => self.apply(SelectEvent::Up),
            CursorDirection::Down | CursorDirection::Right => self.apply(SelectEvent::Down),
        }
    }
}

/// A directional key event (eve's `"cursor"` event's `direction`: `"up" |
/// "down" | "left" | "right"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CursorDirection {
    Up,
    Down,
    Left,
    Right,
}

/// Inputs to [`SelectComponent::new`].
pub struct SelectComponentInput {
    pub options: Vec<PromptOption>,
    pub multiple: bool,
    pub search: bool,
    pub search_action: Option<Arc<dyn SearchActionOption>>,
    pub required: bool,
    pub initial: SelectState,
}

/// Renders the active component by dispatching to the renderer for its mode. `message` and
/// `placeholder` and `leading_rail` come from `input`, the picker's fixed configuration; `state`,
/// `footer_note` and `error` vary per frame, so they stay separate parameters.
fn render_select_component(
    component: &SelectComponent,
    colors: &dyn PromptColors,
    input: &RunSelectComponentInput,
    state: PromptState,
    footer_note: Option<&str>,
    error: Option<&str>,
) -> String {
    let message = input.message.as_str();
    let placeholder = input.placeholder.as_deref();
    let leading_rail = input.leading_rail;
    if component.search {
        let selected_values = component.selected_values();
        return prompt_ui::render_searchable_select(SearchableSelectInput {
            colors,
            state,
            leading_rail,
            message,
            multiple: component.multiple,
            filter: &component.filter,
            placeholder,
            options: &component.visible_options(),
            cursor: component.option_cursor,
            selected_values: &selected_values,
            submit_display: &component.submit_display(colors),
            footer_note,
            error,
            view_size: None,
            submit_label: Some(component.submit_label()),
        });
    }

    if component.multiple {
        let selected_values = component.selected_values();
        return prompt_ui::render_multiselect_prompt(MultiselectPromptInput {
            colors,
            cursor: component.option_cursor,
            error,
            footer_note,
            leading_rail,
            message,
            options: &component.options,
            selected_values: &selected_values,
            state,
            submit_label: Some(component.submit_label()),
        });
    }

    prompt_ui::render_select_prompt(SelectPromptInput {
        colors,
        cursor: component.option_cursor,
        footer_note,
        leading_rail,
        message,
        options: &component.options,
        state,
    })
}

/// Inputs to [`run_select_component`], gathered from
/// [`SingleSelectOptions`]/[`MultiSelectOptions`] by
/// [`crate::prompter::plain::PlainPrompter`].
pub struct RunSelectComponentInput {
    pub message: String,
    pub options: Vec<PromptOption>,
    pub multiple: bool,
    pub search: bool,
    pub search_action: Option<SearchAction>,
    pub required: bool,
    pub placeholder: Option<String>,
    pub default_value: Option<String>,
    pub initial_values: Vec<String>,
    pub leading_rail: LeadingRail,
    pub navigation: Option<crate::prompter::PlannerNavigation>,
}

impl RunSelectComponentInput {
    pub fn from_single(opts: &SingleSelectOptions, leading_rail: LeadingRail) -> Self {
        Self {
            message: opts.common.message.clone(),
            options: opts.common.options.clone(),
            multiple: false,
            search: opts.common.search,
            search_action: opts.search_action.clone(),
            required: opts.common.required,
            placeholder: opts.common.placeholder.clone(),
            default_value: opts.initial_value.clone(),
            initial_values: Vec::new(),
            leading_rail,
            navigation: opts.common.navigation.clone(),
        }
    }

    pub fn from_multi(opts: &MultiSelectOptions, leading_rail: LeadingRail) -> Self {
        Self {
            message: opts.common.message.clone(),
            options: opts.common.options.clone(),
            multiple: true,
            search: opts.common.search,
            search_action: None,
            required: opts.common.required,
            placeholder: opts.common.placeholder.clone(),
            default_value: None,
            initial_values: opts.initial_values.clone(),
            leading_rail,
            navigation: opts.common.navigation.clone(),
        }
    }
}

/// One resolved select outcome.
pub enum SelectRunOutcome {
    Single(String),
    Multi(Vec<String>),
}

/// Runs one select picker over a real terminal in raw mode and resolves to
/// the chosen value(s) (eve `runSelectComponent`). Option values round-trip
/// through opaque string keys so a reserved value (e.g. a search-action
/// sentinel) cannot collide with one of the picker's own options.
pub async fn run_select_component(
    colors: Arc<dyn PromptColors>,
    out: Arc<dyn PromptOut>,
    input: RunSelectComponentInput,
) -> SetupResult<SelectRunOutcome> {
    let codec = create_select_option_codec(&input.options);
    let default_key = input
        .default_value
        .as_deref()
        .map(|value| codec.encode(value));
    let initial_value_keys: Vec<String> = input
        .initial_values
        .iter()
        .map(|value| codec.encode(value))
        .collect();
    let initial = initial_select_state(
        &codec.options,
        InitialSelectStateInput {
            default_value: default_key.as_deref(),
            initial_values: &initial_value_keys,
            submit_row: input.multiple,
            ..Default::default()
        },
    );

    let search_action_labels: Option<Arc<dyn SearchActionOption>> =
        input.search_action.as_ref().map(|action| {
            let label = Arc::clone(&action.label);
            Arc::new(move |query: &str| label(query)) as Arc<dyn SearchActionOption>
        });

    let mut component = SelectComponent::new(SelectComponentInput {
        options: codec.options.clone(),
        multiple: input.multiple,
        search: input.search,
        search_action: search_action_labels,
        required: input.required,
        initial,
    });

    let mut guard_state: QuitGuardState = initial_quit_guard_state();
    let mut error: Option<String> = None;
    let mut lines_drawn = 0usize;

    let _raw_mode = RawModeGuard::enable()?;

    loop {
        let state = if error.is_some() {
            PromptState::Error
        } else {
            PromptState::Active
        };
        let footer_note = quit_hint_note(guard_state, &*colors);
        let mut frame = String::new();
        if let Some(navigation) = &input.navigation {
            frame.push_str(&render_planner_navigation(
                navigation,
                &*colors,
                &prompt_ui::rail_for(state, &*colors),
            ));
        }
        frame.push_str(&render_select_component(
            &component,
            &*colors,
            &input,
            state,
            footer_note.as_deref(),
            error.as_deref(),
        ));
        redraw(&*out, &mut lines_drawn, &frame);

        let key = read_key().await?;
        let Some(key) = key else {
            redraw_final(
                &*out,
                &mut lines_drawn,
                &component,
                &*colors,
                &input,
                PromptState::Cancel,
            );
            return Err(SetupError::Cancelled);
        };

        let (next_guard, action) = reduce_quit_guard(
            guard_state,
            if key.is_escape {
                QuitGuardEvent::Escape
            } else {
                QuitGuardEvent::OtherKey
            },
        );
        guard_state = next_guard;
        if key.is_escape {
            if action == QuitGuardAction::Quit {
                redraw_final(
                    &*out,
                    &mut lines_drawn,
                    &component,
                    &*colors,
                    &input,
                    PromptState::Cancel,
                );
                return Err(SetupError::Cancelled);
            }
            continue;
        }

        error = None;
        match key.code {
            KeyCode::Up => component.on_cursor(CursorDirection::Up),
            KeyCode::Down => component.on_cursor(CursorDirection::Down),
            KeyCode::Left => component.on_cursor(CursorDirection::Left),
            KeyCode::Right => component.on_cursor(CursorDirection::Right),
            KeyCode::Enter => {
                if component.should_submit() {
                    if let Some(problem) = component.submit_error() {
                        error = Some(problem);
                        continue;
                    }
                    let outcome = resolve_outcome(&component, &codec, input.search_action.as_ref());
                    redraw_final(
                        &*out,
                        &mut lines_drawn,
                        &component,
                        &*colors,
                        &input,
                        PromptState::Submit,
                    );
                    return Ok(outcome);
                }
            }
            KeyCode::Char(char) => component.on_key(&char.to_string(), &key.name),
            KeyCode::Backspace => component.on_key("", "backspace"),
            KeyCode::Other => {}
        }
    }
}

fn resolve_outcome(
    component: &SelectComponent,
    codec: &crate::cli::select_option_codec::SelectOptionCodec,
    search_action: Option<&SearchAction>,
) -> SelectRunOutcome {
    if component.multiple {
        let keys = ordered_selection(&component.options, &component.selected_set);
        return SelectRunOutcome::Multi(keys.iter().map(|key| codec.decode(key)).collect());
    }
    let visible = component.visible_options();
    let key = selected_value_at_cursor(&visible, component.option_cursor).unwrap_or_default();
    if let Some(query) = search_action_query(&key)
        && let Some(search_action) = search_action
    {
        return SelectRunOutcome::Single((search_action.value)(query));
    }
    SelectRunOutcome::Single(codec.decode(&key))
}

fn redraw_final(
    out: &dyn PromptOut,
    lines_drawn: &mut usize,
    component: &SelectComponent,
    colors: &dyn PromptColors,
    input: &RunSelectComponentInput,
    state: PromptState,
) {
    let frame = render_select_component(component, colors, input, state, None, None);
    redraw(out, lines_drawn, &frame);
    out.write("\n");
}

/// Clears the previously drawn frame and writes the new one in place.
fn redraw(out: &dyn PromptOut, lines_drawn: &mut usize, frame: &str) {
    if *lines_drawn > 0 {
        out.write(&format!("\u{1b}[{}F\u{1b}[0J", lines_drawn));
    }
    out.write(frame);
    *lines_drawn = frame.matches('\n').count();
}

struct RawModeGuard;

impl RawModeGuard {
    fn enable() -> SetupResult<Self> {
        crossterm::terminal::enable_raw_mode()
            .map_err(|error| SetupError::io("enabling raw terminal mode", error))?;
        Ok(Self)
    }
}

impl Drop for RawModeGuard {
    fn drop(&mut self) {
        let _ = crossterm::terminal::disable_raw_mode();
    }
}

enum KeyCode {
    Up,
    Down,
    Left,
    Right,
    Enter,
    Backspace,
    Char(char),
    Other,
}

struct Key {
    code: KeyCode,
    name: String,
    is_escape: bool,
}

/// Blocks on one real key event. `None` means the input stream closed
/// (Ctrl-D / EOF), which the caller treats as a cancel.
async fn read_key() -> SetupResult<Option<Key>> {
    tokio::task::spawn_blocking(|| -> SetupResult<Option<Key>> {
        loop {
            let event = crossterm::event::read()
                .map_err(|error| SetupError::io("reading a terminal key event", error))?;
            let crossterm::event::Event::Key(key_event) = event else {
                continue;
            };
            if key_event.kind == crossterm::event::KeyEventKind::Release {
                continue;
            }
            if key_event.code == crossterm::event::KeyCode::Char('c')
                && key_event
                    .modifiers
                    .contains(crossterm::event::KeyModifiers::CONTROL)
            {
                return Ok(None);
            }
            let (code, name) = match key_event.code {
                crossterm::event::KeyCode::Up => (KeyCode::Up, "up".to_string()),
                crossterm::event::KeyCode::Down => (KeyCode::Down, "down".to_string()),
                crossterm::event::KeyCode::Left => (KeyCode::Left, "left".to_string()),
                crossterm::event::KeyCode::Right => (KeyCode::Right, "right".to_string()),
                crossterm::event::KeyCode::Enter => (KeyCode::Enter, "return".to_string()),
                crossterm::event::KeyCode::Backspace => {
                    (KeyCode::Backspace, "backspace".to_string())
                }
                crossterm::event::KeyCode::Char(' ') => (KeyCode::Char(' '), "space".to_string()),
                crossterm::event::KeyCode::Char(char) => (KeyCode::Char(char), char.to_string()),
                crossterm::event::KeyCode::Esc => (KeyCode::Other, "escape".to_string()),
                _ => (KeyCode::Other, String::new()),
            };
            let is_escape = key_event.code == crossterm::event::KeyCode::Esc;
            return Ok(Some(Key {
                code,
                name,
                is_escape,
            }));
        }
    })
    .await
    .map_err(|error| SetupError::message(format!("terminal input task failed: {error}")))?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::select_state::initial_select_state;

    fn options() -> Vec<PromptOption> {
        vec![
            PromptOption::new("web", "Web Chat"),
            PromptOption::new("slack", "Slack"),
        ]
    }

    fn make_select(
        multiple: bool,
        search: bool,
        search_action: Option<Arc<dyn SearchActionOption>>,
        required: bool,
        options: Vec<PromptOption>,
    ) -> SelectComponent {
        let initial = initial_select_state(
            &options,
            InitialSelectStateInput {
                submit_row: multiple,
                ..Default::default()
            },
        );
        SelectComponent::new(SelectComponentInput {
            options,
            multiple,
            search,
            search_action,
            required,
            initial,
        })
    }

    #[test]
    fn single_select_submits_from_any_row() {
        let mut select = make_select(false, false, None, false, options());
        assert!(select.should_submit());
    }

    #[test]
    fn single_select_does_not_submit_a_completed_row() {
        let options = vec![PromptOption {
            completed: true,
            ..PromptOption::new("web", "Web Chat")
        }];
        let mut select = make_select(false, false, None, false, options);
        assert!(!select.should_submit());
    }

    #[test]
    fn multi_select_enter_on_an_option_toggles_it_instead_of_submitting() {
        let mut select = make_select(true, false, None, false, options());

        assert!(!select.should_submit());
        assert_eq!(
            select.selected_set,
            ["web".to_string()].into_iter().collect()
        );

        // A second enter on the same row untoggles; the prompt still does not resolve.
        assert!(!select.should_submit());
        assert_eq!(select.selected_set.len(), 0);
    }

    #[test]
    fn single_select_search_accepts_spaces_as_filter_characters() {
        let mut select = make_select(false, true, None, false, options());

        select.on_key("w", "w");
        select.on_key(" ", "space");
        select.on_key("c", "c");

        assert_eq!(select.filter, "w c");
    }

    #[test]
    fn multi_select_search_keeps_space_as_the_toggle_key_not_a_filter_character() {
        let mut select = make_select(true, true, None, false, options());

        select.on_key(" ", "space");

        assert_eq!(select.filter, "");
        assert_eq!(
            select.selected_set,
            ["web".to_string()].into_iter().collect()
        );
    }

    #[test]
    fn search_appends_an_action_after_matching_options() {
        let search_action: Arc<dyn SearchActionOption> =
            Arc::new(|query: &str| format!("Search for '{query}'"));
        let mut select = make_select(
            false,
            true,
            Some(search_action),
            false,
            vec![PromptOption::new("veto", "veto")],
        );

        select.on_key("v", "v");

        let visible = select.visible_options();
        assert_eq!(visible[0].label, "veto");
        assert_eq!(visible[1].label, "Search for 'v'");
        assert_eq!(search_action_query(&visible[1].value), Some("v"));
        select.option_cursor = 1;
        assert!(select.should_submit());
    }

    #[test]
    fn the_submit_row_reads_skip_until_something_is_picked() {
        let mut select = make_select(true, false, None, false, options());
        assert_eq!(select.submit_label(), "Skip");

        select.on_key(" ", "space");
        assert_eq!(select.submit_label(), "Submit");

        select.on_key(" ", "space");
        assert_eq!(select.submit_label(), "Skip");
    }

    #[test]
    fn required_checklists_and_locked_only_selections_label_the_row_honestly() {
        assert_eq!(
            make_select(true, false, None, true, options()).submit_label(),
            "Submit"
        );

        let with_locked = make_select(
            true,
            false,
            None,
            false,
            vec![
                PromptOption::new("web", "Web Chat"),
                PromptOption {
                    locked: true,
                    ..PromptOption::new("tui", "Terminal UI")
                },
            ],
        );
        assert_eq!(
            with_locked.selected_set,
            ["tui".to_string()].into_iter().collect()
        );
        assert_eq!(with_locked.submit_label(), "Skip");
    }

    #[test]
    fn multi_select_enter_submits_only_from_the_submit_row() {
        let mut select = make_select(true, false, None, false, options());

        select.option_cursor = options().len();
        assert!(select.on_submit_row());
        assert!(select.should_submit());
        // Submitting from the Submit row never toggles anything.
        assert_eq!(select.selected_set.len(), 0);
    }
}
