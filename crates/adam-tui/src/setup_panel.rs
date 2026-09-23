//! Port of eve's `cli/dev/tui/setup-panel.ts`: pure borderless setup menus.
//!
//! Interaction and terminal lifecycle belong to the renderer; everything here is a pure function
//! from panel state to rendered rows. eve builds ANSI strings; adam builds `ratatui` [`Line`]s
//! whose spans carry the same styles, so every function below returns `Vec<Line<'static>>` where
//! eve returns `string[]`. The row painter is [`crate::option_row`] (eve's
//! `setup/cli/option-row.ts`) and the cursor/filter machinery is eve's `setup/cli/select-state.ts`,
//! ported in [`crate::setup_selection_input`] ([`SelectionState`], [`filter_selection_options`]).

use std::sync::Arc;

use ratatui::text::{Line, Span};

use crate::line_editor::{LineState, mask_line, visible_line};
use crate::option_row::{
    OptionRowInput, RowGlyphs, render_cursor_row, render_option_row, resolve_option_row_state,
    solid, wrap_spans,
};
use crate::setup_flow::{LineTone, PlannerNavigation, SelectMetadata, SelectNotice};
use crate::setup_selection_input::{
    SearchActionOption, SelectionState, filter_selection_options, submit_row_index,
};
use crate::terminal_text::{
    BlockCursorInput, clip_visible, line_width, render_input_text, render_input_with_block_cursor,
    visible_length, wrap_visible_line,
};
use crate::theme::Theme;

/// eve's `accent` / `disabledReasonTone`: the one attention accent an option row can carry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OptionAccent {
    /// Yellow at rest and under the cursor highlight.
    Warning,
}

/// One row of a setup select panel; the shared prompt-option shape (eve's `PromptOption<string>`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SetupPanelOption {
    /// The value returned when the row is chosen.
    pub value: String,
    /// The row's label.
    pub label: String,
    /// Additional searchable text that is never rendered in the menu.
    pub keywords: Vec<String>,
    /// Completion action kept after searchable results instead of being filtered.
    pub trailing_action: bool,
    /// Inline annotation shown whenever the row is in view.
    pub hint: Option<String>,
    /// Short inline annotation shown only while the cursor is on this row.
    pub focus_hint: Option<String>,
    /// Longer, display-only explanation shown while the row is highlighted.
    pub description: Option<String>,
    /// Cursor-pointer/active-label accent.
    pub accent: Option<OptionAccent>,
    /// Whether the row can be chosen.
    pub disabled: bool,
    /// Parenthetical shown after a disabled option's label explaining why.
    pub disabled_reason: Option<String>,
    /// `Warning` renders the disabled reason in yellow with a dimmed label.
    pub disabled_reason_tone: Option<OptionAccent>,
    /// Completed work: renders with a check, cursor-addressable but not selectable.
    pub completed: bool,
    /// Always selected and cannot be toggled off; the cursor skips it.
    pub locked: bool,
    /// Why a locked row is locked.
    pub locked_reason: Option<String>,
    /// A leading run of featured options forms a searchable picker's default viewport.
    pub featured: bool,
    /// Marks the currently-active value: renders a green check beside the row.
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

    /// Adds an inline hint.
    #[must_use]
    pub fn with_hint(mut self, hint: impl Into<String>) -> Self {
        self.hint = Some(hint.into());
        self
    }

    /// Marks the row unselectable.
    #[must_use]
    pub fn disabled(mut self) -> Self {
        self.disabled = true;
        self
    }

    /// Marks the row completed: cursor-addressable, but not selectable or toggleable.
    #[must_use]
    pub fn completed(mut self) -> Self {
        self.completed = true;
        self
    }

    /// Marks the row locked: mandatory, always selected, skipped by the cursor.
    #[must_use]
    pub fn locked(mut self) -> Self {
        self.locked = true;
        self
    }
}

/// Fields shared by every question panel (eve's `SetupQuestionPanelBase` +
/// `SetupSelectPanelBase`).
#[derive(Clone, Debug, Default)]
pub struct SetupSelectPanelBase {
    /// The heading.
    pub message: String,
    /// Inert context rendered beneath the heading and above the controls.
    pub description: Option<String>,
    /// Labeled facts rendered beneath the description and above the controls.
    pub metadata: Option<Vec<SelectMetadata>>,
    /// A validation error.
    pub error: Option<String>,
    /// Outcome lines from earlier menu laps, shown beneath the options.
    pub notices: Option<Vec<SelectNotice>>,
    /// Optional batch-planner navigation grammar.
    pub navigation: Option<PlannerNavigation>,
    /// The rows.
    pub options: Vec<SetupPanelOption>,
    /// A virtual row appended to local matches for a non-empty query.
    pub search_action: Option<SearchActionOption>,
    /// The live cursor/filter/selection.
    pub select: SelectionState,
    /// Live frame rendered beside a searchable input while it loads replacement rows.
    pub loading_frame: Option<String>,
    /// A dim affordance appended to the cursor row, e.g. `↵ change`.
    pub cursor_badge: Option<Span<'static>>,
    /// Replaces the computed footer hints.
    pub footer_hints: Option<Vec<String>>,
}

/// The rename editor's hint formatter: builds the row hint around the editable value.
pub type RenameHintFormatter = Arc<dyn Fn(Vec<Span<'static>>) -> Vec<Span<'static>> + Send + Sync>;

/// eve's key-editor phase (`ProviderPickerPhase`) as the panel reads it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KeyEditPhase {
    /// The row is not being edited.
    Inactive,
    /// Typing.
    Editing {
        /// The buffer.
        editor: LineState,
    },
    /// The check runs.
    Validating {
        /// The buffer.
        editor: LineState,
    },
    /// The provider refused the key.
    Invalid {
        /// The buffer.
        editor: LineState,
        /// Why.
        message: String,
    },
}

/// The widget an inline-edit row turns into (eve's `SetupInlineEditRow["editor"]`).
#[derive(Clone)]
pub enum InlineEditor {
    /// An in-place rename field.
    Rename {
        /// The buffer.
        editor: LineState,
        /// Shown as a placeholder until typing begins.
        default_value: String,
        /// Formats the row hint around the value.
        format_hint: RenameHintFormatter,
    },
    /// A masked provider-key field.
    Key {
        /// The validation phase.
        phase: KeyEditPhase,
    },
}

/// eve's `SetupInlineEditRow`: a menu row that turns into an inline editor under the cursor.
#[derive(Clone)]
pub struct SetupInlineEditRow {
    /// The row's value.
    pub option_value: String,
    /// Whether the blinking caret is currently drawn.
    pub caret_visible: bool,
    /// The widget.
    pub editor: InlineEditor,
}

/// The layout an inline-edit select composes with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InlineEditLayout {
    /// Stacked rows.
    Stacked,
    /// A task list.
    TaskList,
}

/// eve's `SetupOptionSelectPanelState` discriminant.
#[derive(Clone)]
pub enum SetupSelectKind {
    /// `single`.
    Single,
    /// `search`, optionally laid out as a task list.
    Search {
        /// `layout: "task-list"`.
        task_list: bool,
        /// The filter placeholder.
        placeholder: Option<String>,
    },
    /// `multi`.
    Multi,
    /// `searchable-multi`, optionally stacked.
    SearchableMulti {
        /// `layout: "stacked"`.
        stacked: bool,
        /// The filter placeholder.
        placeholder: Option<String>,
    },
    /// `stacked`.
    Stacked,
    /// `task-list`.
    TaskList,
    /// `inline-edit`.
    InlineEdit {
        /// The composed layout.
        layout: InlineEditLayout,
        /// The editor payload.
        edit: SetupInlineEditRow,
    },
}

/// eve's `SetupActionsPanelState`.
#[derive(Clone, Debug)]
pub struct SetupActionsPanelState {
    /// Inert explanation rendered above, and separately from, the action group.
    pub context: String,
    /// The actions.
    pub actions: Vec<SetupPanelOption>,
    /// No action is focused until the user moves into the action group.
    pub cursor: Option<usize>,
}

/// eve's `SetupSelectPanelState`.
#[derive(Clone)]
pub enum SetupSelectPanelState {
    /// An option select.
    Options {
        /// The variant.
        kind: SetupSelectKind,
        /// The shared fields.
        base: SetupSelectPanelBase,
    },
    /// Concurrent actions beside a live wait.
    Actions(SetupActionsPanelState),
}

/// eve's `SetupTextPanelState`.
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
    /// Context lines shown above the message; gone once the question settles.
    pub notices: Vec<SelectNotice>,
}

/// eve's `SetupAcknowledgePanelState`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SetupAcknowledgePanelState {
    /// The heading.
    pub message: String,
    /// The dim body lines.
    pub lines: Vec<String>,
}

/// One progress line shown inside the flow panel while it runs (eve's `FlowPanelLine`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlowPanelLine {
    /// The text.
    pub text: String,
    /// The tone.
    pub tone: LineTone,
    /// Subprocess output a warning/error settle pulled in as its evidence.
    pub evidence: bool,
}

/// The active color of a flow indicator frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IndicatorColor {
    /// The build-phase pulse.
    Green,
    /// The spinner.
    Yellow,
}

/// One already-resolved animation frame and its active color (eve's `FlowPanelIndicator`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlowPanelIndicator {
    /// The frame.
    pub glyph: String,
    /// Its color.
    pub color: IndicatorColor,
}

/// One live flow status (eve's `FlowPanelStatus`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FlowPanelStatus {
    /// Background work.
    Progress {
        /// The text.
        text: String,
        /// The frame.
        indicator: FlowPanelIndicator,
    },
    /// Something the user must do elsewhere.
    ExternalAction {
        /// The text.
        text: String,
        /// The part rendered yellow.
        emphasis: String,
        /// The frame.
        indicator: FlowPanelIndicator,
    },
}

/// eve's `FlowPanelContent`.
#[derive(Clone, Debug, PartialEq)]
pub enum FlowPanelContent {
    /// An open question.
    Question {
        /// Replaces the panel title while the question is open.
        title: Option<String>,
        /// The question's rows.
        rows: Vec<Line<'static>>,
        /// The install wait keeps its indicator above the concurrent actions.
        status: Option<FlowPanelStatus>,
    },
    /// A live status.
    Status {
        /// The status.
        status: FlowPanelStatus,
        /// Latest child-process output shown transiently beneath the status.
        preview: Option<String>,
    },
    /// Output preview.
    Preview {
        /// The output.
        text: String,
        /// The frame.
        indicator: FlowPanelIndicator,
    },
    /// Between phases.
    Idle {
        /// The frame.
        indicator: FlowPanelIndicator,
    },
}

/// The whole flow section (eve's `FlowPanelState`).
#[derive(Clone, Debug, PartialEq)]
pub struct FlowPanelState {
    /// The invoked command, e.g. `/deploy`. Empty renders no title row.
    pub title: String,
    /// Progress owned by an enclosing journey.
    pub navigation: Option<PlannerNavigation>,
    /// Recent progress.
    pub lines: Vec<FlowPanelLine>,
    /// The mode.
    pub content: FlowPanelContent,
}

/// How many option rows a searchable panel shows before windowing.
const SEARCH_VIEW_SIZE: usize = 8;
/// The railed searchable list's constant viewport.
const RAILED_VIEW_SIZE: usize = 5;
/// The flow panel keeps only the freshest progress in view.
const FLOW_PANEL_LINE_CAP: usize = 6;

fn raw(text: impl Into<String>) -> Span<'static> {
    Span::raw(text.into())
}

fn row(spans: Vec<Span<'static>>) -> Line<'static> {
    Line::from(spans)
}

fn indented(indent: &str, line: Line<'static>) -> Line<'static> {
    let mut spans = vec![raw(indent)];
    spans.extend(line.spans);
    Line::from(spans)
}

fn is_empty_row(line: &Line<'_>) -> bool {
    line.spans.iter().all(|span| span.content.is_empty())
}

fn wrap_text(text: &str, width: usize) -> Vec<String> {
    wrap_visible_line(&Line::from(text.to_string()), width)
        .iter()
        .map(|line| {
            line.spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect::<String>()
        })
        .collect()
}

fn clip(line: &Line<'static>, width: usize) -> Line<'static> {
    clip_visible(line, width)
}

fn question_footer(hints: &[String], theme: &Theme, width: Option<usize>) -> Vec<Line<'static>> {
    let text = hints.join(&format!(" {} ", theme.glyph.dot));
    let lines = match width {
        None => vec![text],
        Some(width) => wrap_text(&text, width.saturating_sub(3).max(1)),
    };
    let mut rows = vec![Line::default()];
    rows.extend(
        lines
            .into_iter()
            .map(|line| row(vec![raw("  "), theme.dim(line)])),
    );
    rows
}

fn tone_glyph(tone: LineTone, theme: &Theme) -> Span<'static> {
    match tone {
        LineTone::Success => theme.green(theme.glyph.success),
        LineTone::Warning => theme.yellow(theme.glyph.warning),
        LineTone::Error => theme.red(theme.glyph.error),
        LineTone::Info => theme.dim(theme.glyph.dot),
    }
}

fn render_indicator(indicator: &FlowPanelIndicator, theme: &Theme) -> Span<'static> {
    match indicator.color {
        IndicatorColor::Green => theme.green(indicator.glyph.clone()),
        IndicatorColor::Yellow => theme.yellow(indicator.glyph.clone()),
    }
}

fn render_status_text(status: &FlowPanelStatus, theme: &Theme) -> Vec<Span<'static>> {
    match status {
        FlowPanelStatus::Progress { text, .. } => vec![theme.dim(text.clone())],
        FlowPanelStatus::ExternalAction { text, emphasis, .. } => match text.find(emphasis) {
            None => vec![theme.dim(text.clone())],
            Some(start) => {
                let end = start + emphasis.len();
                vec![
                    theme.dim(&text[..start]),
                    theme.yellow(&text[start..end]),
                    theme.dim(&text[end..]),
                ]
            }
        },
    }
}

fn status_indicator(status: &FlowPanelStatus) -> &FlowPanelIndicator {
    match status {
        FlowPanelStatus::Progress { indicator, .. }
        | FlowPanelStatus::ExternalAction { indicator, .. } => indicator,
    }
}

fn render_flow_panel_status(status: &FlowPanelStatus, theme: &Theme) -> Vec<Span<'static>> {
    let mut spans = vec![render_indicator(status_indicator(status), theme), raw(" ")];
    spans.extend(render_status_text(status, theme));
    spans
}

/// eve's `flowMessageRows`: the freshest progress lines, each glyph-led.
#[must_use]
pub fn flow_message_rows(lines: &[FlowPanelLine], theme: &Theme) -> Vec<Line<'static>> {
    let mut rows = Vec::new();
    let recent = &lines[lines.len().saturating_sub(FLOW_PANEL_LINE_CAP)..];
    for line in recent {
        for (index, part) in line.text.split('\n').enumerate() {
            let body = if line.tone == LineTone::Info {
                theme.dim(part)
            } else {
                raw(part)
            };
            let mut spans = vec![raw("  ")];
            if index == 0 {
                spans.push(tone_glyph(line.tone, theme));
                spans.push(raw(" "));
            } else {
                spans.push(raw("  "));
            }
            spans.push(body);
            rows.push(row(spans));
        }
    }
    if !recent.is_empty() {
        rows.push(Line::default());
    }
    rows
}

/// eve's `renderFlowPanel`: paints the setup flow panel — progress, questions and the status
/// indicator. The panel vanishes wholesale when the command resolves.
#[must_use]
pub fn render_flow_panel(
    state: &FlowPanelState,
    theme: &Theme,
    width: usize,
) -> Vec<Line<'static>> {
    let mut rows: Vec<Line<'static>> = Vec::new();
    let title = match &state.content {
        FlowPanelContent::Question {
            title: Some(title), ..
        } => title.as_str(),
        _ => state.title.as_str(),
    };
    if !title.is_empty() {
        for line in title.split('\n') {
            if line.is_empty() {
                rows.push(Line::default());
                continue;
            }
            for wrapped in wrap_text(line, width.saturating_sub(3).max(1)) {
                rows.push(row(vec![raw("  "), theme.bold(wrapped)]));
            }
        }
        rows.push(Line::default());
    }
    if let Some(navigation) = &state.navigation {
        rows.extend(planner_step_rows(navigation, None, theme));
    }

    rows.extend(flow_message_rows(&state.lines, theme));

    match &state.content {
        FlowPanelContent::Question {
            rows: body, status, ..
        } => {
            // The install wait's question rides beneath its live status indicator.
            if let Some(status) = status {
                let mut spans = vec![raw("  ")];
                spans.extend(render_flow_panel_status(status, theme));
                rows.push(row(spans));
                rows.push(Line::default());
            }
            rows.extend(body.iter().cloned());
        }
        FlowPanelContent::Status { status, preview } => {
            let mut spans = vec![raw("  ")];
            spans.extend(render_flow_panel_status(status, theme));
            rows.push(row(spans));
            if let Some(preview) = preview {
                for line in preview.split('\n') {
                    rows.push(row(vec![raw("    "), theme.dim(line)]));
                }
            }
        }
        FlowPanelContent::Preview { text, indicator } => {
            let mut parts = text.split('\n');
            let first = parts.next().unwrap_or("");
            rows.push(row(vec![
                raw("  "),
                render_indicator(indicator, theme),
                raw(" "),
                theme.dim(first),
            ]));
            for line in parts {
                rows.push(row(vec![raw("    "), theme.dim(line)]));
            }
        }
        FlowPanelContent::Idle { indicator } => {
            // A flow between phases must never look dead.
            rows.push(row(vec![
                raw("  "),
                render_indicator(indicator, theme),
                raw(" "),
                theme.dim("Working…"),
            ]));
        }
    }

    // One breathable left margin for everything under the rule; blank rows stay empty.
    rows.into_iter()
        .map(|line| {
            if is_empty_row(&line) {
                clip(&line, width)
            } else {
                clip(&indented(" ", line), width)
            }
        })
        .collect()
}

/// eve's `optionRow`: one option row painted with the theme's glyphs.
struct OptionRowArgs<'a> {
    option: &'a SetupPanelOption,
    hint: Option<Vec<Span<'static>>>,
    is_cursor: bool,
    is_checked: bool,
    placeholder: bool,
    railed: bool,
    hint_padding: usize,
    theme: &'a Theme,
}

fn option_row(args: OptionRowArgs<'_>) -> Line<'static> {
    let theme = args.theme;
    render_option_row(OptionRowInput {
        theme,
        glyphs: RowGlyphs {
            pointer: theme.glyph.pointer,
            selected_pointer: theme.glyph.selected_pointer,
            success: theme.glyph.success,
            placeholder: theme.glyph.option,
            dot: if args.railed { "" } else { theme.glyph.dot },
            warning: theme.glyph.warning,
        },
        label: &args.option.label,
        hint: args.hint,
        focus_hint: args.option.focus_hint.clone().map(|hint| vec![raw(hint)]),
        accent: args.option.accent,
        is_cursor: args.is_cursor,
        state: resolve_option_row_state(args.option, args.is_checked),
        placeholder: args.placeholder,
        hint_padding: args.hint_padding,
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SelectLayout {
    Plain,
    Stacked,
    TaskList,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Selection {
    Single,
    Multiple,
}

struct SelectPresentation<'a> {
    selection: Selection,
    filter: Option<Option<&'a str>>,
    layout: SelectLayout,
    edit: Option<&'a SetupInlineEditRow>,
}

fn select_presentation(kind: &SetupSelectKind) -> SelectPresentation<'_> {
    match kind {
        SetupSelectKind::Single => SelectPresentation {
            selection: Selection::Single,
            filter: None,
            layout: SelectLayout::Plain,
            edit: None,
        },
        SetupSelectKind::Search {
            task_list,
            placeholder,
        } => SelectPresentation {
            selection: Selection::Single,
            filter: Some(placeholder.as_deref()),
            layout: if *task_list {
                SelectLayout::TaskList
            } else {
                SelectLayout::Plain
            },
            edit: None,
        },
        SetupSelectKind::Multi => SelectPresentation {
            selection: Selection::Multiple,
            filter: None,
            layout: SelectLayout::Plain,
            edit: None,
        },
        SetupSelectKind::SearchableMulti {
            stacked,
            placeholder,
        } => SelectPresentation {
            selection: Selection::Multiple,
            filter: Some(placeholder.as_deref()),
            layout: if *stacked {
                SelectLayout::Stacked
            } else {
                SelectLayout::Plain
            },
            edit: None,
        },
        SetupSelectKind::Stacked => SelectPresentation {
            selection: Selection::Single,
            filter: None,
            layout: SelectLayout::Stacked,
            edit: None,
        },
        SetupSelectKind::TaskList => SelectPresentation {
            selection: Selection::Single,
            filter: None,
            layout: SelectLayout::TaskList,
            edit: None,
        },
        SetupSelectKind::InlineEdit { layout, edit } => SelectPresentation {
            selection: Selection::Single,
            filter: None,
            layout: match layout {
                InlineEditLayout::Stacked => SelectLayout::Stacked,
                InlineEditLayout::TaskList => SelectLayout::TaskList,
            },
            edit: Some(edit),
        },
    }
}

/// eve's `canNavigateBack`.
#[must_use]
pub fn can_navigate_back(navigation: &PlannerNavigation) -> bool {
    navigation.active_step > navigation.first_navigable_step.unwrap_or(0)
}

/// eve's `canNavigateForward`.
#[must_use]
pub fn can_navigate_forward(navigation: &PlannerNavigation) -> bool {
    navigation.active_step >= navigation.first_navigable_step.unwrap_or(0)
        && navigation.active_step + 1 < navigation.steps.len()
}

fn planner_step_rows(
    navigation: &PlannerNavigation,
    active_count: Option<usize>,
    theme: &Theme,
) -> Vec<Line<'static>> {
    let mut spans = vec![raw("  ")];
    let last = navigation.steps.len().saturating_sub(1);
    for (index, step) in navigation.steps.iter().enumerate() {
        let resolved = if index == navigation.active_step {
            active_count
        } else {
            step.count
        };
        let count = match resolved {
            None | Some(0) => String::new(),
            Some(count) => format!(" ({count})"),
        };
        let complete = if step.complete {
            format!("{} ", theme.glyph.success)
        } else {
            String::new()
        };
        let text = format!("{complete}{}{count}", step.label);
        spans.push(if index == navigation.active_step {
            theme.bold(format!(" {text}"))
        } else if step.complete {
            theme.green(text)
        } else {
            theme.dim(text)
        });
        if index != last {
            let separator = if navigation.active_step == index && can_navigate_forward(navigation) {
                "  →  "
            } else if navigation.active_step == index + 1 && can_navigate_back(navigation) {
                "  ←  "
            } else {
                "  ·  "
            };
            spans.push(theme.dim(separator));
        }
    }
    vec![row(spans), Line::default()]
}

fn select_message_rows(
    message: &str,
    layout: SelectLayout,
    theme: &Theme,
    width: usize,
) -> Vec<Line<'static>> {
    if message.is_empty() {
        return Vec::new();
    }
    let mut rows = Vec::new();
    for (index, line) in message.split('\n').enumerate() {
        let emphasized = layout == SelectLayout::Stacked || index > 0;
        for wrapped in wrap_text(line, width.saturating_sub(4).max(1)) {
            rows.push(row(vec![
                raw("  "),
                if emphasized {
                    theme.bold(wrapped)
                } else {
                    raw(wrapped)
                },
            ]));
        }
    }
    rows.push(Line::default());
    rows
}

fn search_filter(
    filter: &str,
    placeholder: Option<&str>,
    loading_frame: Option<&str>,
    theme: &Theme,
    railed: bool,
) -> Vec<Span<'static>> {
    let caret = theme.dim(theme.glyph.caret);
    let mut input = vec![caret.clone()];
    if railed {
        // The railed list's filter line: `query▏`, or the dim placeholder.
        input = if filter.is_empty() {
            vec![theme.dim(placeholder.unwrap_or("type to filter"))]
        } else {
            vec![raw(filter), caret]
        };
    } else if !filter.is_empty() {
        input = vec![raw(filter), caret];
    } else if let Some(placeholder) = placeholder {
        input = vec![theme.dim(format!("> {placeholder}"))];
    }
    if let Some(frame) = loading_frame {
        input.push(raw(" "));
        input.push(theme.yellow(frame));
    }
    input
}

/// Whether a select renders as the railed searchable list (the model catalog, team and project
/// pickers).
fn is_railed_search(presentation: &SelectPresentation<'_>) -> bool {
    presentation.filter.is_some()
        && presentation.layout == SelectLayout::Plain
        && presentation.selection == Selection::Single
        && presentation.edit.is_none()
}

fn select_view_size(search: bool, option_count: usize, railed: bool, stacked: bool) -> usize {
    if !search {
        return option_count;
    }
    if railed {
        return RAILED_VIEW_SIZE;
    }
    if stacked {
        return option_count.min(SEARCH_VIEW_SIZE);
    }
    SEARCH_VIEW_SIZE
}

fn notice_body(tone: LineTone, text: String, layout: SelectLayout, theme: &Theme) -> Span<'static> {
    if tone == LineTone::Info {
        return theme.dim(text);
    }
    if tone == LineTone::Success && layout == SelectLayout::TaskList {
        return theme.bold(text);
    }
    raw(text)
}

fn rename_hint(
    caret_visible: bool,
    editor: &LineState,
    default_value: &str,
    format_hint: &RenameHintFormatter,
    theme: &Theme,
) -> Vec<Span<'static>> {
    let value = if editor.text().is_empty() {
        default_value
    } else {
        editor.text()
    };
    let caret_line = LineState::with_cursor(value, editor.cursor().min(value.len()));
    // The placeholder caret overlays its first character. Entered text uses the editor's real
    // cursor position, including the stable trailing cell at EOF.
    let visible = visible_line(&caret_line, 1_000_000, theme.glyph.ellipsis);
    let mut spans = render_input_with_block_cursor(&BlockCursorInput {
        before: &visible.before,
        under: &visible.under,
        after: &visible.after,
        visible: caret_visible,
        text_style: ratatui::style::Style::default(),
        cursor_style: theme.colors.inverse,
    });
    if !editor.text().is_empty() && theme.color {
        spans = spans.into_iter().map(solid).collect();
    }
    format_hint(spans)
}

fn key_hint(
    caret_visible: bool,
    phase: &KeyEditPhase,
    theme: &Theme,
    max_hint_width: usize,
) -> Option<Vec<Span<'static>>> {
    let (editor, cursor_enabled) = match phase {
        KeyEditPhase::Inactive => return None,
        KeyEditPhase::Editing { editor } => (editor, true),
        KeyEditPhase::Validating { editor } | KeyEditPhase::Invalid { editor, .. } => {
            (editor, false)
        }
    };
    let display = mask_line(editor);
    // The state badge trails the input: `↵ validate` while editing, a yellow `▪ validating`
    // while the check runs, a red refusal afterward — all background-free.
    let suffix: Vec<Span<'static>> = match phase {
        KeyEditPhase::Editing { .. } => vec![raw("  "), enter_badge(theme, Some("validate"))],
        KeyEditPhase::Validating { .. } => vec![
            raw("  "),
            theme.yellow(theme.glyph.validating),
            raw(" "),
            theme.dim("validating"),
        ],
        KeyEditPhase::Invalid { .. } => vec![
            raw("  "),
            theme.red(format!("{} API key is not valid", theme.glyph.error)),
        ],
        KeyEditPhase::Inactive => Vec::new(),
    };
    let rail = format!("{} ", theme.glyph.elbow);
    let cursor_line = if editor.text().is_empty() {
        LineState::with_cursor("type your key", 0)
    } else {
        display
    };
    let suffix_width = line_width(&Line::from(suffix.clone()));
    let input_width = max_hint_width
        .saturating_sub(visible_length(&rail) + suffix_width)
        .max(1);
    let visible = visible_line(&cursor_line, input_width, theme.glyph.ellipsis);
    let value: Vec<Span<'static>> = if cursor_enabled {
        render_input_with_block_cursor(&BlockCursorInput {
            before: &visible.before,
            under: &visible.under,
            after: &visible.after,
            visible: caret_visible,
            text_style: ratatui::style::Style::default(),
            cursor_style: theme.colors.inverse,
        })
    } else {
        vec![raw(render_input_text(&format!(
            "{}{}{}",
            visible.before, visible.under, visible.after
        )))]
    };
    let mut spans = vec![raw(rail)];
    spans.extend(value);
    spans.extend(suffix);
    Some(spans)
}

/// eve's `inlineEditOption`: the bound row's live hint while the cursor rests on it.
fn inline_edit_hint(
    option: &SetupPanelOption,
    is_cursor: bool,
    edit: Option<&SetupInlineEditRow>,
    theme: &Theme,
    max_hint_width: usize,
) -> Option<Vec<Span<'static>>> {
    let edit = edit?;
    if !is_cursor || option.value != edit.option_value {
        return None;
    }
    match &edit.editor {
        InlineEditor::Rename {
            editor,
            default_value,
            format_hint,
        } => Some(rename_hint(
            edit.caret_visible,
            editor,
            default_value,
            format_hint,
            theme,
        )),
        InlineEditor::Key { phase } => key_hint(edit.caret_visible, phase, theme, max_hint_width),
    }
}

fn option_uses_placeholder(
    presentation: &SelectPresentation<'_>,
    is_trailing_task_action: bool,
) -> bool {
    // A type-ahead list draws no placeholder dots — the filter row leads instead.
    let is_filtered =
        presentation.filter.is_some() && presentation.layout != SelectLayout::TaskList;
    let is_multi_select = presentation.selection == Selection::Multiple;
    let is_menu_layout = presentation.layout != SelectLayout::Plain;
    !is_filtered && !is_trailing_task_action && (is_multi_select || is_menu_layout)
}

fn collapse_newlines(text: &str) -> String {
    let mut out = String::new();
    for (index, part) in text.split('\n').enumerate() {
        if index == 0 {
            out.push_str(part.trim_end());
        } else {
            out.push(' ');
            out.push_str(part.trim_start());
        }
    }
    if text.contains('\n') {
        out
    } else {
        text.to_string()
    }
}

struct OptionRowsInput<'a> {
    base: &'a SetupSelectPanelBase,
    presentation: &'a SelectPresentation<'a>,
    visible: &'a [SetupPanelOption],
    start: usize,
    end: usize,
    cursor: usize,
    visible_label_width: usize,
    width: usize,
    theme: &'a Theme,
}

fn append_select_option_rows(rows: &mut Vec<Line<'static>>, input: &OptionRowsInput<'_>) -> bool {
    let presentation = input.presentation;
    let theme = input.theme;
    let mut rendered_trailing = false;
    for index in input.start..input.end {
        let option = &input.visible[index];
        let is_cursor = index == input.cursor;
        let is_trailing_task_action =
            presentation.layout == SelectLayout::TaskList && option.trailing_action;
        if is_trailing_task_action {
            append_select_notices(
                rows,
                input.base.notices.as_deref(),
                presentation.layout,
                theme,
                input.width,
            );
            rendered_trailing = true;
        }
        let notice_count = input.base.notices.as_ref().map_or(0, Vec::len);
        if is_trailing_task_action && (index > input.start || notice_count > 0) {
            rows.push(Line::default());
        }

        let label_len = option.label.chars().count();
        let inline_hint_width = if presentation.layout == SelectLayout::Stacked {
            input.width.saturating_sub(6).max(1)
        } else {
            input
                .width
                .saturating_sub(input.visible_label_width.max(label_len) + 9)
                .max(1)
        };
        let rendered = inline_edit_hint(
            option,
            is_cursor,
            presentation.edit,
            theme,
            inline_hint_width,
        );
        let editing_key = is_cursor
            && presentation
                .edit
                .is_some_and(|edit| matches!(edit.editor, InlineEditor::Key { .. }));
        let mut hint: Option<Vec<Span<'static>>> = match &rendered {
            Some(spans) => Some(spans.clone()),
            None => option
                .hint
                .clone()
                .or_else(|| {
                    if is_cursor || option.disabled {
                        option.description.clone()
                    } else {
                        None
                    }
                })
                .map(|hint| vec![raw(collapse_newlines(&hint))]),
        };
        if editing_key {
            hint = None;
        }
        let railed = is_railed_search(presentation);
        // Railed lists carry the Enter affordance on the cursor row by default; an explicit
        // cursorBadge (the provider picker's `↵ change`) still wins.
        let row_badge = input
            .base
            .cursor_badge
            .clone()
            .or_else(|| (railed && !is_trailing_task_action).then(|| enter_badge(theme, None)));
        let mut line = option_row(OptionRowArgs {
            option,
            hint,
            is_cursor,
            is_checked: if presentation.selection == Selection::Multiple {
                input.base.select.selected.contains(&option.value)
            } else {
                option.checked
            },
            placeholder: railed || option_uses_placeholder(presentation, is_trailing_task_action),
            railed,
            hint_padding: input.visible_label_width.saturating_sub(label_len),
            theme,
        });
        if is_cursor && let Some(badge) = row_badge {
            line.spans.push(raw(" "));
            line.spans.push(badge);
        }
        rows.push(indented("  ", line));

        if editing_key && let Some(spans) = rendered {
            let mut spans_row = vec![raw("     ")];
            spans_row.extend(spans);
            rows.push(row(spans_row));
        }
    }
    rendered_trailing
}

fn append_submit_row(
    rows: &mut Vec<Line<'static>>,
    cursor: usize,
    submit_index: Option<usize>,
    theme: &Theme,
) {
    let Some(submit_index) = submit_index else {
        return;
    };
    let on_submit = cursor == submit_index;
    let content = if on_submit {
        vec![
            raw(format!("{} ", theme.glyph.selected_pointer)),
            theme.bold("Submit"),
        ]
    } else {
        vec![raw("  Submit")]
    };
    rows.push(Line::default());
    let mut spans = vec![raw("  ")];
    spans.extend(render_cursor_row(content, on_submit, theme, None));
    rows.push(row(spans));
}

fn append_select_notices(
    rows: &mut Vec<Line<'static>>,
    notices: Option<&[SelectNotice]>,
    layout: SelectLayout,
    theme: &Theme,
    width: usize,
) {
    let Some(notices) = notices.filter(|notices| !notices.is_empty()) else {
        return;
    };
    rows.push(Line::default());
    for notice in notices {
        // Notices sit inside the option grid (column 2); continuation lines hang under the
        // notice text rather than under its glyph.
        let glyph = tone_glyph(notice.tone, theme);
        let glyph_width = visible_length(&glyph.content);
        let hanging = " ".repeat(glyph_width + 1);
        let text_width = width.saturating_sub(2 + glyph_width + 1).max(1);
        for (index, line) in wrap_text(&notice.text, text_width).into_iter().enumerate() {
            let body = notice_body(notice.tone, line, layout, theme);
            if index == 0 {
                rows.push(row(vec![raw("  "), glyph.clone(), raw(" "), body]));
            } else {
                rows.push(row(vec![raw(format!("  {hanging}")), body]));
            }
        }
    }
}

fn select_footer_hints(
    presentation: &SelectPresentation<'_>,
    visible: &[SetupPanelOption],
    cursor: usize,
    planner: Option<&PlannerNavigation>,
) -> Vec<String> {
    let mut hints: Vec<String> = Vec::new();
    let mut cancel_hint = "esc to cancel";
    if let Some(edit) = presentation.edit
        && visible.get(cursor).map(|option| option.value.as_str())
            == Some(edit.option_value.as_str())
    {
        match &edit.editor {
            InlineEditor::Key { phase } => {
                let text_len = match phase {
                    KeyEditPhase::Inactive => 0,
                    KeyEditPhase::Editing { editor }
                    | KeyEditPhase::Validating { editor }
                    | KeyEditPhase::Invalid { editor, .. } => editor.text().len(),
                };
                if text_len > 0 {
                    cancel_hint = "esc to clear";
                }
                if matches!(phase, KeyEditPhase::Validating { .. }) {
                    return vec![cancel_hint.to_string()];
                }
                hints.push("type your key".into());
            }
            InlineEditor::Rename { .. } => hints.push("type to rename".into()),
        }
    }
    if presentation.filter.is_some() {
        hints.push("type to filter".into());
    }
    hints.push("↑/↓ move".into());
    let multiple = presentation.selection == Selection::Multiple;
    if let Some(navigation) = planner {
        let back = can_navigate_back(navigation);
        let forward = can_navigate_forward(navigation);
        hints.push(
            if multiple {
                "space/enter toggle"
            } else {
                "enter to select"
            }
            .into(),
        );
        if back && forward {
            hints.push("←/→ steps".into());
        } else if back {
            hints.push("← back".into());
        } else if forward {
            hints.push("→ next".into());
        }
        hints.push(cancel_hint.into());
        return hints;
    }
    hints.push(
        if multiple {
            "space to toggle"
        } else {
            "enter to select"
        }
        .into(),
    );
    if multiple {
        hints.push("enter on Submit to confirm".into());
    }
    hints.push(cancel_hint.into());
    hints
}

fn render_action_question(
    state: &SetupActionsPanelState,
    theme: &Theme,
    width: usize,
) -> Vec<Line<'static>> {
    let mut rows = vec![
        row(vec![
            raw("  "),
            theme.dim(format!("{} {}", theme.glyph.dot, state.context)),
        ]),
        Line::default(),
    ];
    for (index, action) in state.actions.iter().enumerate() {
        rows.push(indented(
            "  ",
            option_row(OptionRowArgs {
                option: action,
                hint: action.hint.clone().map(|hint| vec![raw(hint)]),
                is_cursor: Some(index) == state.cursor,
                is_checked: false,
                placeholder: true,
                railed: false,
                hint_padding: 0,
                theme,
            }),
        ));
    }
    rows.extend(question_footer(
        &[
            "↑/↓ move".into(),
            "enter to select".into(),
            "esc to cancel".into(),
        ],
        theme,
        None,
    ));
    rows.iter().map(|line| clip(line, width)).collect()
}

/// eve's `renderSelectQuestion`: paints a selection section for the flow panel.
#[must_use]
pub fn render_select_question(
    state: &SetupSelectPanelState,
    theme: &Theme,
    width: usize,
) -> Vec<Line<'static>> {
    let (kind, base) = match state {
        SetupSelectPanelState::Actions(actions) => {
            return render_action_question(actions, theme, width);
        }
        SetupSelectPanelState::Options { kind, base } => (kind, base),
    };
    let presentation = select_presentation(kind);
    let visible: Vec<SetupPanelOption> = if presentation.filter.is_some() {
        filter_selection_options(
            &base.options,
            &base.select.filter,
            base.search_action.as_ref(),
        )
    } else {
        base.options.clone()
    };
    let planner = base.navigation.as_ref();
    let submit_index = (presentation.selection == Selection::Multiple && planner.is_none())
        .then(|| submit_row_index(&visible));
    let cursor = base.select.cursor;
    let railed = is_railed_search(&presentation);

    let mut rows: Vec<Line<'static>> = Vec::new();
    if let Some(navigation) = planner {
        rows.extend(planner_step_rows(
            navigation,
            (presentation.selection == Selection::Multiple).then_some(base.select.selected.len()),
            theme,
        ));
    }
    rows.extend(select_message_rows(
        &base.message,
        presentation.layout,
        theme,
        width,
    ));
    if base.description.is_some() || base.metadata.is_some() {
        if rows.last().is_some_and(is_empty_row) {
            rows.pop();
        }
        if let Some(description) = &base.description {
            for line in wrap_text(description, width.saturating_sub(4).max(1)) {
                rows.push(row(vec![raw("  "), theme.dim(line)]));
            }
        }
        for fact in base.metadata.iter().flatten() {
            let prefix = format!("{}: ", fact.label);
            let prefix_len = prefix.chars().count();
            let wrapped = wrap_text(&fact.value, width.saturating_sub(4 + prefix_len).max(1));
            rows.push(row(vec![
                raw("  "),
                theme.dim(format!(
                    "{prefix}{}",
                    wrapped.first().map_or("", String::as_str)
                )),
            ]));
            for line in wrapped.iter().skip(1) {
                rows.push(row(vec![
                    raw("  "),
                    theme.dim(format!("{}{line}", " ".repeat(prefix_len))),
                ]));
            }
        }
        rows.push(Line::default());
    }

    if let Some(placeholder) = presentation.filter {
        // The railed filter line indents one extra cell so its rail sits in the option rows'
        // glyph column.
        let mut spans = vec![raw(if railed { "   " } else { "  " })];
        spans.extend(search_filter(
            &base.select.filter,
            placeholder,
            base.loading_frame.as_deref(),
            theme,
            railed,
        ));
        rows.push(row(spans));
    }

    let view_size = select_view_size(
        presentation.filter.is_some(),
        visible.len(),
        railed,
        presentation.layout == SelectLayout::Stacked,
    );
    let start = cursor
        .saturating_sub(view_size / 2)
        .min(visible.len().saturating_sub(view_size));
    let end = (start + view_size).min(visible.len());
    // The hint column aligns only to rows that actually show a hint.
    let visible_label_width = visible[start..end]
        .iter()
        .filter(|option| option.hint.is_some() || option.focus_hint.is_some())
        .map(|option| option.label.chars().count())
        .max()
        .unwrap_or(0);

    if visible.is_empty() {
        rows.push(row(vec![raw("  "), theme.dim("(no matches)")]));
    }

    let rendered_trailing = append_select_option_rows(
        &mut rows,
        &OptionRowsInput {
            base,
            presentation: &presentation,
            visible: &visible,
            start,
            end,
            cursor,
            visible_label_width,
            width,
            theme,
        },
    );
    append_submit_row(&mut rows, cursor, submit_index, theme);
    if planner.is_some() && presentation.selection == Selection::Multiple {
        rows.push(Line::default());
        rows.push(row(vec![
            raw("  "),
            theme.dim(format!("{} selected", base.select.selected.len())),
        ]));
    }

    // The railed list scrolls silently: no count row.
    if !railed && visible.len() > end - start {
        rows.push(row(vec![
            raw("  "),
            theme.dim(format!(
                "↑↓ {} options, showing {}–{end}",
                visible.len(),
                start + 1
            )),
        ]));
    }

    if !rendered_trailing {
        append_select_notices(
            &mut rows,
            base.notices.as_deref(),
            presentation.layout,
            theme,
            width,
        );
    }

    if let Some(error) = &base.error {
        rows.push(Line::default());
        rows.push(row(vec![raw("  "), theme.red(error.clone())]));
    }

    let hints = base.footer_hints.clone().unwrap_or_else(|| {
        if railed {
            vec!["Enter select".into(), "Esc back".into()]
        } else {
            select_footer_hints(&presentation, &visible, cursor, planner)
        }
    });
    rows.extend(question_footer(&hints, theme, Some(width)));
    rows.iter().map(|line| clip(line, width)).collect()
}

/// eve's `enterBadge`: a dim, background-free selection badge carrying the Enter affordance,
/// e.g. `↵`, `↵ change`, `↵ validate`.
#[must_use]
pub fn enter_badge(theme: &Theme, label: Option<&str>) -> Span<'static> {
    match label {
        None => theme.dim(theme.glyph.enter),
        Some(label) => theme.dim(format!("{} {label}", theme.glyph.enter)),
    }
}

/// eve's `renderTextQuestion`: message, a block-cursor input line, hints.
#[must_use]
pub fn render_text_question(
    state: &SetupTextPanelState,
    theme: &Theme,
    width: usize,
    caret_visible: bool,
) -> Vec<Line<'static>> {
    let mut rows: Vec<Line<'static>> = Vec::new();
    for notice in &state.notices {
        let body = if notice.tone == LineTone::Info {
            theme.dim(notice.text.clone())
        } else {
            raw(notice.text.clone())
        };
        rows.push(row(vec![tone_glyph(notice.tone, theme), raw(" "), body]));
    }
    if !state.message.is_empty() {
        for line in state.message.split('\n') {
            rows.push(row(vec![raw("  "), theme.bold(line)]));
        }
    }

    let budget = width.saturating_sub(4).max(4);
    let display = if state.mask {
        mask_line(&state.editor)
    } else {
        state.editor.clone()
    };
    let placeholder = state
        .placeholder
        .as_deref()
        .filter(|_| state.editor.text().is_empty());
    let cursor_line = match placeholder {
        Some(placeholder) => LineState::with_cursor(placeholder, 0),
        None => display,
    };
    let visible = visible_line(&cursor_line, budget, theme.glyph.ellipsis);
    let mut spans = vec![raw("  ")];
    spans.extend(render_input_with_block_cursor(&BlockCursorInput {
        before: &visible.before,
        under: &visible.under,
        after: &visible.after,
        visible: caret_visible,
        text_style: if placeholder.is_some() {
            theme.colors.dim
        } else {
            ratatui::style::Style::default()
        },
        cursor_style: theme.colors.inverse,
    }));
    rows.push(row(spans));

    if let Some(error) = &state.error {
        rows.push(Line::default());
        rows.push(row(vec![raw("  "), theme.red(error.clone())]));
    }

    rows.extend(question_footer(
        &["enter to submit".into(), "esc to cancel".into()],
        theme,
        None,
    ));
    rows.iter().map(|line| clip(line, width)).collect()
}

/// eve's `renderAcknowledgeQuestion`: a heading and dim body lines, held until dismissed.
#[must_use]
pub fn render_acknowledge_question(
    state: &SetupAcknowledgePanelState,
    theme: &Theme,
    width: usize,
) -> Vec<Line<'static>> {
    let mut rows: Vec<Line<'static>> = if state.message.is_empty() {
        Vec::new()
    } else {
        vec![row(vec![raw("  "), theme.bold(state.message.clone())])]
    };
    if !state.lines.is_empty() {
        rows.push(Line::default());
        for line in &state.lines {
            rows.push(row(vec![raw("  "), theme.dim(line.clone())]));
        }
    }
    rows.extend(question_footer(&["enter to continue".into()], theme, None));
    rows.iter().map(|line| clip(line, width)).collect()
}

/// Wraps already-styled hint spans in the theme's dim (used by callers composing hints).
#[must_use]
pub fn dim_spans(spans: Vec<Span<'static>>, theme: &Theme) -> Vec<Span<'static>> {
    wrap_spans(spans, theme.colors.dim)
}

#[cfg(test)]
mod eve_tests;
