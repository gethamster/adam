//! Glue between `crate::tui_prompter::TuiPrompter`'s pending setup-flow question and the pure
//! reducers this crate already carries: `crate::setup_selection_input::reduce_setup_select_input`
//! for every select surface and `crate::line_editor::apply_line_editor_key` for free text.
//!
//! `terminal_renderer.rs`'s paint loop has no rendering path for these questions and no key
//! dispatch to `TuiPrompter::answer_*` — this module is that path, kept separate so the
//! request-to-reducer wiring is unit-testable without a screen. `PendingSetup::from_prompter`
//! snapshots whichever question is open; `PendingSetup::apply_key` advances it one key at a
//! time; `PendingSetup::render` draws it with `crate::setup_panel`'s existing row primitives.
//!
//! The provider picker's key check is eve's cancellable async phase: Enter yields
//! `PumpKeyOutcome::Validate` carrying the started check, the renderer's pump polls it alongside
//! the key stream, `PendingSetup::apply_validation` folds its outcome back in, and Esc while
//! `validating` clears the field (the pump then drops the check — eve's `AbortController`).

use ratatui::text::Line;

use crate::line_editor::{self, LineState};
use crate::model_picker::{
    ModelKind, ModelPickerPhase, ModelSettingsRequest, ModelSettingsResult, ReasoningEffort,
    ReasoningSetting, ServiceTierKind, model_options, reasoning_options_for,
};
use crate::provider_picker::{ProviderPickerChoice, ProviderPickerRequest, provider_options};
use crate::setup_flow::{
    ChannelSetupChoiceOptions, SetupEditableSelectResult, SetupSelectRequest,
    SetupSelectRequestBase, SetupSelectResult,
};
use crate::setup_panel::{
    self, SetupPanelOption, SetupSelectKind, SetupSelectPanelBase, SetupSelectPanelState,
};
use crate::setup_selection_input::{
    InitialSelectionStateInput, SelectionOption, SelectionState, SetupSelectInputKind,
    SetupSelectInputResult, SetupSelectInputState, initial_selection_state,
    reduce_setup_select_input, selection_value_at_cursor,
};
use crate::stream_format::TerminalKey;
use crate::theme::Theme;
use crate::tui_prompter::{PendingAcknowledge, PendingEditableSelect, PendingText, TuiPrompter};

/// The speed-tier options the model picker's speed page offers.
fn speed_options() -> Vec<SetupPanelOption> {
    vec![
        SetupPanelOption::new("standard", "Standard").with_hint("Normal speed and pricing"),
        SetupPanelOption::new("priority", "Fast").with_hint("Priority processing, higher cost"),
    ]
}

fn to_selection_options(options: &[SetupPanelOption]) -> Vec<SelectionOption> {
    options.to_vec()
}

fn base(request: &SetupSelectRequest) -> &SetupSelectRequestBase {
    match request {
        SetupSelectRequest::Single { base, .. }
        | SetupSelectRequest::Search { base, .. }
        | SetupSelectRequest::Multi { base, .. }
        | SetupSelectRequest::SearchableMulti { base, .. } => base,
    }
}

fn select_kind(request: &SetupSelectRequest) -> SetupSelectInputKind {
    match request {
        SetupSelectRequest::Single { layout, .. } => match layout {
            crate::setup_flow::SingleSelectLayout::Single => SetupSelectInputKind::Single,
            crate::setup_flow::SingleSelectLayout::Stacked => SetupSelectInputKind::Stacked,
            crate::setup_flow::SingleSelectLayout::TaskList => SetupSelectInputKind::TaskList,
        },
        SetupSelectRequest::Search { .. } => SetupSelectInputKind::Search,
        SetupSelectRequest::Multi { required, .. } => SetupSelectInputKind::Multi {
            required: *required,
            planner_navigation: base(request).navigation.is_some(),
        },
        SetupSelectRequest::SearchableMulti { required, .. } => {
            SetupSelectInputKind::SearchableMulti {
                required: *required,
                planner_navigation: base(request).navigation.is_some(),
            }
        }
    }
}

/// eve's `plannerDirection` bounds check (`terminal-renderer.ts`'s `#readSetupSelect`), lifted
/// out of [`crate::setup_flow::PlannerNavigation`]'s own `can_go_back`/`can_go_forward` flags
/// into the reducer's navigation-capability shape.
fn select_navigation(
    request: &SetupSelectRequest,
) -> Option<crate::setup_selection_input::SetupSelectNavigation> {
    base(request).navigation.as_ref().map(|navigation| {
        crate::setup_selection_input::SetupSelectNavigation {
            can_go_back: setup_panel::can_navigate_back(navigation),
            can_go_forward: setup_panel::can_navigate_forward(navigation),
        }
    })
}

fn select_initial_state(
    request: &SetupSelectRequest,
    options: &[SelectionOption],
) -> SelectionState {
    match request {
        SetupSelectRequest::Single { initial_value, .. }
        | SetupSelectRequest::Search { initial_value, .. } => {
            initial_selection_state(InitialSelectionStateInput {
                options,
                default_value: initial_value.as_deref(),
                ..InitialSelectionStateInput::default()
            })
        }
        SetupSelectRequest::Multi { initial_values, .. } => {
            initial_selection_state(InitialSelectionStateInput {
                options,
                initial_values,
                submit_row: true,
                ..InitialSelectionStateInput::default()
            })
        }
        SetupSelectRequest::SearchableMulti { initial_values, .. } => {
            initial_selection_state(InitialSelectionStateInput {
                options,
                initial_values,
                submit_row: true,
                ..InitialSelectionStateInput::default()
            })
        }
    }
}

/// The model picker's draft (eve's `ModelPickerDraft`): which model/speed/reasoning have been
/// chosen so far.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ModelDraft {
    model: Option<String>,
    reasoning: ReasoningSetting,
    fast: bool,
}

/// eve's `reasoningLevels`: the levels the reasoning page offers for the draft's model. Known
/// capabilities decide outright; without catalog evidence only a setting already authored for
/// the current model can be kept or cleared.
fn reasoning_levels(request: &ModelSettingsRequest, draft: &ModelDraft) -> Vec<ReasoningEffort> {
    if let Some(capabilities) = request.capabilities_for(draft.model.as_deref()) {
        return if capabilities.reasoning {
            capabilities.reasoning_levels
        } else {
            Vec::new()
        };
    }
    match request.current_reasoning.level() {
        Some(level) if draft.model == request.current_model => vec![level],
        _ => Vec::new(),
    }
}

/// eve's `nextStep`: the page after `step` for `draft`, `None` when `step` is the last.
fn next_model_picker_page(
    request: &ModelSettingsRequest,
    draft: &ModelDraft,
    step: ModelPickerPhase,
) -> Option<ModelPickerPhase> {
    if !request.settings_editable {
        return None;
    }
    if step == ModelPickerPhase::Model
        && !request.external_routing
        && request.service_tier != ServiceTierKind::Custom
    {
        let speed = match request.capabilities_for(draft.model.as_deref()) {
            Some(capabilities) => capabilities.fast_mode,
            // Unknown capabilities: keep offering the speed page only to switch an authored
            // Fast tier back off on the current model.
            None => draft.model == request.current_model && request.authored_priority(),
        };
        if speed {
            return Some(ModelPickerPhase::Speed);
        }
    }
    if step != ModelPickerPhase::Reasoning && !reasoning_levels(request, draft).is_empty() {
        return Some(ModelPickerPhase::Reasoning);
    }
    None
}

/// Every page the picker walks for `draft`, in order — eve's `nextStep` chained from the model
/// page. Speed and reasoning availability depend only on the draft's model, so this is stable
/// across the later pages.
fn model_picker_pages(request: &ModelSettingsRequest, draft: &ModelDraft) -> Vec<ModelPickerPhase> {
    let mut pages = vec![ModelPickerPhase::Model];
    while let Some(next) = next_model_picker_page(request, draft, pages[pages.len() - 1]) {
        pages.push(next);
    }
    pages
}

/// eve's `selectionDraft`: folds the row chosen on `phase` into `draft`. Choosing a model whose
/// capabilities are known drops a Fast tier or reasoning level it does not support.
fn selection_draft(
    request: &ModelSettingsRequest,
    phase: ModelPickerPhase,
    mut draft: ModelDraft,
    value: &str,
) -> ModelDraft {
    match phase {
        ModelPickerPhase::Model => {
            if matches!(request.model_kind, ModelKind::Fixed { .. }) {
                return draft;
            }
            draft.model = Some(value.to_string());
            if let Some(capabilities) = request.capabilities_for(Some(value)) {
                if !capabilities.fast_mode {
                    draft.fast = false;
                }
                if let Some(level) = draft.reasoning.level()
                    && (!capabilities.reasoning || !capabilities.reasoning_levels.contains(&level))
                {
                    draft.reasoning = ReasoningSetting::ProviderDefault;
                }
            }
        }
        ModelPickerPhase::Speed => draft.fast = value == "priority",
        ModelPickerPhase::Reasoning => {
            if let Some(setting) = ReasoningSetting::parse(value) {
                draft.reasoning = setting;
            }
        }
    }
    draft
}

/// The row a page's cursor starts on (eve's `defaultValue: draft[step]`).
fn page_default_value(phase: ModelPickerPhase, draft: &ModelDraft) -> Option<String> {
    match phase {
        ModelPickerPhase::Model => draft.model.clone(),
        ModelPickerPhase::Reasoning => Some(draft.reasoning.as_str().to_string()),
        ModelPickerPhase::Speed => {
            Some(if draft.fast { "priority" } else { "standard" }.to_string())
        }
    }
}

fn model_picker_options(
    request: &ModelSettingsRequest,
    phase: ModelPickerPhase,
    draft: &ModelDraft,
) -> Vec<SetupPanelOption> {
    match phase {
        ModelPickerPhase::Model => model_options(request),
        ModelPickerPhase::Speed => speed_options()
            .into_iter()
            .map(|mut option| {
                if (option.value == "priority") == draft.fast {
                    option.checked = true;
                }
                option
            })
            .collect(),
        ModelPickerPhase::Reasoning => reasoning_options_for(&reasoning_levels(request, draft)),
    }
}

/// One page of the provider picker: choosing a provider, or typing its key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ProviderPickerStage {
    /// Choosing which provider.
    Select,
    /// Typing the key for the provider at this index into `request.providers`.
    Key {
        provider_id: String,
        editor: LineState,
        error: Option<String>,
    },
    /// eve's `validating` phase: `key` (the trimmed text) is being checked. The field is inert —
    /// only Esc/Ctrl+C (which drop the check and clear the field) do anything — while the pump
    /// polls the in-flight [`crate::provider_picker::ProviderKeyValidationFuture`].
    Validating {
        provider_id: String,
        editor: LineState,
        key: String,
    },
}

/// A setup-flow question snapshotted from [`TuiPrompter`], with the live cursor/filter/editor
/// state this module's key handling owns between paints.
pub(crate) enum PendingSetup {
    /// [`crate::setup_flow::SetupFlowRenderer::read_select`].
    Select {
        request: SetupSelectRequest,
        select: SelectionState,
        /// eve's `loading`: the request's search action is loading fresh options. The field is
        /// inert — only Esc (clears the search) and Ctrl+C (cancels outright) do anything — while
        /// the pump drives the in-flight [`crate::setup_flow::SearchActionLoad`].
        loading: bool,
    },
    /// [`crate::setup_flow::SetupFlowRenderer::read_editable_select`].
    EditableSelect {
        pending: PendingEditableSelect,
        select: SelectionState,
        editing: Option<LineState>,
    },
    /// [`crate::setup_flow::SetupFlowRenderer::read_provider_picker`].
    ProviderPicker {
        request: ProviderPickerRequest,
        select: SelectionState,
        stage: ProviderPickerStage,
    },
    /// [`crate::setup_flow::SetupFlowRenderer::read_model_picker`].
    ModelPicker {
        request: ModelSettingsRequest,
        phase: ModelPickerPhase,
        pages: Vec<ModelPickerPhase>,
        select: SelectionState,
        draft: ModelDraft,
    },
    /// [`crate::setup_flow::SetupFlowRenderer::read_text`].
    Text {
        pending: PendingText,
        editor: LineState,
        error: Option<String>,
    },
    /// [`crate::setup_flow::SetupFlowRenderer::read_acknowledge`].
    Acknowledge { pending: PendingAcknowledge },
    /// [`crate::setup_flow::SetupFlowRenderer::read_choice`].
    Choice {
        options: ChannelSetupChoiceOptions,
        select: SelectionState,
        /// eve's `cursor: undefined`: no action is focused until navigation enters the group.
        focused: bool,
    },
}

/// What applying one key to a [`PendingSetup`] did.
pub(crate) enum PumpKeyOutcome {
    /// The question is still open; repaint with the new state.
    Update(PendingSetup),
    /// Resolves the open select ([`TuiPrompter::answer_select`]).
    AnswerSelect(SetupSelectResult),
    /// Resolves the open editable select ([`TuiPrompter::answer_editable_select`]).
    AnswerEditableSelect(Option<SetupEditableSelectResult>),
    /// Resolves the open provider picker ([`TuiPrompter::answer_provider_picker`]).
    AnswerProviderPicker(Option<ProviderPickerChoice>),
    /// Resolves the open model picker ([`TuiPrompter::answer_model_picker`]).
    AnswerModelPicker(Option<ModelSettingsResult>),
    /// Resolves the open free-text question ([`TuiPrompter::answer_text`]).
    AnswerText(Option<String>),
    /// Resolves the open acknowledgement ([`TuiPrompter::answer_acknowledge`]).
    AnswerAcknowledge,
    /// Resolves the open action-menu choice ([`TuiPrompter::answer_choice`]).
    AnswerChoice(Option<String>),
    /// The key did nothing; repaint unchanged.
    Ignored(PendingSetup),
    /// eve's `validate` transition: repaint `pending` (now `validating`) and drive `validation`
    /// concurrently with the key stream, feeding its outcome to
    /// [`PendingSetup::apply_validation`] unless the field leaves `validating` first.
    Validate {
        pending: PendingSetup,
        validation: crate::provider_picker::ProviderKeyValidationFuture,
    },
    /// eve's `loadSearch`: repaint `pending` (now `loading`) and drive `load` concurrently with
    /// the key stream, feeding its result to [`PendingSetup::apply_search_load`] unless the field
    /// leaves `loading` first.
    LoadSearch {
        pending: PendingSetup,
        load: std::pin::Pin<
            Box<
                dyn std::future::Future<Output = Vec<crate::setup_flow::SearchActionResult>> + Send,
            >,
        >,
    },
}

impl PendingSetup {
    /// Snapshots whichever question is currently open on `prompter`, `None` if none is.
    #[must_use]
    pub fn from_prompter(prompter: &TuiPrompter) -> Option<Self> {
        if let Some(request) = prompter.pending_select() {
            let options = to_selection_options(&base(&request).options);
            let select = select_initial_state(&request, &options);
            return Some(Self::Select {
                request,
                select,
                loading: false,
            });
        }
        if let Some(pending) = prompter.pending_editable_select() {
            let options = to_selection_options(&pending.options);
            let select = initial_selection_state(InitialSelectionStateInput {
                options: &options,
                default_value: pending.initial_value.as_deref(),
                ..InitialSelectionStateInput::default()
            });
            return Some(Self::EditableSelect {
                pending,
                select,
                editing: None,
            });
        }
        if let Some(request) = prompter.pending_provider_picker() {
            let options = to_selection_options(&provider_options(&request));
            let select = initial_selection_state(InitialSelectionStateInput {
                options: &options,
                default_value: request.initial_value.as_deref(),
                ..InitialSelectionStateInput::default()
            });
            return Some(Self::ProviderPicker {
                request,
                select,
                stage: ProviderPickerStage::Select,
            });
        }
        if let Some(request) = prompter.pending_model_picker() {
            // eve's `initialModelPickerState`: the draft starts from what is authored.
            let draft = ModelDraft {
                model: request
                    .preselect
                    .clone()
                    .or_else(|| request.current_model.clone()),
                reasoning: request.current_reasoning,
                fast: request.authored_priority(),
            };
            let pages = model_picker_pages(&request, &draft);
            let phase = pages[0];
            let options = to_selection_options(&model_picker_options(&request, phase, &draft));
            let select = initial_selection_state(InitialSelectionStateInput {
                options: &options,
                default_value: draft.model.as_deref(),
                ..InitialSelectionStateInput::default()
            });
            return Some(Self::ModelPicker {
                request,
                phase,
                pages,
                select,
                draft,
            });
        }
        if let Some(pending) = prompter.pending_text() {
            // eve's `#readSetupText`: the field starts empty and shows the default as its
            // placeholder; Enter on an empty field submits the default.
            let editor = line_editor::empty_line();
            return Some(Self::Text {
                pending,
                editor,
                error: None,
            });
        }
        if let Some(pending) = prompter.pending_acknowledge() {
            return Some(Self::Acknowledge { pending });
        }
        if let Some(options) = prompter.pending_choice() {
            let rows: Vec<SetupPanelOption> = options
                .actions
                .iter()
                .map(|action| SetupPanelOption::new(action.value.clone(), action.label.clone()))
                .collect();
            let selection = to_selection_options(&rows);
            let select = initial_selection_state(InitialSelectionStateInput {
                options: &selection,
                ..InitialSelectionStateInput::default()
            });
            return Some(Self::Choice {
                options,
                select,
                focused: false,
            });
        }
        None
    }

    /// Applies one decoded key, either advancing the live state or resolving the question.
    #[must_use]
    pub fn apply_key(self, key: &TerminalKey) -> PumpKeyOutcome {
        match self {
            // eve's `readSelect` while `loading`: the field is inert but for Ctrl+C (cancel
            // outright) and Esc (`clearSearch`, dropping back to an empty, not-loading query).
            Self::Select {
                request,
                select,
                loading: true,
            } => match key {
                TerminalKey::CtrlC => PumpKeyOutcome::AnswerSelect(SetupSelectResult::Cancelled),
                TerminalKey::Escape => PumpKeyOutcome::Update(Self::Select {
                    request,
                    select: SelectionState {
                        filter: String::new(),
                        cursor: 0,
                        selected: select.selected,
                    },
                    loading: false,
                }),
                _ => PumpKeyOutcome::Ignored(Self::Select {
                    request,
                    select,
                    loading: true,
                }),
            },
            Self::Select {
                request,
                select,
                loading: false,
            } => {
                let options = to_selection_options(&base(&request).options);
                let kind = select_kind(&request);
                let navigation = select_navigation(&request);
                let search_action = request_search_action(&request);
                let outcome = reduce_setup_select_input(&SetupSelectInputState {
                    key: key.clone(),
                    options: &options,
                    search_action: search_action.as_ref(),
                    select: select.clone(),
                    kind,
                    navigation,
                });
                match outcome {
                    SetupSelectInputResult::Cancel => {
                        PumpKeyOutcome::AnswerSelect(SetupSelectResult::Cancelled)
                    }
                    SetupSelectInputResult::Submit { values } => {
                        // eve's `submit` case in `#readSetupSelect`: a search action's own row
                        // resolves the picker directly unless it carries a `load`, in which case
                        // Enter starts that load instead and the picker stays open.
                        let query =
                            values
                                .first()
                                .filter(|_| values.len() == 1)
                                .and_then(|value| {
                                    crate::setup_selection_input::search_action_query(value)
                                });
                        let load = query.and_then(|_| search_action_load(&request));
                        match (query, load) {
                            (Some(query), Some(load)) => {
                                let query = query.to_string();
                                let load_future = load(&query);
                                PumpKeyOutcome::LoadSearch {
                                    pending: Self::Select {
                                        request,
                                        select,
                                        loading: true,
                                    },
                                    load: load_future,
                                }
                            }
                            _ => PumpKeyOutcome::AnswerSelect(SetupSelectResult::Chosen(values)),
                        }
                    }
                    SetupSelectInputResult::Navigate { direction, values } => {
                        PumpKeyOutcome::AnswerSelect(SetupSelectResult::Navigate {
                            direction,
                            values,
                        })
                    }
                    SetupSelectInputResult::Update { select } => {
                        PumpKeyOutcome::Update(Self::Select {
                            request,
                            select,
                            loading: false,
                        })
                    }
                    SetupSelectInputResult::Repaint | SetupSelectInputResult::Error { .. } => {
                        PumpKeyOutcome::Update(Self::Select {
                            request,
                            select,
                            loading: false,
                        })
                    }
                    SetupSelectInputResult::Ignore => PumpKeyOutcome::Ignored(Self::Select {
                        request,
                        select,
                        loading: false,
                    }),
                }
            }
            Self::EditableSelect {
                pending,
                select,
                editing,
            } => Self::apply_editable_select_key(pending, select, editing, key),
            Self::ProviderPicker {
                request,
                select,
                stage,
            } => Self::apply_provider_picker_key(request, select, stage, key),
            Self::ModelPicker {
                request,
                phase,
                pages,
                select,
                draft,
            } => Self::apply_model_picker_key(request, phase, pages, select, draft, key),
            Self::Text {
                pending,
                editor,
                error,
            } => Self::apply_text_key(pending, editor, error, key),
            Self::Acknowledge { pending } => match key {
                TerminalKey::CtrlC | TerminalKey::Escape => PumpKeyOutcome::AnswerAcknowledge,
                TerminalKey::Enter => PumpKeyOutcome::AnswerAcknowledge,
                _ => PumpKeyOutcome::Ignored(Self::Acknowledge { pending }),
            },
            Self::Choice {
                options,
                select,
                focused,
            } => {
                if !focused {
                    return match key {
                        TerminalKey::Up | TerminalKey::Down => {
                            PumpKeyOutcome::Update(Self::Choice {
                                options,
                                select,
                                focused: true,
                            })
                        }
                        TerminalKey::CtrlC | TerminalKey::Escape => {
                            PumpKeyOutcome::AnswerChoice(None)
                        }
                        _ => PumpKeyOutcome::Ignored(Self::Choice {
                            options,
                            select,
                            focused,
                        }),
                    };
                }
                let rows: Vec<SetupPanelOption> = options
                    .actions
                    .iter()
                    .map(|action| SetupPanelOption::new(action.value.clone(), action.label.clone()))
                    .collect();
                let selection = to_selection_options(&rows);
                let outcome = reduce_setup_select_input(&SetupSelectInputState {
                    key: key.clone(),
                    options: &selection,
                    search_action: None,
                    select: select.clone(),
                    kind: SetupSelectInputKind::Single,
                    navigation: None,
                });
                match outcome {
                    SetupSelectInputResult::Cancel => PumpKeyOutcome::AnswerChoice(None),
                    SetupSelectInputResult::Submit { values } => {
                        PumpKeyOutcome::AnswerChoice(values.into_iter().next())
                    }
                    SetupSelectInputResult::Update { select } => {
                        PumpKeyOutcome::Update(Self::Choice {
                            options,
                            select,
                            focused,
                        })
                    }
                    _ => PumpKeyOutcome::Ignored(Self::Choice {
                        options,
                        select,
                        focused,
                    }),
                }
            }
        }
    }

    fn apply_text_key(
        pending: PendingText,
        editor: LineState,
        error: Option<String>,
        key: &TerminalKey,
    ) -> PumpKeyOutcome {
        match key {
            TerminalKey::CtrlC | TerminalKey::Escape => PumpKeyOutcome::AnswerText(None),
            TerminalKey::Enter => {
                let text = if editor.text().is_empty() {
                    pending.default_value.clone().unwrap_or_default()
                } else {
                    editor.text().to_string()
                };
                // eve's `opts.validate`: a returned message paints under the field instead of
                // accepting the answer.
                match pending
                    .validate
                    .as_ref()
                    .and_then(|validate| validate(&text))
                {
                    Some(message) => PumpKeyOutcome::Update(Self::Text {
                        pending,
                        editor,
                        error: Some(message),
                    }),
                    None => PumpKeyOutcome::AnswerText(Some(text)),
                }
            }
            _ => match line_editor::apply_line_editor_key(
                &editor,
                key,
                line_editor::LineEditorOptions::default(),
            ) {
                // eve's `apply`: any edit clears a prior invalid-value message.
                Some(editor) => PumpKeyOutcome::Update(Self::Text {
                    pending,
                    editor,
                    error: None,
                }),
                None => PumpKeyOutcome::Ignored(Self::Text {
                    pending,
                    editor,
                    error,
                }),
            },
        }
    }

    fn apply_editable_select_key(
        pending: PendingEditableSelect,
        select: SelectionState,
        editing: Option<LineState>,
        key: &TerminalKey,
    ) -> PumpKeyOutcome {
        let options = to_selection_options(&pending.options);
        if let Some(editor) = editing {
            return match key {
                TerminalKey::CtrlC | TerminalKey::Escape => {
                    PumpKeyOutcome::Update(Self::EditableSelect {
                        pending,
                        select,
                        editing: None,
                    })
                }
                TerminalKey::Enter => {
                    let text = editor.text().to_string();
                    let visible = options.clone();
                    let value = selection_value_at_cursor(&visible, select.cursor)
                        .unwrap_or_else(|| pending.editable.value.clone());
                    if text.is_empty() || text == pending.editable.default_value {
                        PumpKeyOutcome::AnswerEditableSelect(Some(
                            SetupEditableSelectResult::Selected { value },
                        ))
                    } else {
                        PumpKeyOutcome::AnswerEditableSelect(Some(
                            SetupEditableSelectResult::Edited { value, text },
                        ))
                    }
                }
                _ => match line_editor::apply_line_editor_key(
                    &editor,
                    key,
                    line_editor::LineEditorOptions::default(),
                ) {
                    Some(editor) => PumpKeyOutcome::Update(Self::EditableSelect {
                        pending,
                        select,
                        editing: Some(editor),
                    }),
                    None => PumpKeyOutcome::Ignored(Self::EditableSelect {
                        pending,
                        select,
                        editing: Some(editor),
                    }),
                },
            };
        }
        if let TerminalKey::Text {
            value,
            framing: crate::stream_format::TextFraming::Unframed,
        } = key
            && value.len() == 1
            && !value.chars().next().is_some_and(char::is_control)
        {
            let editor = line_editor::insert(&line_editor::empty_line(), value);
            return PumpKeyOutcome::Update(Self::EditableSelect {
                pending,
                select,
                editing: Some(editor),
            });
        }
        let outcome = reduce_setup_select_input(&SetupSelectInputState {
            key: key.clone(),
            options: &options,
            search_action: None,
            select: select.clone(),
            kind: SetupSelectInputKind::Single,
            navigation: None,
        });
        match outcome {
            SetupSelectInputResult::Cancel => PumpKeyOutcome::AnswerEditableSelect(None),
            SetupSelectInputResult::Submit { values } => PumpKeyOutcome::AnswerEditableSelect(
                values
                    .into_iter()
                    .next()
                    .map(|value| SetupEditableSelectResult::Selected { value }),
            ),
            SetupSelectInputResult::Update { select } => {
                PumpKeyOutcome::Update(Self::EditableSelect {
                    pending,
                    select,
                    editing: None,
                })
            }
            _ => PumpKeyOutcome::Ignored(Self::EditableSelect {
                pending,
                select,
                editing: None,
            }),
        }
    }

    fn apply_provider_picker_key(
        request: ProviderPickerRequest,
        select: SelectionState,
        stage: ProviderPickerStage,
        key: &TerminalKey,
    ) -> PumpKeyOutcome {
        let options = to_selection_options(&provider_options(&request));
        match stage {
            ProviderPickerStage::Select => {
                let outcome = reduce_setup_select_input(&SetupSelectInputState {
                    key: key.clone(),
                    options: &options,
                    search_action: None,
                    select: select.clone(),
                    kind: SetupSelectInputKind::Single,
                    navigation: None,
                });
                match outcome {
                    SetupSelectInputResult::Cancel => PumpKeyOutcome::AnswerProviderPicker(None),
                    SetupSelectInputResult::Submit { values } => {
                        let Some(provider_id) = values.into_iter().next() else {
                            return PumpKeyOutcome::Ignored(Self::ProviderPicker {
                                request,
                                select,
                                stage: ProviderPickerStage::Select,
                            });
                        };
                        let configured = request
                            .providers
                            .iter()
                            .find(|provider| provider.id == provider_id)
                            .is_some_and(|provider| provider.configured);
                        if configured {
                            PumpKeyOutcome::AnswerProviderPicker(Some(ProviderPickerChoice {
                                provider: provider_id,
                                api_key: None,
                            }))
                        } else {
                            PumpKeyOutcome::Update(Self::ProviderPicker {
                                request,
                                select,
                                stage: ProviderPickerStage::Key {
                                    provider_id,
                                    editor: line_editor::empty_line(),
                                    error: None,
                                },
                            })
                        }
                    }
                    SetupSelectInputResult::Update { select } => {
                        PumpKeyOutcome::Update(Self::ProviderPicker {
                            request,
                            select,
                            stage: ProviderPickerStage::Select,
                        })
                    }
                    _ => PumpKeyOutcome::Ignored(Self::ProviderPicker {
                        request,
                        select,
                        stage: ProviderPickerStage::Select,
                    }),
                }
            }
            ProviderPickerStage::Key {
                provider_id,
                editor,
                error,
            } => match key {
                // eve's `cancel` event (Escape and Ctrl+C alike): a non-empty field clears first;
                // an already-empty field settles the whole picker as cancelled.
                TerminalKey::CtrlC | TerminalKey::Escape => {
                    if editor.text().is_empty() {
                        PumpKeyOutcome::AnswerProviderPicker(None)
                    } else {
                        PumpKeyOutcome::Update(Self::ProviderPicker {
                            request,
                            select,
                            stage: ProviderPickerStage::Key {
                                provider_id,
                                editor: line_editor::empty_line(),
                                error: None,
                            },
                        })
                    }
                }
                TerminalKey::Enter => {
                    let text = editor.text().trim().to_string();
                    if text.is_empty() {
                        return PumpKeyOutcome::Update(Self::ProviderPicker {
                            request,
                            select,
                            stage: ProviderPickerStage::Key {
                                provider_id,
                                editor,
                                error: Some("API key cannot be empty.".to_string()),
                            },
                        });
                    }
                    // eve's `validate` transition: the field moves to `validating` and the
                    // check starts; the pump drives it alongside the key stream.
                    match request.validate_key.clone() {
                        Some(validate) => {
                            let validation = validate(&text);
                            PumpKeyOutcome::Validate {
                                pending: Self::ProviderPicker {
                                    request,
                                    select,
                                    stage: ProviderPickerStage::Validating {
                                        provider_id,
                                        editor,
                                        key: text,
                                    },
                                },
                                validation,
                            }
                        }
                        None => PumpKeyOutcome::AnswerProviderPicker(Some(ProviderPickerChoice {
                            provider: provider_id,
                            api_key: Some(text),
                        })),
                    }
                }
                _ => match line_editor::apply_line_editor_key(
                    &editor,
                    key,
                    line_editor::LineEditorOptions::default(),
                ) {
                    // eve's `edit` transition always returns to a plain `editing` phase, dropping
                    // any prior invalid-key message: a key that changes the buffer starts fresh.
                    Some(editor) => PumpKeyOutcome::Update(Self::ProviderPicker {
                        request,
                        select,
                        stage: ProviderPickerStage::Key {
                            provider_id,
                            editor,
                            error: None,
                        },
                    }),
                    None => PumpKeyOutcome::Ignored(Self::ProviderPicker {
                        request,
                        select,
                        stage: ProviderPickerStage::Key {
                            provider_id,
                            editor,
                            error,
                        },
                    }),
                },
            },
            // eve's `transitionProviderPicker` while `validating`: `cancel` (Esc and Ctrl+C both
            // decode to it) on a non-empty field is `clear` — the renderer aborts the check and
            // the field returns to an empty `editing` — and every other event is ignored.
            ProviderPickerStage::Validating {
                provider_id,
                editor,
                key: typed,
            } => match key {
                TerminalKey::CtrlC | TerminalKey::Escape => {
                    PumpKeyOutcome::Update(Self::ProviderPicker {
                        request,
                        select,
                        stage: ProviderPickerStage::Key {
                            provider_id,
                            editor: line_editor::empty_line(),
                            error: None,
                        },
                    })
                }
                _ => PumpKeyOutcome::Ignored(Self::ProviderPicker {
                    request,
                    select,
                    stage: ProviderPickerStage::Validating {
                        provider_id,
                        editor,
                        key: typed,
                    },
                }),
            },
        }
    }

    /// Whether this is a provider key field in eve's `validating` phase — the pump keeps the
    /// in-flight check alive only while this holds.
    #[must_use]
    pub fn is_validating(&self) -> bool {
        matches!(
            self,
            Self::ProviderPicker {
                stage: ProviderPickerStage::Validating { .. },
                ..
            }
        )
    }

    /// Feeds a finished key check back in (eve's `validated` event): a rejection lands on
    /// `invalid` with the message and the typed key still editable, acceptance submits the key.
    /// Outside `validating` the outcome is stale (the field was cleared) and is ignored.
    #[must_use]
    pub fn apply_validation(
        self,
        validation: crate::provider_picker::ProviderKeyValidation,
    ) -> PumpKeyOutcome {
        match self {
            Self::ProviderPicker {
                request,
                select,
                stage:
                    ProviderPickerStage::Validating {
                        provider_id,
                        editor,
                        key,
                    },
            } => match validation {
                crate::provider_picker::ProviderKeyValidation::Valid => {
                    PumpKeyOutcome::AnswerProviderPicker(Some(ProviderPickerChoice {
                        provider: provider_id,
                        api_key: Some(key),
                    }))
                }
                crate::provider_picker::ProviderKeyValidation::Invalid { message } => {
                    PumpKeyOutcome::Update(Self::ProviderPicker {
                        request,
                        select,
                        stage: ProviderPickerStage::Key {
                            provider_id,
                            editor,
                            error: Some(message),
                        },
                    })
                }
            },
            other => PumpKeyOutcome::Ignored(other),
        }
    }

    /// Whether this is a select whose search action is loading — the pump keeps the in-flight
    /// [`crate::setup_flow::SearchActionLoad`] alive only while this holds.
    #[must_use]
    pub fn is_search_loading(&self) -> bool {
        matches!(self, Self::Select { loading: true, .. })
    }

    /// Feeds a finished search-action load back in (eve's `loadSearch` resolving): the loaded
    /// options replace the request's own, the live query is preserved, and the selection resets
    /// onto the fresh list. Outside `loading` the outcome is stale (the field was cleared or
    /// cancelled) and is ignored.
    #[must_use]
    pub fn apply_search_load(
        self,
        results: Vec<crate::setup_flow::SearchActionResult>,
    ) -> PumpKeyOutcome {
        match self {
            Self::Select {
                mut request,
                select,
                loading: true,
            } => {
                let filter = select.filter.clone();
                let options: Vec<SetupPanelOption> = results
                    .into_iter()
                    .map(|(value, label)| SetupPanelOption::new(value, label))
                    .collect();
                if let SetupSelectRequest::Search { base, .. } = &mut request {
                    base.options = options.clone();
                }
                let mut select = select_initial_state(&request, &to_selection_options(&options));
                select.filter = filter;
                PumpKeyOutcome::Update(Self::Select {
                    request,
                    select,
                    loading: false,
                })
            }
            other => PumpKeyOutcome::Ignored(other),
        }
    }

    #[allow(clippy::too_many_lines)]
    fn apply_model_picker_key(
        request: ModelSettingsRequest,
        phase: ModelPickerPhase,
        pages: Vec<ModelPickerPhase>,
        select: SelectionState,
        draft: ModelDraft,
        key: &TerminalKey,
    ) -> PumpKeyOutcome {
        let options = to_selection_options(&model_picker_options(&request, phase, &draft));
        let kind = if matches!(phase, ModelPickerPhase::Model)
            && matches!(request.model_kind, ModelKind::Pick)
        {
            SetupSelectInputKind::Search
        } else {
            SetupSelectInputKind::Single
        };
        let outcome = reduce_setup_select_input(&SetupSelectInputState {
            key: key.clone(),
            options: &options,
            search_action: None,
            select: select.clone(),
            kind,
            navigation: None,
        });
        match outcome {
            SetupSelectInputResult::Cancel => {
                let page_index = pages.iter().position(|page| *page == phase).unwrap_or(0);
                if page_index == 0 {
                    PumpKeyOutcome::AnswerModelPicker(None)
                } else {
                    let previous = pages[page_index - 1];
                    let options =
                        to_selection_options(&model_picker_options(&request, previous, &draft));
                    let default_value = page_default_value(previous, &draft);
                    let select = initial_selection_state(InitialSelectionStateInput {
                        options: &options,
                        default_value: default_value.as_deref(),
                        ..InitialSelectionStateInput::default()
                    });
                    PumpKeyOutcome::Update(Self::ModelPicker {
                        request,
                        phase: previous,
                        pages,
                        select,
                        draft,
                    })
                }
            }
            SetupSelectInputResult::Submit { values } => {
                let Some(value) = values.into_iter().next() else {
                    return PumpKeyOutcome::Ignored(Self::ModelPicker {
                        request,
                        phase,
                        pages,
                        select,
                        draft,
                    });
                };
                let draft = selection_draft(&request, phase, draft, &value);
                // Choosing a model can change which later pages apply (a model without fast mode
                // drops the speed page, one without reasoning drops the reasoning page).
                let pages = if matches!(phase, ModelPickerPhase::Model) {
                    model_picker_pages(&request, &draft)
                } else {
                    pages
                };
                let page_index = pages.iter().position(|page| *page == phase).unwrap_or(0);
                match pages.get(page_index + 1).copied() {
                    Some(next) => {
                        let options =
                            to_selection_options(&model_picker_options(&request, next, &draft));
                        let default_value = page_default_value(next, &draft);
                        let select = initial_selection_state(InitialSelectionStateInput {
                            options: &options,
                            default_value: default_value.as_deref(),
                            ..InitialSelectionStateInput::default()
                        });
                        PumpKeyOutcome::Update(Self::ModelPicker {
                            request,
                            phase: next,
                            pages,
                            select,
                            draft,
                        })
                    }
                    None => {
                        let Some(model) = draft.model.clone() else {
                            return PumpKeyOutcome::AnswerModelPicker(None);
                        };
                        PumpKeyOutcome::AnswerModelPicker(Some(ModelSettingsResult {
                            model,
                            reasoning: draft.reasoning,
                            fast: draft.fast,
                        }))
                    }
                }
            }
            SetupSelectInputResult::Update { select } => {
                PumpKeyOutcome::Update(Self::ModelPicker {
                    request,
                    phase,
                    pages,
                    select,
                    draft,
                })
            }
            _ => PumpKeyOutcome::Ignored(Self::ModelPicker {
                request,
                phase,
                pages,
                select,
                draft,
            }),
        }
    }

    /// eve's `#beginSetupQuestion(title)`: the flow panel's title while this question is open.
    /// The question's own panel renders with an empty message beneath it.
    #[must_use]
    pub fn question_title(&self) -> String {
        match self {
            Self::Select { request, .. } => base(request).message.clone(),
            Self::EditableSelect { pending, .. } => pending.message.clone(),
            Self::ProviderPicker { request, .. } => request.message.clone(),
            Self::ModelPicker { phase, .. } => model_picker_title(*phase).to_string(),
            Self::Text { pending, .. } => pending.message.clone(),
            Self::Acknowledge { pending } => pending.message.clone(),
            Self::Choice { .. } => String::new(),
        }
    }

    /// Draws the active question with eve's `setup-panel.ts` painters. `spinner_frame` paints a
    /// select's search action while [`Self::is_search_loading`] holds (eve's `#spinnerFrame()`).
    #[must_use]
    pub fn render(&self, theme: &Theme, width: usize, spinner_frame: &str) -> Vec<Line<'static>> {
        match self {
            Self::Select {
                request,
                select,
                loading,
            } => render_select(
                request,
                select,
                loading.then_some(spinner_frame),
                theme,
                width,
            ),
            Self::EditableSelect {
                pending,
                select,
                editing,
            } => render_editable_select(pending, select, editing.as_ref(), theme, width),
            Self::ProviderPicker {
                request,
                select,
                stage,
            } => render_provider_picker(request, select, stage, theme, width),
            Self::ModelPicker {
                request,
                phase,
                pages,
                select,
                draft,
            } => render_model_picker(request, *phase, pages, select, draft, theme, width),
            Self::Text {
                pending,
                editor,
                error,
            } => setup_panel::render_text_question(
                &setup_panel::SetupTextPanelState {
                    message: String::new(),
                    editor: editor.clone(),
                    placeholder: pending
                        .placeholder
                        .clone()
                        .or_else(|| pending.default_value.clone()),
                    mask: pending.mask,
                    error: error.clone(),
                    notices: pending.notices.clone(),
                },
                theme,
                width,
                true,
            ),
            Self::Acknowledge { pending } => setup_panel::render_acknowledge_question(
                &setup_panel::SetupAcknowledgePanelState {
                    message: String::new(),
                    lines: pending.lines.clone(),
                },
                theme,
                width,
            ),
            Self::Choice {
                options,
                select,
                focused,
            } => setup_panel::render_select_question(
                &SetupSelectPanelState::Actions(setup_panel::SetupActionsPanelState {
                    context: options.context.clone(),
                    actions: options
                        .actions
                        .iter()
                        .map(|action| {
                            SetupPanelOption::new(action.value.clone(), action.label.clone())
                        })
                        .collect(),
                    cursor: focused.then_some(select.cursor),
                }),
                theme,
                width,
            ),
        }
    }
}

fn panel_base(base: &SetupSelectRequestBase, select: &SelectionState) -> SetupSelectPanelBase {
    SetupSelectPanelBase {
        message: String::new(),
        description: base.description.clone(),
        metadata: (!base.metadata.is_empty()).then(|| base.metadata.clone()),
        notices: (!base.notices.is_empty()).then(|| base.notices.clone()),
        navigation: base.navigation.clone(),
        options: base.options.clone(),
        select: select.clone(),
        ..SetupSelectPanelBase::default()
    }
}

/// The request's search action in the select reducer's shape: a virtual row labeled from the
/// live query.
fn request_search_action(
    request: &SetupSelectRequest,
) -> Option<crate::setup_selection_input::SearchActionOption> {
    let SetupSelectRequest::Search {
        search_action: Some(action),
        ..
    } = request
    else {
        return None;
    };
    let label = action.label.clone();
    Some(crate::setup_selection_input::SearchActionOption::new(
        move |query: &str| label.replace("{query}", query),
    ))
}

/// The request's search action `load`, when it has one (eve's `searchAction?.load`).
fn search_action_load(request: &SetupSelectRequest) -> Option<crate::setup_flow::SearchActionLoad> {
    let SetupSelectRequest::Search {
        search_action: Some(action),
        ..
    } = request
    else {
        return None;
    };
    action.load.clone()
}

/// eve's `panelState()` for `#readSetupSelect`: the request's discriminant chooses the panel kind.
fn render_select(
    request: &SetupSelectRequest,
    select: &SelectionState,
    loading_frame: Option<&str>,
    theme: &Theme,
    width: usize,
) -> Vec<Line<'static>> {
    let mut panel = panel_base(base(request), select);
    panel.loading_frame = loading_frame.map(str::to_string);
    let kind = match request {
        SetupSelectRequest::Single { layout, .. } => match layout {
            crate::setup_flow::SingleSelectLayout::Single => SetupSelectKind::Single,
            crate::setup_flow::SingleSelectLayout::Stacked => SetupSelectKind::Stacked,
            crate::setup_flow::SingleSelectLayout::TaskList => SetupSelectKind::TaskList,
        },
        SetupSelectRequest::Search {
            task_list_layout,
            placeholder,
            search_action,
            ..
        } => {
            let _ = search_action;
            panel.search_action = request_search_action(request);
            SetupSelectKind::Search {
                task_list: *task_list_layout,
                placeholder: placeholder.clone(),
            }
        }
        SetupSelectRequest::Multi { .. } => SetupSelectKind::Multi,
        SetupSelectRequest::SearchableMulti {
            stacked_layout,
            placeholder,
            ..
        } => SetupSelectKind::SearchableMulti {
            stacked: *stacked_layout,
            placeholder: placeholder.clone(),
        },
    };
    setup_panel::render_select_question(
        &SetupSelectPanelState::Options { kind, base: panel },
        theme,
        width,
    )
}

/// The marker [`crate::setup_flow::SetupEditableField::hint`] carries where the editable value
/// goes (eve passes a `formatHint(value)` function instead).
pub const EDITABLE_VALUE_MARKER: char = '\0';

fn render_editable_select(
    pending: &PendingEditableSelect,
    select: &SelectionState,
    editing: Option<&LineState>,
    theme: &Theme,
    width: usize,
) -> Vec<Line<'static>> {
    let template = pending.editable.hint.clone();
    let format_hint: setup_panel::RenameHintFormatter =
        std::sync::Arc::new(move |value: Vec<ratatui::text::Span<'static>>| {
            let (before, after) = template
                .split_once(EDITABLE_VALUE_MARKER)
                .unwrap_or((template.as_str(), ""));
            let mut spans = vec![ratatui::text::Span::raw(before.to_string())];
            spans.extend(value);
            if !after.is_empty() {
                spans.push(ratatui::text::Span::raw(after.to_string()));
            }
            spans
        });
    let panel = SetupSelectPanelBase {
        options: pending.options.clone(),
        select: select.clone(),
        ..SetupSelectPanelBase::default()
    };
    setup_panel::render_select_question(
        &SetupSelectPanelState::Options {
            kind: SetupSelectKind::InlineEdit {
                layout: setup_panel::InlineEditLayout::TaskList,
                edit: setup_panel::SetupInlineEditRow {
                    option_value: pending.editable.value.clone(),
                    caret_visible: true,
                    editor: setup_panel::InlineEditor::Rename {
                        editor: editing.cloned().unwrap_or_else(line_editor::empty_line),
                        default_value: pending.editable.default_value.clone(),
                        format_hint,
                    },
                },
            },
            base: panel,
        },
        theme,
        width,
    )
}

fn render_provider_picker(
    request: &ProviderPickerRequest,
    select: &SelectionState,
    stage: &ProviderPickerStage,
    theme: &Theme,
    width: usize,
) -> Vec<Line<'static>> {
    let options = provider_options(request);
    // eve's `cursorBadge`: `↵ change` on the currently-active provider, a bare `↵` elsewhere;
    // the key row's own phases carry their badge on the input line instead.
    let cursor_badge = match stage {
        ProviderPickerStage::Select => selection_value_at_cursor(&options, select.cursor)
            .and_then(|value| options.iter().find(|option| option.value == value))
            .map(|row| setup_panel::enter_badge(theme, row.checked.then_some("change"))),
        _ => None,
    };
    let (option_value, phase) = match stage {
        ProviderPickerStage::Select => (String::new(), setup_panel::KeyEditPhase::Inactive),
        ProviderPickerStage::Key {
            provider_id,
            editor,
            error,
        } => (
            provider_id.clone(),
            match error {
                Some(message) => setup_panel::KeyEditPhase::Invalid {
                    editor: editor.clone(),
                    message: message.clone(),
                },
                None => setup_panel::KeyEditPhase::Editing {
                    editor: editor.clone(),
                },
            },
        ),
        ProviderPickerStage::Validating {
            provider_id,
            editor,
            ..
        } => (
            provider_id.clone(),
            setup_panel::KeyEditPhase::Validating {
                editor: editor.clone(),
            },
        ),
    };
    let panel = SetupSelectPanelBase {
        options,
        select: select.clone(),
        cursor_badge,
        ..SetupSelectPanelBase::default()
    };
    setup_panel::render_select_question(
        &SetupSelectPanelState::Options {
            kind: SetupSelectKind::InlineEdit {
                layout: setup_panel::InlineEditLayout::Stacked,
                edit: setup_panel::SetupInlineEditRow {
                    option_value,
                    caret_visible: true,
                    editor: setup_panel::InlineEditor::Key { phase },
                },
            },
            base: panel,
        },
        theme,
        width,
    )
}

/// eve's `modelPickerTitle`.
fn model_picker_title(phase: ModelPickerPhase) -> &'static str {
    match phase {
        ModelPickerPhase::Model => "Select model",
        ModelPickerPhase::Speed => "Select speed",
        ModelPickerPhase::Reasoning => "Select reasoning",
    }
}

/// eve's `renderModelPicker`.
fn render_model_picker(
    request: &ModelSettingsRequest,
    phase: ModelPickerPhase,
    pages: &[ModelPickerPhase],
    select: &SelectionState,
    draft: &ModelDraft,
    theme: &Theme,
    width: usize,
) -> Vec<Line<'static>> {
    let options = model_picker_options(request, phase, draft);
    let position = pages.iter().position(|page| *page == phase).unwrap_or(0);
    let last = position + 1 >= pages.len();
    let context = match phase {
        ModelPickerPhase::Model => match &request.model_kind {
            ModelKind::Fixed { reason } => Some(reason.clone()),
            ModelKind::Pick => None,
        },
        _ => {
            let model = draft.model.as_ref().map(|model| {
                model_options(request)
                    .into_iter()
                    .find(|option| &option.value == model)
                    .map_or_else(|| model.clone(), |option| option.label)
            });
            let mut parts: Vec<String> = model.into_iter().collect();
            if phase == ModelPickerPhase::Reasoning
                && pages[..position].contains(&ModelPickerPhase::Speed)
            {
                parts.push(if draft.fast { "Fast" } else { "Standard" }.to_string());
            }
            (!parts.is_empty()).then(|| parts.join(" · "))
        }
    };
    let panel = SetupSelectPanelBase {
        description: context,
        options,
        select: select.clone(),
        footer_hints: Some(vec![
            "↑/↓ move".to_string(),
            if last { "Enter apply" } else { "Enter next" }.to_string(),
            if position > 0 {
                "Esc/← back"
            } else {
                "Esc cancel"
            }
            .to_string(),
        ]),
        ..SetupSelectPanelBase::default()
    };
    let kind = if phase == ModelPickerPhase::Model && matches!(request.model_kind, ModelKind::Pick)
    {
        SetupSelectKind::Search {
            task_list: false,
            placeholder: None,
        }
    } else {
        SetupSelectKind::Single
    };
    setup_panel::render_select_question(
        &SetupSelectPanelState::Options { kind, base: panel },
        theme,
        width,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model_picker::ModelChoice;
    use crate::setup_flow::{SetupSelectRequestBase, SingleSelectLayout};

    fn theme() -> Theme {
        Theme::new()
    }

    fn options() -> Vec<SetupPanelOption> {
        vec![
            SetupPanelOption::new("web", "Web Chat"),
            SetupPanelOption::new("slack", "Slack"),
        ]
    }

    fn select_request() -> SetupSelectRequest {
        SetupSelectRequest::Single {
            base: SetupSelectRequestBase {
                message: "Pick a channel".to_string(),
                options: options(),
                ..SetupSelectRequestBase::default()
            },
            layout: SingleSelectLayout::Single,
            initial_value: None,
        }
    }

    #[test]
    fn select_moves_and_submits() {
        let prompter = TuiPrompter::new();
        let pending = PendingSetup::Select {
            request: select_request(),
            select: select_initial_state(&select_request(), &to_selection_options(&options())),
            loading: false,
        };
        let PumpKeyOutcome::Update(pending) = pending.apply_key(&TerminalKey::Down) else {
            panic!("expected update");
        };
        let PendingSetup::Select { select, .. } = &pending else {
            panic!("expected select");
        };
        assert_eq!(select.cursor, 1);
        let PumpKeyOutcome::AnswerSelect(SetupSelectResult::Chosen(values)) =
            pending.apply_key(&TerminalKey::Enter)
        else {
            panic!("expected chosen");
        };
        assert_eq!(values, vec!["slack".to_string()]);
        drop(prompter);
    }

    #[test]
    fn escape_cancels_a_select() {
        let pending = PendingSetup::Select {
            request: select_request(),
            select: select_initial_state(&select_request(), &to_selection_options(&options())),
            loading: false,
        };
        assert!(matches!(
            pending.apply_key(&TerminalKey::Escape),
            PumpKeyOutcome::AnswerSelect(SetupSelectResult::Cancelled)
        ));
    }

    #[test]
    fn renders_the_focused_row_with_the_cursor_marker() {
        let pending = PendingSetup::Select {
            request: select_request(),
            select: select_initial_state(&select_request(), &to_selection_options(&options())),
            loading: false,
        };
        let lines = pending.render(&theme(), 80, "");
        let text = lines
            .iter()
            .map(std::string::ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        // eve's `#beginSetupQuestion`: the message titles the flow panel, not the question rows.
        assert_eq!(pending.question_title(), "Pick a channel");
        assert!(!text.contains("Pick a channel"));
        assert!(text.contains("› Web Chat"));
    }

    #[test]
    fn text_question_accepts_typed_characters_and_submits() {
        let pending = PendingSetup::Text {
            pending: PendingText {
                message: "Project name?".to_string(),
                placeholder: None,
                default_value: None,
                mask: false,
                notices: Vec::new(),
                validate: None,
            },
            editor: line_editor::empty_line(),
            error: None,
        };
        let PumpKeyOutcome::Update(pending) = pending.apply_key(&TerminalKey::Text {
            value: "hi".to_string(),
            framing: crate::stream_format::TextFraming::Unframed,
        }) else {
            panic!("expected update");
        };
        let PumpKeyOutcome::AnswerText(Some(text)) = pending.apply_key(&TerminalKey::Enter) else {
            panic!("expected answer");
        };
        assert_eq!(text, "hi");
    }

    #[test]
    fn acknowledge_dismisses_on_enter() {
        let pending = PendingSetup::Acknowledge {
            pending: PendingAcknowledge {
                message: "Heads up".to_string(),
                lines: vec!["one".to_string()],
            },
        };
        assert!(matches!(
            pending.apply_key(&TerminalKey::Enter),
            PumpKeyOutcome::AnswerAcknowledge
        ));
    }

    // -----------------------------------------------------------------------------------------
    // Planner batch navigation (item 1)
    // -----------------------------------------------------------------------------------------

    fn planner_select_request(
        navigation: crate::setup_flow::PlannerNavigation,
    ) -> SetupSelectRequest {
        SetupSelectRequest::Multi {
            base: SetupSelectRequestBase {
                message: "Pick features".to_string(),
                options: options(),
                navigation: Some(navigation),
                ..SetupSelectRequestBase::default()
            },
            initial_values: Vec::new(),
            required: false,
        }
    }

    #[test]
    fn right_arrow_navigates_forward_through_a_planner_multi_select() {
        let request = planner_select_request(crate::setup_flow::PlannerNavigation {
            active_step: 0,
            first_navigable_step: None,
            steps: ["Channels", "Integrations", "Review"]
                .into_iter()
                .map(crate::setup_flow::PlannerStep::new)
                .collect(),
        });
        let pending = PendingSetup::Select {
            select: select_initial_state(&request, &to_selection_options(&options())),
            request,
            loading: false,
        };
        let PumpKeyOutcome::AnswerSelect(SetupSelectResult::Navigate { direction, values }) =
            pending.apply_key(&TerminalKey::Right)
        else {
            panic!("expected navigate");
        };
        assert_eq!(direction, crate::setup_flow::NavigationDirection::Forward);
        assert!(values.is_empty());
    }

    #[test]
    fn left_arrow_is_inert_when_the_journey_cannot_go_back() {
        let request = planner_select_request(crate::setup_flow::PlannerNavigation {
            active_step: 0,
            first_navigable_step: None,
            steps: ["Channels", "Integrations", "Review"]
                .into_iter()
                .map(crate::setup_flow::PlannerStep::new)
                .collect(),
        });
        let pending = PendingSetup::Select {
            select: select_initial_state(&request, &to_selection_options(&options())),
            request,
            loading: false,
        };
        assert!(matches!(
            pending.apply_key(&TerminalKey::Left),
            PumpKeyOutcome::Ignored(_)
        ));
    }

    #[test]
    fn a_select_without_navigation_never_reaches_the_navigate_outcome() {
        let pending = PendingSetup::Select {
            request: select_request(),
            select: select_initial_state(&select_request(), &to_selection_options(&options())),
            loading: false,
        };
        assert!(matches!(
            pending.apply_key(&TerminalKey::Right),
            PumpKeyOutcome::Ignored(_)
        ));
    }

    // -----------------------------------------------------------------------------------------
    // Model picker pages (item 2)
    // -----------------------------------------------------------------------------------------

    fn fast_reasoning_model() -> ModelChoice {
        ModelChoice {
            id: "openai/gpt-5".into(),
            name: "GPT-5".into(),
            provider: "OpenAI".into(),
            supports_reasoning: true,
            supports_fast: true,
            ..ModelChoice::default()
        }
    }

    #[test]
    fn upstream_terminal_editing_model_picker_routes_only_editable_search() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let key = crate::stream_format::terminal_key_from_event(KeyEvent::new(
            KeyCode::Backspace,
            KeyModifiers::ALT,
        ));
        for (phase, model_kind, editable) in [
            (ModelPickerPhase::Model, ModelKind::Pick, true),
            (ModelPickerPhase::Reasoning, ModelKind::Pick, false),
            (ModelPickerPhase::Speed, ModelKind::Pick, false),
            (
                ModelPickerPhase::Model,
                ModelKind::Fixed {
                    reason: "Source-backed".into(),
                },
                false,
            ),
        ] {
            let pending = PendingSetup::ModelPicker {
                request: ModelSettingsRequest {
                    model_kind,
                    models: vec![fast_reasoning_model()],
                    ..ModelSettingsRequest::default()
                },
                phase,
                pages: vec![
                    ModelPickerPhase::Model,
                    ModelPickerPhase::Reasoning,
                    ModelPickerPhase::Speed,
                ],
                select: SelectionState {
                    filter: "gpt alpha".into(),
                    ..SelectionState::default()
                },
                draft: ModelDraft::default(),
            };
            match pending.apply_key(&key) {
                PumpKeyOutcome::Update(PendingSetup::ModelPicker { select, .. }) if editable => {
                    assert_eq!(select.filter, "gpt ")
                }
                PumpKeyOutcome::Ignored(PendingSetup::ModelPicker { select, .. }) if !editable => {
                    assert_eq!(select.filter, "gpt alpha")
                }
                _ => panic!("unexpected model picker transition: {phase:?}"),
            }
        }
    }

    #[test]
    fn a_fixed_model_offers_one_informational_row() {
        let request = ModelSettingsRequest {
            model_kind: crate::model_picker::ModelKind::Fixed {
                reason: "Configured with gateway(...)".into(),
            },
            current_model: Some("anthropic/claude".into()),
            settings_editable: true,
            ..ModelSettingsRequest::default()
        };
        let rows = model_options(&request);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].value, "fixed");
        assert_eq!(rows[0].label, "anthropic/claude");
    }

    fn draft_for(model: &str) -> ModelDraft {
        ModelDraft {
            model: Some(model.to_string()),
            ..ModelDraft::default()
        }
    }

    #[test]
    fn settings_editable_false_stops_after_the_model_page() {
        let request = ModelSettingsRequest {
            models: vec![fast_reasoning_model()],
            settings_editable: false,
            ..ModelSettingsRequest::default()
        };
        let pages = model_picker_pages(&request, &draft_for("openai/gpt-5"));
        assert_eq!(pages, vec![ModelPickerPhase::Model]);
    }

    #[test]
    fn external_routing_drops_the_speed_page() {
        let request = ModelSettingsRequest {
            models: vec![fast_reasoning_model()],
            settings_editable: true,
            external_routing: true,
            ..ModelSettingsRequest::default()
        };
        let pages = model_picker_pages(&request, &draft_for("openai/gpt-5"));
        assert_eq!(
            pages,
            vec![ModelPickerPhase::Model, ModelPickerPhase::Reasoning]
        );
    }

    #[test]
    fn a_custom_service_tier_drops_the_speed_page() {
        let request = ModelSettingsRequest {
            models: vec![fast_reasoning_model()],
            settings_editable: true,
            service_tier: crate::model_picker::ServiceTierKind::Custom,
            ..ModelSettingsRequest::default()
        };
        let pages = model_picker_pages(&request, &draft_for("openai/gpt-5"));
        assert_eq!(
            pages,
            vec![ModelPickerPhase::Model, ModelPickerPhase::Reasoning]
        );
    }

    #[test]
    fn an_ordinary_fast_reasoning_model_offers_every_page() {
        let request = ModelSettingsRequest {
            models: vec![fast_reasoning_model()],
            settings_editable: true,
            ..ModelSettingsRequest::default()
        };
        let pages = model_picker_pages(&request, &draft_for("openai/gpt-5"));
        assert_eq!(
            pages,
            vec![
                ModelPickerPhase::Model,
                ModelPickerPhase::Speed,
                ModelPickerPhase::Reasoning
            ]
        );
    }

    // -----------------------------------------------------------------------------------------
    // Provider picker key validation (item 3)
    // -----------------------------------------------------------------------------------------

    fn provider_request(
        validate: Option<crate::provider_picker::ValidateProviderKey>,
    ) -> ProviderPickerRequest {
        ProviderPickerRequest {
            message: "Pick a provider".to_string(),
            providers: vec![crate::provider_picker::ProviderChoice {
                id: "openai".into(),
                name: "OpenAI".into(),
                env_var: "OPENAI_API_KEY".into(),
                configured: false,
            }],
            initial_value: Some("openai".into()),
            validate_key: validate,
        }
    }

    fn key_pending(request: ProviderPickerRequest, text: &str) -> PendingSetup {
        PendingSetup::ProviderPicker {
            select: initial_selection_state(InitialSelectionStateInput {
                options: &to_selection_options(&provider_options(&request)),
                ..InitialSelectionStateInput::default()
            }),
            stage: ProviderPickerStage::Key {
                provider_id: "openai".to_string(),
                editor: line_editor::line_of(text),
                error: None,
            },
            request,
        }
    }

    /// Drives one Enter through the `validate` transition, returning the `validating` state and
    /// the in-flight check.
    fn start_validation(
        pending: PendingSetup,
    ) -> (
        PendingSetup,
        crate::provider_picker::ProviderKeyValidationFuture,
    ) {
        let PumpKeyOutcome::Validate {
            pending,
            validation,
        } = pending.apply_key(&TerminalKey::Enter)
        else {
            panic!("expected the validate transition");
        };
        assert!(pending.is_validating());
        (pending, validation)
    }

    #[test]
    fn a_rejected_key_shows_the_gateways_message_and_stays_editable() {
        let request = provider_request(Some(crate::provider_picker::validate_key_with(|_key| {
            crate::provider_picker::ProviderKeyValidation::Invalid {
                message: "That key doesn't look right.".to_string(),
            }
        })));
        let (pending, validation) = start_validation(key_pending(request, "sk-bad"));
        let outcome = futures::executor::block_on(validation);
        let PumpKeyOutcome::Update(PendingSetup::ProviderPicker { stage, .. }) =
            pending.apply_validation(outcome)
        else {
            panic!("expected update");
        };
        let ProviderPickerStage::Key { editor, error, .. } = stage else {
            panic!("expected key stage");
        };
        assert_eq!(error.as_deref(), Some("That key doesn't look right."));
        assert_eq!(editor.text(), "sk-bad");
    }

    #[test]
    fn an_accepted_key_answers_the_picker() {
        let request = provider_request(Some(crate::provider_picker::validate_key_with(|_key| {
            crate::provider_picker::ProviderKeyValidation::Valid
        })));
        let (pending, validation) = start_validation(key_pending(request, " sk-good "));
        let outcome = futures::executor::block_on(validation);
        let PumpKeyOutcome::AnswerProviderPicker(Some(choice)) = pending.apply_validation(outcome)
        else {
            panic!("expected answer");
        };
        assert_eq!(choice.provider, "openai");
        assert_eq!(choice.api_key.as_deref(), Some("sk-good"));
    }

    /// eve's `transitionProviderPicker`: while `validating`, only `cancel` does anything - it
    /// clears the field back to an empty `editing` (the renderer aborts the check) - and moves,
    /// submits and edits are ignored.
    #[test]
    fn escape_while_validating_clears_the_field_and_other_keys_are_ignored() {
        let request = provider_request(Some(crate::provider_picker::validate_key_with(|_key| {
            crate::provider_picker::ProviderKeyValidation::Valid
        })));
        let (pending, _validation) = start_validation(key_pending(request, "sk-slow"));
        let PumpKeyOutcome::Ignored(pending) = pending.apply_key(&TerminalKey::Enter) else {
            panic!("Enter while validating is ignored");
        };
        let PumpKeyOutcome::Ignored(pending) = pending.apply_key(&TerminalKey::Text {
            value: "x".to_string(),
            framing: crate::stream_format::TextFraming::Unframed,
        }) else {
            panic!("typing while validating is ignored");
        };
        let PumpKeyOutcome::Update(pending) = pending.apply_key(&TerminalKey::Escape) else {
            panic!("Esc while validating clears");
        };
        assert!(!pending.is_validating());
        let PendingSetup::ProviderPicker {
            stage: ProviderPickerStage::Key { editor, error, .. },
            ..
        } = &pending
        else {
            panic!("expected the key stage");
        };
        assert_eq!(editor.text(), "");
        assert_eq!(*error, None);
        // A stale outcome arriving after the clear is ignored.
        assert!(matches!(
            pending.apply_validation(crate::provider_picker::ProviderKeyValidation::Valid),
            PumpKeyOutcome::Ignored(_)
        ));
    }

    #[test]
    fn an_empty_key_is_rejected_without_starting_a_check() {
        let request = provider_request(Some(crate::provider_picker::validate_key_with(|_key| {
            panic!("an empty key must not reach the validator")
        })));
        let PumpKeyOutcome::Update(PendingSetup::ProviderPicker {
            stage: ProviderPickerStage::Key { error, .. },
            ..
        }) = key_pending(request, "   ").apply_key(&TerminalKey::Enter)
        else {
            panic!("expected update");
        };
        assert_eq!(error.as_deref(), Some("API key cannot be empty."));
    }

    #[test]
    fn the_validating_phase_renders_its_badge() {
        let request = provider_request(Some(crate::provider_picker::validate_key_with(|_key| {
            crate::provider_picker::ProviderKeyValidation::Valid
        })));
        let (pending, _validation) = start_validation(key_pending(request, "sk-slow"));
        let text = pending
            .render(&theme(), 80, "")
            .iter()
            .map(std::string::ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        assert!(text.contains("validating"), "{text}");
        assert!(text.contains("esc to clear"), "{text}");
        assert!(!text.contains("sk-slow"), "the key stays masked: {text}");
    }

    #[test]
    fn no_validator_submits_the_key_directly() {
        let request = provider_request(None);
        let pending = key_pending(request, "sk-anything");
        assert!(matches!(
            pending.apply_key(&TerminalKey::Enter),
            PumpKeyOutcome::AnswerProviderPicker(Some(_))
        ));
    }

    #[test]
    fn escape_clears_a_non_empty_key_before_cancelling() {
        let request = provider_request(None);
        let pending = key_pending(request, "sk-typed");
        let PumpKeyOutcome::Update(PendingSetup::ProviderPicker { stage, .. }) =
            pending.apply_key(&TerminalKey::Escape)
        else {
            panic!("expected update (first Esc clears)");
        };
        let ProviderPickerStage::Key { editor, .. } = &stage else {
            panic!("expected key stage");
        };
        assert_eq!(editor.text(), "");

        let request2 = provider_request(None);
        let pending2 = key_pending(request2, "");
        assert!(matches!(
            pending2.apply_key(&TerminalKey::Escape),
            PumpKeyOutcome::AnswerProviderPicker(None)
        ));
    }

    #[test]
    fn ctrl_c_clears_a_non_empty_key_before_cancelling() {
        let request = provider_request(None);
        let pending = key_pending(request, "sk-typed");
        let PumpKeyOutcome::Update(PendingSetup::ProviderPicker { stage, .. }) =
            pending.apply_key(&TerminalKey::CtrlC)
        else {
            panic!("expected update (first Ctrl+C clears)");
        };
        let ProviderPickerStage::Key { editor, .. } = &stage else {
            panic!("expected key stage");
        };
        assert_eq!(editor.text(), "");

        let request2 = provider_request(None);
        let pending2 = key_pending(request2, "");
        assert!(matches!(
            pending2.apply_key(&TerminalKey::CtrlC),
            PumpKeyOutcome::AnswerProviderPicker(None)
        ));
    }
}
