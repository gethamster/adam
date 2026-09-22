//! Glue between `crate::tui_prompter::TuiPrompter`'s pending setup-flow question and the pure
//! reducers this crate already carries: `crate::setup_selection_input::reduce_setup_select_input`
//! for every select surface and `crate::line_editor::apply_line_editor_key` for free text.
//!
//! `terminal_renderer.rs`'s paint loop has no rendering path for these questions and no key
//! dispatch to `TuiPrompter::answer_*` — this module is that path, kept separate so the
//! request-to-reducer wiring is unit-testable without a screen. [`PendingSetup::from_prompter`]
//! snapshots whichever question is open; [`PendingSetup::apply_key`] advances it one key at a
//! time; [`PendingSetup::render`] draws it with `crate::setup_panel`'s existing row primitives.

use ratatui::text::Line;

use crate::line_editor::{self, LineState};
use crate::model_picker::{
    ModelChoice, ModelPickerPhase, ModelSettingsRequest, ModelSettingsResult, ReasoningEffort,
    model_options, reasoning_options,
};
use crate::provider_picker::{ProviderPickerChoice, ProviderPickerRequest, provider_options};
use crate::setup_flow::{
    ChannelSetupChoiceOptions, SetupEditableSelectResult, SetupSelectRequest,
    SetupSelectRequestBase, SetupSelectResult,
};
use crate::setup_panel::{self, SetupPanelOption};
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

/// Converts a rendering-facing row into the shared selection reducer's row shape. `group` rows
/// become disabled selection rows: unfocusable, exactly like eve's non-interactive headings.
fn to_selection_option(option: &SetupPanelOption) -> SelectionOption {
    SelectionOption {
        value: option.value.clone(),
        label: option.label.clone(),
        hint: option.hint.clone(),
        disabled: option.disabled || option.group,
        ..SelectionOption::default()
    }
}

fn to_selection_options(options: &[SetupPanelOption]) -> Vec<SelectionOption> {
    options.iter().map(to_selection_option).collect()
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
            can_go_back: navigation.can_go_back,
            can_go_forward: navigation.can_go_forward,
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

/// One page of the model picker's draft (which model/reasoning/speed have been chosen so far).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ModelDraft {
    model: Option<String>,
    reasoning: ReasoningEffort,
    fast: bool,
}

fn model_choice<'a>(request: &'a ModelSettingsRequest, id: &str) -> Option<&'a ModelChoice> {
    request.models.iter().find(|model| model.id == id)
}

/// Which pages the model picker's draft still owes, in order, given what the chosen model
/// supports (a simplified port of eve's `nextStep`: adam's request carries no
/// fixed/external-routing/service-tier distinctions to branch on).
fn model_picker_pages(
    request: &ModelSettingsRequest,
    model: Option<&ModelChoice>,
) -> Vec<ModelPickerPhase> {
    let mut pages = vec![ModelPickerPhase::Model];
    // eve's `nextStep`: once the agent config can't carry reasoning/tier edits at all, the
    // model page is the whole journey, fixed or picked.
    if !request.settings_editable {
        return pages;
    }
    if let Some(model) = model {
        // The speed page only makes sense against the Gateway's own tiers: a direct external
        // provider has no Gateway tier to set, and an authored tier eve/adam doesn't recognize
        // ("custom") must be left alone rather than silently replaced by Standard/Fast.
        if model.supports_fast
            && !request.external_routing
            && !matches!(
                request.service_tier,
                crate::model_picker::ServiceTierKind::Custom
            )
        {
            pages.push(ModelPickerPhase::Speed);
        }
        if model.supports_reasoning {
            pages.push(ModelPickerPhase::Reasoning);
        }
    }
    pages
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
                    option.badge = Some("current".to_string());
                }
                option
            })
            .collect(),
        ModelPickerPhase::Reasoning => draft
            .model
            .as_deref()
            .and_then(|id| model_choice(request, id))
            .map(reasoning_options)
            .unwrap_or_default(),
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
}

/// A setup-flow question snapshotted from [`TuiPrompter`], with the live cursor/filter/editor
/// state this module's key handling owns between paints.
pub(crate) enum PendingSetup {
    /// [`crate::setup_flow::SetupFlowRenderer::read_select`].
    Select {
        request: SetupSelectRequest,
        select: SelectionState,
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
}

impl PendingSetup {
    /// Snapshots whichever question is currently open on `prompter`, `None` if none is.
    #[must_use]
    pub fn from_prompter(prompter: &TuiPrompter) -> Option<Self> {
        if let Some(request) = prompter.pending_select() {
            let options = to_selection_options(&base(&request).options);
            let select = select_initial_state(&request, &options);
            return Some(Self::Select { request, select });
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
            let model = request
                .preselect
                .as_deref()
                .or(request.current_model.as_deref())
                .and_then(|id| model_choice(&request, id));
            let pages = model_picker_pages(&request, model);
            let draft = ModelDraft {
                model: model.map(|model| model.id.clone()),
                reasoning: request.current_reasoning,
                fast: request.current_fast,
            };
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
            let editor = pending
                .default_value
                .as_deref()
                .map(line_editor::line_of)
                .unwrap_or_else(line_editor::empty_line);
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
            return Some(Self::Choice { options, select });
        }
        None
    }

    /// Applies one decoded key, either advancing the live state or resolving the question.
    #[must_use]
    pub fn apply_key(self, key: &TerminalKey) -> PumpKeyOutcome {
        match self {
            Self::Select { request, select } => {
                let options = to_selection_options(&base(&request).options);
                let kind = select_kind(&request);
                let navigation = select_navigation(&request);
                let outcome = reduce_setup_select_input(&SetupSelectInputState {
                    key: key.clone(),
                    options: &options,
                    search_action: None,
                    select: select.clone(),
                    kind,
                    navigation,
                });
                match outcome {
                    SetupSelectInputResult::Cancel => {
                        PumpKeyOutcome::AnswerSelect(SetupSelectResult::Cancelled)
                    }
                    SetupSelectInputResult::Submit { values } => {
                        PumpKeyOutcome::AnswerSelect(SetupSelectResult::Chosen(values))
                    }
                    SetupSelectInputResult::Navigate { direction, values } => {
                        PumpKeyOutcome::AnswerSelect(SetupSelectResult::Navigate {
                            direction,
                            values,
                        })
                    }
                    SetupSelectInputResult::Update { select } => {
                        PumpKeyOutcome::Update(Self::Select { request, select })
                    }
                    SetupSelectInputResult::Repaint | SetupSelectInputResult::Error { .. } => {
                        PumpKeyOutcome::Update(Self::Select { request, select })
                    }
                    SetupSelectInputResult::Ignore => {
                        PumpKeyOutcome::Ignored(Self::Select { request, select })
                    }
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
            Self::Choice { options, select } => {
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
                        PumpKeyOutcome::Update(Self::Choice { options, select })
                    }
                    _ => PumpKeyOutcome::Ignored(Self::Choice { options, select }),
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
                let text = editor.text().to_string();
                PumpKeyOutcome::AnswerText(Some(text))
            }
            _ => match line_editor::apply_line_editor_key(
                &editor,
                key,
                line_editor::LineEditorOptions::default(),
            ) {
                Some(editor) => PumpKeyOutcome::Update(Self::Text {
                    pending,
                    editor,
                    error,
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
                TerminalKey::CtrlC => PumpKeyOutcome::AnswerProviderPicker(None),
                TerminalKey::Escape => {
                    if editor.text().is_empty() {
                        PumpKeyOutcome::Update(Self::ProviderPicker {
                            request,
                            select,
                            stage: ProviderPickerStage::Select,
                        })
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
                    // eve's `validate` transition: the field moves through `validating` before
                    // it can settle, and a rejection lands back on `invalid` with the gateway's
                    // message rather than submitting. adam has no non-blocking terminal-key loop
                    // to race a real network call against here, so the seam runs to completion
                    // in place of the async `validating` gap `ProviderPickerPhase::Validating`
                    // models for rendering; a slow validator still blocks the key that triggered
                    // it, which is the one behavior this port does not carry over (see
                    // `ProviderKeyValidation` docs).
                    match request.validate_key.clone() {
                        Some(validate) => match validate(&text) {
                            crate::provider_picker::ProviderKeyValidation::Valid => {
                                PumpKeyOutcome::AnswerProviderPicker(Some(ProviderPickerChoice {
                                    provider: provider_id,
                                    api_key: Some(text),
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
                    Some(editor) => PumpKeyOutcome::Update(Self::ProviderPicker {
                        request,
                        select,
                        stage: ProviderPickerStage::Key {
                            provider_id,
                            editor,
                            error,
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
        let kind = if matches!(phase, ModelPickerPhase::Model) {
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
                    let default_value = match previous {
                        ModelPickerPhase::Model => draft.model.clone(),
                        ModelPickerPhase::Reasoning => Some(draft.reasoning.as_str().to_string()),
                        ModelPickerPhase::Speed => {
                            Some(if draft.fast { "priority" } else { "standard" }.to_string())
                        }
                    };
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
                let mut draft = draft;
                match phase {
                    ModelPickerPhase::Model => draft.model = Some(value),
                    ModelPickerPhase::Speed => draft.fast = value == "priority",
                    ModelPickerPhase::Reasoning => {
                        draft.reasoning = match value.as_str() {
                            "low" => ReasoningEffort::Low,
                            "medium" => ReasoningEffort::Medium,
                            "high" => ReasoningEffort::High,
                            _ => ReasoningEffort::None,
                        };
                    }
                }
                // Choosing a model can change which later pages apply (a model without fast mode
                // drops the speed page, one without reasoning drops the reasoning page).
                let model = draft
                    .model
                    .as_deref()
                    .and_then(|id| model_choice(&request, id));
                let pages = if matches!(phase, ModelPickerPhase::Model) {
                    model_picker_pages(&request, model)
                } else {
                    pages
                };
                let page_index = pages.iter().position(|page| *page == phase).unwrap_or(0);
                match pages.get(page_index + 1).copied() {
                    Some(next) => {
                        let options =
                            to_selection_options(&model_picker_options(&request, next, &draft));
                        let default_value = match next {
                            ModelPickerPhase::Model => draft.model.clone(),
                            ModelPickerPhase::Reasoning => {
                                Some(draft.reasoning.as_str().to_string())
                            }
                            ModelPickerPhase::Speed => {
                                Some(if draft.fast { "priority" } else { "standard" }.to_string())
                            }
                        };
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

    /// Draws the active question with `crate::setup_panel`'s row primitives.
    #[must_use]
    pub fn render(&self, theme: &Theme, width: usize) -> Vec<Line<'static>> {
        match self {
            Self::Select { request, select } => {
                render_select(base(request), &select_kind(request), select, theme, width)
            }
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
                select,
                draft,
                ..
            } => render_model_picker(request, *phase, select, draft, theme, width),
            Self::Text {
                pending,
                editor,
                error,
            } => {
                let state = setup_panel::SetupTextPanelState {
                    message: pending.message.clone(),
                    editor: editor.clone(),
                    placeholder: pending.placeholder.clone(),
                    mask: pending.mask,
                    error: error.clone(),
                    caret_visible: true,
                };
                let mut lines = setup_panel::render_text_panel(&state, width, theme);
                lines.extend(setup_panel::render_notices(&pending.notices, theme));
                lines
            }
            Self::Acknowledge { pending } => {
                let mut lines = vec![Line::from(vec![
                    theme.cyan(format!("{} ", theme.glyph.question)),
                    theme.bold(pending.message.clone()),
                ])];
                for line in &pending.lines {
                    lines.push(theme.plain_span(format!("  {line}")).into());
                }
                lines.push(theme.dim("  Press enter to continue").into());
                lines
            }
            Self::Choice { options, select } => {
                let rows: Vec<SetupPanelOption> = options
                    .actions
                    .iter()
                    .map(|action| SetupPanelOption::new(action.value.clone(), action.label.clone()))
                    .collect();
                let base = SetupSelectRequestBase {
                    message: options.context.clone(),
                    options: rows,
                    ..SetupSelectRequestBase::default()
                };
                render_select(&base, &SetupSelectInputKind::Single, select, theme, width)
            }
        }
    }
}

fn render_select(
    base: &SetupSelectRequestBase,
    kind: &SetupSelectInputKind,
    select: &SelectionState,
    theme: &Theme,
    width: usize,
) -> Vec<Line<'static>> {
    let mut lines = vec![Line::from(vec![
        theme.cyan(format!("{} ", theme.glyph.question)),
        theme.bold(base.message.clone()),
    ])];
    if let Some(description) = &base.description {
        lines.push(theme.dim(format!("  {description}")).into());
    }
    lines.extend(setup_panel::render_metadata(&base.metadata, theme));
    let visible = setup_panel::filter_options(&base.options, &select.filter);
    for (index, option) in visible.iter().enumerate() {
        let focused = index == select.cursor;
        let checked = kind.is_multi_select() && select.selected.contains(&option.value);
        let state = setup_panel::resolve_option_row_state(option, focused, checked);
        lines.push(setup_panel::render_option_row(option, state, theme));
    }
    if kind.is_multi_select() {
        let submit_focused = select.cursor == visible.len();
        let marker = if submit_focused {
            theme.cyan(format!("{} ", theme.glyph.selected_pointer))
        } else {
            theme.plain_span("  ")
        };
        let label = if submit_focused {
            theme.bold("Submit".to_string())
        } else {
            theme.plain_span("Submit".to_string())
        };
        lines.push(Line::from(vec![marker, label]));
    }
    if kind.is_searchable_select() {
        lines.push(theme.dim(format!("  {}", select.filter)).into());
    }
    lines.extend(setup_panel::render_notices(&base.notices, theme));
    if let Some(navigation) = &base.navigation {
        lines.push(setup_panel::render_navigation(navigation, theme));
    }
    lines
        .into_iter()
        .map(|line| crate::terminal_text::clip_visible(&line, width))
        .collect()
}

fn render_editable_select(
    pending: &PendingEditableSelect,
    select: &SelectionState,
    editing: Option<&LineState>,
    theme: &Theme,
    width: usize,
) -> Vec<Line<'static>> {
    let mut lines = vec![Line::from(vec![
        theme.cyan(format!("{} ", theme.glyph.question)),
        theme.bold(pending.message.clone()),
    ])];
    let visible = setup_panel::filter_options(&pending.options, "");
    for (index, option) in visible.iter().enumerate() {
        let focused = index == select.cursor;
        if focused && let Some(editor) = editing {
            let visible_line = crate::line_editor::visible_line(
                editor,
                width.saturating_sub(4),
                theme.glyph.ellipsis,
            );
            let mut spans = vec![
                theme.cyan(format!("{} ", theme.glyph.selected_pointer)),
                theme.plain_span("  "),
            ];
            spans.extend(crate::terminal_text::render_input_with_block_cursor(
                &crate::terminal_text::BlockCursorInput {
                    before: &visible_line.before,
                    under: &visible_line.under,
                    after: &visible_line.after,
                    visible: true,
                    text_style: theme.colors.reset,
                    cursor_style: theme.colors.inverse,
                },
            ));
            lines.push(Line::from(spans));
            lines.push(theme.dim(format!("  {}", pending.editable.hint)).into());
        } else {
            let state = setup_panel::resolve_option_row_state(option, focused, false);
            lines.push(setup_panel::render_option_row(option, state, theme));
        }
    }
    lines
}

fn render_provider_picker(
    request: &ProviderPickerRequest,
    select: &SelectionState,
    stage: &ProviderPickerStage,
    theme: &Theme,
    width: usize,
) -> Vec<Line<'static>> {
    let rows = provider_options(request);
    let mut lines = vec![Line::from(vec![
        theme.cyan(format!("{} ", theme.glyph.question)),
        theme.bold(request.message.clone()),
    ])];
    let visible = setup_panel::filter_options(&rows, "");
    for (index, option) in visible.iter().enumerate() {
        let focused = index == select.cursor && matches!(stage, ProviderPickerStage::Select);
        let state = setup_panel::resolve_option_row_state(option, focused, false);
        lines.push(setup_panel::render_option_row(option, state, theme));
    }
    if let ProviderPickerStage::Key { editor, error, .. } = stage {
        let panel_state = setup_panel::SetupTextPanelState {
            message: "API key".to_string(),
            editor: editor.clone(),
            placeholder: None,
            mask: true,
            error: error.clone(),
            caret_visible: true,
        };
        lines.extend(setup_panel::render_text_panel(&panel_state, width, theme));
    }
    lines
}

fn render_model_picker(
    request: &ModelSettingsRequest,
    phase: ModelPickerPhase,
    select: &SelectionState,
    draft: &ModelDraft,
    theme: &Theme,
    width: usize,
) -> Vec<Line<'static>> {
    let title = match phase {
        ModelPickerPhase::Model => "Select model",
        ModelPickerPhase::Speed => "Select speed",
        ModelPickerPhase::Reasoning => "Select reasoning",
    };
    let options = model_picker_options(request, phase, draft);
    let mut lines = vec![Line::from(vec![
        theme.cyan(format!("{} ", theme.glyph.question)),
        theme.bold(title.to_string()),
    ])];
    let visible = setup_panel::filter_options(&options, &select.filter);
    for (index, option) in visible.iter().enumerate() {
        let focused = index == select.cursor;
        let state = setup_panel::resolve_option_row_state(option, focused, false);
        lines.push(setup_panel::render_option_row(option, state, theme));
    }
    if matches!(phase, ModelPickerPhase::Model) {
        lines.push(theme.dim(format!("  {}", select.filter)).into());
    }
    lines
        .into_iter()
        .map(|line| crate::terminal_text::clip_visible(&line, width))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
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
        };
        let lines = pending.render(&theme(), 80);
        let text = lines
            .iter()
            .map(std::string::ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        assert!(text.contains("Pick a channel"));
        assert!(text.contains("Web Chat"));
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
            step: 1,
            total: 3,
            can_go_back: false,
            can_go_forward: true,
        });
        let pending = PendingSetup::Select {
            select: select_initial_state(&request, &to_selection_options(&options())),
            request,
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
            step: 1,
            total: 3,
            can_go_back: false,
            can_go_forward: true,
        });
        let pending = PendingSetup::Select {
            select: select_initial_state(&request, &to_selection_options(&options())),
            request,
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

    #[test]
    fn settings_editable_false_stops_after_the_model_page() {
        let request = ModelSettingsRequest {
            models: vec![fast_reasoning_model()],
            settings_editable: false,
            ..ModelSettingsRequest::default()
        };
        let pages = model_picker_pages(&request, Some(&fast_reasoning_model()));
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
        let pages = model_picker_pages(&request, Some(&fast_reasoning_model()));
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
        let pages = model_picker_pages(&request, Some(&fast_reasoning_model()));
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
        let pages = model_picker_pages(&request, Some(&fast_reasoning_model()));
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

    #[test]
    fn a_rejected_key_shows_the_gateways_message_and_stays_editable() {
        let request = provider_request(Some(std::sync::Arc::new(|_key: &str| {
            crate::provider_picker::ProviderKeyValidation::Invalid {
                message: "That key doesn't look right.".to_string(),
            }
        })));
        let pending = key_pending(request, "sk-bad");
        let PumpKeyOutcome::Update(PendingSetup::ProviderPicker { stage, .. }) =
            pending.apply_key(&TerminalKey::Enter)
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
        let request = provider_request(Some(std::sync::Arc::new(|_key: &str| {
            crate::provider_picker::ProviderKeyValidation::Valid
        })));
        let pending = key_pending(request, "sk-good");
        let PumpKeyOutcome::AnswerProviderPicker(Some(choice)) =
            pending.apply_key(&TerminalKey::Enter)
        else {
            panic!("expected answer");
        };
        assert_eq!(choice.provider, "openai");
        assert_eq!(choice.api_key.as_deref(), Some("sk-good"));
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
            PumpKeyOutcome::Update(PendingSetup::ProviderPicker {
                stage: ProviderPickerStage::Select,
                ..
            })
        ));
    }
}
