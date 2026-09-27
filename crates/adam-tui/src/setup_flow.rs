//! Port of eve's `cli/dev/tui/setup-flow.ts`: the request/result grammar a setup flow speaks and
//! the renderer trait it speaks it to.
//!
//! The wizard itself lives outside this crate (behind [`crate::SetupBridge`]); what lives here is
//! the vocabulary. [`SetupFlowRenderer`] is implemented by the TUI's setup panel, so a flow's
//! questions appear inside the running transcript rather than on a competing prompt surface.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::setup_panel::SetupPanelOption;

/// A boxed future returned by a renderer call.
pub type FlowFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Checks a typed value before [`SetupFlowRenderer::read_text`] accepts it on Enter, returning
/// the error to paint under the field, or `None` when it's valid (eve's `opts.validate`).
pub type TextValidate = Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;

/// Animation shown while a setup flow is between questions.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SetupFlowIndicator {
    /// The theme's spinner.
    #[default]
    Spinner,
    /// The slower activity pulse.
    Pulse,
}

/// Ephemeral setup status, with external user action distinct from background work.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SetupFlowStatus {
    /// Background work; the text sits beside the indicator.
    Working(String),
    /// Something the user must do elsewhere (open a browser, paste a code).
    ExternalAction {
        /// The instruction.
        text: String,
        /// The part rendered in the accent color (a URL, a code).
        emphasis: String,
    },
}

/// A labeled fact rendered beneath a question's description.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelectMetadata {
    /// The dim label.
    pub label: String,
    /// The value.
    pub value: String,
}

/// An outcome line from an earlier menu lap, shown beneath the options.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelectNotice {
    /// The line's tone.
    pub tone: LineTone,
    /// The text.
    pub text: String,
}

/// The tone a status or notice line carries.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LineTone {
    /// Neutral.
    #[default]
    Info,
    /// `✓`.
    Success,
    /// `⚠`.
    Warning,
    /// `⨯`.
    Error,
}

/// One step of a batch planner's progress rail (eve's `PlannerNavigation["steps"][number]`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PlannerStep {
    /// The step's label.
    pub label: String,
    /// A count shown beside the label.
    pub count: Option<usize>,
    /// Whether the step is complete.
    pub complete: bool,
}

impl PlannerStep {
    /// A plain step.
    #[must_use]
    pub fn new(label: impl Into<String>) -> Self {
        Self {
            label: label.into(),
            ..Self::default()
        }
    }
}

/// Progress owned by an enclosing setup journey, independent of its active question (eve's
/// `PlannerNavigation`, whose only `kind` is `planner`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PlannerNavigation {
    /// The 0-based active step.
    pub active_step: usize,
    /// Earliest step reachable with Left Arrow; defaults to the first step.
    pub first_navigable_step: Option<usize>,
    /// The steps.
    pub steps: Vec<PlannerStep>,
}

/// Fields shared by every select request.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SetupSelectRequestBase {
    /// The question.
    pub message: String,
    /// Inert context rendered beneath the heading and above the controls.
    pub description: Option<String>,
    /// Labeled facts rendered beneath the description.
    pub metadata: Vec<SelectMetadata>,
    /// The rows.
    pub options: Vec<SetupPanelOption>,
    /// Outcome lines from earlier laps.
    pub notices: Vec<SelectNotice>,
    /// Batch-planner navigation grammar.
    pub navigation: Option<PlannerNavigation>,
}

/// A setup select's complete interaction grammar (eve's `SetupSelectRequest`).
///
/// The discriminant prevents callers from combining incompatible modes; searchable multi-select
/// supports the stable stacked checklist layout but not single-select task actions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SetupSelectRequest {
    /// One of `single`, `stacked` or `task-list`.
    Single {
        /// Shared fields.
        base: SetupSelectRequestBase,
        /// Which of the three single-select layouts.
        layout: SingleSelectLayout,
        /// The row selected when the panel opens.
        initial_value: Option<String>,
    },
    /// A filterable list.
    Search {
        /// Shared fields.
        base: SetupSelectRequestBase,
        /// Whether rows are laid out as a task list.
        task_list_layout: bool,
        /// The row selected when the panel opens.
        initial_value: Option<String>,
        /// The dim text shown in an empty query field.
        placeholder: Option<String>,
        /// A row that runs an action against the current query.
        search_action: Option<SearchActionOption>,
    },
    /// A checklist.
    Multi {
        /// Shared fields.
        base: SetupSelectRequestBase,
        /// The rows checked when the panel opens.
        initial_values: Vec<String>,
        /// Whether at least one row must be checked.
        required: bool,
    },
    /// A filterable checklist.
    SearchableMulti {
        /// Shared fields.
        base: SetupSelectRequestBase,
        /// Whether rows are laid out stacked.
        stacked_layout: bool,
        /// The rows checked when the panel opens.
        initial_values: Vec<String>,
        /// The dim text shown in an empty query field.
        placeholder: Option<String>,
        /// Whether at least one row must be checked.
        required: bool,
    },
}

/// Which single-select layout a [`SetupSelectRequest::Single`] uses.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SingleSelectLayout {
    /// A plain list.
    #[default]
    Single,
    /// Rows stacked with their descriptions.
    Stacked,
    /// Rows rendered as a checklist of tasks.
    TaskList,
}

/// One row a [`SearchActionLoad`] returns (eve's `{ value, label }`).
pub type SearchActionResult = (String, String);

/// Loads more options from the live query instead of the picker resolving with the action's own
/// encoded-query value (eve's `SearchActionOption["load"]`); the results merge into the panel's
/// options once it resolves, so a later query can match against them too.
pub type SearchActionLoad = Arc<
    dyn Fn(&str) -> Pin<Box<dyn Future<Output = Vec<SearchActionResult>> + Send>> + Send + Sync,
>;

/// A row that runs an action against the current query.
#[derive(Clone)]
pub struct SearchActionOption {
    /// The row's value.
    pub value: String,
    /// The row's label, with `{query}` replaced by the live query.
    pub label: String,
    /// Dim copy under the label.
    pub hint: Option<String>,
    /// Loads more options instead of resolving the picker directly; see [`SearchActionLoad`].
    pub load: Option<SearchActionLoad>,
}

impl std::fmt::Debug for SearchActionOption {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SearchActionOption")
            .field("value", &self.value)
            .field("label", &self.label)
            .field("hint", &self.hint)
            .field("load", &self.load.is_some())
            .finish()
    }
}

impl PartialEq for SearchActionOption {
    fn eq(&self, other: &Self) -> bool {
        self.value == other.value && self.label == other.label && self.hint == other.hint
    }
}

impl Eq for SearchActionOption {}

/// What a select returned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SetupSelectResult {
    /// The user chose these values.
    Chosen(Vec<String>),
    /// The user moved through the journey instead of answering.
    Navigate {
        /// Which way.
        direction: NavigationDirection,
        /// The values selected at the time.
        values: Vec<String>,
    },
    /// The user backed out.
    Cancelled,
}

/// Which way a planner navigation went.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NavigationDirection {
    /// To the previous step.
    Back,
    /// To the next step.
    Forward,
}

/// What an editable select returned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SetupEditableSelectResult {
    /// A row was chosen as-is.
    Selected {
        /// The row's value.
        value: String,
    },
    /// A row was edited in place.
    Edited {
        /// The row's value.
        value: String,
        /// The edited text.
        text: String,
    },
}

/// How a flow was interrupted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetupFlowInterrupt {
    /// Esc.
    Escape,
    /// Ctrl+C.
    CtrlC,
}

/// An inline editor attached to a menu row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SetupEditableField {
    /// The current text.
    pub value: String,
    /// The value restored when the field is emptied.
    pub default_value: String,
    /// The dim hint rendered beside the field, given the current text.
    pub hint: String,
}

/// Replacement content for the panel's heading area.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SetupFlowContent {
    /// The headline.
    pub headline: String,
    /// Labeled facts under it.
    pub facts: Vec<SelectMetadata>,
}

/// One action offered beside the live flow indicator.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChannelSetupAction {
    /// The action's value.
    pub value: String,
    /// The action's label.
    pub label: String,
}

/// Options for [`SetupFlowRenderer::read_choice`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChannelSetupChoiceOptions {
    /// Inert explanation rendered above, and separately from, the action group.
    pub context: String,
    /// The actions.
    pub actions: Vec<ChannelSetupAction>,
}

/// The surface a setup flow asks its questions on (eve's `SetupFlowRenderer`).
///
/// Implemented by the TUI's setup panel. Every method is `&self` so a flow can hold the renderer
/// across awaits while the transcript keeps repainting.
pub trait SetupFlowRenderer: Send + Sync {
    /// Opens a flow region titled `title`.
    fn begin(&self, title: &str, indicator: SetupFlowIndicator);

    /// Sets progress owned by an enclosing setup journey.
    fn set_navigation(&self, navigation: Option<PlannerNavigation>);

    /// Closes the flow region. `preserve_diagnostics` keeps any rendered diagnostic lines.
    fn end(&self, preserve_diagnostics: bool);

    /// Asks a select question.
    fn read_select<'a>(&'a self, request: SetupSelectRequest) -> FlowFuture<'a, SetupSelectResult>;

    /// Asks a select question whose focused row can be edited in place.
    fn read_editable_select<'a>(
        &'a self,
        message: String,
        options: Vec<SetupPanelOption>,
        initial_value: Option<String>,
        editable: SetupEditableField,
    ) -> FlowFuture<'a, Option<SetupEditableSelectResult>>;

    /// The provider-only picker with masked async validation.
    fn read_provider_picker<'a>(
        &'a self,
        request: crate::provider_picker::ProviderPickerRequest,
    ) -> FlowFuture<'a, Option<crate::provider_picker::ProviderPickerChoice>>;

    /// The model, speed and reasoning picker.
    fn read_model_picker<'a>(
        &'a self,
        request: crate::model_picker::ModelSettingsRequest,
    ) -> FlowFuture<'a, Option<crate::model_picker::ModelSettingsResult>>;

    /// Asks a free-text question. `validate` checks the typed value on Enter; a returned message
    /// paints under the field instead of accepting the answer (eve's `opts.validate`).
    fn read_text<'a>(
        &'a self,
        message: String,
        placeholder: Option<String>,
        default_value: Option<String>,
        mask: bool,
        notices: Vec<SelectNotice>,
        validate: Option<TextValidate>,
    ) -> FlowFuture<'a, Option<String>>;

    /// Shows lines the user must acknowledge.
    fn read_acknowledge<'a>(&'a self, message: String, lines: Vec<String>) -> FlowFuture<'a, ()>;

    /// Presents an inert context row and a separate action menu beside the live flow indicator.
    ///
    /// The caller's own wait keeps running while the prompt is up, and whichever settles first
    /// wins; dropping the returned future dismisses the menu.
    fn read_choice<'a>(
        &'a self,
        options: ChannelSetupChoiceOptions,
    ) -> FlowFuture<'a, Option<String>>;

    /// Sets the ephemeral status beside the indicator.
    fn set_status(&self, status: Option<SetupFlowStatus>);

    /// Appends one toned line to the flow region.
    fn render_line(&self, text: &str, tone: LineTone);

    /// Replaces the panel's heading content.
    fn replace_content(&self, content: Option<SetupFlowContent>);

    /// Appends raw subprocess output.
    fn render_output(&self, text: &str);

    /// Arms a key trap for the flow's working state — the status indicator between questions,
    /// where no prompt is consuming keys.
    ///
    /// Ctrl-C or Esc resolves so the command can abandon an in-flight flow. Open questions own
    /// their keys; the trap covers only the gaps. `interruptible: false` still consumes and
    /// discards input but does not cancel non-abortable work. Dropping the future releases the
    /// trap.
    fn wait_for_interrupt(&self, interruptible: bool) -> FlowFuture<'_, SetupFlowInterrupt>;

    /// Gives an interactive subprocess (`Stdio::inherit()`) a temporary hold on the terminal,
    /// then restores the transcript (eve's `withInheritedStdio`). The default implementation
    /// just runs `task`: only [`crate::tui_prompter::TuiPrompter`] owns a real screen to suspend.
    fn with_inherited_stdio<'a>(
        &'a self,
        task: Box<dyn FnOnce() -> FlowFuture<'a, ()> + Send + 'a>,
    ) -> FlowFuture<'a, ()> {
        task()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_distinguishes_background_work_from_user_action() {
        let external = SetupFlowStatus::ExternalAction {
            text: "Open".into(),
            emphasis: "https://example.com".into(),
        };
        assert_ne!(external, SetupFlowStatus::Working("Open".into()));
    }

    #[test]
    fn select_results_carry_navigation_separately_from_values() {
        let navigate = SetupSelectResult::Navigate {
            direction: NavigationDirection::Back,
            values: vec!["a".into()],
        };
        assert_ne!(navigate, SetupSelectResult::Chosen(vec!["a".into()]));
        assert_ne!(
            SetupSelectResult::Cancelled,
            SetupSelectResult::Chosen(vec![])
        );
    }
}
