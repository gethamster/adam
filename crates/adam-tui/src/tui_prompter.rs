//! Port of eve's `cli/dev/tui/tui-prompter.ts`.
//!
//! eve's file is a thin *adapter*: `createTuiPrompter(renderer)` wraps a caller-supplied
//! `TuiPrompterRenderer` (eve's `SetupFlowPrompterRenderer`, a `Pick` of the full
//! `cli/dev/tui/setup-flow.ts` `SetupFlowRenderer` interface) and produces the generic
//! `Prompter` that `#setup/prompter.js`'s wizard steps drive — translating
//! `SingleSelectOptions`/`MultiSelectOptions` plus a value codec into `SetupSelectRequest`s, and
//! decoding search-action keys, planner-navigation errors and so on back out.
//!
//! adam does not carry a separate `Prompter`/codec layer: `crate::setup_flow::SetupFlowRenderer`
//! (already ported from eve's `cli/dev/tui/setup-flow.ts`) *is* the setup wizard's renderer
//! surface here, matching eve's full interface field for field (`begin`, `read_select`,
//! `read_provider_picker`, `wait_for_interrupt`, ...) rather than the narrower `Pick` eve's
//! `tui-prompter.ts` sits behind. Per this port's module-specific guidance, what belongs in this
//! file is therefore eve's other half of that split: a concrete implementation of
//! `SetupFlowRenderer` that a live setup flow can call into.
//!
//! eve wires that implementation straight into `cli/dev/tui/runner.ts` (a different file in this
//! crate, owned by another agent in this port and not part of this module's brief) — the class
//! that owns the terminal, paints the panel and feeds it decoded key events. Porting a
//! *terminal-backed* renderer here would either duplicate that ownership or silently depend on
//! code this module doesn't own. Instead, [`TuiPrompter`] implements `SetupFlowRenderer` against
//! an injected, testable state handle: each `read_*`/`wait_for_interrupt` call records the
//! question as plain data behind a mutex and returns a future parked on a `tokio::sync::oneshot`
//! channel. A real terminal loop (or a test) reads the pending question with the `pending_*`
//! accessors, and resolves it with the matching `answer_*` method — so the request/response
//! wiring this file is responsible for is exercised without a terminal.
//!
//! Not ported: eve's `Prompter` adapter shape itself (`setupSelectRequest`, the
//! `SingleSelectOptions`/`MultiSelectOptions` overloads, `createSelectOptionCodec`,
//! `searchActionQuery` decoding, `PlannerNavigationError`, the `log`/`spinner` helper object).
//! Those live in `#setup/prompter.js` and `#setup/cli/select-option-codec.js`, upstream files
//! with no corresponding adam module yet and no owner among this port's three assigned files;
//! `crate::setup_flow::SetupSelectRequest`/`SetupSelectResult` already carry typed Rust enums
//! rather than eve's string-keyed wire encoding, so that codec has no work left to do on this
//! side of the boundary.

use std::sync::Arc;

use parking_lot::Mutex;
use tokio::sync::oneshot;

use crate::model_picker::{ModelSettingsRequest, ModelSettingsResult};
use crate::provider_picker::{ProviderPickerChoice, ProviderPickerRequest};
use crate::setup_flow::{
    ChannelSetupChoiceOptions, FlowFuture, LineTone, PlannerNavigation, SelectNotice,
    SetupEditableField, SetupEditableSelectResult, SetupFlowContent, SetupFlowIndicator,
    SetupFlowInterrupt, SetupFlowRenderer, SetupFlowStatus, SetupSelectRequest, SetupSelectResult,
};
use crate::setup_panel::{FlowPanelLine, SetupPanelOption};

/// A pending [`SetupFlowRenderer::read_editable_select`] question, without its answer channel.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingEditableSelect {
    /// The question.
    pub message: String,
    /// The rows.
    pub options: Vec<SetupPanelOption>,
    /// The row selected when the panel opens.
    pub initial_value: Option<String>,
    /// The inline editor attached to the focused row.
    pub editable: SetupEditableField,
}

/// A pending [`SetupFlowRenderer::read_text`] question, without its answer channel.
#[derive(Clone)]
pub struct PendingText {
    /// The question.
    pub message: String,
    /// The dim text shown in an empty field.
    pub placeholder: Option<String>,
    /// The value the field opens with.
    pub default_value: Option<String>,
    /// Whether the answer is masked.
    pub mask: bool,
    /// Outcome lines from earlier laps.
    pub notices: Vec<SelectNotice>,
    /// Checks the typed value on Enter.
    pub validate: Option<crate::setup_flow::TextValidate>,
}

impl std::fmt::Debug for PendingText {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PendingText")
            .field("message", &self.message)
            .field("placeholder", &self.placeholder)
            .field("default_value", &self.default_value)
            .field("mask", &self.mask)
            .field("notices", &self.notices)
            .field("validate", &self.validate.is_some())
            .finish()
    }
}

impl PartialEq for PendingText {
    fn eq(&self, other: &Self) -> bool {
        self.message == other.message
            && self.placeholder == other.placeholder
            && self.default_value == other.default_value
            && self.mask == other.mask
            && self.notices == other.notices
            && self.validate.is_some() == other.validate.is_some()
    }
}

impl Eq for PendingText {}

/// A pending [`SetupFlowRenderer::read_acknowledge`] question, without its answer channel.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingAcknowledge {
    /// The question.
    pub message: String,
    /// The lines the user must acknowledge.
    pub lines: Vec<String>,
}

/// One question currently open on the panel (eve's per-call `TuiPrompterRenderer` argument,
/// captured as data instead of dispatched to a live terminal).
#[derive(Default)]
enum Open {
    /// Nothing is open.
    #[default]
    None,
    /// [`SetupFlowRenderer::read_select`].
    Select {
        request: SetupSelectRequest,
        respond: oneshot::Sender<SetupSelectResult>,
    },
    /// [`SetupFlowRenderer::read_editable_select`].
    EditableSelect {
        pending: PendingEditableSelect,
        respond: oneshot::Sender<Option<SetupEditableSelectResult>>,
    },
    /// [`SetupFlowRenderer::read_provider_picker`].
    ProviderPicker {
        request: ProviderPickerRequest,
        respond: oneshot::Sender<Option<ProviderPickerChoice>>,
    },
    /// [`SetupFlowRenderer::read_model_picker`].
    ModelPicker {
        request: ModelSettingsRequest,
        respond: oneshot::Sender<Option<ModelSettingsResult>>,
    },
    /// [`SetupFlowRenderer::read_text`].
    Text {
        pending: PendingText,
        respond: oneshot::Sender<Option<String>>,
    },
    /// [`SetupFlowRenderer::read_acknowledge`].
    Acknowledge {
        pending: PendingAcknowledge,
        respond: oneshot::Sender<()>,
    },
    /// [`SetupFlowRenderer::read_choice`].
    Choice {
        options: ChannelSetupChoiceOptions,
        respond: oneshot::Sender<Option<String>>,
    },
}

/// A key trap armed by [`SetupFlowRenderer::wait_for_interrupt`], without its answer channel.
struct PendingInterrupt {
    interruptible: bool,
    respond: oneshot::Sender<SetupFlowInterrupt>,
}

/// The panel state [`TuiPrompter`] mutates: everything a real terminal loop would need to paint
/// the flow region plus whatever question is currently open.
#[derive(Default)]
struct PrompterState {
    /// Whether a flow is open (eve's `#setupFlow !== undefined`).
    active: bool,
    /// Fabricated for a bare question or status (no begin/end pair), closed with it.
    implicit: bool,
    title: Option<(String, SetupFlowIndicator)>,
    navigation: Option<PlannerNavigation>,
    status: Option<SetupFlowStatus>,
    /// eve's `flow.summary`.
    content: Option<SetupFlowContent>,
    lines: Vec<FlowPanelLine>,
    /// eve's `flow.outputBuffer`: recent subprocess output a settling warning pulls in.
    output: Vec<String>,
    /// eve's `flow.preview`: the latest subprocess line, shown transiently.
    preview: Option<String>,
    /// eve's `flow.taskListLineStart`.
    task_list_line_start: Option<usize>,
    /// eve's `flow.hideLinesWhileQuestion`.
    hide_lines_while_question: bool,
    open: Open,
    interrupt: Option<PendingInterrupt>,
}

/// Disarms the interrupt trap when a [`SetupFlowRenderer::wait_for_interrupt`] future settles or
/// is dropped.
struct ReleaseTrap<'a>(&'a Mutex<PrompterState>);

impl Drop for ReleaseTrap<'_> {
    fn drop(&mut self) {
        self.0.lock().interrupt = None;
    }
}

/// eve's `FLOW_OUTPUT_BUFFER_CAP`: how much subprocess output a failure can pull in.
const FLOW_OUTPUT_BUFFER_CAP: usize = 40;

/// Where a [`TuiPrompter`] reports what the terminal must do: repaint the flow panel, or commit a
/// line to the transcript (a flowless line, or a diagnostic a closing flow preserves).
pub trait FlowSink: Send + Sync {
    /// The flow panel's state changed.
    fn changed(&self);
    /// Commits one toned line to the transcript (eve's `#pushBlock({ kind: "flow" })`).
    fn commit(&self, tone: LineTone, text: &str);
    /// Toggles whether an inherited subprocess owns the terminal (eve's `withInheritedStdio`):
    /// while `true` the renderer suspends its own repaints; going back to `false` repaints once,
    /// discarding whatever the subprocess wrote directly to the screen.
    fn set_inherited(&self, inherited: bool);
}

/// The TUI's implementation of [`SetupFlowRenderer`] (eve's `TuiPrompterRenderer`/
/// `SetupFlowPrompterRenderer`, extended to the full `SetupFlowRenderer` interface as adam folds
/// the two together — see the module docs).
///
/// Backed by a shared, lock-protected `PrompterState` rather than a terminal: every `read_*`
/// call records its question and parks on a `oneshot` channel; `pending_*`/`answer_*` let a
/// driver — the real terminal loop, or a test — observe and resolve it without one.
pub struct TuiPrompter {
    state: Arc<Mutex<PrompterState>>,
    /// The terminal this prompter paints through, when one is attached.
    sink: Arc<Mutex<Option<Arc<dyn FlowSink>>>>,
    /// Signalled each time a `read_*` call parks a question, so a key pump idling between
    /// questions wakes to paint it (eve's `#attachInput` installing a fresh `#consumeKey`).
    opened: Arc<tokio::sync::Notify>,
}

impl Default for TuiPrompter {
    fn default() -> Self {
        Self::new()
    }
}

impl TuiPrompter {
    /// A prompter with no flow open.
    #[must_use]
    pub fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(PrompterState::default())),
            sink: Arc::new(Mutex::new(None)),
            opened: Arc::new(tokio::sync::Notify::new()),
        }
    }

    /// Attaches the terminal this prompter paints through.
    pub fn set_sink(&self, sink: Arc<dyn FlowSink>) {
        *self.sink.lock() = Some(sink);
    }

    fn sink(&self) -> Option<Arc<dyn FlowSink>> {
        self.sink.lock().clone()
    }

    fn changed(&self) {
        if let Some(sink) = self.sink() {
            sink.changed();
        }
    }

    /// Whether a flow panel is open (explicitly begun, or implied by a bare question/status).
    #[must_use]
    pub fn is_active(&self) -> bool {
        self.state.lock().active
    }

    /// The panel's progress lines as painted (eve's `flow.lines`, hidden while a task-list
    /// question shows them as notices, replaced by the item summary when one is set).
    #[must_use]
    pub fn panel_lines(&self) -> Vec<FlowPanelLine> {
        let state = self.state.lock();
        if let Some(summary) = &state.content {
            return std::iter::once(FlowPanelLine {
                text: summary.headline.clone(),
                tone: LineTone::Success,
                evidence: false,
            })
            .chain(summary.facts.iter().map(|fact| FlowPanelLine {
                text: format!("{}: {}", fact.label, fact.value),
                tone: LineTone::Info,
                evidence: false,
            }))
            .collect();
        }
        if state.hide_lines_while_question {
            return Vec::new();
        }
        state.lines.clone()
    }

    /// Whether a question is parked on the panel.
    #[must_use]
    pub fn has_open_question(&self) -> bool {
        !matches!(self.state.lock().open, Open::None)
    }

    /// The transient subprocess preview (eve's `flow.preview`).
    #[must_use]
    pub fn preview(&self) -> Option<String> {
        self.state.lock().preview.clone()
    }

    /// The flow's title and indicator, set by [`SetupFlowRenderer::begin`].
    #[must_use]
    pub fn title(&self) -> Option<(String, SetupFlowIndicator)> {
        self.state.lock().title.clone()
    }

    /// The enclosing journey's progress, set by [`SetupFlowRenderer::set_navigation`].
    #[must_use]
    pub fn navigation(&self) -> Option<PlannerNavigation> {
        self.state.lock().navigation.clone()
    }

    /// The ephemeral status beside the indicator, set by [`SetupFlowRenderer::set_status`].
    #[must_use]
    pub fn status(&self) -> Option<SetupFlowStatus> {
        self.state.lock().status.clone()
    }

    /// The panel's replacement heading content, set by [`SetupFlowRenderer::replace_content`].
    #[must_use]
    pub fn content(&self) -> Option<SetupFlowContent> {
        self.state.lock().content.clone()
    }

    /// Toned lines appended by [`SetupFlowRenderer::render_line`], oldest first.
    #[must_use]
    pub fn lines(&self) -> Vec<(String, LineTone)> {
        self.state
            .lock()
            .lines
            .iter()
            .map(|line| (line.text.clone(), line.tone))
            .collect()
    }

    /// Raw subprocess output appended by [`SetupFlowRenderer::render_output`], oldest first.
    #[must_use]
    pub fn output(&self) -> Vec<String> {
        self.state.lock().output.clone()
    }

    /// Whether a [`SetupFlowRenderer::wait_for_interrupt`] trap is armed, and whether it can be
    /// cancelled.
    #[must_use]
    pub fn pending_interrupt(&self) -> Option<bool> {
        self.state
            .lock()
            .interrupt
            .as_ref()
            .map(|pending| pending.interruptible)
    }

    /// The open select question, if any.
    #[must_use]
    pub fn pending_select(&self) -> Option<SetupSelectRequest> {
        match &self.state.lock().open {
            Open::Select { request, .. } => Some(request.clone()),
            _ => None,
        }
    }

    /// The open editable-select question, if any.
    #[must_use]
    pub fn pending_editable_select(&self) -> Option<PendingEditableSelect> {
        match &self.state.lock().open {
            Open::EditableSelect { pending, .. } => Some(pending.clone()),
            _ => None,
        }
    }

    /// The open provider-picker question, if any.
    #[must_use]
    pub fn pending_provider_picker(&self) -> Option<ProviderPickerRequest> {
        match &self.state.lock().open {
            Open::ProviderPicker { request, .. } => Some(request.clone()),
            _ => None,
        }
    }

    /// The open model-picker question, if any.
    #[must_use]
    pub fn pending_model_picker(&self) -> Option<ModelSettingsRequest> {
        match &self.state.lock().open {
            Open::ModelPicker { request, .. } => Some(request.clone()),
            _ => None,
        }
    }

    /// The open free-text question, if any.
    #[must_use]
    pub fn pending_text(&self) -> Option<PendingText> {
        match &self.state.lock().open {
            Open::Text { pending, .. } => Some(pending.clone()),
            _ => None,
        }
    }

    /// The open acknowledgement, if any.
    #[must_use]
    pub fn pending_acknowledge(&self) -> Option<PendingAcknowledge> {
        match &self.state.lock().open {
            Open::Acknowledge { pending, .. } => Some(pending.clone()),
            _ => None,
        }
    }

    /// The open action-menu choice, if any.
    #[must_use]
    pub fn pending_choice(&self) -> Option<ChannelSetupChoiceOptions> {
        match &self.state.lock().open {
            Open::Choice { options, .. } => Some(options.clone()),
            _ => None,
        }
    }

    fn take_open(&self) -> Open {
        let open = {
            let mut state = self.state.lock();
            let open = std::mem::take(&mut state.open);
            if !matches!(open, Open::None) {
                state.hide_lines_while_question = false;
                // A bare question's fabricated flow closes with it.
                if state.implicit && state.status.is_none() {
                    state.active = false;
                    state.implicit = false;
                    state.title = None;
                }
            }
            open
        };
        self.changed();
        open
    }

    /// Parks `open` as the one live question and wakes whoever waits in
    /// [`Self::question_opened`] (eve's `#beginSetupQuestion`: a standard question means the
    /// preceding background operation settled, so its status, summary and preview clear).
    fn park(&self, mut open: Open) {
        {
            let mut state = self.state.lock();
            if !state.active {
                state.active = true;
                state.implicit = true;
                state.title = Some((String::new(), SetupFlowIndicator::Spinner));
            }
            if state.status.is_some() {
                state.status = None;
                state.content = None;
                state.preview = None;
            }
            // A task-list question shows the outcomes since the last lap as its notices and
            // hides the raw lines while it is open.
            if let Open::Select { request, .. } = &mut open
                && is_task_list(request)
            {
                let start = state.task_list_line_start.unwrap_or(state.lines.len());
                let outcomes: Vec<SelectNotice> = state.lines[start.min(state.lines.len())..]
                    .iter()
                    .filter(|line| line.tone != LineTone::Info)
                    .map(|line| SelectNotice {
                        tone: line.tone,
                        text: line.text.clone(),
                    })
                    .collect();
                let base = request_base_mut(request);
                if base.notices.is_empty() {
                    base.notices = outcomes;
                }
                state.task_list_line_start = Some(state.lines.len());
                state.hide_lines_while_question = true;
            }
            state.open = open;
        }
        self.opened.notify_one();
        self.changed();
    }

    /// Resolves once a `read_*` call has parked a question since the last time this resolved.
    ///
    /// A key pump idling between questions awaits this alongside its key source, so a question
    /// that parks while no key is pending is still painted at once (eve attaches the question's
    /// key consumer and paints in the same call). A park that happens before anyone waits is
    /// remembered, so the pump never misses one that lands between its snapshot and its await.
    pub async fn question_opened(&self) {
        self.opened.notified().await;
    }

    /// Resolves the open select question. Returns `false`, leaving the question open, if none
    /// was pending.
    pub fn answer_select(&self, result: SetupSelectResult) -> bool {
        match self.take_open() {
            Open::Select { respond, .. } => {
                let _ = respond.send(result);
                true
            }
            other => {
                self.state.lock().open = other;
                false
            }
        }
    }

    /// Resolves the open editable-select question. Returns `false`, leaving the question open,
    /// if none was pending.
    pub fn answer_editable_select(&self, result: Option<SetupEditableSelectResult>) -> bool {
        match self.take_open() {
            Open::EditableSelect { respond, .. } => {
                let _ = respond.send(result);
                true
            }
            other => {
                self.state.lock().open = other;
                false
            }
        }
    }

    /// Resolves the open provider-picker question. Returns `false`, leaving the question open,
    /// if none was pending.
    pub fn answer_provider_picker(&self, result: Option<ProviderPickerChoice>) -> bool {
        match self.take_open() {
            Open::ProviderPicker { respond, .. } => {
                let _ = respond.send(result);
                true
            }
            other => {
                self.state.lock().open = other;
                false
            }
        }
    }

    /// Resolves the open model-picker question. Returns `false`, leaving the question open, if
    /// none was pending.
    pub fn answer_model_picker(&self, result: Option<ModelSettingsResult>) -> bool {
        match self.take_open() {
            Open::ModelPicker { respond, .. } => {
                let _ = respond.send(result);
                true
            }
            other => {
                self.state.lock().open = other;
                false
            }
        }
    }

    /// Resolves the open free-text question. Returns `false`, leaving the question open, if none
    /// was pending.
    pub fn answer_text(&self, result: Option<String>) -> bool {
        match self.take_open() {
            Open::Text { respond, .. } => {
                let _ = respond.send(result);
                true
            }
            other => {
                self.state.lock().open = other;
                false
            }
        }
    }

    /// Dismisses the open acknowledgement. Returns `false`, leaving it open, if none was
    /// pending.
    pub fn answer_acknowledge(&self) -> bool {
        match self.take_open() {
            Open::Acknowledge { respond, .. } => {
                let _ = respond.send(());
                true
            }
            other => {
                self.state.lock().open = other;
                false
            }
        }
    }

    /// Resolves the open action-menu choice. Returns `false`, leaving it open, if none was
    /// pending.
    pub fn answer_choice(&self, result: Option<String>) -> bool {
        match self.take_open() {
            Open::Choice { respond, .. } => {
                let _ = respond.send(result);
                true
            }
            other => {
                self.state.lock().open = other;
                false
            }
        }
    }

    /// Resolves the armed interrupt trap. Returns `false`, leaving it armed, if none was armed.
    pub fn answer_interrupt(&self, interrupt: SetupFlowInterrupt) -> bool {
        let pending = self.state.lock().interrupt.take();
        match pending {
            Some(pending) => {
                let _ = pending.respond.send(interrupt);
                true
            }
            None => false,
        }
    }
}

fn is_task_list(request: &SetupSelectRequest) -> bool {
    matches!(
        request,
        SetupSelectRequest::Single {
            layout: crate::setup_flow::SingleSelectLayout::TaskList,
            ..
        } | SetupSelectRequest::Search {
            task_list_layout: true,
            ..
        }
    )
}

fn request_base_mut(
    request: &mut SetupSelectRequest,
) -> &mut crate::setup_flow::SetupSelectRequestBase {
    match request {
        SetupSelectRequest::Single { base, .. }
        | SetupSelectRequest::Search { base, .. }
        | SetupSelectRequest::Multi { base, .. }
        | SetupSelectRequest::SearchableMulti { base, .. } => base,
    }
}

fn clean(text: &str) -> String {
    crate::terminal_text::strip_terminal_controls(&crate::terminal_text::strip_ansi(text))
}

impl SetupFlowRenderer for TuiPrompter {
    fn begin(&self, title: &str, indicator: SetupFlowIndicator) {
        {
            let mut state = self.state.lock();
            state.active = true;
            state.implicit = false;
            state.title = Some((clean(title), indicator));
            state.navigation = None;
            state.status = None;
            state.content = None;
            state.lines.clear();
            state.output.clear();
            state.preview = None;
            state.task_list_line_start = None;
            state.hide_lines_while_question = false;
        }
        self.changed();
    }

    fn set_navigation(&self, navigation: Option<PlannerNavigation>) {
        {
            let mut state = self.state.lock();
            if !state.active {
                return;
            }
            state.navigation = navigation;
        }
        self.changed();
    }

    /// eve's `#endSetupFlow`: closes the panel, optionally retaining its warning/error
    /// diagnostics, each with its pulled-in subprocess evidence as one dim block directly above.
    fn end(&self, preserve_diagnostics: bool) {
        let lines = {
            let mut state = self.state.lock();
            state.interrupt = None;
            if !state.active {
                return;
            }
            let lines = std::mem::take(&mut state.lines);
            state.active = false;
            state.implicit = false;
            state.title = None;
            state.navigation = None;
            state.status = None;
            state.content = None;
            state.output.clear();
            state.preview = None;
            state.task_list_line_start = None;
            state.hide_lines_while_question = false;
            lines
        };
        if preserve_diagnostics && let Some(sink) = self.sink() {
            let mut evidence: Vec<String> = Vec::new();
            for line in lines {
                if line.evidence {
                    evidence.push(line.text);
                    continue;
                }
                if matches!(line.tone, LineTone::Warning | LineTone::Error) {
                    if !evidence.is_empty() {
                        sink.commit(LineTone::Info, &evidence.join("\n"));
                    }
                    sink.commit(line.tone, &line.text);
                }
                // Evidence binds only to the diagnostic that settled it.
                evidence.clear();
            }
        }
        self.changed();
    }

    fn read_select<'a>(&'a self, request: SetupSelectRequest) -> FlowFuture<'a, SetupSelectResult> {
        Box::pin(async move {
            let (respond, answer) = oneshot::channel();
            self.park(Open::Select { request, respond });
            answer.await.unwrap_or(SetupSelectResult::Cancelled)
        })
    }

    fn read_editable_select<'a>(
        &'a self,
        message: String,
        options: Vec<SetupPanelOption>,
        initial_value: Option<String>,
        editable: SetupEditableField,
    ) -> FlowFuture<'a, Option<SetupEditableSelectResult>> {
        Box::pin(async move {
            let (respond, answer) = oneshot::channel();
            let pending = PendingEditableSelect {
                message,
                options,
                initial_value,
                editable,
            };
            self.park(Open::EditableSelect { pending, respond });
            answer.await.unwrap_or(None)
        })
    }

    fn read_provider_picker<'a>(
        &'a self,
        request: ProviderPickerRequest,
    ) -> FlowFuture<'a, Option<ProviderPickerChoice>> {
        Box::pin(async move {
            let (respond, answer) = oneshot::channel();
            self.park(Open::ProviderPicker { request, respond });
            answer.await.unwrap_or(None)
        })
    }

    fn read_model_picker<'a>(
        &'a self,
        request: ModelSettingsRequest,
    ) -> FlowFuture<'a, Option<ModelSettingsResult>> {
        Box::pin(async move {
            let (respond, answer) = oneshot::channel();
            self.park(Open::ModelPicker { request, respond });
            answer.await.unwrap_or(None)
        })
    }

    fn read_text<'a>(
        &'a self,
        message: String,
        placeholder: Option<String>,
        default_value: Option<String>,
        mask: bool,
        notices: Vec<SelectNotice>,
        validate: Option<crate::setup_flow::TextValidate>,
    ) -> FlowFuture<'a, Option<String>> {
        Box::pin(async move {
            let (respond, answer) = oneshot::channel();
            let pending = PendingText {
                message,
                placeholder,
                default_value,
                mask,
                notices,
                validate,
            };
            self.park(Open::Text { pending, respond });
            answer.await.unwrap_or(None)
        })
    }

    fn read_acknowledge<'a>(&'a self, message: String, lines: Vec<String>) -> FlowFuture<'a, ()> {
        Box::pin(async move {
            let (respond, answer) = oneshot::channel();
            let pending = PendingAcknowledge { message, lines };
            self.park(Open::Acknowledge { pending, respond });
            let _ = answer.await;
        })
    }

    fn read_choice<'a>(
        &'a self,
        options: ChannelSetupChoiceOptions,
    ) -> FlowFuture<'a, Option<String>> {
        Box::pin(async move {
            let (respond, answer) = oneshot::channel();
            self.park(Open::Choice { options, respond });
            answer.await.unwrap_or(None)
        })
    }

    fn set_status(&self, status: Option<SetupFlowStatus>) {
        let status = status.map(|status| match status {
            SetupFlowStatus::Working(text) => SetupFlowStatus::Working(clean(&text)),
            SetupFlowStatus::ExternalAction { text, emphasis } => SetupFlowStatus::ExternalAction {
                text: clean(&text),
                emphasis: clean(&emphasis),
            },
        });
        {
            let mut state = self.state.lock();
            if !state.active {
                // eve's flowless status: a bare spinner row, closed when the status clears.
                if status.is_none() {
                    return;
                }
                state.active = true;
                state.implicit = true;
                state.title = Some((String::new(), SetupFlowIndicator::Spinner));
            }
            if status.is_none() {
                state.preview = None;
                if state.implicit && matches!(state.open, Open::None) {
                    state.active = false;
                    state.implicit = false;
                    state.title = None;
                }
            }
            state.status = status;
        }
        self.changed();
    }

    /// eve's `#renderFlowLine`: a line settles the output preview, and a warning or error first
    /// pulls the buffered subprocess output in as its evidence. Outside a flow the line commits
    /// straight to the transcript.
    fn render_line(&self, text: &str, tone: LineTone) {
        let content = clean(text);
        if content.trim().is_empty() {
            return;
        }
        {
            let mut state = self.state.lock();
            if state.active {
                state.preview = None;
                let buffered = std::mem::take(&mut state.output);
                if matches!(tone, LineTone::Warning | LineTone::Error) {
                    for line in buffered {
                        state.lines.push(FlowPanelLine {
                            text: line,
                            tone: LineTone::Info,
                            evidence: true,
                        });
                    }
                }
                state.lines.push(FlowPanelLine {
                    text: content,
                    tone,
                    evidence: false,
                });
                drop(state);
                self.changed();
                return;
            }
        }
        if let Some(sink) = self.sink() {
            sink.commit(tone, &content);
        } else {
            self.state.lock().lines.push(FlowPanelLine {
                text: content,
                tone,
                evidence: false,
            });
        }
    }

    /// eve's `#replaceFlowContent`: a compact current-item summary replaces the progress lines.
    fn replace_content(&self, content: Option<SetupFlowContent>) {
        {
            let mut state = self.state.lock();
            if !state.active {
                return;
            }
            state.lines.clear();
            state.output.clear();
            state.preview = None;
            state.status = None;
            state.content = content.map(|content| SetupFlowContent {
                headline: clean(&content.headline),
                facts: content
                    .facts
                    .into_iter()
                    .map(|fact| crate::setup_flow::SelectMetadata {
                        label: clean(&fact.label),
                        value: clean(&fact.value),
                    })
                    .collect(),
            });
        }
        self.changed();
    }

    /// eve's `#renderFlowOutput`: the transient preview, buffered for a settling warning, never
    /// persisted on its own; outside a flow it falls back to a dim transcript line.
    fn render_output(&self, text: &str) {
        let content = clean(text);
        if content.trim().is_empty() {
            return;
        }
        let active = self.state.lock().active;
        if !active {
            self.render_line(&content, LineTone::Info);
            return;
        }
        {
            let mut state = self.state.lock();
            state.preview = Some(content.clone());
            state.output.push(content);
            if state.output.len() > FLOW_OUTPUT_BUFFER_CAP {
                state.output.remove(0);
            }
        }
        self.changed();
    }

    fn wait_for_interrupt(&self, interruptible: bool) -> FlowFuture<'_, SetupFlowInterrupt> {
        Box::pin(async move {
            let (respond, answer) = oneshot::channel();
            self.state.lock().interrupt = Some(PendingInterrupt {
                interruptible,
                respond,
            });
            // Dropping the future disposes the trap (eve's `interrupt.dispose()`).
            let _release = ReleaseTrap(&self.state);
            answer.await.unwrap_or(SetupFlowInterrupt::Escape)
        })
    }

    fn with_inherited_stdio<'a>(
        &'a self,
        task: Box<dyn FnOnce() -> FlowFuture<'a, ()> + Send + 'a>,
    ) -> FlowFuture<'a, ()> {
        Box::pin(async move {
            if let Some(sink) = self.sink() {
                sink.set_inherited(true);
            }
            task().await;
            if let Some(sink) = self.sink() {
                sink.set_inherited(false);
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::setup_flow::{SetupSelectRequestBase, SingleSelectLayout};
    use std::future::Future;

    fn select_request(message: &str) -> SetupSelectRequest {
        SetupSelectRequest::Single {
            base: SetupSelectRequestBase {
                message: message.to_string(),
                ..Default::default()
            },
            layout: SingleSelectLayout::Single,
            initial_value: None,
        }
    }

    #[tokio::test]
    async fn a_select_question_parks_until_answered() {
        let prompter = TuiPrompter::new();
        assert!(prompter.pending_select().is_none());

        let request = select_request("Pick one");
        let (result, ()) = tokio::join!(prompter.read_select(request.clone()), async {
            tokio::task::yield_now().await;
            assert_eq!(prompter.pending_select(), Some(request));
            assert!(prompter.answer_select(SetupSelectResult::Chosen(vec!["a".to_string()])));
        });

        assert_eq!(result, SetupSelectResult::Chosen(vec!["a".to_string()]));
        assert!(prompter.pending_select().is_none());
    }

    #[tokio::test]
    async fn answering_the_wrong_surface_leaves_the_question_open() {
        let prompter = TuiPrompter::new();
        let request = select_request("Pick one");
        let (result, ()) = tokio::join!(prompter.read_select(request.clone()), async {
            tokio::task::yield_now().await;
            assert!(!prompter.answer_text(Some("nope".to_string())));
            assert_eq!(prompter.pending_select(), Some(request));
            assert!(prompter.answer_select(SetupSelectResult::Cancelled));
        });
        assert_eq!(result, SetupSelectResult::Cancelled);
    }

    #[tokio::test]
    async fn a_dropped_question_leaves_no_stale_state_for_the_next_one() {
        let prompter = TuiPrompter::new();
        {
            // Start a read and drop it before it is answered.
            let read = prompter.read_select(select_request("Pick one"));
            tokio::pin!(read);
            std::future::poll_fn(|cx| {
                let _ = read.as_mut().poll(cx);
                std::task::Poll::Ready(())
            })
            .await;
        }
        // A fresh question replaces it cleanly.
        let request = select_request("Pick two");
        let (result, ()) = tokio::join!(prompter.read_select(request.clone()), async {
            tokio::task::yield_now().await;
            assert_eq!(prompter.pending_select(), Some(request));
            assert!(prompter.answer_select(SetupSelectResult::Chosen(vec!["b".to_string()])));
        });
        assert_eq!(result, SetupSelectResult::Chosen(vec!["b".to_string()]));
    }

    #[tokio::test]
    async fn begin_set_navigation_and_end_drive_the_flow_region() {
        let prompter = TuiPrompter::new();
        prompter.begin("Connect a channel", SetupFlowIndicator::Pulse);
        assert_eq!(
            prompter.title(),
            Some(("Connect a channel".to_string(), SetupFlowIndicator::Pulse))
        );

        let navigation = PlannerNavigation {
            active_step: 0,
            first_navigable_step: None,
            steps: vec![crate::setup_flow::PlannerStep::new("Channels")],
        };
        prompter.set_navigation(Some(navigation.clone()));
        assert_eq!(prompter.navigation(), Some(navigation));

        prompter.render_line("Looking for a project…", LineTone::Info);
        prompter.render_output("$ vercel link");
        prompter.end(true);
        assert_eq!(prompter.title(), None);
        assert_eq!(prompter.navigation(), None);
        // eve's `#endSetupFlow`: the panel's progress and output vanish with it; only
        // warning/error diagnostics are committed (to the attached sink).
        assert!(prompter.lines().is_empty());
        assert!(prompter.output().is_empty());

        prompter.begin("Again", SetupFlowIndicator::Spinner);
        prompter.end(false);
        assert!(prompter.lines().is_empty());
        assert!(prompter.output().is_empty());
    }

    #[tokio::test]
    async fn status_and_content_are_plain_state() {
        let prompter = TuiPrompter::new();
        assert_eq!(prompter.status(), None);
        prompter.set_status(Some(SetupFlowStatus::Working("Checking…".to_string())));
        assert_eq!(
            prompter.status(),
            Some(SetupFlowStatus::Working("Checking…".to_string()))
        );

        let content = SetupFlowContent {
            headline: "Vercel project".to_string(),
            facts: Vec::new(),
        };
        prompter.replace_content(Some(content.clone()));
        assert_eq!(prompter.content(), Some(content));
    }

    #[tokio::test]
    async fn an_editable_select_round_trips_through_its_own_answer() {
        let prompter = TuiPrompter::new();
        let editable = SetupEditableField {
            value: "new".to_string(),
            default_value: "weather-agent".to_string(),
            hint: "Name: new".to_string(),
        };
        let options = vec![SetupPanelOption::new("new", "Create a new project")];
        let (result, ()) = tokio::join!(
            prompter.read_editable_select(
                "Vercel project".to_string(),
                options.clone(),
                None,
                editable.clone(),
            ),
            async {
                tokio::task::yield_now().await;
                assert_eq!(
                    prompter.pending_editable_select(),
                    Some(PendingEditableSelect {
                        message: "Vercel project".to_string(),
                        options,
                        initial_value: None,
                        editable,
                    })
                );
                assert!(
                    prompter.answer_editable_select(Some(SetupEditableSelectResult::Edited {
                        value: "new".to_string(),
                        text: "custom-name".to_string(),
                    }))
                );
            }
        );
        assert_eq!(
            result,
            Some(SetupEditableSelectResult::Edited {
                value: "new".to_string(),
                text: "custom-name".to_string(),
            })
        );
    }

    #[tokio::test]
    async fn a_text_question_round_trips_through_its_own_answer() {
        let prompter = TuiPrompter::new();
        let (result, ()) = tokio::join!(
            prompter.read_text("API key".to_string(), None, None, true, Vec::new(), None),
            async {
                tokio::task::yield_now().await;
                assert_eq!(
                    prompter.pending_text(),
                    Some(PendingText {
                        message: "API key".to_string(),
                        placeholder: None,
                        default_value: None,
                        mask: true,
                        notices: Vec::new(),
                        validate: None,
                    })
                );
                assert!(prompter.answer_text(Some("secret".to_string())));
            }
        );
        assert_eq!(result, Some("secret".to_string()));
    }

    #[tokio::test]
    async fn a_cancelled_text_question_answers_none() {
        let prompter = TuiPrompter::new();
        let (result, ()) = tokio::join!(
            prompter.read_text("Name".to_string(), None, None, false, Vec::new(), None),
            async {
                tokio::task::yield_now().await;
                assert!(prompter.answer_text(None));
            }
        );
        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn an_acknowledgement_resolves_with_unit_once_answered() {
        let prompter = TuiPrompter::new();
        let (_, ()) = tokio::join!(
            prompter.read_acknowledge("Heads up".to_string(), vec!["one".to_string()]),
            async {
                tokio::task::yield_now().await;
                assert_eq!(
                    prompter.pending_acknowledge(),
                    Some(PendingAcknowledge {
                        message: "Heads up".to_string(),
                        lines: vec!["one".to_string()],
                    })
                );
                assert!(prompter.answer_acknowledge());
            }
        );
        assert!(prompter.pending_acknowledge().is_none());
    }

    #[tokio::test]
    async fn wait_for_interrupt_resolves_when_answered_and_clears_the_trap() {
        let prompter = TuiPrompter::new();
        let (interrupt, ()) = tokio::join!(prompter.wait_for_interrupt(true), async {
            tokio::task::yield_now().await;
            assert_eq!(prompter.pending_interrupt(), Some(true));
            assert!(prompter.answer_interrupt(SetupFlowInterrupt::CtrlC));
        });
        assert_eq!(interrupt, SetupFlowInterrupt::CtrlC);
        assert_eq!(prompter.pending_interrupt(), None);
    }

    #[tokio::test]
    async fn dropping_the_interrupt_future_releases_the_trap() {
        let prompter = TuiPrompter::new();
        {
            let wait = prompter.wait_for_interrupt(false);
            tokio::pin!(wait);
            std::future::poll_fn(|cx| {
                let _ = wait.as_mut().poll(cx);
                std::task::Poll::Ready(())
            })
            .await;
            assert_eq!(prompter.pending_interrupt(), Some(false));
        }
        // Answering after the waiter is gone is a harmless no-op send.
        let _ = prompter.answer_interrupt(SetupFlowInterrupt::Escape);
    }

    #[tokio::test]
    async fn a_provider_picker_round_trips_through_its_own_answer() {
        let prompter = TuiPrompter::new();
        let request = ProviderPickerRequest {
            message: "Pick a provider".to_string(),
            ..Default::default()
        };
        let choice = ProviderPickerChoice {
            provider: "anthropic".to_string(),
            api_key: None,
        };
        let (result, ()) = tokio::join!(prompter.read_provider_picker(request.clone()), async {
            tokio::task::yield_now().await;
            assert_eq!(prompter.pending_provider_picker(), Some(request));
            assert!(prompter.answer_provider_picker(Some(choice.clone())));
        });
        assert_eq!(result, Some(choice));
    }

    #[tokio::test]
    async fn a_model_picker_can_be_cancelled() {
        let prompter = TuiPrompter::new();
        let (result, ()) = tokio::join!(
            prompter.read_model_picker(ModelSettingsRequest::default()),
            async {
                tokio::task::yield_now().await;
                assert!(prompter.pending_model_picker().is_some());
                assert!(prompter.answer_model_picker(None));
            }
        );
        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn a_choice_menu_round_trips_through_its_own_answer() {
        let prompter = TuiPrompter::new();
        let options = ChannelSetupChoiceOptions {
            context: "Waiting for browser setup".to_string(),
            actions: Vec::new(),
        };
        let (result, ()) = tokio::join!(prompter.read_choice(options.clone()), async {
            tokio::task::yield_now().await;
            assert_eq!(prompter.pending_choice(), Some(options));
            assert!(prompter.answer_choice(Some("retry".to_string())));
        });
        assert_eq!(result, Some("retry".to_string()));
    }
}
