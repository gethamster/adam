//! The real `adam_tui::setup_bridge::SetupBridge`, backed by `adam-setup`'s wizard.
//!
//! Port of eve's `createTuiPrompter`/`tui-prompter.ts` (the `Prompter` adapter driving the setup
//! wizard's questions through the TUI's own repainting panel) plus the bridge half of
//! `cli/dev/tui/setup-commands.ts`'s `executeSetupCommand` (`/login`, `/add`, `/deploy`'s outcome
//! mapping) — the half that isn't already ported at `adam_tui::setup_commands`. That module's own
//! doc explains the split: the outer envelope (panel title, tone, effect wording) lives in
//! `adam-tui` against the coarse [`adam_tui::setup_bridge::SetupBridge`] seam; this module is the
//! seam's real implementation, owning the flow internals eve spreads across `#setup/flows/*`.
//!
//! ## Why this lives in `adam-cli`, not `adam-tui`
//!
//! `adam_tui::setup_bridge`'s module doc says the seam exists because "the dependency direction
//! would be wrong" for `adam-tui` to depend on `adam-setup` directly. `xtask check-deps` encodes
//! exactly that: `TUI_ALLOWED` (in `xtask/src/main.rs`) does not list `adam-setup`, so a direct
//! dependency would fail the gate. `adam-cli` already depends on both crates and exists precisely
//! to wire presentation (`adam-tui`) to the services that drive it (`adam-setup`), so the adapter
//! and this bridge both live here.
//!
//! ## The borrowed-renderer / owned-`Prompter` mismatch
//!
//! [`adam_tui::setup_flow::SetupFlowRenderer`] is threaded through
//! [`adam_tui::setup_bridge::SetupBridge`]'s methods as `&'a dyn SetupFlowRenderer` — borrowed for
//! exactly the call. `adam_setup::prompter::Prompter` (and the flow entry points built on it —
//! `DeployFlowOptions`, `RunIntegrationSetupOptions`, `SetupServices`) is carried as
//! `Arc<dyn Prompter>`, which defaults to `Arc<dyn Prompter + 'static>`, so the adapter cannot
//! simply hold the borrowed renderer.
//!
//! The adapter therefore owns no renderer at all. `TuiPrompter` holds only the sending half of
//! a channel of renderer calls (boxed closures over `&dyn SetupFlowRenderer`), which is `'static`.
//! `serve_prompter` runs inside the bridge call that owns the real borrow: it drives the
//! `adam-setup` flow future and, concurrently, executes each call the flow sends against the
//! borrowed renderer — interactive questions (`read_*`) as in-flight futures whose answers go
//! back over a oneshot, fire-and-forget effects (`render_line`, `replace_content`) inline and in
//! order. Once the flow returns, queued effects are flushed and serving stops; a prompter clone
//! that outlives the call (say, one a flow moved into a detached task) just sees its questions
//! come back cancelled and its effects dropped. Nothing extends a lifetime, so there is no
//! `unsafe` here.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use adam_model::model_auth::chatgpt::{
    codex_token_broker_over, install_default_codex_token_broker,
    installed_default_codex_token_broker,
};
use adam_oauth::vault::{TokenVault, VaultKey};
use adam_setup::cli::{ChannelSetupAwaitChoice, ChannelSetupChoice, ChannelSetupChoiceOptions};
use adam_setup::flows::chatgpt_auth::ChatGptBrokerAuth;
use adam_setup::flows::login::{LoginFlowInput, LoginFlowResult, run_login_flow};
use adam_setup::flows::model_login::{ModelLoginInput, ModelLoginResult, run_model_login};
use adam_setup::model_auth_store::vault_chatgpt_session_storage;
use adam_setup::prompter::{
    AcknowledgeOptions, EditableSelectOptions, EditableSelectResult, HintLayout,
    MultiSelectOptions, NoteTone, NoticeTone, PasswordOptions, PlannerDirection,
    PlannerNavigation as PrompterPlannerNavigation, PlannerNavigationRequest, PromptOption,
    Prompter, PrompterLog, RailSpinner, ReplaceContent, SelectCommon, SelectNotice,
    SetupSpinnerIntent, SingleSelectOptions, TextOptions,
};
use adam_setup::{SetupError, SetupResult, Signal, SystemClock};
use adam_tui::registry_result_message::{
    RegistryFact, RegistryInstalledItem, RegistrySessionResult,
};
use adam_tui::setup_bridge::{BridgeFuture, RegistryEntry, SetupBridge, SetupOutcome};
use adam_tui::setup_commands::{
    DeployFlowInput, DeployFlowOverride, DeployFlowResult, RegistryFlowInput, RegistryFlowOverride,
    RegistryFlowResult, SetupFlowError, SetupFuture, TuiSetupFlows,
};
use adam_tui::setup_flow::{
    ChannelSetupAction as FlowChannelSetupAction,
    ChannelSetupChoiceOptions as FlowChannelSetupChoiceOptions, FlowFuture, LineTone,
    NavigationDirection as FlowNavigationDirection, PlannerNavigation as FlowPlannerNavigation,
    SearchActionOption, SelectMetadata as FlowSelectMetadata, SelectNotice as FlowSelectNotice,
    SetupEditableField, SetupEditableSelectResult, SetupFlowContent, SetupFlowIndicator,
    SetupFlowRenderer, SetupFlowStatus, SetupSelectRequest, SetupSelectRequestBase,
    SetupSelectResult, SingleSelectLayout,
};
use adam_tui::setup_issues::{
    BootDetectionContext, SetupIssue, default_boot_detections, detect_setup_issues,
};
use adam_tui::setup_panel::SetupPanelOption;
use futures::StreamExt;
use tokio::sync::{mpsc, oneshot};

/// Environment variable carrying the OAuth vault's encryption secret; matches `adam`'s own
/// `OAUTH_SECRET_ENV` (`crates/adam/src/connections.rs`) so a deployed agent and its `adam dev`
/// wizard share one vault when they share `ADAM_OAUTH_SECRET`.
const OAUTH_SECRET_ENV: &str = "ADAM_OAUTH_SECRET";

// -------------------------------------------------------------------------------------------
// The `Asker`-adapter's `Prompter` half (eve's `createTuiPrompter`)
// -------------------------------------------------------------------------------------------

/// One unit of renderer work a [`TuiPrompter`] asks [`serve_prompter`] to run against the
/// borrowed renderer.
type RendererCall = Box<dyn for<'r> FnOnce(&'r dyn SetupFlowRenderer) -> FlowFuture<'r, ()> + Send>;

/// Pins a closure to [`RendererCall`]'s higher-ranked signature so the compiler infers it.
fn renderer_call<F>(call: F) -> RendererCall
where
    F: for<'r> FnOnce(&'r dyn SetupFlowRenderer) -> FlowFuture<'r, ()> + Send + 'static,
{
    Box::new(call)
}

enum PrompterCall {
    /// A fire-and-forget paint (`render_line`, `replace_content`, ...): run inline, in order,
    /// and flushed when the flow finishes.
    Effect(RendererCall),
    /// An interactive question whose answer travels back over a oneshot; runs concurrently with
    /// further calls.
    Request(RendererCall),
}

/// The `'static` half of the adapter: sends renderer calls to whichever [`serve_prompter`] is
/// driving the flow.
#[derive(Clone)]
struct PrompterChannel {
    calls: mpsc::UnboundedSender<PrompterCall>,
}

impl PrompterChannel {
    fn effect<F>(&self, paint: F)
    where
        F: FnOnce(&dyn SetupFlowRenderer) + Send + 'static,
    {
        // A send only fails once the serving bridge call has returned; the paint has nowhere to
        // go then, same as a line logged after eve's prompter was disposed.
        let _ = self
            .calls
            .send(PrompterCall::Effect(renderer_call(move |renderer| {
                paint(renderer);
                Box::pin(std::future::ready(()))
            })));
    }

    /// Runs `ask` against the renderer and awaits its answer; `None` when no bridge call is
    /// serving this prompter any more (the caller treats that as a cancellation).
    async fn request<T, F>(&self, ask: F) -> Option<T>
    where
        T: Send + 'static,
        F: for<'r> FnOnce(&'r dyn SetupFlowRenderer) -> FlowFuture<'r, T> + Send + 'static,
    {
        let (respond, answer) = oneshot::channel();
        let call = renderer_call(move |renderer| {
            Box::pin(async move {
                let value = ask(renderer).await;
                let _ = respond.send(value);
            })
        });
        self.calls.send(PrompterCall::Request(call)).ok()?;
        answer.await.ok()
    }
}

/// Drives `flow` to completion while serving every renderer call its [`TuiPrompter`] sends
/// through `calls` against the borrowed `renderer` (see the module doc).
async fn serve_prompter<T>(
    renderer: &dyn SetupFlowRenderer,
    mut calls: mpsc::UnboundedReceiver<PrompterCall>,
    flow: impl Future<Output = T>,
) -> T {
    let mut in_flight = futures::stream::FuturesUnordered::new();
    tokio::pin!(flow);
    loop {
        tokio::select! {
            biased;
            Some(call) = calls.recv() => match call {
                PrompterCall::Effect(paint) => paint(renderer).await,
                PrompterCall::Request(ask) => in_flight.push(ask(renderer)),
            },
            Some(()) = in_flight.next(), if !in_flight.is_empty() => {}
            value = &mut flow => {
                // Paints the flow queued on its way out still land; questions nobody awaits
                // any more are dropped unasked.
                while let Ok(call) = calls.try_recv() {
                    if let PrompterCall::Effect(paint) = call {
                        paint(renderer).await;
                    }
                }
                return value;
            }
        }
    }
}

/// Renders `adam-setup`'s questions through a live [`SetupFlowRenderer`] instead of stdio, by
/// way of a [`PrompterChannel`] that [`serve_prompter`] answers (see the module doc).
struct TuiPrompter {
    channel: PrompterChannel,
    log: TuiPrompterLog,
}

/// [`TuiPrompter::log`]'s target: the same channel, wrapped so unrelated log lines never need
/// to know about the parent struct.
struct TuiPrompterLog {
    channel: PrompterChannel,
}

impl TuiPrompterLog {
    fn line(&self, text: &str, tone: LineTone) {
        let text = text.to_string();
        self.channel
            .effect(move |renderer| renderer.render_line(&text, tone));
    }
}

impl PrompterLog for TuiPrompterLog {
    fn message(&self, text: &str) {
        self.line(text, LineTone::Info);
    }
    fn info(&self, text: &str) {
        self.line(text, LineTone::Info);
    }
    fn success(&self, text: &str) {
        self.line(text, LineTone::Success);
    }
    fn warning(&self, text: &str) {
        self.line(text, LineTone::Warning);
    }
    fn error(&self, text: &str) {
        self.line(text, LineTone::Error);
    }
    fn command_output(&self, text: &str) {
        // Subprocess output is a transient preview behind the spinner, not a narrative line.
        let text = text.to_string();
        self.channel
            .effect(move |renderer| renderer.render_output(&text));
    }

    /// eve's `section`: the title, then each entry indented two spaces, all as info lines.
    fn section(&self, title: &str, lines: &[String]) {
        self.line(title, LineTone::Info);
        for entry in lines {
            self.line(&format!("  {entry}"), LineTone::Info);
        }
    }

    /// eve's `spinner`: the footer's ephemeral status, cleared exactly once on stop.
    fn spinner(&self, message: &str, intent: SetupSpinnerIntent) -> Box<dyn RailSpinner> {
        let status = match intent {
            SetupSpinnerIntent::Progress => SetupFlowStatus::Working(message.to_string()),
            SetupSpinnerIntent::ExternalAction { emphasis } => SetupFlowStatus::ExternalAction {
                text: message.to_string(),
                emphasis,
            },
        };
        self.channel
            .effect(move |renderer| renderer.set_status(Some(status)));
        Box::new(TuiStatusSpinner {
            channel: self.channel.clone(),
            stopped: std::sync::atomic::AtomicBool::new(false),
        })
    }
}

/// [`TuiPrompterLog::spinner`]'s handle: stopping (or dropping) it clears the status once.
struct TuiStatusSpinner {
    channel: PrompterChannel,
    stopped: std::sync::atomic::AtomicBool,
}

impl RailSpinner for TuiStatusSpinner {
    fn stop(&self) {
        if self.stopped.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        self.channel.effect(|renderer| renderer.set_status(None));
    }
}

impl Drop for TuiStatusSpinner {
    fn drop(&mut self) {
        self.stop();
    }
}

impl TuiPrompter {
    /// A prompter plus the receiver [`serve_prompter`] answers it from.
    fn channel() -> (Arc<dyn Prompter>, mpsc::UnboundedReceiver<PrompterCall>) {
        let (prompter, receiver) = Self::concrete();
        (prompter, receiver)
    }

    fn concrete() -> (Arc<Self>, mpsc::UnboundedReceiver<PrompterCall>) {
        let (calls, receiver) = mpsc::unbounded_channel();
        let channel = PrompterChannel { calls };
        let prompter = Arc::new(Self {
            log: TuiPrompterLog {
                channel: channel.clone(),
            },
            channel,
        });
        (prompter, receiver)
    }

    /// eve's `awaitChoice`: a concurrent choice on the interaction surface (never the log). The
    /// status becomes the live flow indicator's text, the context and actions a separate menu;
    /// `close` dismisses the menu so the caller's own wait can win the race.
    #[allow(dead_code)] // The channel-setup flows are not yet driven through the TUI bridge.
    fn await_choice(&self) -> ChannelSetupAwaitChoice {
        let channel = self.channel.clone();
        Box::new(move |options: ChannelSetupChoiceOptions| {
            let (choice_tx, choice) = oneshot::channel();
            let (close_tx, close_rx) = oneshot::channel::<()>();
            let call = renderer_call(move |renderer| {
                Box::pin(async move {
                    renderer.set_status(Some(SetupFlowStatus::Working(options.status)));
                    let read = renderer.read_choice(FlowChannelSetupChoiceOptions {
                        context: options.context,
                        actions: options
                            .actions
                            .into_iter()
                            .map(|action| FlowChannelSetupAction {
                                value: action.value,
                                label: action.label,
                            })
                            .collect(),
                    });
                    let answer = tokio::select! {
                        answer = read => answer,
                        _ = close_rx => None,
                    };
                    let _ = choice_tx.send(answer);
                })
            });
            // Nobody serving the prompter any more: the dropped sender reads as a dismissal.
            let _ = channel.calls.send(PrompterCall::Request(call));
            ChannelSetupChoice {
                choice,
                close: Box::new(move || {
                    let _ = close_tx.send(());
                }),
            }
        })
    }
}

fn convert_accent(
    accent: adam_setup::prompter::OptionAccent,
) -> adam_tui::setup_panel::OptionAccent {
    match accent {
        adam_setup::prompter::OptionAccent::Warning => adam_tui::setup_panel::OptionAccent::Warning,
    }
}

fn convert_prompt_option(option: &PromptOption) -> SetupPanelOption {
    SetupPanelOption {
        value: option.value.clone(),
        label: option.label.clone(),
        keywords: option.keywords.clone(),
        trailing_action: option.trailing_action,
        hint: option.hint.clone(),
        focus_hint: option.focus_hint.clone(),
        description: option.description.clone(),
        accent: option.accent.map(convert_accent),
        disabled: option.disabled,
        disabled_reason: option.disabled_reason.clone(),
        disabled_reason_tone: option.disabled_reason_tone.map(convert_accent),
        completed: option.completed,
        locked: option.locked,
        locked_reason: option.locked_reason.clone(),
        featured: option.featured,
        checked: option.checked,
    }
}

fn convert_notice(notice: &SelectNotice) -> FlowSelectNotice {
    FlowSelectNotice {
        tone: match notice.tone {
            NoticeTone::Success => LineTone::Success,
            NoticeTone::Info => LineTone::Info,
            NoticeTone::Warning => LineTone::Warning,
            NoticeTone::Error => LineTone::Error,
        },
        text: notice.text.clone(),
    }
}

/// Maps the prompter's planner rail onto `setup_flow`'s identical shape (eve shares one type).
fn convert_navigation(navigation: &PrompterPlannerNavigation) -> FlowPlannerNavigation {
    FlowPlannerNavigation {
        active_step: navigation.active_step,
        first_navigable_step: navigation.first_navigable_step,
        steps: navigation
            .steps
            .iter()
            .map(|step| adam_tui::setup_flow::PlannerStep {
                label: step.label.clone(),
                count: step.count,
                complete: step.complete,
            })
            .collect(),
    }
}

fn base_from_common(common: &SelectCommon) -> SetupSelectRequestBase {
    SetupSelectRequestBase {
        message: common.message.clone(),
        description: common.description.clone(),
        metadata: common
            .metadata
            .iter()
            .map(|metadata| FlowSelectMetadata {
                label: metadata.label.clone(),
                value: metadata.value.clone(),
            })
            .collect(),
        options: common.options.iter().map(convert_prompt_option).collect(),
        notices: common.notices.iter().map(convert_notice).collect(),
        navigation: common.navigation.as_ref().map(convert_navigation),
    }
}

/// eve's `setupSelectRequest` for a single select. The public `inline` hint layout is the
/// panel's `task-list` presentation; a searchable question cannot stack its hints.
fn single_select_request(opts: &SingleSelectOptions) -> SetupResult<SetupSelectRequest> {
    let base = base_from_common(&opts.common);
    let hint_layout = opts.common.hint_layout;
    if opts.common.search && hint_layout == Some(HintLayout::Stacked) {
        return Err(SetupError::message(
            "Searchable setup questions do not support a stacked hint layout.",
        ));
    }
    Ok(if opts.common.search {
        SetupSelectRequest::Search {
            base,
            task_list_layout: hint_layout == Some(HintLayout::Inline),
            initial_value: opts.initial_value.clone(),
            placeholder: opts.common.placeholder.clone(),
            search_action: opts
                .search_action
                .as_ref()
                .map(|action| SearchActionOption {
                    // eve's search-action label/value are template strings with a literal `{query}`
                    // the renderer substitutes live; the prompter's version is a closure over the
                    // query instead, so this recovers the template by evaluating it against the
                    // literal placeholder text.
                    value: (action.value)("{query}"),
                    label: (action.label)("{query}"),
                    hint: None,
                    // `adam_setup::prompter::SearchAction` has no `load` capability yet; nothing
                    // in adam-setup constructs one, so there is nothing to forward.
                    load: None,
                }),
        }
    } else {
        SetupSelectRequest::Single {
            base,
            layout: match hint_layout {
                Some(HintLayout::Inline) => SingleSelectLayout::TaskList,
                Some(HintLayout::Stacked) => SingleSelectLayout::Stacked,
                None => SingleSelectLayout::Single,
            },
            initial_value: opts.initial_value.clone(),
        }
    })
}

/// eve's `setupSelectRequest` for a multi-select: a searchable checklist may stack its hints,
/// but no multi-select supports the inline (task-list) layout.
fn multi_select_request(opts: &MultiSelectOptions) -> SetupResult<SetupSelectRequest> {
    let base = base_from_common(&opts.common);
    let hint_layout = opts.common.hint_layout;
    Ok(if opts.common.search {
        if hint_layout == Some(HintLayout::Inline) {
            return Err(SetupError::message(
                "Multi-select setup questions do not support inline hint layout.",
            ));
        }
        SetupSelectRequest::SearchableMulti {
            base,
            stacked_layout: hint_layout == Some(HintLayout::Stacked),
            initial_values: opts.initial_values.clone(),
            placeholder: opts.common.placeholder.clone(),
            required: opts.common.required,
        }
    } else {
        SetupSelectRequest::Multi {
            base,
            initial_values: opts.initial_values.clone(),
            required: opts.common.required,
        }
    })
}

/// eve's `PlannerNavigationError` for a select the user navigated away from.
fn planner_navigation(direction: FlowNavigationDirection, values: Vec<String>) -> SetupError {
    SetupError::PlannerNavigation(PlannerNavigationRequest {
        direction: match direction {
            FlowNavigationDirection::Back => PlannerDirection::Back,
            FlowNavigationDirection::Forward => PlannerDirection::Forward,
        },
        values,
    })
}

#[async_trait::async_trait]
impl Prompter for TuiPrompter {
    async fn text(&self, opts: TextOptions) -> SetupResult<String> {
        let notices = opts.notices.iter().map(convert_notice).collect();
        let validate = opts.validate.clone();
        self.channel
            .request(move |renderer| {
                renderer.read_text(
                    opts.message,
                    opts.placeholder,
                    opts.default_value,
                    false,
                    notices,
                    validate,
                )
            })
            .await
            .flatten()
            .ok_or(SetupError::Cancelled)
    }

    async fn password(&self, opts: PasswordOptions) -> SetupResult<String> {
        self.channel
            .request(move |renderer| {
                renderer.read_text(opts.message, None, None, true, Vec::new(), None)
            })
            .await
            .flatten()
            .ok_or(SetupError::Cancelled)
    }

    async fn select(&self, opts: SingleSelectOptions) -> SetupResult<String> {
        let request = single_select_request(&opts)?;
        match self
            .channel
            .request(move |renderer| renderer.read_select(request))
            .await
        {
            Some(SetupSelectResult::Chosen(values)) => {
                let key = values
                    .into_iter()
                    .next()
                    .ok_or_else(|| SetupError::message("Single-select returned no option."))?;
                // eve's `searchActionQuery`: the virtual search row comes back as an encoded
                // query, which the question's own search action turns into its typed value.
                match (
                    adam_tui::setup_selection_input::search_action_query(&key),
                    opts.search_action.as_ref(),
                ) {
                    (Some(query), Some(action)) => Ok((action.value)(query)),
                    _ => Ok(key),
                }
            }
            Some(SetupSelectResult::Navigate { direction, values }) => {
                Err(planner_navigation(direction, values))
            }
            Some(SetupSelectResult::Cancelled) | None => Err(SetupError::Cancelled),
        }
    }

    async fn select_many(&self, opts: MultiSelectOptions) -> SetupResult<Vec<String>> {
        let request = multi_select_request(&opts)?;
        match self
            .channel
            .request(move |renderer| renderer.read_select(request))
            .await
        {
            Some(SetupSelectResult::Chosen(values)) => Ok(values),
            Some(SetupSelectResult::Navigate { direction, values }) => {
                Err(planner_navigation(direction, values))
            }
            Some(SetupSelectResult::Cancelled) | None => Err(SetupError::Cancelled),
        }
    }

    async fn select_editable(
        &self,
        opts: EditableSelectOptions,
    ) -> SetupResult<Option<EditableSelectResult>> {
        let options = opts
            .single
            .common
            .options
            .iter()
            .map(convert_prompt_option)
            .collect();
        // The panel splices the live value in at the marker (eve calls `formatHint(value)` per paint).
        let hint =
            (opts.format_hint)(&adam_tui::setup_flow_pump::EDITABLE_VALUE_MARKER.to_string());
        let editable = SetupEditableField {
            value: opts.editable_value.clone(),
            default_value: opts.editable_default.clone(),
            hint,
        };
        let message = opts.single.common.message.clone();
        let initial_value = opts.single.initial_value.clone();
        let result = self
            .channel
            .request(move |renderer| {
                renderer.read_editable_select(message, options, initial_value, editable)
            })
            .await
            .ok_or(SetupError::Cancelled)?;
        Ok(result.map(|result| match result {
            SetupEditableSelectResult::Selected { value } => {
                EditableSelectResult::Selected { value }
            }
            SetupEditableSelectResult::Edited { value, text } => {
                EditableSelectResult::Edited { value, text }
            }
        }))
    }

    async fn acknowledge(&self, opts: AcknowledgeOptions) -> SetupResult<()> {
        self.channel
            .request(move |renderer| renderer.read_acknowledge(opts.message, opts.lines))
            .await
            .ok_or(SetupError::Cancelled)
    }

    /// eve's `note`: the title (when non-empty) and the message as two toned lines.
    fn note(&self, message: &str, title: Option<&str>, tone: NoteTone) {
        let line_tone = match tone {
            NoteTone::Warning => LineTone::Warning,
            NoteTone::Success => LineTone::Success,
        };
        if let Some(title) = title.filter(|title| !title.is_empty()) {
            let title = title.to_string();
            self.channel
                .effect(move |renderer| renderer.render_line(&title, line_tone));
        }
        let message = message.to_string();
        self.channel
            .effect(move |renderer| renderer.render_line(&message, line_tone));
    }

    /// A no-op, as in eve: the command's elbow-connected outcome line is the opening of a TUI
    /// flow.
    fn intro(&self, _title: &str, _subtitle: Option<&str>) {}

    /// A no-op, as in eve: the command's outcome line closes a TUI flow.
    fn outro(&self, _message: &str) {}

    fn replace_content(&self, content: Option<ReplaceContent>) {
        let content = content.map(|content| SetupFlowContent {
            headline: content.headline,
            facts: content
                .facts
                .into_iter()
                .map(|fact| FlowSelectMetadata {
                    label: fact.label,
                    value: fact.value,
                })
                .collect(),
        });
        self.channel
            .effect(move |renderer| renderer.replace_content(content));
    }

    fn replaces_content(&self) -> bool {
        true
    }

    fn log(&self) -> &dyn PrompterLog {
        &self.log
    }
}

// -------------------------------------------------------------------------------------------
// The `SetupBridge` implementation
// -------------------------------------------------------------------------------------------

/// Pins a closure to [`RegistryFlowOverride`]'s higher-ranked signature.
fn registry_override<F>(flow: F) -> RegistryFlowOverride
where
    F: for<'a> Fn(
            RegistryFlowInput<'a>,
        ) -> SetupFuture<'a, Result<RegistryFlowResult, SetupFlowError>>
        + Send
        + Sync
        + 'static,
{
    Arc::new(flow)
}

/// Pins a closure to [`DeployFlowOverride`]'s higher-ranked signature.
fn deploy_override<F>(flow: F) -> DeployFlowOverride
where
    F: for<'a> Fn(DeployFlowInput<'a>) -> SetupFuture<'a, Result<DeployFlowResult, SetupFlowError>>
        + Send
        + Sync
        + 'static,
{
    Arc::new(flow)
}

/// The real `adam_tui::setup_bridge::SetupBridge`, backed by `adam-setup`'s ported flows.
pub struct AdamSetupTuiBridge {
    app_root: PathBuf,
}

impl AdamSetupTuiBridge {
    #[must_use]
    pub fn new(app_root: impl Into<PathBuf>) -> Self {
        Self {
            app_root: app_root.into(),
        }
    }

    /// Opens (or creates) the encrypted credential vault at `<app_root>/.adam/oauth.db`, matching
    /// `crates/adam/src/connections.rs`'s `open_oauth_store` (a deployed agent and this wizard
    /// share one vault when they share `ADAM_OAUTH_SECRET`).
    async fn open_vault(&self) -> anyhow::Result<TokenVault> {
        open_credential_vault(&self.app_root).await
    }
}

/// Opens (or creates) the encrypted credential vault at `<app_root>/.adam/oauth.db` — the one
/// `/login` writes the ChatGPT sign-in to and the `adam dev` model-auth broker reads it from.
pub(crate) async fn open_credential_vault(app_root: &Path) -> anyhow::Result<TokenVault> {
    let dir = app_root.join(".adam");
    tokio::fs::create_dir_all(&dir).await?;
    let db_path = dir.join("oauth.db");
    let pool = adam_oauth::open_database(&db_path.to_string_lossy())
        .await
        .map_err(|error| anyhow::anyhow!("cannot open the credential vault: {error}"))?;
    let secret = AdamSetupTuiBridge::resolve_oauth_secret(&dir)?;
    Ok(TokenVault::new(pool, VaultKey::derive(&secret)))
}

/// The process's ChatGPT token broker and its adam-owned store (eve `ensureChatGptAuth`'s
/// `getDefaultCodexTokenBroker()` / `getDefaultChatGptCredentialStore()`): the broker `adam dev`
/// installed, else one over this app's credential vault, installed for the rest of the process so
/// the sign-in and later model requests share it.
pub(crate) fn chatgpt_broker_auth(vault: Arc<TokenVault>) -> ChatGptBrokerAuth {
    let broker = installed_default_codex_token_broker().unwrap_or_else(|| {
        let broker = codex_token_broker_over(Arc::new(vault_chatgpt_session_storage(vault)));
        install_default_codex_token_broker(broker.clone());
        broker
    });
    ChatGptBrokerAuth {
        store: broker.credential_store(),
        broker,
    }
}

impl AdamSetupTuiBridge {
    fn resolve_oauth_secret(adam_dir: &Path) -> anyhow::Result<String> {
        if let Ok(secret) = std::env::var(OAUTH_SECRET_ENV) {
            let trimmed = secret.trim();
            if !trimmed.is_empty() {
                return Ok(trimmed.to_string());
            }
        }
        let path = adam_dir.join("oauth.secret");
        if let Ok(existing) = std::fs::read_to_string(&path) {
            let trimmed = existing.trim();
            if !trimmed.is_empty() {
                return Ok(trimmed.to_string());
            }
        }
        let generated = adam_oauth::pkce::random_token(32);
        std::fs::write(&path, &generated)?;
        Ok(generated)
    }

    /// `/login` (eve's `"login"` command): [`run_model_login`] with the connection picker —
    /// ChatGPT, Claude, an AI Gateway key, or an OpenAI / Anthropic key.
    async fn run_connection_login(&self, renderer: &dyn SetupFlowRenderer) -> SetupOutcome {
        let vault = match self.open_vault().await {
            Ok(vault) => Arc::new(vault),
            Err(error) => {
                return SetupOutcome::Failed {
                    message: error.to_string(),
                };
            }
        };
        let keyring = adam_setup::credentials::OsKeyring;
        let clock = SystemClock;
        let env = adam_setup::env::SystemEnv;
        let signal = Signal::none();
        let (prompter, calls) = TuiPrompter::channel();
        let home = adam_model::model_auth::ModelAuthEnv::process().home_dir();
        let input = ModelLoginInput {
            project_root: &self.app_root,
            prompter: prompter.as_ref(),
            automatic: false,
            signal: &signal,
            keyring: &keyring,
            vault: &vault,
            clock: &clock,
            env: &env,
            validate_gateway_key: None,
            home: home.as_deref(),
            chatgpt: Some(chatgpt_broker_auth(vault.clone())),
            list_direct_models: None,
        };
        match serve_prompter(renderer, calls, run_model_login(input)).await {
            Ok(ModelLoginResult::Ready { reload: true }) => SetupOutcome::Completed {
                summary: "Connected. Start chatting \u{b7} /add to extend your agent".to_string(),
                requires_restart: true,
            },
            Ok(ModelLoginResult::Ready { reload: false }) => SetupOutcome::NoChange {
                summary: "A model credential is already connected.".to_string(),
            },
            Ok(ModelLoginResult::Cancelled) | Err(SetupError::Cancelled) => SetupOutcome::Cancelled,
            Err(error) => SetupOutcome::Failed {
                message: error.to_string(),
            },
        }
    }

    /// Drives [`run_login_flow`] (eve `runModelLogin`'s adam equivalent — see the module doc on
    /// `crates/adam-setup/src/flows/login.rs`), used by both `/login` and `/model`'s credential
    /// refresh. `force` re-runs the sign-in even when a credential is already resolvable.
    async fn run_login(&self, renderer: &dyn SetupFlowRenderer, force: bool) -> SetupOutcome {
        let vault = match self.open_vault().await {
            Ok(vault) => Arc::new(vault),
            Err(error) => {
                return SetupOutcome::Failed {
                    message: error.to_string(),
                };
            }
        };
        let keyring = adam_setup::credentials::OsKeyring;
        let clock = SystemClock;
        let signal = Signal::none();
        let (prompter, calls) = TuiPrompter::channel();
        let home = adam_model::model_auth::ModelAuthEnv::process().home_dir();
        let input = LoginFlowInput {
            project_root: &self.app_root,
            keyring: &keyring,
            vault: &vault,
            clock: &clock,
            prompter: prompter.as_ref(),
            signal: &signal,
            force,
            allow_login: true,
            open: Arc::new(adam_setup::primitives::open_url::open_url),
            chatgpt: Some(chatgpt_broker_auth(vault.clone())),
            home: home.as_deref(),
        };
        match serve_prompter(renderer, calls, run_login_flow(input)).await {
            Ok(LoginFlowResult::Already) => SetupOutcome::NoChange {
                summary: "A model credential is already connected.".to_string(),
            },
            Ok(LoginFlowResult::LoggedIn) => SetupOutcome::Completed {
                summary: "Connected. Start chatting \u{b7} /add to extend your agent".to_string(),
                requires_restart: true,
            },
            Ok(LoginFlowResult::Cancelled) => SetupOutcome::Cancelled,
            Ok(LoginFlowResult::Failed) => SetupOutcome::Failed {
                message: "The sign-in did not leave a usable credential.".to_string(),
            },
            Ok(LoginFlowResult::Unavailable) => SetupOutcome::Failed {
                message: "Could not reach the identity provider.".to_string(),
            },
            Ok(LoginFlowResult::CliMissing) => SetupOutcome::Failed {
                message: "No credential store is reachable on this host.".to_string(),
            },
            Err(error) => SetupOutcome::Failed {
                message: error.to_string(),
            },
        }
    }

    /// Resolves `/add`'s query (eve's registry address, e.g. `channel/slack`, or a bare kind) to
    /// one integration kind, opening the search list when it is empty or ambiguous. `None` when
    /// the user backed out.
    async fn choose_integration(renderer: &dyn SetupFlowRenderer, query: &str) -> Option<String> {
        // A registry address names its item after the last `/`.
        let trimmed = query.trim().rsplit('/').next().unwrap_or_default().trim();
        let listed = adam_setup::api::integration_list();
        if trimmed.is_empty() {
            return Self::pick_integration(renderer, &listed).await;
        }
        if listed.iter().any(|entry| entry.kind == trimmed) {
            return Some(trimmed.to_string());
        }
        let needle = trimmed.to_lowercase();
        let matches: Vec<_> = listed
            .iter()
            .filter(|entry| {
                entry.kind.to_lowercase().contains(&needle)
                    || entry.label.to_lowercase().contains(&needle)
            })
            .collect();
        match matches.as_slice() {
            [only] => Some(only.kind.clone()),
            _ => Self::pick_integration(renderer, &listed).await,
        }
    }

    async fn run_add(&self, renderer: &dyn SetupFlowRenderer, query: &str) -> SetupOutcome {
        let Some(kind) = Self::choose_integration(renderer, query).await else {
            return SetupOutcome::Cancelled;
        };

        let (prompter, calls) = TuiPrompter::channel();
        let services = adam_setup::SetupServices::new(prompter);
        let request = adam_setup::api::IntegrationRequest::new(kind.clone(), &self.app_root);
        let added = serve_prompter(
            renderer,
            calls,
            adam_setup::api::integration_add(request, &services),
        )
        .await;
        match added {
            Ok(adam_setup::integrations::IntegrationSetupResult::Done(completion)) => {
                let mut summary = format!("Configured {kind}.");
                if let Some(fact) = completion.facts.first() {
                    summary = format!("Configured {kind} \u{2014} {} {}", fact.label, fact.value);
                }
                SetupOutcome::Completed {
                    summary,
                    requires_restart: completion.deployment_required,
                }
            }
            Ok(adam_setup::integrations::IntegrationSetupResult::Cancelled) => {
                SetupOutcome::Cancelled
            }
            Err(error) => SetupOutcome::Failed {
                message: error.to_string(),
            },
        }
    }

    async fn pick_integration(
        renderer: &dyn SetupFlowRenderer,
        listed: &[adam_setup::IntegrationSummary],
    ) -> Option<String> {
        let options = listed
            .iter()
            .map(|entry| {
                let mut option = SetupPanelOption::new(entry.kind.clone(), entry.label.clone());
                if let Some(hint) = &entry.hint {
                    option = option.with_hint(hint.clone());
                }
                option
            })
            .collect();
        let request = SetupSelectRequest::Search {
            base: SetupSelectRequestBase {
                message: "Add to your agent".to_string(),
                description: None,
                metadata: Vec::new(),
                options,
                notices: Vec::new(),
                navigation: None,
            },
            task_list_layout: false,
            initial_value: None,
            placeholder: Some("Search integrations".to_string()),
            search_action: None,
        };
        match renderer.read_select(request).await {
            SetupSelectResult::Chosen(mut values) if !values.is_empty() => Some(values.remove(0)),
            _ => None,
        }
    }

    async fn run_deploy(&self, renderer: &dyn SetupFlowRenderer) -> SetupOutcome {
        let (prompter, calls) = TuiPrompter::channel();
        let request = adam_setup::api::DeployRequest::new(&self.app_root).interactive(true);
        let services = adam_setup::SetupServices::new(prompter);
        let deployed =
            serve_prompter(renderer, calls, adam_setup::api::deploy(request, &services)).await;
        match deployed {
            Ok(adam_setup::api::DeployFlowResult::Deployed { production_url }) => {
                let summary = match production_url {
                    Some(url) => format!("Deployed \u{2014} {url}"),
                    None => "Deployed.".to_string(),
                };
                SetupOutcome::Completed {
                    summary,
                    requires_restart: false,
                }
            }
            Ok(adam_setup::api::DeployFlowResult::Cancelled) => SetupOutcome::Cancelled,
            Ok(adam_setup::api::DeployFlowResult::LocalModel) => SetupOutcome::Failed {
                message: "This agent is wired to a local model, which cannot be deployed.".to_string(),
            },
            Ok(adam_setup::api::DeployFlowResult::NeedsLink) => SetupOutcome::Failed {
                message:
                    "Not linked to a deploy target. Run `adam link` in an interactive terminal to link it."
                        .to_string(),
            },
            Ok(adam_setup::api::DeployFlowResult::ToolMissing { tool, command }) => SetupOutcome::Failed {
                message: format!("`{tool}` is required to deploy this target: install it (`{command}`)."),
            },
            Err(error) => SetupOutcome::Failed { message: error.to_string() },
        }
    }

    /// eve's `runRegistryFlow` over `adam-setup`'s integration setup: the structured result
    /// `/add` reports per item (facts included) instead of a one-line summary.
    async fn structured_registry_flow(
        app_root: PathBuf,
        input: RegistryFlowInput<'_>,
    ) -> Result<RegistryFlowResult, SetupFlowError> {
        let renderer = input.renderer;
        let address = input.initial_address.clone().unwrap_or_default();
        let Some(kind) = Self::choose_integration(renderer, &address).await else {
            return Ok(RegistryFlowResult::Cancelled);
        };
        let title = adam_setup::api::integration_list()
            .into_iter()
            .find(|entry| entry.kind == kind)
            .map_or_else(|| kind.clone(), |entry| entry.label);
        let (prompter, calls) = TuiPrompter::channel();
        let services = adam_setup::SetupServices::new(prompter);
        let request = adam_setup::api::IntegrationRequest::new(kind.clone(), &app_root);
        let added = serve_prompter(
            renderer,
            calls,
            adam_setup::api::integration_add(request, &services),
        )
        .await;
        match added {
            Ok(adam_setup::integrations::IntegrationSetupResult::Done(completion)) => {
                Ok(RegistryFlowResult::Done {
                    result: RegistrySessionResult {
                        items: vec![RegistryInstalledItem {
                            title,
                            facts: completion
                                .facts
                                .iter()
                                .map(|fact| RegistryFact {
                                    label: fact.label.clone(),
                                    value: fact.value.clone(),
                                })
                                .collect(),
                            output: Vec::new(),
                        }],
                        ..RegistrySessionResult::default()
                    },
                    deployed_production: false,
                })
            }
            Ok(adam_setup::integrations::IntegrationSetupResult::Cancelled) => {
                Ok(RegistryFlowResult::Cancelled)
            }
            Err(error) => Err(SetupFlowError::Failed(error.to_string())),
        }
    }

    /// eve's `runDeployFlow` over `adam-setup`'s deploy flow.
    async fn structured_deploy_flow(
        app_root: PathBuf,
        input: DeployFlowInput<'_>,
    ) -> Result<DeployFlowResult, SetupFlowError> {
        let (prompter, calls) = TuiPrompter::channel();
        let request = adam_setup::api::DeployRequest::new(&app_root).interactive(input.interactive);
        let services = adam_setup::SetupServices::new(prompter);
        let deployed = serve_prompter(
            input.renderer,
            calls,
            adam_setup::api::deploy(request, &services),
        )
        .await;
        match deployed {
            Ok(adam_setup::api::DeployFlowResult::Deployed { production_url }) => {
                Ok(DeployFlowResult::Deployed { production_url })
            }
            Ok(adam_setup::api::DeployFlowResult::Cancelled) => Ok(DeployFlowResult::Cancelled),
            Ok(adam_setup::api::DeployFlowResult::LocalModel) => Ok(DeployFlowResult::LocalModel),
            Ok(adam_setup::api::DeployFlowResult::NeedsLink) => Ok(DeployFlowResult::NeedsLink),
            Ok(adam_setup::api::DeployFlowResult::ToolMissing { tool, command }) => {
                Err(SetupFlowError::Failed(format!(
                    "`{tool}` is required to deploy this target: install it (`{command}`)."
                )))
            }
            Err(error) => Err(SetupFlowError::Failed(error.to_string())),
        }
    }

    fn is_installed(&self, kind: &str) -> bool {
        let Some(catalog_entry) = adam_catalog::get_integration_entry(kind) else {
            return false;
        };
        let dir = match catalog_entry.kind {
            adam_catalog::IntegrationKind::Channel => "channels",
            adam_catalog::IntegrationKind::Connection => "connections",
            adam_catalog::IntegrationKind::Instrumentation => "instrumentation",
            adam_catalog::IntegrationKind::Memory => "memory",
            adam_catalog::IntegrationKind::Extension => "extensions",
        };
        self.app_root
            .join("agent")
            .join(dir)
            .join(format!("{kind}.rs"))
            .exists()
    }
}

impl SetupBridge for AdamSetupTuiBridge {
    fn login<'a>(&'a self, renderer: &'a dyn SetupFlowRenderer) -> BridgeFuture<'a, SetupOutcome> {
        Box::pin(async move {
            renderer.begin("Connecting your model", SetupFlowIndicator::Pulse);
            let outcome = self.run_connection_login(renderer).await;
            renderer.end(outcome.is_failure());
            outcome
        })
    }

    fn add<'a>(
        &'a self,
        renderer: &'a dyn SetupFlowRenderer,
        query: &'a str,
    ) -> BridgeFuture<'a, SetupOutcome> {
        Box::pin(async move {
            renderer.begin("Add to your agent", SetupFlowIndicator::Pulse);
            let outcome = self.run_add(renderer, query).await;
            renderer.end(true);
            outcome
        })
    }

    fn deploy<'a>(&'a self, renderer: &'a dyn SetupFlowRenderer) -> BridgeFuture<'a, SetupOutcome> {
        Box::pin(async move {
            renderer.begin("Deploy your agent", SetupFlowIndicator::Spinner);
            let outcome = self.run_deploy(renderer).await;
            renderer.end(true);
            outcome
        })
    }

    fn run_wizard<'a>(
        &'a self,
        renderer: &'a dyn SetupFlowRenderer,
    ) -> BridgeFuture<'a, SetupOutcome> {
        Box::pin(async move {
            renderer.begin("Get your agent running", SetupFlowIndicator::Spinner);
            // eve's onboarding wizard's first, unconditional step is a model credential — every
            // later step (deploy target, channels) is unreachable without one. adam's wizard here
            // covers that first step; see this crate's report for what the fuller sequence
            // (deploy-target offer, `setup_issues` re-check) still needs.
            let outcome = self.run_login(renderer, false).await;
            renderer.end(outcome.is_failure());
            outcome
        })
    }

    fn refresh_credentials<'a>(
        &'a self,
        renderer: &'a dyn SetupFlowRenderer,
        _provider: &'a str,
    ) -> BridgeFuture<'a, SetupOutcome> {
        Box::pin(async move {
            renderer.begin("Connecting your model", SetupFlowIndicator::Pulse);
            // `adam-setup`'s login flow is not yet provider-scoped (it only ever resolves the one
            // model credential ladder), so `_provider` cannot narrow it further today.
            let outcome = self.run_login(renderer, true).await;
            renderer.end(outcome.is_failure());
            outcome
        })
    }

    fn setup_issues(&self) -> BridgeFuture<'_, Vec<SetupIssue>> {
        Box::pin(async move {
            let env = adam_tui::env::SystemEnv;
            let exists = |path: &Path| path.exists();
            let context = BootDetectionContext {
                app_root: self.app_root.clone(),
                env: &env,
                info: None,
                path_exists: &exists,
            };
            detect_setup_issues(&default_boot_detections(), &context).await
        })
    }

    /// The structured `/add` and `/deploy` flows (eve's `flows`), so the TUI reports per-item
    /// registry results and eve's deploy outcomes instead of this bridge's coarse summaries.
    fn setup_flows(&self) -> TuiSetupFlows {
        let registry_root = self.app_root.clone();
        let deploy_root = self.app_root.clone();
        TuiSetupFlows {
            run_registry_flow: Some(registry_override(move |input| {
                Box::pin(Self::structured_registry_flow(registry_root.clone(), input))
            })),
            run_deploy_flow: Some(deploy_override(move |input| {
                Box::pin(Self::structured_deploy_flow(deploy_root.clone(), input))
            })),
            run_install_vercel_cli_flow: None,
        }
    }

    fn registry_entries<'a>(&'a self, query: &'a str) -> BridgeFuture<'a, Vec<RegistryEntry>> {
        Box::pin(async move {
            let needle = query.trim().to_lowercase();
            adam_setup::api::integration_list()
                .into_iter()
                .filter(|entry| {
                    needle.is_empty()
                        || entry.kind.to_lowercase().contains(&needle)
                        || entry.label.to_lowercase().contains(&needle)
                })
                .map(|entry| RegistryEntry {
                    installed: self.is_installed(&entry.kind),
                    name: entry.kind,
                    description: entry.hint.unwrap_or(entry.label),
                    namespace: None,
                })
                .collect()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oauth_secret_is_generated_then_reused_then_env_overrides() {
        // One test, not two: `resolve_oauth_secret` reads the real process environment, which
        // every `#[test]` in this binary shares — running an env-var-setting case concurrently
        // with one that asserts the var is absent is a data race (and was, until this merge; see
        // the SetupBridge wiring report). Keeping every `ADAM_OAUTH_SECRET` mutation inside one
        // test's own sequential body is the simplest fix short of a workspace-wide `EnvReader`
        // seam for this crate.
        let dir = tempfile::tempdir().expect("tempdir");
        let adam_dir = dir.path().join(".adam");
        std::fs::create_dir_all(&adam_dir).expect("mkdir");

        let first = AdamSetupTuiBridge::resolve_oauth_secret(&adam_dir).expect("generated");
        assert!(!first.is_empty());
        let second = AdamSetupTuiBridge::resolve_oauth_secret(&adam_dir).expect("reused");
        assert_eq!(first, second);

        // SAFETY: test-only; no other test in this binary reads or writes `OAUTH_SECRET_ENV`,
        // and the mutation is reverted before this test returns.
        unsafe {
            std::env::set_var(OAUTH_SECRET_ENV, "from-env");
        }
        let overridden = AdamSetupTuiBridge::resolve_oauth_secret(&adam_dir).expect("secret");
        // SAFETY: see above.
        unsafe {
            std::env::remove_var(OAUTH_SECRET_ENV);
        }
        assert_eq!(overridden, "from-env");
    }

    #[test]
    fn is_installed_checks_the_scaffolded_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let bridge = AdamSetupTuiBridge::new(dir.path());
        assert!(!bridge.is_installed("slack"));
        let channels_dir = dir.path().join("agent").join("channels");
        std::fs::create_dir_all(&channels_dir).expect("mkdir");
        std::fs::write(channels_dir.join("slack.rs"), "// stub\n").expect("write");
        assert!(bridge.is_installed("slack"));
    }

    fn pick_one() -> SingleSelectOptions {
        SingleSelectOptions {
            common: SelectCommon {
                message: "Pick one".to_string(),
                options: vec![
                    PromptOption {
                        value: "a".to_string(),
                        label: "A".to_string(),
                        ..PromptOption::default()
                    },
                    PromptOption {
                        value: "b".to_string(),
                        label: "B".to_string(),
                        ..PromptOption::default()
                    },
                ],
                ..SelectCommon::default()
            },
            ..SingleSelectOptions::default()
        }
    }

    /// The owned, `'static` prompter reaches the borrowed renderer only through
    /// `serve_prompter`: a question the flow asks parks on the renderer and its answer comes
    /// back; once serving stops, a surviving prompter clone sees a cancellation rather than
    /// touching a renderer it no longer has any claim on.
    #[tokio::test]
    async fn the_channel_prompter_asks_through_the_borrowed_renderer_only_while_served() {
        let renderer = adam_tui::tui_prompter::TuiPrompter::new();
        let (prompter, calls) = TuiPrompter::channel();
        let asking = prompter.clone();
        let flow = async move {
            asking.log().info("starting");
            asking.select(pick_one()).await
        };
        let answer = async {
            for _ in 0..1000 {
                if renderer.pending_select().is_some() {
                    renderer.answer_select(SetupSelectResult::Chosen(vec!["b".to_string()]));
                    return true;
                }
                tokio::task::yield_now().await;
            }
            false
        };
        let (chosen, answered) = tokio::join!(serve_prompter(&renderer, calls, flow), answer);
        assert!(answered, "the question parked on the renderer");
        assert_eq!(chosen.expect("chosen"), "b");

        assert!(matches!(
            prompter.select(pick_one()).await,
            Err(SetupError::Cancelled)
        ));
        assert!(renderer.pending_select().is_none());
    }

    /// eve's `/login` opens the connection picker (`runModelLogin`, not automatic), offering
    /// every connection adam ports; cancelling it returns to chat.
    #[tokio::test]
    async fn login_opens_the_connection_picker() {
        let dir = tempfile::tempdir().expect("tempdir");
        let bridge = AdamSetupTuiBridge::new(dir.path());
        let renderer = adam_tui::tui_prompter::TuiPrompter::new();

        // The picker opens only after the credential vault is opened on blocking threads, so
        // wait on real time rather than a yield count: on a loaded runner 10k yields could
        // finish first, leaving `login` parked on an unanswered picker forever. The outer
        // timeout turns any such stall into a failure instead of a hung test binary.
        let answer = async {
            for _ in 0..3_000 {
                if let Some(request) = renderer.pending_select() {
                    renderer.answer_select(SetupSelectResult::Cancelled);
                    return Some(request);
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            None
        };
        let (outcome, request) = tokio::time::timeout(std::time::Duration::from_secs(60), async {
            tokio::join!(SetupBridge::login(&bridge, &renderer), answer)
        })
        .await
        .expect("/login settles once the picker is answered");

        let request = request.expect("the connection picker opened");
        let labels = format!("{request:?}");
        for label in [
            "ChatGPT Subscription",
            "Claude Subscription",
            "AI Gateway API Key",
            "OpenAI API Key",
            "Anthropic API Key",
        ] {
            assert!(labels.contains(label), "{label} missing from {labels}");
        }
        assert_eq!(outcome, SetupOutcome::Cancelled);
        assert!(renderer.title().is_none());
    }

    #[tokio::test]
    async fn registry_entries_filters_by_query_and_reports_installed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let channels_dir = dir.path().join("agent").join("channels");
        std::fs::create_dir_all(&channels_dir).expect("mkdir");
        std::fs::write(channels_dir.join("slack.rs"), "// stub\n").expect("write");
        let bridge = AdamSetupTuiBridge::new(dir.path());

        let all = SetupBridge::registry_entries(&bridge, "").await;
        assert!(all.iter().any(|entry| entry.name == "slack"));
        let slack = all
            .iter()
            .find(|entry| entry.name == "slack")
            .expect("slack entry");
        assert!(slack.installed);

        let filtered = SetupBridge::registry_entries(&bridge, "slack").await;
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].name, "slack");

        let none = SetupBridge::registry_entries(&bridge, "no-such-integration").await;
        assert!(none.is_empty());
    }

    #[tokio::test]
    async fn setup_issues_defer_model_diagnosis_without_runtime_info() {
        // eve's boot detections classify only `/info` evidence; the bridge has none, so it
        // reports nothing (eve: "defers model diagnosis while runtime info is unavailable").
        let dir = tempfile::tempdir().expect("tempdir");
        let bridge = AdamSetupTuiBridge::new(dir.path());
        let issues: Vec<SetupIssue> = SetupBridge::setup_issues(&bridge).await;
        assert!(issues.is_empty());
    }
}

/// 1:1 ports of eve's `cli/dev/tui/tui-prompter.test.ts`, driving the adapter against a
/// recording renderer through [`serve_prompter`].
#[cfg(test)]
mod eve_tui_prompter_tests;
