//! Port of eve's `cli/dev/tui/setup-commands.ts`: the `/login`, `/add`, `/model` and `/deploy`
//! command implementations that run inside the TUI's own bordered setup panel.
//!
//! ARCHITECTURE NOTE (read before comparing against eve's source): eve's `setup-commands.ts`
//! dispatches to a family of hand-written flow modules under `#setup/flows/*` — `runModelLogin`,
//! `runRegistryFlow`, `runDeployFlow`, `runInstallVercelCliFlow` — each of which drives subprocess
//! calls, the Vercel API, and multi-step provisioning state machines with their own granular
//! cancellation. None of that lives in adam-tui: `/login`, `/add` and `/deploy` instead go through
//! the single coarse [`crate::setup_bridge::SetupBridge`] seam (`login`, `add`, `deploy`), which
//! `adam-cli` implements and which owns exactly that internal complexity, handing back one
//! [`crate::setup_bridge::SetupOutcome`]. This module's job for those three commands is the outer
//! envelope eve's `runTuiSetupCommand`/`executeSetupCommand` build around the flow result — outcome
//! wording, `tone`, `effect`, `preserveFlowDiagnostics` — not the flow internals themselves.
//!
//! `/model`'s bare-command flow (eve's `runModelFlow`) has no bridge method — model catalog and
//! source edits are adam-tui's own concern per the porting brief — so it *is* fully reimplemented
//! here on top of `adam_source_change` (agent.rs edits) and the `model_picker`/`setup_flow` seams,
//! with the same interrupt-preserves-effect semantics eve's `runTuiSetupCommand` has. See
//! `default_model_flow` for the specific gaps this leaves (no authored reasoning/fast-mode
//! read-back, no provider sub-flow) and why each one is unavoidable without a
//! crate this workspace does not give `adam-tui`.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use adam_source_change::{
    AgentModelSetting, AgentModelSettingsPatch, ApplyModelSettingsResult, FieldPatch,
    StaticSourceChange,
};

use crate::model_picker::{
    ModelSettingsRequest, ModelSettingsResult, ReasoningEffort, ReasoningSetting,
};
use crate::prompt_commands::PromptCommandExtensionName;
use crate::registry_result_message::{
    RegistryCatalogItem, RegistryCommandOutcome, RegistrySessionResult, registry_command_outcome,
};
use crate::setup_bridge::{SetupBridge, SetupOutcome};
use crate::setup_flow::{
    ChannelSetupChoiceOptions, FlowFuture, LineTone, PlannerNavigation, SelectNotice,
    SetupEditableField, SetupEditableSelectResult, SetupFlowContent, SetupFlowIndicator,
    SetupFlowInterrupt, SetupFlowRenderer, SetupFlowStatus, SetupSelectRequest,
    SetupSelectRequestBase, SetupSelectResult, SingleSelectLayout,
};
use crate::setup_panel::SetupPanelOption;

/// A boxed future returned by this module's async seams.
pub type SetupFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// eve's `TuiSetupCommand`: the four commands routed through the setup panel.
pub type TuiSetupCommand = PromptCommandExtensionName;

/// Panel title and loading indicator per command (eve's `SETUP_FLOW_CONFIG`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SetupFlowConfigEntry {
    /// The panel's constant title as the flow moves past its opening question.
    pub title: &'static str,
    /// Which loading indicator the panel shows between questions.
    pub indicator: SetupFlowIndicator,
}

/// eve's `SETUP_FLOW_CONFIG`, in the order `/help` lists the commands.
pub const SETUP_FLOW_CONFIG: [(TuiSetupCommand, SetupFlowConfigEntry); 4] = [
    (
        TuiSetupCommand::Login,
        SetupFlowConfigEntry {
            title: "Connecting your model",
            indicator: SetupFlowIndicator::Pulse,
        },
    ),
    (
        TuiSetupCommand::Model,
        SetupFlowConfigEntry {
            title: "Configure the agent model",
            indicator: SetupFlowIndicator::Pulse,
        },
    ),
    (
        TuiSetupCommand::Add,
        SetupFlowConfigEntry {
            title: "Add to your agent",
            indicator: SetupFlowIndicator::Pulse,
        },
    ),
    (
        TuiSetupCommand::Deploy,
        SetupFlowConfigEntry {
            title: "Deploy to Vercel",
            indicator: SetupFlowIndicator::Spinner,
        },
    ),
];

/// Looks up one command's panel title and indicator.
#[must_use]
pub fn setup_flow_config(command: TuiSetupCommand) -> SetupFlowConfigEntry {
    SETUP_FLOW_CONFIG
        .iter()
        .find(|(name, _)| *name == command)
        .map(|(_, entry)| *entry)
        .expect("SETUP_FLOW_CONFIG covers every TuiSetupCommand")
}

/// Which onboarding screen an enclosing setup journey should present (eve's
/// `OnboardingScreenEvent["screen"]`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OnboardingScreen {
    /// Choosing how the agent reaches its model.
    ModelProvider,
    /// Choosing the model, speed and reasoning.
    ModelSettings,
    /// Choosing channels to add.
    RegistryChannels,
    /// Choosing integrations to add.
    RegistryIntegrations,
    /// Reviewing the batch before installing.
    RegistryReview,
    /// Installing the reviewed batch.
    RegistryInstall,
}

/// Presentation and navigation supplied by an enclosing setup journey (eve's
/// `OnboardingScreenEvent`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OnboardingScreenEvent {
    /// Which screen is now showing.
    pub screen: OnboardingScreen,
    /// How many registry items are selected, when `screen` is a registry screen.
    pub registry_selected_count: Option<usize>,
}

/// eve's `input.onOnboardingScreen`.
pub type OnOnboardingScreen = Arc<dyn Fn(OnboardingScreenEvent) + Send + Sync>;

/// eve's `input.withExclusiveTerminal`, narrowed to a unit-returning task — Rust has no ad hoc
/// `<T>` generic closure type to mirror eve's `<T>(task: () => Promise<T>) => Promise<T>` field
/// exactly, and every current caller (the registry flow's dependency install) only needs the
/// suspend/resume bracket around a task, not a value.
pub type WithExclusiveTerminal =
    Arc<dyn for<'f> Fn(SetupFuture<'f, ()>) -> SetupFuture<'f, ()> + Send + Sync>;

/// Cooperative cancellation (eve's `AbortSignal`): flows poll it or await it.
#[derive(Clone, Default)]
pub struct CancelFlag(Arc<CancelInner>);

#[derive(Default)]
struct CancelInner {
    cancelled: AtomicBool,
    notify: tokio::sync::Notify,
}

impl CancelFlag {
    /// A flag that starts clear.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Marks the flag cancelled.
    pub fn cancel(&self) {
        self.0.cancelled.store(true, Ordering::SeqCst);
        self.0.notify.notify_waiters();
    }

    /// Whether the flag has been cancelled.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.0.cancelled.load(Ordering::SeqCst)
    }

    /// Resolves once the flag is cancelled.
    pub async fn cancelled(&self) {
        loop {
            let notified = self.0.notify.notified();
            if self.is_cancelled() {
                return;
            }
            notified.await;
        }
    }
}

/// How the model was selected when `/model` was told to reach for a fixed access mode before
/// opening the picker (eve's `ProviderSelection`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProviderSelection {
    /// A ChatGPT subscription.
    Chatgpt,
    /// AI Gateway, billed through a linked Vercel project.
    AiGatewayProject,
    /// AI Gateway, billed through an API key.
    AiGatewayKey,
}

/// What `/model`'s bare-command flow produced (eve's `ModelFlowResult`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ModelFlowResult {
    /// The user backed out of the picker without completing a selection.
    Cancelled,
    /// The flow failed (eve's `runModelFlow` throwing).
    Failed(SetupFlowError),
    /// The flow ran to completion, successfully or not.
    Done {
        /// Whether authored source, auth, or Gateway selection committed.
        access_changed: bool,
        /// The last apply line, when the model was changed this session.
        model_message: Option<String>,
        /// The provider selected in a completed provider sub-flow.
        provider_selection: Option<ProviderSelection>,
    },
}

/// The inputs `/model`'s bare-command flow runs against (eve's `runModelFlow` parameters).
pub struct ModelFlowInput<'a> {
    /// Selected agent root whose authored model settings are edited.
    pub app_root: String,
    /// Project root for shared provider configuration.
    pub environment_root: String,
    /// The surface the flow asks its questions on.
    pub renderer: &'a dyn SetupFlowRenderer,
    /// Provider entry authorized by confirmed boot-time model-access evidence.
    pub initial_step_provider: bool,
    /// Presentation supplied by an enclosing setup journey.
    pub on_onboarding_screen: Option<OnOnboardingScreen>,
    /// Live ChatGPT identity shown only inside model configuration UI.
    pub chatgpt_account_label: Option<String>,
    /// Set once an enclosing interrupt starts unwinding the command.
    pub cancel: CancelFlag,
    /// Where the picker's model listing comes from (eve's `deps.selectModel.fetchModels`).
    pub fetch_models: crate::model_catalog::ModelCatalogFetch,
    /// Where a helper connection's model ids come from (eve's `availableHelperModels`).
    pub fetch_helper_models: crate::model_catalog::HelperModelFetch,
}

/// Test seam for `/model`'s bare-command flow (eve's injectable `deps.pickModelSettings`-style
/// override, generalized to the whole flow since this port's flow has no other moving part worth
/// injecting separately).
pub type ModelFlowOverride =
    Arc<dyn for<'a> Fn(ModelFlowInput<'a>) -> SetupFuture<'a, ModelFlowResult> + Send + Sync>;

/// The tone a settled command outcome carries (eve's `TuiSetupCommandResult["tone"]`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetupResultTone {
    /// The command completed and changed something.
    Success,
    /// The command failed.
    Error,
}

/// Post-command work the runner performs after a setup command settles (eve's
/// `VercelStatusEffect | ModelAccessChange`, narrowed to the two shapes `setup-commands.ts`
/// actually constructs).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SetupCommandEffect {
    /// Model access changed; the runner refreshes model routing and, if `reload`, rebuilds
    /// authored artifacts before doing so.
    ModelAccessChanged {
        /// Whether the dev server must restart to pick the change up.
        reload: bool,
        /// The model now in effect, when the command settled it directly.
        model: Option<ModelAccessModel>,
    },
    /// The agent was deployed to production.
    Deployed,
}

/// The agent-model fields a model-access change settled (eve's `ModelAccessChange.model`, a
/// partial `/eve/v1/info` model the runner merges over its cached inspection).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ModelAccessModel {
    /// The model id.
    pub id: Option<String>,
    /// The routing, in `/eve/v1/info`'s wire shape (`{ "kind": "gateway", "target": ... }`).
    pub routing: Option<serde_json::Value>,
    /// The endpoint, in `/eve/v1/info`'s wire shape (`{ "kind": "gateway", "connected": ... }`).
    pub endpoint: Option<serde_json::Value>,
}

/// What one `/login`, `/add`, `/model` or `/deploy` invocation leaves behind (eve's
/// `TuiSetupCommandResult`).
#[derive(Clone, Debug, PartialEq)]
pub struct TuiSetupCommandResult {
    /// Detail hung under the summary; empty when the summary says it all (eve's `message`).
    pub message: String,
    /// Replaces the echoed invocation once the command settles (eve's `summary`).
    pub summary: Option<String>,
    /// The user dismissed this setup step without completing it.
    pub cancelled: bool,
    /// Keep settled batch results instead of replacing them with an interrupt notice.
    pub partial: bool,
    /// Promotes an outcome to a top-level status.
    pub tone: Option<SetupResultTone>,
    /// Keep warning/error lines after the bordered panel closes.
    pub preserve_flow_diagnostics: bool,
    /// Status refresh required after the command settles.
    pub effect: Option<SetupCommandEffect>,
}

/// The inputs one `runTuiSetupCommand` call needs (eve's `TuiSetupCommandInput`).
pub struct TuiSetupCommandInput<'a> {
    /// Which command.
    pub command: TuiSetupCommand,
    /// Project root for setup that changes shared dependencies, links, or environment files.
    pub app_root: String,
    /// Selected agent root whose authored settings are changed by `/model`.
    pub agent_root: Option<String>,
    /// The surface the TUI's setup panel drives.
    pub renderer: &'a dyn SetupFlowRenderer,
    /// The seam `/login`, `/add` and `/deploy` run through.
    pub bridge: &'a dyn SetupBridge,
    /// Initial model-flow step authorized by the runner's boot evidence.
    pub initial_model_step: bool,
    /// Connection selected through `/login <connection>`.
    pub initial_login_connection: Option<crate::model_login_options::LoginConnection>,
    /// Registry address supplied by `/add <item>`, confirmed and installed directly.
    pub initial_registry_address: Option<String>,
    /// Presentation and navigation supplied by an enclosing setup journey.
    pub on_onboarding_screen: Option<OnOnboardingScreen>,
    /// Live ChatGPT identity shown only inside model configuration UI.
    pub chatgpt_account_label: Option<String>,
    /// Groups setup writes under one runtime update.
    pub with_exclusive_terminal: Option<WithExclusiveTerminal>,
    /// Test seam; defaults to `default_model_flow`.
    pub model_flow: Option<ModelFlowOverride>,
    /// The `/model` catalog source; `None` reads the live AI Gateway listing.
    pub model_catalog: Option<crate::model_catalog::ModelCatalogFetch>,
    /// Test seam for the structured `/add`, `/deploy` and Vercel CLI flows (eve's `flows`).
    pub flows: TuiSetupFlows,
}

/// eve's `cancelledSetupResult()`.
#[must_use]
fn cancelled_setup_result() -> TuiSetupCommandResult {
    TuiSetupCommandResult {
        message: String::new(),
        summary: None,
        cancelled: true,
        partial: false,
        tone: None,
        preserve_flow_diagnostics: false,
        effect: None,
    }
}

/// Runs one TUI setup command (`/login`, `/add`, `/model`, `/deploy`). Never "throws": every
/// outcome — done, cancelled, failed — folds into the returned result (eve's `runTuiSetupCommand`).
///
/// Ctrl-C or Esc on the working indicator (no question open) aborts the active flow, then keeps
/// command ownership until it has unwound; during `/add`, Esc cancels only the active registry
/// item and re-arms the trap.
pub async fn run_tui_setup_command(input: TuiSetupCommandInput<'_>) -> TuiSetupCommandResult {
    let signal = CancelFlag::new();
    let items = RunItem {
        active: Arc::default(),
        outer: signal.clone(),
    };
    // Arm the idle trap before a flow can synchronously open its first question.
    let mut interrupt = input.renderer.wait_for_interrupt(true);
    let execution = execute_setup_command(&input, signal.clone(), items.clone());
    futures::pin_mut!(execution);
    let settled = loop {
        match futures::future::select(execution.as_mut(), interrupt).await {
            futures::future::Either::Left((outcome, _)) => {
                break with_command_summary(&input, outcome);
            }
            futures::future::Either::Right((kind, _)) => {
                if input.command == TuiSetupCommand::Add
                    && kind == SetupFlowInterrupt::Escape
                    && items.cancel_active()
                {
                    interrupt = input.renderer.wait_for_interrupt(true);
                    continue;
                }
                signal.cancel();
                let outcome = execution.as_mut().await;
                let outcome = if outcome.partial {
                    outcome
                } else {
                    TuiSetupCommandResult {
                        effect: outcome.effect,
                        ..cancelled_setup_result()
                    }
                };
                break with_command_summary(&input, outcome);
            }
        }
    };
    // A flow that failed or was abandoned mid-wait must not leave the footer spinning.
    input.renderer.set_status(None);
    settled
}

/// eve's `fallbackSummaries`: the per-command summary a failed or cancelled outcome falls back
/// to when it didn't set its own — `(error, cancelled)`.
fn fallback_summaries(input: &TuiSetupCommandInput<'_>) -> Option<(String, String)> {
    match input.command {
        TuiSetupCommand::Add => {
            let address = input.initial_registry_address.as_ref()?;
            Some((
                format!("Couldn't add {address}"),
                format!("{address} not added"),
            ))
        }
        TuiSetupCommand::Login => Some((
            "Couldn't connect a model".to_string(),
            "Login cancelled".to_string(),
        )),
        TuiSetupCommand::Deploy => Some((
            "Couldn't deploy".to_string(),
            "Deploy cancelled".to_string(),
        )),
        TuiSetupCommand::Model => None,
    }
}

/// eve's `withCommandSummary`: failed and cancelled outcomes leave a summary in place of their
/// invocation too.
fn with_command_summary(
    input: &TuiSetupCommandInput<'_>,
    outcome: TuiSetupCommandResult,
) -> TuiSetupCommandResult {
    if outcome.summary.is_some() {
        return outcome;
    }
    let Some((error, cancelled)) = fallback_summaries(input) else {
        return outcome;
    };
    if outcome.tone == Some(SetupResultTone::Error) {
        return TuiSetupCommandResult {
            summary: Some(error),
            ..outcome
        };
    }
    if outcome.cancelled {
        return TuiSetupCommandResult {
            summary: Some(cancelled),
            ..outcome
        };
    }
    outcome
}

/// eve's `HumanActionRequiredError`: a step that needs the user to do something outside setup.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HumanActionRequired {
    /// The action kind, e.g. `vercel-login`, `vercel-forbidden`, `vercel-cli-missing`,
    /// `vercel-cli-upgrade`.
    pub kind: String,
    /// The command that performs it.
    pub command: String,
    /// Why it is needed.
    pub reason: String,
}

/// What a structured setup flow can fail with (the errors eve's `executeSetupCommand` catches).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SetupFlowError {
    /// eve's `WizardCancelledError`.
    Cancelled,
    /// eve's `HumanActionRequiredError`.
    HumanAction(HumanActionRequired),
    /// eve's `RegistryFlowFailedError`: a batch failed after some items already completed.
    RegistryFailed {
        /// What stopped the batch.
        cause: Box<SetupFlowError>,
        /// The items that settled before it stopped.
        completed: RegistrySessionResult,
    },
    /// Any other failure.
    Failed(String),
}

impl SetupFlowError {
    /// eve's `HumanActionRequiredError`'s own `Error.message`
    /// (`` `Human action required: \`${action.command}\` — ${action.reason}` ``), used verbatim
    /// by the generic catch-all when no routed fix applies.
    fn message(&self) -> String {
        match self {
            Self::Cancelled => "Setup cancelled.".to_string(),
            Self::HumanAction(action) => format!(
                "Human action required: `{}` — {}",
                action.command, action.reason
            ),
            Self::RegistryFailed { cause, .. } => cause.message(),
            Self::Failed(message) => message.clone(),
        }
    }
}

/// eve's `runRegistryFlow` result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RegistryFlowResult {
    /// The user backed out.
    Cancelled,
    /// The batch settled.
    Done {
        /// Per-item results.
        result: RegistrySessionResult,
        /// eve's `result.deployed === "production"`.
        deployed_production: bool,
    },
}

/// eve's `runItem`: scopes one registry item's installation so an Escape interrupt can cancel
/// that item alone.
#[derive(Clone, Default)]
pub struct RunItem {
    active: Arc<parking_lot::Mutex<Option<CancelFlag>>>,
    outer: CancelFlag,
}

impl RunItem {
    /// Starts one item; the returned signal fires when the item or the whole command is
    /// cancelled, and the item stops being cancellable on its own once the signal drops.
    #[must_use]
    pub fn begin(&self) -> ItemSignal {
        let item = CancelFlag::new();
        *self.active.lock() = Some(item.clone());
        ItemSignal {
            item,
            outer: self.outer.clone(),
            slot: self.active.clone(),
        }
    }

    fn cancel_active(&self) -> bool {
        match self.active.lock().as_ref() {
            Some(item) => {
                item.cancel();
                true
            }
            None => false,
        }
    }
}

/// One registry item's cancellation signal (eve's `AbortSignal.any([command, item])`).
pub struct ItemSignal {
    item: CancelFlag,
    outer: CancelFlag,
    slot: Arc<parking_lot::Mutex<Option<CancelFlag>>>,
}

impl ItemSignal {
    /// Whether the item or the whole command was cancelled.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.item.is_cancelled() || self.outer.is_cancelled()
    }

    /// Resolves once the item or the whole command is cancelled.
    pub async fn cancelled(&self) {
        let item = self.item.cancelled();
        let outer = self.outer.cancelled();
        futures::pin_mut!(item);
        futures::pin_mut!(outer);
        futures::future::select(item, outer).await;
    }
}

impl Drop for ItemSignal {
    fn drop(&mut self) {
        *self.slot.lock() = None;
    }
}

/// eve's `onItemStart`: invoked once per registry item as it installs.
pub type OnItemStart<'a> = &'a (dyn Fn(&RegistryCatalogItem, usize, usize) + Send + Sync);

/// The inputs `/add`'s registry flow runs against (eve's `runRegistryFlow` parameters).
pub struct RegistryFlowInput<'a> {
    /// Project root for shared setup.
    pub app_root: String,
    /// The selected agent the items install into.
    pub install_root: Option<String>,
    /// The surface the flow asks its questions on.
    pub renderer: &'a dyn SetupFlowRenderer,
    /// The whole command's cancellation.
    pub signal: CancelFlag,
    /// `/add <item>`'s address.
    pub initial_address: Option<String>,
    /// Transient per-item progress.
    pub on_item_start: OnItemStart<'a>,
    /// Scopes one item's installation.
    pub run_item: RunItem,
    /// Suspends the runtime for a dependency install; runs the task in place when `None` (eve's
    /// `withExclusiveTerminal?.(task) ?? task()`).
    pub with_exclusive_terminal: Option<WithExclusiveTerminal>,
}

/// eve's `runDeployFlow` result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeployFlowResult {
    /// The user backed out.
    Cancelled,
    /// The directory is not linked.
    NeedsLink,
    /// The agent uses a local-only model.
    LocalModel,
    /// Deployed.
    Deployed {
        /// The production URL, when known.
        production_url: Option<String>,
    },
}

/// The inputs `/deploy` runs against (eve's `runDeployFlow` parameters).
pub struct DeployFlowInput<'a> {
    /// Project root.
    pub app_root: String,
    /// The surface the flow asks its questions on.
    pub renderer: &'a dyn SetupFlowRenderer,
    /// Whether the flow may ask questions.
    pub interactive: bool,
    /// The command's cancellation.
    pub signal: CancelFlag,
}

/// eve's `runInstallVercelCliFlow` result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InstallVercelCliResult {
    /// Installed or upgraded.
    Installed,
    /// The native installer failed.
    Failed {
        /// Why.
        reason: Option<String>,
    },
    /// The user backed out.
    Cancelled,
    /// Nothing to do.
    Already,
}

/// The inputs the Vercel CLI installer runs against.
pub struct InstallVercelCliInput<'a> {
    /// Project root.
    pub app_root: String,
    /// The surface the flow asks its questions on.
    pub renderer: &'a dyn SetupFlowRenderer,
    /// The command's cancellation.
    pub signal: CancelFlag,
    /// Upgrade an existing install rather than install fresh.
    pub upgrade: bool,
}

/// eve's injectable `runRegistryFlow`.
pub type RegistryFlowOverride = Arc<
    dyn for<'a> Fn(
            RegistryFlowInput<'a>,
        ) -> SetupFuture<'a, Result<RegistryFlowResult, SetupFlowError>>
        + Send
        + Sync,
>;
/// eve's injectable `runDeployFlow`.
pub type DeployFlowOverride = Arc<
    dyn for<'a> Fn(DeployFlowInput<'a>) -> SetupFuture<'a, Result<DeployFlowResult, SetupFlowError>>
        + Send
        + Sync,
>;
/// eve's injectable `runInstallVercelCliFlow`.
pub type InstallVercelCliOverride = Arc<
    dyn for<'a> Fn(
            InstallVercelCliInput<'a>,
        ) -> SetupFuture<'a, Result<InstallVercelCliResult, SetupFlowError>>
        + Send
        + Sync,
>;

/// eve's `TuiSetupFlows` test seam for the structured flows. A flow left `None` runs through
/// [`SetupBridge`] instead, whose coarse [`SetupOutcome`] is mapped the same way.
#[derive(Clone, Default)]
pub struct TuiSetupFlows {
    /// `/add`'s registry flow.
    pub run_registry_flow: Option<RegistryFlowOverride>,
    /// `/deploy`'s flow.
    pub run_deploy_flow: Option<DeployFlowOverride>,
    /// The Vercel CLI installer the old-CLI recovery runs.
    pub run_install_vercel_cli_flow: Option<InstallVercelCliOverride>,
}

/// eve's `registryItemProgress(renderer)`.
/// eve's `muteableRenderer`'s warning collection: `/add`'s registry flow reports a per-item
/// warning through `renderer.renderLine(text, "warning")`; the command adapter collects those
/// lines so they can be appended as "⚠ {note}" rows on the settled outcome, while every call
/// still reaches the real renderer unchanged.
struct WarningCollectingRenderer<'a> {
    inner: &'a dyn SetupFlowRenderer,
    warnings: Arc<parking_lot::Mutex<Vec<String>>>,
}

impl SetupFlowRenderer for WarningCollectingRenderer<'_> {
    fn begin(&self, title: &str, indicator: SetupFlowIndicator) {
        self.inner.begin(title, indicator);
    }
    fn set_navigation(&self, navigation: Option<PlannerNavigation>) {
        self.inner.set_navigation(navigation);
    }
    fn end(&self, preserve_diagnostics: bool) {
        self.inner.end(preserve_diagnostics);
    }
    fn read_select<'a>(&'a self, request: SetupSelectRequest) -> FlowFuture<'a, SetupSelectResult> {
        self.inner.read_select(request)
    }
    fn read_editable_select<'a>(
        &'a self,
        message: String,
        options: Vec<SetupPanelOption>,
        initial_value: Option<String>,
        editable: SetupEditableField,
    ) -> FlowFuture<'a, Option<SetupEditableSelectResult>> {
        self.inner
            .read_editable_select(message, options, initial_value, editable)
    }
    fn read_provider_picker<'a>(
        &'a self,
        request: crate::provider_picker::ProviderPickerRequest,
    ) -> FlowFuture<'a, Option<crate::provider_picker::ProviderPickerChoice>> {
        self.inner.read_provider_picker(request)
    }
    fn read_model_picker<'a>(
        &'a self,
        request: crate::model_picker::ModelSettingsRequest,
    ) -> FlowFuture<'a, Option<crate::model_picker::ModelSettingsResult>> {
        self.inner.read_model_picker(request)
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
        self.inner
            .read_text(message, placeholder, default_value, mask, notices, validate)
    }
    fn read_acknowledge<'a>(&'a self, message: String, lines: Vec<String>) -> FlowFuture<'a, ()> {
        self.inner.read_acknowledge(message, lines)
    }
    fn read_choice<'a>(
        &'a self,
        options: ChannelSetupChoiceOptions,
    ) -> FlowFuture<'a, Option<String>> {
        self.inner.read_choice(options)
    }
    fn set_status(&self, status: Option<SetupFlowStatus>) {
        self.inner.set_status(status);
    }
    fn render_line(&self, text: &str, tone: LineTone) {
        if tone == LineTone::Warning {
            self.warnings.lock().push(text.to_string());
        }
        self.inner.render_line(text, tone);
    }
    fn replace_content(&self, content: Option<SetupFlowContent>) {
        self.inner.replace_content(content);
    }
    fn render_output(&self, text: &str) {
        self.inner.render_output(text);
    }
    fn wait_for_interrupt(&self, interruptible: bool) -> FlowFuture<'_, SetupFlowInterrupt> {
        self.inner.wait_for_interrupt(interruptible)
    }
}

fn registry_item_progress_for(
    renderer: &dyn SetupFlowRenderer,
) -> impl Fn(&RegistryCatalogItem, usize, usize) + Send + Sync + '_ {
    move |item, index, total| {
        renderer.set_navigation(None);
        renderer.replace_content(None);
        let label = item.title.as_deref().unwrap_or(item.name.as_str());
        renderer.set_status(Some(SetupFlowStatus::Working(format!(
            "Adding {label} · {} of {total}",
            index + 1
        ))));
    }
}

fn outcome(
    message: String,
    tone: Option<SetupResultTone>,
    preserve: bool,
) -> TuiSetupCommandResult {
    TuiSetupCommandResult {
        message,
        summary: None,
        cancelled: false,
        partial: false,
        tone,
        preserve_flow_diagnostics: preserve,
        effect: None,
    }
}

/// eve's `case "add"`'s `registryResult`: the structured registry result folded into a command
/// outcome. `notes` are the flow warnings collected by [`WarningCollectingRenderer`].
fn registry_outcome(result: RegistryFlowResult, notes: &[String]) -> TuiSetupCommandResult {
    let RegistryFlowResult::Done {
        result,
        deployed_production,
    } = result
    else {
        return cancelled_setup_result();
    };
    if result.outcomes.is_empty() {
        return cancelled_setup_result();
    }
    let stopped_early = result.cancelled == Some(true);
    let RegistryCommandOutcome {
        failed,
        summary,
        message,
    } = registry_command_outcome(&result, notes);
    let cancelled = stopped_early
        || result.outcomes.iter().any(|item| {
            matches!(
                item,
                crate::registry_result_message::RegistryOutcome::Cancelled { .. }
            )
        });
    TuiSetupCommandResult {
        message,
        summary: Some(summary),
        cancelled: !failed && cancelled,
        partial: stopped_early,
        tone: if failed {
            Some(SetupResultTone::Error)
        } else {
            None
        },
        preserve_flow_diagnostics: false,
        effect: if deployed_production {
            Some(SetupCommandEffect::Deployed)
        } else {
            None
        },
    }
}

/// eve's `case "deploy"` over a structured deploy result.
fn deploy_outcome(result: DeployFlowResult) -> TuiSetupCommandResult {
    match result {
        DeployFlowResult::Cancelled => cancelled_setup_result(),
        DeployFlowResult::NeedsLink => outcome(
            "Not linked to a Vercel project. Run eve deploy in an interactive terminal to link it."
                .to_string(),
            Some(SetupResultTone::Error),
            true,
        ),
        DeployFlowResult::LocalModel => outcome(
            "ChatGPT subscription models are local-only. Switch to an AI Gateway or server-authenticated model before deploying.".to_string(),
            Some(SetupResultTone::Error),
            true,
        ),
        DeployFlowResult::Deployed { production_url } => TuiSetupCommandResult {
            summary: Some(production_url.map_or_else(
                || "Deployed".to_string(),
                |url| format!("Deployed to {url}"),
            )),
            effect: Some(SetupCommandEffect::Deployed),
            ..outcome(String::new(), None, true)
        },
    }
}

/// eve's `withRegistryResults`: a failed batch keeps its completed items above the fix.
fn with_registry_results(
    settled: TuiSetupCommandResult,
    error: &SetupFlowError,
) -> TuiSetupCommandResult {
    let SetupFlowError::RegistryFailed { completed, .. } = error else {
        return settled;
    };
    let RegistryCommandOutcome {
        summary: completed_summary,
        message: completed_message,
        ..
    } = registry_command_outcome(completed, &[]);
    let message = [completed_message.as_str(), settled.message.as_str()]
        .into_iter()
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join("\n");
    TuiSetupCommandResult {
        message,
        summary: Some(completed_summary),
        partial: true,
        tone: Some(SetupResultTone::Error),
        preserve_flow_diagnostics: false,
        ..settled
    }
}

/// eve's `errorMessage`: one compact line, at most 240 characters.
fn compact_error_message(message: &str) -> String {
    let compact = message.split_whitespace().collect::<Vec<_>>().join(" ");
    if compact.chars().count() <= 240 {
        compact
    } else {
        format!("{}…", compact.chars().take(239).collect::<String>())
    }
}

/// eve's `vercelCliUpgradeFailureMessage`.
fn vercel_cli_upgrade_failure_message(command: &str, reason: Option<&str>) -> String {
    let detail = match reason {
        Some(reason) if !reason.is_empty() => format!(" ({reason})"),
        _ => String::new(),
    };
    format!(
        "Couldn't upgrade the Vercel CLI{detail} — run `vercel upgrade`, then retry /{command}."
    )
}

/// eve's `vercelActionMessage`.
fn vercel_action_message(kind: &str, command: &str) -> Option<String> {
    Some(match kind {
        "vercel-login" => format!(
            "You're not logged in to Vercel — run /deploy to connect your Vercel account, then retry /{command}."
        ),
        "vercel-forbidden" => format!(
            "Vercel denied access to that team — check your team access and SSO, then retry /{command}."
        ),
        "vercel-cli-missing" => {
            format!(
                "The Vercel CLI isn't installed — run /deploy to install it, then retry /{command}."
            )
        }
        "vercel-cli-upgrade" => {
            format!("The Vercel CLI needs an update — run `vercel upgrade`, then retry /{command}.")
        }
        _ => return None,
    })
}

/// eve's `vercelCliUpgradeOutcome`: offers the in-place upgrade for an unsupported Vercel CLI.
async fn vercel_cli_upgrade_outcome(
    action: &HumanActionRequired,
    command: &str,
    input: &TuiSetupCommandInput<'_>,
    signal: &CancelFlag,
) -> Option<TuiSetupCommandResult> {
    if action.kind != "vercel-cli-upgrade" {
        return None;
    }
    let mut upgrade = SetupPanelOption::new("upgrade", "Upgrade Vercel CLI");
    upgrade.description = Some("Run the Vercel CLI's native upgrader".to_string());
    let choice = input
        .renderer
        .read_select(SetupSelectRequest::Single {
            base: SetupSelectRequestBase {
                message: "Your Vercel CLI needs an update to list your teams. Upgrade now?"
                    .to_string(),
                options: vec![upgrade, SetupPanelOption::new("later", "Not now")],
                ..SetupSelectRequestBase::default()
            },
            layout: SingleSelectLayout::Single,
            initial_value: Some("upgrade".to_string()),
        })
        .await;
    let upgrade_chosen = matches!(&choice, SetupSelectResult::Chosen(values) if values.first().map(String::as_str) == Some("upgrade"));
    if !upgrade_chosen {
        return Some(outcome(
            format!(
                "The Vercel CLI needs an update — run `vercel upgrade`, then retry /{command}."
            ),
            Some(SetupResultTone::Error),
            true,
        ));
    }
    let Some(install) = &input.flows.run_install_vercel_cli_flow else {
        return Some(outcome(
            vercel_cli_upgrade_failure_message(command, None),
            Some(SetupResultTone::Error),
            true,
        ));
    };
    let result = install(InstallVercelCliInput {
        app_root: input.app_root.clone(),
        renderer: input.renderer,
        signal: signal.clone(),
        upgrade: true,
    })
    .await;
    let error = Some(SetupResultTone::Error);
    Some(match result {
        Err(error_value) => outcome(
            vercel_cli_upgrade_failure_message(
                command,
                Some(&compact_error_message(&error_value.message())),
            ),
            error,
            true,
        ),
        Ok(InstallVercelCliResult::Installed) => outcome(
            format!("Upgraded the Vercel CLI. Retry /{command}."),
            error,
            false,
        ),
        Ok(InstallVercelCliResult::Failed { reason }) => outcome(
            vercel_cli_upgrade_failure_message(command, reason.as_deref()),
            error,
            true,
        ),
        Ok(InstallVercelCliResult::Cancelled) => outcome(
            format!("Vercel CLI upgrade cancelled — run `vercel upgrade`, then retry /{command}."),
            error,
            true,
        ),
        Ok(InstallVercelCliResult::Already) => outcome(
            format!("The Vercel CLI is already up to date. Retry /{command}."),
            error,
            false,
        ),
    })
}

/// eve's `catch` arm of `executeSetupCommand`.
async fn setup_error_outcome(
    error: SetupFlowError,
    input: &TuiSetupCommandInput<'_>,
    signal: &CancelFlag,
) -> TuiSetupCommandResult {
    let command = input.command.as_str();
    if error == SetupFlowError::Cancelled {
        return cancelled_setup_result();
    }
    let actionable = match &error {
        SetupFlowError::RegistryFailed { cause, .. } => cause.as_ref(),
        other => other,
    };
    if let SetupFlowError::HumanAction(action) = actionable {
        if let Some(upgrade) = vercel_cli_upgrade_outcome(action, command, input, signal).await {
            return with_registry_results(upgrade, &error);
        }
        if let Some(message) = vercel_action_message(&action.kind, command) {
            return with_registry_results(
                outcome(message, Some(SetupResultTone::Error), true),
                &error,
            );
        }
    }
    if matches!(error, SetupFlowError::RegistryFailed { .. }) {
        return with_registry_results(
            outcome(error.message(), Some(SetupResultTone::Error), false),
            &error,
        );
    }
    outcome(
        error.message(),
        Some(SetupResultTone::Error),
        command != "add",
    )
}

/// eve's `executeSetupCommand`: the per-command dispatch; every outcome folds into a result.
async fn execute_setup_command(
    input: &TuiSetupCommandInput<'_>,
    signal: CancelFlag,
    run_item: RunItem,
) -> TuiSetupCommandResult {
    let flow_result: Result<TuiSetupCommandResult, SetupFlowError> = match input.command {
        TuiSetupCommand::Login => Ok(from_login_outcome(
            input.bridge.login(input.renderer).await,
            input.initial_login_connection,
            input.initial_model_step,
        )),
        TuiSetupCommand::Model => match run_model_flow(input, signal.clone()).await {
            ModelFlowResult::Failed(error) => Err(error),
            result => Ok(model_flow_result_to_setup_result(result)),
        },
        TuiSetupCommand::Add => match &input.flows.run_registry_flow {
            Some(run) => {
                let warnings: Arc<parking_lot::Mutex<Vec<String>>> = Arc::default();
                let tapped_renderer = WarningCollectingRenderer {
                    inner: input.renderer,
                    warnings: warnings.clone(),
                };
                let progress = registry_item_progress_for(&tapped_renderer);
                let flow_result = run(RegistryFlowInput {
                    app_root: input.app_root.clone(),
                    install_root: input.agent_root.clone(),
                    renderer: &tapped_renderer,
                    signal: signal.clone(),
                    initial_address: input.initial_registry_address.clone(),
                    on_item_start: &progress,
                    run_item,
                    with_exclusive_terminal: input.with_exclusive_terminal.clone(),
                })
                .await;
                let notes = warnings.lock().clone();
                flow_result.map(|result| registry_outcome(result, &notes))
            }
            None => {
                let query = input.initial_registry_address.clone().unwrap_or_default();
                Ok(from_add_outcome(
                    input.bridge.add(input.renderer, &query).await,
                ))
            }
        },
        TuiSetupCommand::Deploy => match &input.flows.run_deploy_flow {
            Some(run) => run(DeployFlowInput {
                app_root: input.app_root.clone(),
                renderer: input.renderer,
                interactive: true,
                signal: signal.clone(),
            })
            .await
            .map(deploy_outcome),
            None => Ok(from_deploy_outcome(
                input.bridge.deploy(input.renderer).await,
            )),
        },
    };
    match flow_result {
        Ok(settled) => settled,
        Err(error) => setup_error_outcome(error, input, &signal).await,
    }
}

/// eve's `connection === undefined ? "Connected" : \`Connected with ${connection.label}\``.
///
/// The connection selected through `/login <connection>` decides the summary text; the bridge's
/// own summary (whatever `SetupOutcome::Completed` carries) is discarded, matching eve's current
/// `setup-commands.ts`, which never reads the flow's own message for a successful login.
#[must_use]
fn login_connection_summary(
    connection: Option<crate::model_login_options::LoginConnection>,
) -> String {
    match connection {
        None => "Connected".to_string(),
        Some(connection) => format!(
            "Connected with {}",
            crate::model_login_options::login_connection_label(connection)
        ),
    }
}

/// eve's `case "login"` branch of `executeSetupCommand`. `onboarding` is eve's
/// `input.initialModelStep === "provider"`: onboarding has no echoed `/login` to summarize, so a
/// cancelled pick keeps the "connect when ready" hint instead of the bare fallback summary.
fn from_login_outcome(
    outcome: SetupOutcome,
    connection: Option<crate::model_login_options::LoginConnection>,
    onboarding: bool,
) -> TuiSetupCommandResult {
    match outcome {
        SetupOutcome::Cancelled => TuiSetupCommandResult {
            message: if onboarding {
                "Connect a model with /login when you're ready.".to_string()
            } else {
                String::new()
            },
            summary: None,
            cancelled: true,
            partial: false,
            tone: None,
            preserve_flow_diagnostics: false,
            effect: None,
        },
        SetupOutcome::Completed {
            summary: _,
            requires_restart,
        } => TuiSetupCommandResult {
            message: String::new(),
            summary: Some(login_connection_summary(connection)),
            cancelled: false,
            partial: false,
            tone: None,
            preserve_flow_diagnostics: false,
            effect: Some(SetupCommandEffect::ModelAccessChanged {
                reload: requires_restart,
                model: None,
            }),
        },
        SetupOutcome::NoChange { summary } => TuiSetupCommandResult {
            message: summary,
            summary: None,
            cancelled: false,
            partial: false,
            tone: None,
            preserve_flow_diagnostics: false,
            effect: None,
        },
        SetupOutcome::Failed { message } => TuiSetupCommandResult {
            message,
            summary: None,
            cancelled: false,
            partial: false,
            tone: Some(SetupResultTone::Error),
            preserve_flow_diagnostics: true,
            effect: None,
        },
    }
}

/// eve's `case "add"` branch of `executeSetupCommand`, narrowed to what the coarse
/// [`SetupOutcome`] can report — the registry session's per-item tone/effect computation
/// (`registryResultTone`, the `deployed === "production"` effect) lives inside the bridge
/// implementation now, not here.
fn from_add_outcome(outcome: SetupOutcome) -> TuiSetupCommandResult {
    match outcome {
        SetupOutcome::Cancelled => cancelled_setup_result(),
        SetupOutcome::Completed { summary, .. } => TuiSetupCommandResult {
            message: summary,
            summary: None,
            cancelled: false,
            partial: false,
            tone: Some(SetupResultTone::Success),
            preserve_flow_diagnostics: true,
            effect: None,
        },
        SetupOutcome::NoChange { summary } => TuiSetupCommandResult {
            message: summary,
            summary: None,
            cancelled: false,
            partial: false,
            tone: None,
            preserve_flow_diagnostics: true,
            effect: None,
        },
        SetupOutcome::Failed { message } => TuiSetupCommandResult {
            message,
            summary: None,
            cancelled: false,
            partial: false,
            tone: Some(SetupResultTone::Error),
            preserve_flow_diagnostics: true,
            effect: None,
        },
    }
}

/// eve's `case "deploy"` branch of `executeSetupCommand`, narrowed the same way as
/// [`from_add_outcome`] — the `needs-link` / `local-model` special outcomes are bridge-internal
/// `SetupOutcome::Failed`/`NoChange` wording now.
fn from_deploy_outcome(outcome: SetupOutcome) -> TuiSetupCommandResult {
    match outcome {
        SetupOutcome::Cancelled => cancelled_setup_result(),
        SetupOutcome::Completed { summary, .. } => TuiSetupCommandResult {
            message: summary,
            summary: None,
            cancelled: false,
            partial: false,
            tone: None,
            preserve_flow_diagnostics: true,
            effect: Some(SetupCommandEffect::Deployed),
        },
        SetupOutcome::NoChange { summary } => TuiSetupCommandResult {
            message: summary,
            summary: None,
            cancelled: false,
            partial: false,
            tone: None,
            preserve_flow_diagnostics: true,
            effect: None,
        },
        SetupOutcome::Failed { message } => TuiSetupCommandResult {
            message,
            summary: None,
            cancelled: false,
            partial: false,
            tone: Some(SetupResultTone::Error),
            preserve_flow_diagnostics: true,
            effect: None,
        },
    }
}

/// eve's `case "model"` branch of `executeSetupCommand`: runs the model flow (injected or
/// default) with the command's cancellation.
async fn run_model_flow(input: &TuiSetupCommandInput<'_>, cancel: CancelFlag) -> ModelFlowResult {
    let model_input = ModelFlowInput {
        app_root: input
            .agent_root
            .clone()
            .unwrap_or_else(|| input.app_root.clone()),
        environment_root: input.app_root.clone(),
        renderer: input.renderer,
        initial_step_provider: input.initial_model_step,
        on_onboarding_screen: input.on_onboarding_screen.clone(),
        chatgpt_account_label: input.chatgpt_account_label.clone(),
        cancel,
        fetch_models: input
            .model_catalog
            .clone()
            .unwrap_or_else(crate::model_catalog::live_model_catalog),
        fetch_helper_models: crate::model_catalog::live_helper_models(),
    };
    match &input.model_flow {
        Some(overridden) => overridden(model_input).await,
        None => default_model_flow(model_input).await,
    }
}

/// eve's message-composition tail of the `"model"` branch: one line per completed menu action.
fn model_flow_result_to_setup_result(result: ModelFlowResult) -> TuiSetupCommandResult {
    match result {
        ModelFlowResult::Cancelled => cancelled_setup_result(),
        ModelFlowResult::Failed(error) => outcome(
            format!("/model failed: {}", error.message()),
            Some(SetupResultTone::Error),
            true,
        ),
        ModelFlowResult::Done {
            access_changed,
            model_message,
            provider_selection,
        } => {
            let mut lines: Vec<String> = Vec::new();
            if let Some(message) = model_message {
                lines.push(message);
            }
            if let Some(selection) = provider_selection {
                lines.push(provider_selection_message(selection));
            }
            TuiSetupCommandResult {
                message: lines.join("\n"),
                summary: None,
                cancelled: false,
                partial: false,
                tone: None,
                preserve_flow_diagnostics: false,
                effect: access_changed.then_some(SetupCommandEffect::ModelAccessChanged {
                    reload: true,
                    model: None,
                }),
            }
        }
    }
}

/// eve's `providerSelectionMessage`.
#[must_use]
fn provider_selection_message(selection: ProviderSelection) -> String {
    match selection {
        ProviderSelection::Chatgpt => "ChatGPT subscription selected.".to_string(),
        ProviderSelection::AiGatewayProject => "AI Gateway via Project selected.".to_string(),
        ProviderSelection::AiGatewayKey => "AI Gateway via API key selected.".to_string(),
    }
}

/// The agent's config module path, relative to its root. adam has no discovery crate available to
/// `adam-tui` (see the module doc), so this port assumes the workspace convention of a top-level
/// `agent.rs` rather than resolving a manifest's `configModule.logicalPath`.
const AGENT_CONFIG_LOGICAL_PATH: &str = "agent.rs";

/// eve's `readCurrentAgentModel`, narrowed to what `adam_source_change` can read without a
/// compiled manifest: the authored `model` expression, parsed straight from source. This means
/// the flow works before the app has ever compiled (an improvement over eve's version, which
/// requires `inspectApplication` to have succeeded at least once) but cannot distinguish "no
/// model configured" from "file missing" — both read back as `None`.
fn read_current_model_id(app_root: &str) -> Option<String> {
    let path = std::path::Path::new(app_root).join(AGENT_CONFIG_LOGICAL_PATH);
    let source = std::fs::read_to_string(path).ok()?;
    let model = adam_source_change::read_model_selection_from_source(&source)?;
    if adam_definitions::agent::parse_model_helper(&model).is_some() {
        return Some(model);
    }
    let settings =
        std::fs::read_to_string(std::path::Path::new(app_root).join(".adam/provider.json"))
            .ok()
            .and_then(|text| serde_json::from_str::<serde_json::Value>(&text).ok());
    match settings
        .as_ref()
        .and_then(|value| value.get("selected"))
        .and_then(serde_json::Value::as_str)
    {
        Some(provider @ ("openrouter" | "tuara")) => Some(format!("{provider}/{model}")),
        _ => Some(model),
    }
}

/// eve's `runModelFlow`, narrowed as described in the module doc: the model page lists the AI
/// Gateway catalog ([`crate::model_catalog::model_choices_from_catalog`], fetched through
/// `fetch_models`, eve's static shortlist when the fetch fails), but there is no authored
/// reasoning/fast-mode read-back (`adam_source_change` has no reader for those paths, only
/// `model`), and no provider sub-flow (eve's own `model.ts` never shows where `ModelFlowResult`'s
/// `providerSelection` is populated, so there is nothing concrete to reconstruct — this port
/// always resolves it to `None`; the message-composition path that appends a provider line is
/// still ported and tested directly against constructed [`ModelFlowResult::Done`] values).
async fn default_model_flow(input: ModelFlowInput<'_>) -> ModelFlowResult {
    let ModelFlowInput {
        app_root,
        renderer,
        on_onboarding_screen,
        cancel,
        fetch_models,
        fetch_helper_models,
        ..
    } = input;

    if let Some(on_screen) = &on_onboarding_screen {
        on_screen(OnboardingScreenEvent {
            screen: OnboardingScreen::ModelSettings,
            registry_selected_count: None,
        });
    }

    renderer.set_status(Some(SetupFlowStatus::Working(
        "Loading models…".to_string(),
    )));
    // eve reads the authored model and fetches the catalog together (`Promise.all`); a failed
    // fetch is `undefined`, which the option builder turns into the static shortlist.
    let current_model = read_current_model_id(&app_root);
    // eve: an authored helper selection (`openai-api/…`, `anthropic-api/…`, `chatgpt/…`) lists
    // the ids that connection can reach instead of the Gateway catalog.
    let helper = current_model
        .as_deref()
        .and_then(adam_definitions::agent::parse_model_helper)
        .map(|(helper, _)| helper);
    let models = match helper {
        Some(helper) => match fetch_helper_models(helper).await {
            Ok(ids) => crate::model_catalog::helper_model_choices(helper, &ids),
            Err(message) => {
                renderer.set_status(None);
                return ModelFlowResult::Failed(SetupFlowError::Failed(message));
            }
        },
        None => {
            let catalog = fetch_models().await;
            crate::model_catalog::model_choices_from_catalog(catalog.as_deref())
        }
    };
    renderer.set_status(None);

    let request = ModelSettingsRequest {
        models,
        current_model: current_model.clone(),
        current_reasoning: ReasoningSetting::ProviderDefault,
        current_fast: false,
        preselect: None,
        settings_editable: true,
        ..ModelSettingsRequest::default()
    };

    let Some(result) = renderer.read_model_picker(request).await else {
        return ModelFlowResult::Cancelled;
    };
    if cancel.is_cancelled() {
        return ModelFlowResult::Cancelled;
    }

    apply_model_settings(&app_root, &result)
}

/// eve's `deps.applySettings` default (`changeAgentModelSettings`), narrowed to the in-workspace
/// source edit — no separate slug validation against the AI Gateway catalog (see
/// [`crate::prompt_command_handler::validate_model_slug`] for the same simplification and why).
fn apply_model_settings(app_root: &str, result: &ModelSettingsResult) -> ModelFlowResult {
    let patch = AgentModelSettingsPatch {
        model: FieldPatch::Set(result.model.clone()),
        // eve's `"default"` removes the authored setting; an explicit level (including `none`)
        // is written.
        reasoning: match result.reasoning {
            ReasoningSetting::ProviderDefault => FieldPatch::Remove,
            ReasoningSetting::Level(level) => {
                FieldPatch::Set(reasoning_effort_to_definition(level))
            }
        },
        gateway_service_tier: if result.fast {
            FieldPatch::Set("priority".to_string())
        } else {
            FieldPatch::Remove
        },
    };
    let change = StaticSourceChange::new(
        app_root.to_string(),
        Some(AGENT_CONFIG_LOGICAL_PATH.to_string()),
    );
    let applied = match change.update_model_settings(&patch) {
        Ok(applied) => applied,
        Err(io_error) => {
            return ModelFlowResult::Done {
                access_changed: false,
                model_message: Some(format!(
                    "Couldn't edit {AGENT_CONFIG_LOGICAL_PATH}: {io_error}."
                )),
                provider_selection: None,
            };
        }
    };
    match applied {
        ApplyModelSettingsResult::Bail { reason, at } => ModelFlowResult::Done {
            access_changed: false,
            model_message: Some(format!(
                "Couldn't edit {}: {reason}. Change the model settings by hand.",
                at.logical_path
            )),
            provider_selection: None,
        },
        ApplyModelSettingsResult::Applied { changed } => {
            let message = format_apply_model_settings_outcome(&changed, result);
            ModelFlowResult::Done {
                access_changed: !changed.is_empty(),
                model_message: Some(message),
                provider_selection: None,
            }
        }
    }
}

/// eve's `formatApplyModelSettingsOutcome`, for the `"changed"`/no-op cases this port's
/// `apply_model_settings` can produce (the `"rejected"` case is folded into `Bail` above instead
/// of round-tripping through this formatter, matching how `changeAgentModelSettings` builds its
/// own `rejected` message directly).
fn format_apply_model_settings_outcome(
    changed: &[AgentModelSetting],
    result: &ModelSettingsResult,
) -> String {
    if changed.is_empty() {
        return "Model settings are already up to date.".to_string();
    }
    if changed.len() == 1 && changed[0] == AgentModelSetting::Model {
        return format!(
            "Model changed to {}. Live on your next prompt.",
            result.model
        );
    }
    let labels: Vec<String> = changed
        .iter()
        .map(|setting| match setting {
            AgentModelSetting::Model => format!("model {}", result.model),
            AgentModelSetting::Reasoning => {
                format!("reasoning {}", reasoning_label(result.reasoning))
            }
            AgentModelSetting::FastMode => {
                format!("Fast mode {}", if result.fast { "on" } else { "off" })
            }
        })
        .collect();
    format!(
        "Model settings updated: {}. Live on your next prompt.",
        labels.join(", ")
    )
}

/// eve's `formatApplyModelSettingsOutcome` reasoning label: `outcome.reasoning ?? "provider
/// default"`.
fn reasoning_label(setting: ReasoningSetting) -> &'static str {
    match setting {
        ReasoningSetting::ProviderDefault => "provider default",
        ReasoningSetting::Level(level) => level.as_str(),
    }
}

fn reasoning_effort_to_definition(effort: ReasoningEffort) -> adam_definitions::agent::Reasoning {
    match effort {
        ReasoningEffort::None => adam_definitions::agent::Reasoning::None,
        ReasoningEffort::Minimal => adam_definitions::agent::Reasoning::Minimal,
        ReasoningEffort::Low => adam_definitions::agent::Reasoning::Low,
        ReasoningEffort::Medium => adam_definitions::agent::Reasoning::Medium,
        ReasoningEffort::High => adam_definitions::agent::Reasoning::High,
        ReasoningEffort::XHigh => adam_definitions::agent::Reasoning::Xhigh,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model_picker::ModelSettingsResult as ModelResult;
    use crate::setup_bridge::{BridgeFuture, RegistryEntry};
    use crate::setup_flow::{
        ChannelSetupChoiceOptions, FlowFuture, SelectNotice, SetupEditableField,
        SetupEditableSelectResult, SetupFlowContent, SetupFlowInterrupt, SetupSelectRequest,
        SetupSelectResult,
    };
    use crate::setup_panel::SetupPanelOption;

    struct FakeBridge {
        login: fn() -> SetupOutcome,
        add: fn() -> SetupOutcome,
        deploy: fn() -> SetupOutcome,
    }

    impl Default for FakeBridge {
        fn default() -> Self {
            Self {
                login: || SetupOutcome::Cancelled,
                add: || SetupOutcome::Cancelled,
                deploy: || SetupOutcome::Cancelled,
            }
        }
    }

    impl SetupBridge for FakeBridge {
        fn login<'a>(
            &'a self,
            _renderer: &'a dyn SetupFlowRenderer,
        ) -> BridgeFuture<'a, SetupOutcome> {
            Box::pin(std::future::ready((self.login)()))
        }
        fn add<'a>(
            &'a self,
            _renderer: &'a dyn SetupFlowRenderer,
            _query: &'a str,
        ) -> BridgeFuture<'a, SetupOutcome> {
            Box::pin(std::future::ready((self.add)()))
        }
        fn deploy<'a>(
            &'a self,
            _renderer: &'a dyn SetupFlowRenderer,
        ) -> BridgeFuture<'a, SetupOutcome> {
            Box::pin(std::future::ready((self.deploy)()))
        }
        fn run_wizard<'a>(
            &'a self,
            _renderer: &'a dyn SetupFlowRenderer,
        ) -> BridgeFuture<'a, SetupOutcome> {
            Box::pin(std::future::ready(SetupOutcome::Cancelled))
        }
        fn refresh_credentials<'a>(
            &'a self,
            _renderer: &'a dyn SetupFlowRenderer,
            _provider: &'a str,
        ) -> BridgeFuture<'a, SetupOutcome> {
            Box::pin(std::future::ready(SetupOutcome::Cancelled))
        }
        fn setup_issues(&self) -> BridgeFuture<'_, Vec<crate::setup_issues::SetupIssue>> {
            Box::pin(std::future::ready(Vec::new()))
        }
        fn registry_entries<'a>(&'a self, _query: &'a str) -> BridgeFuture<'a, Vec<RegistryEntry>> {
            Box::pin(std::future::ready(Vec::new()))
        }
    }

    /// A renderer whose `wait_for_interrupt` can be fired on demand from a test, mirroring the
    /// eve test suite's `fakePanelRenderer().fireInterrupt()`.
    #[derive(Clone)]
    struct FakeRenderer {
        interrupt: Arc<tokio::sync::Notify>,
    }

    impl FakeRenderer {
        fn new() -> Self {
            Self {
                interrupt: Arc::new(tokio::sync::Notify::new()),
            }
        }
        fn fire_interrupt(&self) {
            self.interrupt.notify_one();
        }
    }

    impl SetupFlowRenderer for FakeRenderer {
        fn begin(&self, _title: &str, _indicator: SetupFlowIndicator) {}
        fn set_navigation(&self, _navigation: Option<crate::setup_flow::PlannerNavigation>) {}
        fn end(&self, _preserve_diagnostics: bool) {}
        fn read_select<'a>(
            &'a self,
            _request: SetupSelectRequest,
        ) -> FlowFuture<'a, SetupSelectResult> {
            Box::pin(std::future::ready(SetupSelectResult::Cancelled))
        }
        fn read_editable_select<'a>(
            &'a self,
            _message: String,
            _options: Vec<SetupPanelOption>,
            _initial_value: Option<String>,
            _editable: SetupEditableField,
        ) -> FlowFuture<'a, Option<SetupEditableSelectResult>> {
            Box::pin(std::future::ready(None))
        }
        fn read_provider_picker<'a>(
            &'a self,
            _request: crate::provider_picker::ProviderPickerRequest,
        ) -> FlowFuture<'a, Option<crate::provider_picker::ProviderPickerChoice>> {
            Box::pin(std::future::ready(None))
        }
        fn read_model_picker<'a>(
            &'a self,
            _request: ModelSettingsRequest,
        ) -> FlowFuture<'a, Option<ModelResult>> {
            Box::pin(std::future::ready(None))
        }
        fn read_text<'a>(
            &'a self,
            _message: String,
            _placeholder: Option<String>,
            _default_value: Option<String>,
            _mask: bool,
            _notices: Vec<SelectNotice>,
            _validate: Option<crate::setup_flow::TextValidate>,
        ) -> FlowFuture<'a, Option<String>> {
            Box::pin(std::future::ready(None))
        }
        fn read_acknowledge<'a>(
            &'a self,
            _message: String,
            _lines: Vec<String>,
        ) -> FlowFuture<'a, ()> {
            Box::pin(std::future::ready(()))
        }
        fn read_choice<'a>(
            &'a self,
            _options: ChannelSetupChoiceOptions,
        ) -> FlowFuture<'a, Option<String>> {
            Box::pin(std::future::ready(None))
        }
        fn set_status(&self, _status: Option<SetupFlowStatus>) {}
        fn render_line(&self, _text: &str, _tone: crate::setup_flow::LineTone) {}
        fn replace_content(&self, _content: Option<SetupFlowContent>) {}
        fn render_output(&self, _text: &str) {}
        fn wait_for_interrupt(&self, _interruptible: bool) -> FlowFuture<'_, SetupFlowInterrupt> {
            let notify = self.interrupt.clone();
            Box::pin(async move {
                notify.notified().await;
                SetupFlowInterrupt::Escape
            })
        }
    }

    #[test]
    fn selected_router_catalog_follows_login_without_overriding_explicit_helpers() {
        let root = std::env::temp_dir().join(format!("adam-router-catalog-{}", std::process::id()));
        std::fs::create_dir_all(root.join(".adam")).expect("create test app");
        let app_root = root.to_str().expect("test path");
        for provider in ["openrouter", "tuara"] {
            std::fs::write(
                root.join(".adam/provider.json"),
                format!(r#"{{"selected":"{provider}","key_source":"secret"}}"#),
            )
            .expect("save selection");
            std::fs::write(
                root.join("agent.rs"),
                r#"adam::agent! { model: "openai/gpt-oss-120b" }"#,
            )
            .expect("save agent");
            assert_eq!(
                read_current_model_id(app_root),
                Some(format!("{provider}/openai/gpt-oss-120b"))
            );
            std::fs::write(
                root.join("agent.rs"),
                r#"adam::agent! { model: adam::models::anthropic("claude-sonnet-5") }"#,
            )
            .expect("save direct agent");
            assert_eq!(
                read_current_model_id(app_root).as_deref(),
                Some("anthropic-api/claude-sonnet-5")
            );
        }
        std::fs::remove_dir_all(root).expect("remove test app");
    }

    fn model_override(result: ModelFlowResult) -> ModelFlowOverride {
        Arc::new(move |_input| {
            let result = result.clone();
            Box::pin(std::future::ready(result))
        })
    }

    fn base_input<'a>(
        command: TuiSetupCommand,
        renderer: &'a dyn SetupFlowRenderer,
        bridge: &'a dyn SetupBridge,
    ) -> TuiSetupCommandInput<'a> {
        TuiSetupCommandInput {
            command,
            app_root: "/tmp/weather-agent".to_string(),
            agent_root: None,
            renderer,
            bridge,
            initial_model_step: false,
            initial_login_connection: None,
            initial_registry_address: None,
            on_onboarding_screen: None,
            chatgpt_account_label: None,
            with_exclusive_terminal: None,
            model_flow: None,
            model_catalog: None,
            flows: TuiSetupFlows::default(),
        }
    }

    /// eve: "uses the build pulse for every setup command except deploy"
    #[test]
    fn uses_the_build_pulse_for_every_setup_command_except_deploy() {
        let indicators: std::collections::BTreeMap<&str, SetupFlowIndicator> = SETUP_FLOW_CONFIG
            .iter()
            .map(|(command, entry)| (command.as_str(), entry.indicator))
            .collect();
        assert_eq!(indicators["login"], SetupFlowIndicator::Pulse);
        assert_eq!(indicators["model"], SetupFlowIndicator::Pulse);
        assert_eq!(indicators["add"], SetupFlowIndicator::Pulse);
        assert_eq!(indicators["deploy"], SetupFlowIndicator::Spinner);
    }

    /// eve's `setup-commands.ts` now discards the bridge's own summary for a successful login,
    /// always rendering "Connected" (or "Connected with <label>") from the selected connection
    /// instead; this test previously asserted the bridge's summary passed through verbatim, which
    /// eve's current behavior proves stale — updated together with `from_login_outcome`.
    #[tokio::test]
    async fn login_synthesizes_a_connected_summary_and_forwards_the_bridges_effect() {
        let bridge = FakeBridge {
            login: || SetupOutcome::Completed {
                summary: "AI Gateway via API key selected.".to_string(),
                requires_restart: true,
            },
            ..FakeBridge::default()
        };
        let renderer = FakeRenderer::new();
        let result =
            run_tui_setup_command(base_input(TuiSetupCommand::Login, &renderer, &bridge)).await;
        assert_eq!(result.message, "");
        assert_eq!(result.summary.as_deref(), Some("Connected"));
        assert_eq!(
            result.effect,
            Some(SetupCommandEffect::ModelAccessChanged {
                reload: true,
                model: None
            })
        );
        assert!(!result.preserve_flow_diagnostics);
        assert!(!result.cancelled);
    }

    /// eve's `setup-commands.test.ts` > "summarizes a login with its connection"
    /// (`connection === undefined ? "Connected" : \`Connected with ${connection.label}\``).
    #[tokio::test]
    async fn login_summarizes_with_the_selected_connections_label() {
        let bridge = FakeBridge {
            login: || SetupOutcome::Completed {
                summary: String::new(),
                requires_restart: false,
            },
            ..FakeBridge::default()
        };
        let renderer = FakeRenderer::new();
        let mut input = base_input(TuiSetupCommand::Login, &renderer, &bridge);
        input.initial_login_connection = Some(crate::model_login_options::LoginConnection::Vercel);
        let result = run_tui_setup_command(input).await;
        assert_eq!(result.message, "");
        assert_eq!(
            result.summary.as_deref(),
            Some("Connected with Vercel Account")
        );
    }

    #[tokio::test]
    async fn login_reports_a_cancelled_pick() {
        let bridge = FakeBridge::default();
        let renderer = FakeRenderer::new();
        let result =
            run_tui_setup_command(base_input(TuiSetupCommand::Login, &renderer, &bridge)).await;
        assert_eq!(result.message, "");
        assert_eq!(result.summary.as_deref(), Some("Login cancelled"));
        assert!(result.cancelled);
        assert!(!result.preserve_flow_diagnostics);
    }

    /// eve's `setup-commands.test.ts` > "summarizes a cancelled login without the onboarding
    /// hint": eve's cancelled-login message keeps the "connect when ready" hint only during
    /// onboarding (`initialModelStep === "provider"`); off onboarding it's empty, and
    /// `withCommandSummary`'s login fallback ("Login cancelled") fills the summary either way.
    #[tokio::test]
    async fn summarizes_a_cancelled_login_without_the_onboarding_hint() {
        let bridge = FakeBridge::default();
        let renderer = FakeRenderer::new();
        let mut input = base_input(TuiSetupCommand::Login, &renderer, &bridge);
        input.initial_model_step = false;
        let result = run_tui_setup_command(input).await;
        assert_eq!(
            result,
            TuiSetupCommandResult {
                message: String::new(),
                summary: Some("Login cancelled".to_string()),
                cancelled: true,
                partial: false,
                tone: None,
                preserve_flow_diagnostics: false,
                effect: None,
            }
        );
    }

    #[tokio::test]
    async fn add_forwards_the_initial_registry_address_as_the_bridge_query() {
        struct CapturingBridge {
            seen: std::sync::Mutex<Option<String>>,
        }
        impl SetupBridge for CapturingBridge {
            fn login<'a>(
                &'a self,
                _r: &'a dyn SetupFlowRenderer,
            ) -> BridgeFuture<'a, SetupOutcome> {
                Box::pin(std::future::ready(SetupOutcome::Cancelled))
            }
            fn add<'a>(
                &'a self,
                _r: &'a dyn SetupFlowRenderer,
                query: &'a str,
            ) -> BridgeFuture<'a, SetupOutcome> {
                *self.seen.lock().unwrap() = Some(query.to_string());
                Box::pin(std::future::ready(SetupOutcome::Completed {
                    summary: "Added Slack".to_string(),
                    requires_restart: false,
                }))
            }
            fn deploy<'a>(
                &'a self,
                _r: &'a dyn SetupFlowRenderer,
            ) -> BridgeFuture<'a, SetupOutcome> {
                Box::pin(std::future::ready(SetupOutcome::Cancelled))
            }
            fn run_wizard<'a>(
                &'a self,
                _r: &'a dyn SetupFlowRenderer,
            ) -> BridgeFuture<'a, SetupOutcome> {
                Box::pin(std::future::ready(SetupOutcome::Cancelled))
            }
            fn refresh_credentials<'a>(
                &'a self,
                _r: &'a dyn SetupFlowRenderer,
                _provider: &'a str,
            ) -> BridgeFuture<'a, SetupOutcome> {
                Box::pin(std::future::ready(SetupOutcome::Cancelled))
            }
            fn setup_issues(&self) -> BridgeFuture<'_, Vec<crate::setup_issues::SetupIssue>> {
                Box::pin(std::future::ready(Vec::new()))
            }
            fn registry_entries<'a>(&'a self, _q: &'a str) -> BridgeFuture<'a, Vec<RegistryEntry>> {
                Box::pin(std::future::ready(Vec::new()))
            }
        }
        let bridge = CapturingBridge {
            seen: std::sync::Mutex::new(None),
        };
        let renderer = FakeRenderer::new();
        let mut input = base_input(TuiSetupCommand::Add, &renderer, &bridge);
        input.initial_registry_address = Some("channel/slack".to_string());
        let result = run_tui_setup_command(input).await;
        assert_eq!(
            *bridge.seen.lock().unwrap(),
            Some("channel/slack".to_string())
        );
        assert_eq!(result.message, "Added Slack");
        assert_eq!(result.tone, Some(SetupResultTone::Success));
        assert!(result.preserve_flow_diagnostics);
    }

    #[tokio::test]
    async fn add_reports_a_cancelled_registry_session() {
        let bridge = FakeBridge::default();
        let renderer = FakeRenderer::new();
        let result =
            run_tui_setup_command(base_input(TuiSetupCommand::Add, &renderer, &bridge)).await;
        assert_eq!(result, cancelled_setup_result());
    }

    #[tokio::test]
    async fn deploy_reports_the_production_url_and_a_deployed_effect() {
        let bridge = FakeBridge {
            deploy: || SetupOutcome::Completed {
                summary: "Deployed: https://my-agent.vercel.app".to_string(),
                requires_restart: false,
            },
            ..FakeBridge::default()
        };
        let renderer = FakeRenderer::new();
        let result =
            run_tui_setup_command(base_input(TuiSetupCommand::Deploy, &renderer, &bridge)).await;
        assert_eq!(result.message, "Deployed: https://my-agent.vercel.app");
        assert_eq!(result.effect, Some(SetupCommandEffect::Deployed));
        assert!(result.preserve_flow_diagnostics);
    }

    #[tokio::test]
    async fn deploy_reports_a_bridge_failure_with_an_error_tone() {
        let bridge = FakeBridge {
            deploy: || {
                SetupOutcome::Failed {
                message: "The Vercel CLI isn't installed — run /deploy to install it, then retry /deploy."
                    .to_string(),
            }
            },
            ..FakeBridge::default()
        };
        let renderer = FakeRenderer::new();
        let result =
            run_tui_setup_command(base_input(TuiSetupCommand::Deploy, &renderer, &bridge)).await;
        assert_eq!(result.tone, Some(SetupResultTone::Error));
        assert!(result.preserve_flow_diagnostics);
        assert!(result.message.contains("Vercel CLI isn't installed"));
    }

    /// eve: "surfaces the model flow's apply line as the outcome"
    #[tokio::test]
    async fn model_surfaces_the_flows_apply_line_as_the_outcome() {
        let bridge = FakeBridge::default();
        let renderer = FakeRenderer::new();
        let mut input = base_input(TuiSetupCommand::Model, &renderer, &bridge);
        input.model_flow = Some(model_override(ModelFlowResult::Done {
            access_changed: true,
            model_message: Some(
                "Model changed to openai/gpt-5.5. Live on your next prompt.".to_string(),
            ),
            provider_selection: None,
        }));
        let result = run_tui_setup_command(input).await;
        assert_eq!(
            result.message,
            "Model changed to openai/gpt-5.5. Live on your next prompt."
        );
        assert_eq!(
            result.effect,
            Some(SetupCommandEffect::ModelAccessChanged {
                reload: true,
                model: None
            })
        );
        assert!(!result.preserve_flow_diagnostics);
    }

    /// eve: "stacks the model and provider selection lines when both menu actions ran"
    #[tokio::test]
    async fn model_stacks_the_model_and_provider_selection_lines() {
        let bridge = FakeBridge::default();
        let renderer = FakeRenderer::new();
        let mut input = base_input(TuiSetupCommand::Model, &renderer, &bridge);
        input.model_flow = Some(model_override(ModelFlowResult::Done {
            access_changed: true,
            model_message: Some(
                "Model changed to openai/gpt-5.5. Live on your next prompt.".to_string(),
            ),
            provider_selection: Some(ProviderSelection::AiGatewayProject),
        }));
        let result = run_tui_setup_command(input).await;
        assert_eq!(
            result.message,
            "Model changed to openai/gpt-5.5. Live on your next prompt.\nAI Gateway via Project selected."
        );
    }

    /// eve: "reports a provider-only model session with the provider selection"
    #[tokio::test]
    async fn model_reports_a_provider_only_session_with_no_model_line() {
        let bridge = FakeBridge::default();
        let renderer = FakeRenderer::new();
        let mut input = base_input(TuiSetupCommand::Model, &renderer, &bridge);
        input.model_flow = Some(model_override(ModelFlowResult::Done {
            access_changed: true,
            model_message: None,
            provider_selection: Some(ProviderSelection::Chatgpt),
        }));
        let result = run_tui_setup_command(input).await;
        assert_eq!(result.message, "ChatGPT subscription selected.");
    }

    /// eve: "reports a cancelled model pick"
    #[tokio::test]
    async fn model_reports_a_cancelled_pick() {
        let bridge = FakeBridge::default();
        let renderer = FakeRenderer::new();
        let mut input = base_input(TuiSetupCommand::Model, &renderer, &bridge);
        input.model_flow = Some(model_override(ModelFlowResult::Cancelled));
        let result = run_tui_setup_command(input).await;
        assert_eq!(result, cancelled_setup_result());
    }

    /// eve: "preserves model access refreshes when provider setup is interrupted"
    #[tokio::test]
    async fn model_preserves_the_access_effect_when_interrupted_mid_flow() {
        let bridge = FakeBridge::default();
        let renderer = FakeRenderer::new();
        // Resolves only once the flow observes the cancel flag the interrupt race sets,
        // mirroring eve's fake `runModelFlow` that resolves only on its own abort signal. A
        // yield-spin (rather than a second `Notify` waiter) sidesteps having two independent
        // waiters race on one `notify_one` permit.
        let overridden: ModelFlowOverride = Arc::new(move |input| {
            Box::pin(async move {
                loop {
                    if input.cancel.is_cancelled() {
                        return ModelFlowResult::Done {
                            access_changed: true,
                            model_message: None,
                            provider_selection: Some(ProviderSelection::AiGatewayKey),
                        };
                    }
                    tokio::task::yield_now().await;
                }
            })
        });
        let mut input = base_input(TuiSetupCommand::Model, &renderer, &bridge);
        input.model_flow = Some(overridden);

        let mut run = Box::pin(run_tui_setup_command(input));
        // Drive the future far enough that the interrupt trap has registered its waiter before
        // firing it — `fire_interrupt` before the first poll would wake no one.
        for _ in 0..4 {
            let _ = futures::poll!(run.as_mut());
            tokio::task::yield_now().await;
        }
        renderer.fire_interrupt();
        let result = run.await;

        assert!(result.cancelled);
        assert_eq!(result.tone, None);
        assert_eq!(result.message, "");
        assert_eq!(
            result.effect,
            Some(SetupCommandEffect::ModelAccessChanged {
                reload: true,
                model: None
            })
        );
    }

    #[test]
    fn format_apply_model_settings_outcome_matches_eve_wording() {
        let result = ModelResult {
            model: "openai/gpt-5.6".to_string(),
            reasoning: ReasoningSetting::Level(ReasoningEffort::High),
            fast: true,
        };
        assert_eq!(
            format_apply_model_settings_outcome(&[AgentModelSetting::Model], &result),
            "Model changed to openai/gpt-5.6. Live on your next prompt."
        );
        assert_eq!(
            format_apply_model_settings_outcome(
                &[
                    AgentModelSetting::Model,
                    AgentModelSetting::Reasoning,
                    AgentModelSetting::FastMode
                ],
                &result
            ),
            "Model settings updated: model openai/gpt-5.6, reasoning high, Fast mode on. Live on your next prompt."
        );
        assert_eq!(
            format_apply_model_settings_outcome(&[], &result),
            "Model settings are already up to date."
        );
    }

    #[test]
    fn provider_selection_wording_matches_eve() {
        assert_eq!(
            provider_selection_message(ProviderSelection::Chatgpt),
            "ChatGPT subscription selected."
        );
        assert_eq!(
            provider_selection_message(ProviderSelection::AiGatewayProject),
            "AI Gateway via Project selected."
        );
        assert_eq!(
            provider_selection_message(ProviderSelection::AiGatewayKey),
            "AI Gateway via API key selected."
        );
    }
}

#[cfg(test)]
mod eve_tests;
