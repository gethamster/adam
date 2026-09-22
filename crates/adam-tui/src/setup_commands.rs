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
//! `default_model_flow` for the specific gaps this leaves (no catalog listing, no authored
//! reasoning/fast-mode read-back, no provider sub-flow) and why each one is unavoidable without a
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
    ModelChoice, ModelSettingsRequest, ModelSettingsResult, ReasoningEffort, ReasoningSetting,
};
use crate::prompt_commands::PromptCommandExtensionName;
use crate::setup_bridge::{SetupBridge, SetupOutcome};
use crate::setup_flow::{SetupFlowIndicator, SetupFlowRenderer, SetupFlowStatus};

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

/// eve's `input.withExclusiveTerminal`, specialized to the one result type this port ever wraps
/// with it (`/model`'s own execution) — Rust has no ad hoc `<T>` generic closure type to mirror
/// eve's `<T>(task: () => Promise<T>) => Promise<T>` field exactly.
pub type WithExclusiveTerminal = Arc<
    dyn for<'f> Fn(SetupFuture<'f, TuiSetupCommandResult>) -> SetupFuture<'f, TuiSetupCommandResult>
        + Send
        + Sync,
>;

/// Cooperative cancellation for `default_model_flow` (eve's `AbortSignal`, narrowed to the one
/// thing this port's flow checks: whether an interrupt already started unwinding it).
#[derive(Clone, Default)]
pub struct CancelFlag(Arc<AtomicBool>);

impl CancelFlag {
    /// A flag that starts clear.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Marks the flag cancelled.
    pub fn cancel(&self) {
        self.0.store(true, Ordering::SeqCst);
    }

    /// Whether the flag has been cancelled.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::SeqCst)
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
        /// The model now in effect, when the command named one directly.
        model: Option<String>,
    },
    /// The agent was deployed to production.
    Deployed,
}

/// What one `/login`, `/add`, `/model` or `/deploy` invocation leaves behind (eve's
/// `TuiSetupCommandResult`).
#[derive(Clone, Debug, PartialEq)]
pub struct TuiSetupCommandResult {
    /// Outcome line rendered under the echoed command.
    pub message: String,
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
}

/// eve's `cancelledSetupResult()`.
#[must_use]
fn cancelled_setup_result() -> TuiSetupCommandResult {
    TuiSetupCommandResult {
        message: String::new(),
        cancelled: true,
        partial: false,
        tone: None,
        preserve_flow_diagnostics: false,
        effect: None,
    }
}

/// Runs one TUI setup command (`/login`, `/add`, `/model`, `/deploy`). Never "throws": every
/// outcome — done, cancelled, failed — folds into the returned result (eve's `runTuiSetupCommand`).
pub async fn run_tui_setup_command(input: TuiSetupCommandInput<'_>) -> TuiSetupCommandResult {
    match input.command {
        TuiSetupCommand::Login => from_login_outcome(input.bridge.login(input.renderer).await),
        TuiSetupCommand::Add => {
            let query = input.initial_registry_address.clone().unwrap_or_default();
            from_add_outcome(input.bridge.add(input.renderer, &query).await)
        }
        TuiSetupCommand::Deploy => from_deploy_outcome(input.bridge.deploy(input.renderer).await),
        TuiSetupCommand::Model => run_model_command(input).await,
    }
}

/// eve's `case "login"` branch of `executeSetupCommand`.
fn from_login_outcome(outcome: SetupOutcome) -> TuiSetupCommandResult {
    match outcome {
        SetupOutcome::Cancelled => TuiSetupCommandResult {
            message: "Connect a model with /login when you're ready.".to_string(),
            cancelled: true,
            partial: false,
            tone: None,
            preserve_flow_diagnostics: false,
            effect: None,
        },
        SetupOutcome::Completed {
            summary,
            requires_restart,
        } => TuiSetupCommandResult {
            message: summary,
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
            cancelled: false,
            partial: false,
            tone: None,
            preserve_flow_diagnostics: false,
            effect: None,
        },
        SetupOutcome::Failed { message } => TuiSetupCommandResult {
            message,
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
            cancelled: false,
            partial: false,
            tone: Some(SetupResultTone::Success),
            preserve_flow_diagnostics: true,
            effect: None,
        },
        SetupOutcome::NoChange { summary } => TuiSetupCommandResult {
            message: summary,
            cancelled: false,
            partial: false,
            tone: None,
            preserve_flow_diagnostics: true,
            effect: None,
        },
        SetupOutcome::Failed { message } => TuiSetupCommandResult {
            message,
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
            cancelled: false,
            partial: false,
            tone: None,
            preserve_flow_diagnostics: true,
            effect: Some(SetupCommandEffect::Deployed),
        },
        SetupOutcome::NoChange { summary } => TuiSetupCommandResult {
            message: summary,
            cancelled: false,
            partial: false,
            tone: None,
            preserve_flow_diagnostics: true,
            effect: None,
        },
        SetupOutcome::Failed { message } => TuiSetupCommandResult {
            message,
            cancelled: false,
            partial: false,
            tone: Some(SetupResultTone::Error),
            preserve_flow_diagnostics: true,
            effect: None,
        },
    }
}

/// eve's `case "model"` branch of `executeSetupCommand`, plus the interrupt race
/// `runTuiSetupCommand`'s outer loop performs — ported in full here because, unlike
/// `/login`/`/add`/`/deploy`, this flow's internals are this port's own code, not a bridge call.
async fn run_model_command(input: TuiSetupCommandInput<'_>) -> TuiSetupCommandResult {
    let cancel = CancelFlag::new();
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
        cancel: cancel.clone(),
    };

    let run_future: SetupFuture<'_, ModelFlowResult> = match &input.model_flow {
        Some(overridden) => overridden(model_input),
        None => Box::pin(default_model_flow(model_input)),
    };

    // Race the flow against the idle-state interrupt trap, exactly as eve's outer loop does; on
    // interrupt, signal cancellation and still await the flow to its own conclusion so a result
    // that already committed (e.g. a completed model apply) is not lost, only re-labeled.
    let interrupt = input.renderer.wait_for_interrupt(true);
    futures::pin_mut!(run_future);
    futures::pin_mut!(interrupt);
    let result = match futures::future::select(run_future, interrupt).await {
        futures::future::Either::Left((result, _interrupt)) => result,
        futures::future::Either::Right((_signal, run_future)) => {
            cancel.cancel();
            run_future.await
        }
    };

    let outcome = model_flow_result_to_setup_result(result);
    if cancel.is_cancelled() && !outcome.partial {
        TuiSetupCommandResult {
            message: String::new(),
            cancelled: true,
            partial: false,
            tone: None,
            preserve_flow_diagnostics: false,
            effect: outcome.effect,
        }
    } else {
        outcome
    }
}

/// eve's message-composition tail of the `"model"` branch: one line per completed menu action.
fn model_flow_result_to_setup_result(result: ModelFlowResult) -> TuiSetupCommandResult {
    match result {
        ModelFlowResult::Cancelled => cancelled_setup_result(),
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
    adam_source_change::read_model_selection_from_source(&source)
}

/// The model choices `/model`'s bare-command picker offers. eve builds this list from the AI
/// Gateway catalog (`modelOptionsFromCatalog`) or, for a helper-backed model, the provider's own
/// model listing API (`availableHelperModels`) — neither is reachable from `adam-tui`'s
/// dependencies (`adam-model` only exposes point lookups: `get_by_gateway_id`,
/// `get_by_provider_model_id`, no "list everything"; there is no listing crate at all for
/// provider-native model ids). Rather than invent a model list, this port offers exactly the
/// currently authored model — the picker still opens and still lets the user type a different
/// `provider/model` id via the free-text path a richer picker would add — and leaves the full
/// catalog as an explicit gap for a future `adam-model` addition.
fn model_choices_for(current: Option<&str>) -> Vec<ModelChoice> {
    match current {
        Some(id) => vec![ModelChoice {
            id: id.to_string(),
            name: id.to_string(),
            ..ModelChoice::default()
        }],
        None => Vec::new(),
    }
}

/// eve's `runModelFlow`, narrowed as described in the module doc: no catalog listing, no authored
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
    let current_model = read_current_model_id(&app_root);
    renderer.set_status(None);

    let request = ModelSettingsRequest {
        models: model_choices_for(current_model.as_deref()),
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
            initial_registry_address: None,
            on_onboarding_screen: None,
            chatgpt_account_label: None,
            with_exclusive_terminal: None,
            model_flow: None,
        }
    }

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

    #[tokio::test]
    async fn login_reports_the_bridges_summary_and_effect() {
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
        assert_eq!(result.message, "AI Gateway via API key selected.");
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

    #[tokio::test]
    async fn login_reports_a_cancelled_pick() {
        let bridge = FakeBridge::default();
        let renderer = FakeRenderer::new();
        let result =
            run_tui_setup_command(base_input(TuiSetupCommand::Login, &renderer, &bridge)).await;
        assert_eq!(
            result.message,
            "Connect a model with /login when you're ready."
        );
        assert!(result.cancelled);
        assert!(!result.preserve_flow_diagnostics);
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

    #[tokio::test]
    async fn model_reports_a_cancelled_pick() {
        let bridge = FakeBridge::default();
        let renderer = FakeRenderer::new();
        let mut input = base_input(TuiSetupCommand::Model, &renderer, &bridge);
        input.model_flow = Some(model_override(ModelFlowResult::Cancelled));
        let result = run_tui_setup_command(input).await;
        assert_eq!(result, cancelled_setup_result());
    }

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

    #[test]
    fn model_choices_for_offers_only_the_current_model() {
        assert!(model_choices_for(None).is_empty());
        let choices = model_choices_for(Some("anthropic/claude-sonnet-5"));
        assert_eq!(choices.len(), 1);
        assert_eq!(choices[0].id, "anthropic/claude-sonnet-5");
    }
}
