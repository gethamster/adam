//! Port of eve's `cli/dev/tui/prompt-command-handler.ts`: `createPromptCommandHandler`, the
//! dispatcher that performs an already-parsed [`crate::prompt_commands::PromptCommand::Extension`].
//!
//! `/help`, `/loglevel`, `/traces`, `/info` and the rest of the non-extension commands are the
//! runner's own direct dispatch in eve (`runner.ts` matches on `PromptCommand` itself before ever
//! reaching this handler) — this module, like `prompt-command-handler.ts`, only ever sees the four
//! extension commands (`/login`, `/model`, `/add`, `/deploy`).
//!
//! TYPE-SEAM NOTE: eve imports [`PromptCommandHandlerContext`], `PromptCommandOutcome` and
//! `PromptCommandHandler` from `./runner.js` — the runner owns the full `AgentTUIRenderer`
//! interface (dozens of optional transcript/HITL capabilities) that this file's context embeds
//! one field of (`renderer.setupFlow`). `crate::runner` is still a stub (see its own module doc)
//! and does not define these types yet, so they are defined here instead, scoped to exactly what
//! this dispatcher touches — [`PromptCommandRenderer`] stands in for the one capability
//! (`setup_flow`) this file reads off eve's `AgentTUIRenderer`. When `crate::runner` grows its own
//! `AgentTUIRenderer`, it should implement [`PromptCommandRenderer`] for it (or this module's
//! context should be updated to borrow the real trait) rather than this port inventing a second,
//! incompatible renderer surface.
//!
//! eve-only in `cli/dev/tui/prompt-command-handler.test.ts`: "folds setup-module load failures at
//! the command adapter boundary" — that case exercises a failed dynamic `import("./setup-
//! commands.js")` (a missing native dependency such as `oxc-parser`); adam is one statically
//! linked binary with no module graph to fail a load against, so there is no equivalent boundary
//! to port.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use adam_definitions::agent::{Reasoning, parse_model_helper};
use adam_source_change::{
    AgentModelSettingsPatch, ApplyModelSettingsResult, FieldPatch, StaticSourceChange,
};

use crate::prompt_commands::{
    PromptCommand, PromptCommandExtensionName, PromptCommandTarget, is_prompt_command_available_for,
};
use crate::setup_bridge::SharedSetupBridge;
use crate::setup_commands::{
    ModelFlowOverride, OnOnboardingScreen, SetupCommandEffect, SetupResultTone,
    TuiSetupCommandInput, WithExclusiveTerminal, run_tui_setup_command, setup_flow_config,
};
use crate::setup_flow::SetupFlowRenderer;
use crate::target::DevelopmentTuiTarget;

/// A boxed future returned by this module's async seams.
pub type HandlerFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// eve's `Extract<PromptCommand, { type: "extension" }>`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExtensionCommand {
    /// Which extension.
    pub name: PromptCommandExtensionName,
    /// The trailing argument, trimmed; empty when bare.
    pub argument: String,
}

impl TryFrom<PromptCommand> for ExtensionCommand {
    type Error = PromptCommand;

    fn try_from(command: PromptCommand) -> Result<Self, Self::Error> {
        match command {
            PromptCommand::Extension { name, argument } => Ok(Self { name, argument }),
            other => Err(other),
        }
    }
}

/// The one capability this dispatcher reads off eve's `AgentTUIRenderer` — see the module doc.
pub trait PromptCommandRenderer: Send + Sync {
    /// eve's `renderer.setupFlow`: the surface embedded setup flows ask their questions on.
    /// `None` for a renderer with no setup panel.
    fn setup_flow(&self) -> Option<&dyn SetupFlowRenderer>;
}

/// The tone a settled command outcome carries (eve's `PromptCommandOutcome["tone"]`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PromptCommandTone {
    /// The command completed and changed something.
    Success,
    /// The command failed.
    Error,
}

impl From<SetupResultTone> for PromptCommandTone {
    fn from(tone: SetupResultTone) -> Self {
        match tone {
            SetupResultTone::Success => Self::Success,
            SetupResultTone::Error => Self::Error,
        }
    }
}

/// What one handled slash command leaves behind for the runner to apply (eve's
/// `PromptCommandOutcome`).
#[derive(Clone, Debug, PartialEq)]
pub struct PromptCommandOutcome {
    /// Outcome line rendered under the echoed command; absent renders nothing.
    pub message: Option<String>,
    /// Promotes an outcome to a top-level status.
    pub tone: Option<PromptCommandTone>,
    /// Replaces the echoed invocation once the command settles.
    pub summary: Option<String>,
    /// Post-command work after setup settles.
    pub effect: Option<SetupCommandEffect>,
    /// The user dismissed this command without completing it.
    pub cancelled: bool,
}

impl PromptCommandOutcome {
    /// A bare outcome carrying only a message.
    #[must_use]
    fn message(message: impl Into<String>) -> Self {
        Self {
            message: Some(message.into()),
            tone: None,
            summary: None,
            effect: None,
            cancelled: false,
        }
    }
}

/// eve's `modelFailure`.
fn model_failure(message: impl Into<String>) -> PromptCommandOutcome {
    PromptCommandOutcome {
        message: Some(message.into()),
        tone: Some(PromptCommandTone::Error),
        summary: Some("Couldn't change the model".to_string()),
        effect: None,
        cancelled: false,
    }
}

/// eve's `PromptCommandHandlerContext`, narrowed as described in the module doc: only the
/// fields `prompt-command-handler.ts`'s own body reads. `disabledConnectionReasons` is part of
/// the interface in `runner.ts` but never read there either, so it is left for whichever context
/// type ends up threading it to the commands that do read it.
pub struct PromptCommandHandlerContext<'a> {
    /// The renderer's setup-flow capability.
    pub renderer: &'a dyn PromptCommandRenderer,
    /// The session title, forwarded to callers that need it for presentation.
    pub title: String,
    /// Provider entry authorized by confirmed boot-time model-access evidence.
    pub initial_model_step: bool,
    /// Presentation and navigation supplied by an enclosing setup journey.
    pub on_onboarding_screen: Option<OnOnboardingScreen>,
    /// Live ChatGPT identity shown only inside model configuration UI.
    pub chatgpt_account_label: Option<String>,
    /// Settles runtime changes before the setup panel releases the screen.
    pub settle_outcome: Option<SettleOutcome>,
    /// Groups setup writes under one runtime update.
    pub with_exclusive_terminal: Option<WithExclusiveTerminal>,
}

/// eve's `context.settleOutcome`.
pub type SettleOutcome =
    Arc<dyn Fn(PromptCommandOutcome) -> HandlerFuture<'static, PromptCommandOutcome> + Send + Sync>;

/// eve's `PromptCommandHandler`.
pub trait PromptCommandHandler: Send + Sync {
    /// Performs `command`.
    fn handle<'a>(
        &'a self,
        command: ExtensionCommand,
        context: PromptCommandHandlerContext<'a>,
    ) -> HandlerFuture<'a, PromptCommandOutcome>;
}

/// Test seam for `/model <slug>`'s direct apply path; defaults to [`default_apply_model`].
pub type ApplyModelFn =
    Arc<dyn Fn(String, String) -> HandlerFuture<'static, ApplyModelOutcome> + Send + Sync>;

/// Test seam for `/model <slug>`'s external-provider refusal check; defaults to
/// [`default_model_change_refusal`].
pub type ModelChangeRefusalFn =
    Arc<dyn Fn(String) -> HandlerFuture<'static, Option<String>> + Send + Sync>;

/// eve's `PromptCommandHandlerOptions`.
pub struct PromptCommandHandlerOptions {
    /// The local server or remote URL this handler dispatches against.
    pub target: DevelopmentTuiTarget,
    /// The seam `/login`, `/add` and `/deploy` run through.
    pub bridge: SharedSetupBridge,
    /// Test seam; defaults to [`default_apply_model`].
    pub apply_model: Option<ApplyModelFn>,
    /// Test seam; defaults to [`default_model_change_refusal`].
    pub model_change_refusal: Option<ModelChangeRefusalFn>,
    /// Test seam; forwarded to [`run_tui_setup_command`]'s injectable `/model` flow.
    pub model_flow: Option<ModelFlowOverride>,
    /// The `/model` catalog source; `None` reads the live AI Gateway listing.
    pub model_catalog: Option<crate::model_catalog::ModelCatalogFetch>,
}

struct DefaultPromptCommandHandler {
    options: PromptCommandHandlerOptions,
}

/// eve's `createPromptCommandHandler`.
#[must_use]
pub fn create_prompt_command_handler(
    options: PromptCommandHandlerOptions,
) -> Arc<dyn PromptCommandHandler> {
    Arc::new(DefaultPromptCommandHandler { options })
}

impl PromptCommandHandler for DefaultPromptCommandHandler {
    fn handle<'a>(
        &'a self,
        command: ExtensionCommand,
        context: PromptCommandHandlerContext<'a>,
    ) -> HandlerFuture<'a, PromptCommandOutcome> {
        Box::pin(async move {
            let target = &self.options.target;

            // Local-only commands invoked on a remote target are rejected here; the allowlist is
            // derived from each command's `targets` so dispatch can't drift from discovery.
            if target.is_remote()
                && !is_prompt_command_available_for(command.name, PromptCommandTarget::Remote)
            {
                return PromptCommandOutcome::message(format!(
                    "/{} needs eve dev running the local server (it is not available when connected to a remote agent).",
                    command.name
                ));
            }

            // Model selection is owned by the inline command drawer. Once the drawer submits,
            // this is the command's single apply path.
            if command.name == PromptCommandExtensionName::Model {
                if command.argument.is_empty() {
                    return PromptCommandOutcome::message(
                        "Choose a model from the inline /model suggestions.",
                    );
                }
                if !matches!(target, DevelopmentTuiTarget::Local(_)) {
                    return PromptCommandOutcome::message(
                        "/model needs eve dev running the local server (it is not available when connected to a remote agent).",
                    );
                }
                let app_root = target
                    .agent_root()
                    .unwrap_or_else(|| target.workspace_root())
                    .to_string();
                let usage = model_failure(
                    "Use `/model provider/model [default|none|minimal|low|medium|high|xhigh]`.",
                );
                let mut parts = command.argument.split_whitespace();
                let Some(slug) = parts.next() else {
                    return usage;
                };
                let reasoning = parts.next();
                if parts.next().is_some() {
                    return usage;
                }
                if let Some(reasoning) = reasoning
                    && !MODEL_REASONING_LEVELS.contains(&reasoning)
                {
                    return usage;
                }

                let refusal = match &self.options.model_change_refusal {
                    Some(check) => check(app_root.clone()).await,
                    None => default_model_change_refusal(&app_root),
                };
                if let Some(refusal) = refusal {
                    return model_failure(refusal);
                }
                let requested = match reasoning {
                    Some(reasoning) => format!("{slug} {reasoning}"),
                    None => slug.to_string(),
                };
                if let Some(reasoning) = reasoning {
                    let patch_reasoning = if reasoning == "default" {
                        FieldPatch::Remove
                    } else {
                        FieldPatch::Set(parse_reasoning_argument(reasoning))
                    };
                    return match default_apply_model_settings(&app_root, slug, patch_reasoning) {
                        ApplyModelSettingsOutcome::Rejected(message) => model_failure(message),
                        ApplyModelSettingsOutcome::Unchanged => PromptCommandOutcome {
                            message: None,
                            tone: None,
                            summary: Some(format!("Model already set to {requested}")),
                            effect: None,
                            cancelled: false,
                        },
                        ApplyModelSettingsOutcome::Changed => PromptCommandOutcome {
                            message: None,
                            tone: None,
                            summary: Some(format!("Model set to {requested}")),
                            effect: None,
                            cancelled: false,
                        },
                    };
                }

                let outcome = match &self.options.apply_model {
                    Some(apply) => apply(app_root, slug.to_string()).await,
                    None => default_apply_model(&app_root, slug),
                };
                return match outcome {
                    ApplyModelOutcome::Rejected { message } => model_failure(message),
                    ApplyModelOutcome::Unchanged { model } => PromptCommandOutcome {
                        message: None,
                        tone: None,
                        summary: Some(format!("Model already set to {model}")),
                        effect: None,
                        cancelled: false,
                    },
                    ApplyModelOutcome::Changed { to } => PromptCommandOutcome {
                        message: None,
                        tone: None,
                        summary: Some(format!("Model set to {to}")),
                        effect: None,
                        cancelled: false,
                    },
                };
            }

            // Bare `/add` and `/login` are handled by the inline command drawer / connection
            // argument below; `/add <item>` and `/login <connection>` still open the bordered
            // setup panel to run the flow itself.
            if command.name == PromptCommandExtensionName::Add && command.argument.is_empty() {
                return PromptCommandOutcome::message(
                    "Choose an integration from the inline /add suggestions.",
                );
            }

            let login_connection = if command.name == PromptCommandExtensionName::Login
                && !command.argument.is_empty()
            {
                match login_connection_for_command(&command.argument) {
                    Some(connection) => Some(connection),
                    None => {
                        return PromptCommandOutcome::message(format!(
                            "Use `/login {LOGIN_CONNECTION_COMMAND_HINT}`."
                        ));
                    }
                }
            } else {
                None
            };

            let Some(flow) = context.renderer.setup_flow() else {
                return PromptCommandOutcome::message(format!(
                    "/{} is not supported by this renderer.",
                    command.name
                ));
            };

            let config = setup_flow_config(command.name);
            flow.begin(config.title, config.indicator);

            let mut setup_input = TuiSetupCommandInput {
                command: command.name,
                app_root: target.workspace_root().to_string(),
                agent_root: target.agent_root().map(str::to_string),
                renderer: flow,
                bridge: self.options.bridge.as_ref(),
                initial_model_step: context.initial_model_step,
                initial_login_connection: login_connection.map(str::to_string),
                initial_registry_address: None,
                on_onboarding_screen: context.on_onboarding_screen.clone(),
                chatgpt_account_label: context.chatgpt_account_label.clone(),
                with_exclusive_terminal: context.with_exclusive_terminal.clone(),
                model_flow: self.options.model_flow.clone(),
                model_catalog: self.options.model_catalog.clone(),
                flows: self.options.bridge.setup_flows(),
            };
            // `/add <item>` confirms and installs that address; bare `/add` was already handled
            // above.
            if command.name == PromptCommandExtensionName::Add && !command.argument.is_empty() {
                setup_input.initial_registry_address = Some(command.argument.clone());
            }

            let result = run_tui_setup_command(setup_input).await;
            let preserve_flow_diagnostics = result.preserve_flow_diagnostics;
            let mut outcome = PromptCommandOutcome {
                message: (!result.message.is_empty()).then_some(result.message),
                tone: result.tone.map(PromptCommandTone::from),
                summary: result.summary,
                effect: result.effect,
                cancelled: result.cancelled,
            };
            if let Some(settle) = &context.settle_outcome {
                outcome = settle(outcome).await;
            }
            flow.end(preserve_flow_diagnostics);
            outcome
        })
    }
}

/// eve's `["default", "none", "minimal", "low", "medium", "high", "xhigh"]` reasoning-argument
/// allowlist for `/model <slug> <reasoning>`.
const MODEL_REASONING_LEVELS: &[&str] = &[
    "default", "none", "minimal", "low", "medium", "high", "xhigh",
];

/// eve's `LOGIN_CONNECTION_OPTIONS`, narrowed to the `command` → `value` mapping
/// `loginConnectionForCommand` reads (`#setup/flows/model-login-options.js`).
const LOGIN_CONNECTION_COMMANDS: &[(&str, &str)] = &[
    ("vercel", "vercel"),
    ("chatgpt", "chatgpt"),
    ("vercel-api-key", "ai-gateway-key"),
    ("openai-api-key", "openai"),
    ("anthropic-api-key", "anthropic"),
];

/// eve's `LOGIN_CONNECTION_COMMAND_HINT`.
const LOGIN_CONNECTION_COMMAND_HINT: &str =
    "vercel|chatgpt|vercel-api-key|openai-api-key|anthropic-api-key";

/// eve's `loginConnectionForCommand`.
fn login_connection_for_command(command: &str) -> Option<&'static str> {
    LOGIN_CONNECTION_COMMANDS
        .iter()
        .find(|(name, _)| *name == command)
        .map(|(_, value)| *value)
}

/// Parses one of [`MODEL_REASONING_LEVELS`]' non-`"default"` values into
/// `adam_definitions::agent::Reasoning`; the caller has already validated `value` against the
/// allowlist.
fn parse_reasoning_argument(value: &str) -> Reasoning {
    match value {
        "none" => Reasoning::None,
        "minimal" => Reasoning::Minimal,
        "low" => Reasoning::Low,
        "medium" => Reasoning::Medium,
        "high" => Reasoning::High,
        "xhigh" => Reasoning::Xhigh,
        other => unreachable!("validated against MODEL_REASONING_LEVELS: {other}"),
    }
}

/// The result [`default_apply_model_settings`] can produce (eve's `ApplyModelSettingsOutcome`,
/// narrowed to what the `/model <slug> <reasoning>` branch reads — the specific settings changed
/// don't affect its wording, which always reports the requested `slug reasoning` pair).
enum ApplyModelSettingsOutcome {
    Changed,
    Unchanged,
    Rejected(String),
}

/// eve's `changeAgentModelSettings`, narrowed the same way as [`default_apply_model`] — see its
/// doc and the module doc for why there is no AI Gateway catalog confirmation or discovery-crate
/// manifest lookup.
fn default_apply_model_settings(
    app_root: &str,
    slug: &str,
    reasoning: FieldPatch<Reasoning>,
) -> ApplyModelSettingsOutcome {
    if let Some(message) = validate_model_slug(slug) {
        return ApplyModelSettingsOutcome::Rejected(message);
    }
    let patch = AgentModelSettingsPatch {
        model: FieldPatch::Set(slug.to_string()),
        reasoning,
        gateway_service_tier: FieldPatch::Keep,
    };
    let change = StaticSourceChange::new(
        app_root.to_string(),
        Some(AGENT_CONFIG_LOGICAL_PATH.to_string()),
    );
    match change.update_model_settings(&patch) {
        Ok(ApplyModelSettingsResult::Bail { reason, at }) => {
            ApplyModelSettingsOutcome::Rejected(format!(
                "Couldn't edit {}: {reason}. Change the model settings by hand.",
                at.logical_path
            ))
        }
        Ok(ApplyModelSettingsResult::Applied { changed }) => {
            if changed.is_empty() {
                ApplyModelSettingsOutcome::Unchanged
            } else {
                ApplyModelSettingsOutcome::Changed
            }
        }
        Err(io_error) => ApplyModelSettingsOutcome::Rejected(format!(
            "Couldn't edit {AGENT_CONFIG_LOGICAL_PATH}: {io_error}."
        )),
    }
}

/// The agent's config module path, relative to its root — see
/// [`crate::setup_commands`]'s `AGENT_CONFIG_LOGICAL_PATH` doc for why this assumes the
/// convention rather than resolving a discovered manifest.
const AGENT_CONFIG_LOGICAL_PATH: &str = "agent.rs";

/// The outcome of applying a model slug to the agent's authored source (eve's
/// `ApplyModelOutcome`, from `#setup/flows/model-source-change.js`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ApplyModelOutcome {
    /// The slug was written; `to` is the new selection.
    Changed {
        /// The slug now authored.
        to: String,
    },
    /// The slug matched what was already authored.
    Unchanged {
        /// The slug that was already authored.
        model: String,
    },
    /// The slug was refused; `message` explains why.
    Rejected {
        /// The refusal message.
        message: String,
    },
}

/// eve's `validateModelSlug`, adapted two ways:
///
/// 1. No AI Gateway catalog confirmation step: that check needs a live network fetch keyed by
///    credentials this layer has no access to (`PromptCommandHandlerOptions` carries no
///    `Ambient`/`EnvReader`), and eve's own fetch failure path already falls back to accepting the
///    slug (`catch { return null; }`) — so the structural checks below already cover every path
///    this port can exercise; an unconfirmed but structurally valid slug is written
///    optimistically, exactly as eve does whenever its own catalog fetch throws.
/// 2. No `CHATGPT_MODEL_SELECTION_PREFIX` special case: eve rejects a bare `chatgpt/<id>` slug
///    here because its `parseModelHelper` does not recognize that prefix — the ChatGPT
///    subscription is a picker-only concept there. adam's [`parse_model_helper`] *does* recognize
///    `chatgpt/<id>` as a full round-trippable helper selection (see
///    `adam_source_change::apply_model_selection`'s own tests, which write it as
///    `adam::models::chatgpt("<id>")`), so the first check below already accepts it — eve's
///    rejection branch has no adam equivalent to port.
#[must_use]
fn validate_model_slug(slug: &str) -> Option<String> {
    if parse_model_helper(slug).is_some() {
        return None;
    }
    if !slug.contains('/') {
        return Some(format!(
            "`{slug}` isn't a provider/model id (e.g. anthropic/claude-sonnet-5)."
        ));
    }
    None
}

/// eve's `changeAgentModel` / `changeValidatedAgentModel`, narrowed to a source-only edit — see
/// `validate_model_slug` and the module doc for why there is no discovery-crate manifest
/// lookup.
#[must_use]
pub fn default_apply_model(app_root: &str, slug: &str) -> ApplyModelOutcome {
    if let Some(message) = validate_model_slug(slug) {
        return ApplyModelOutcome::Rejected { message };
    }
    let change = adam_source_change::StaticSourceChange::new(
        app_root.to_string(),
        Some(AGENT_CONFIG_LOGICAL_PATH.to_string()),
    );
    match change.update_model_name(slug) {
        Ok(adam_source_change::ApplyResult::Applied { from, to }) => {
            if from == to {
                ApplyModelOutcome::Unchanged { model: to }
            } else {
                ApplyModelOutcome::Changed { to }
            }
        }
        Ok(adam_source_change::ApplyResult::Bail { reason, at }) => ApplyModelOutcome::Rejected {
            message: format!(
                "Couldn't edit {}: {reason}. Change `model` by hand.",
                at.logical_path
            ),
        },
        Err(io_error) => ApplyModelOutcome::Rejected {
            message: format!("Couldn't edit {AGENT_CONFIG_LOGICAL_PATH}: {io_error}."),
        },
    }
}

/// eve's `modelChangeRefusalForUneditableModel`, read straight from authored source (see
/// `crate::setup_commands::default_model_flow`'s doc for the same simplification: no compiled
/// manifest is available, so this cannot distinguish "external provider" from "SDK model call" —
/// both a computed expression and an unrecognized call refuse with the generic wording below).
#[must_use]
pub fn default_model_change_refusal(app_root: &str) -> Option<String> {
    let path = std::path::Path::new(app_root).join(AGENT_CONFIG_LOGICAL_PATH);
    let source = match std::fs::read_to_string(&path) {
        Ok(source) => source,
        Err(io_error) => {
            return Some(format!(
                "Couldn't read {AGENT_CONFIG_LOGICAL_PATH}: {io_error}."
            ));
        }
    };
    if adam_source_change::read_model_selection_from_source(&source).is_some() {
        None
    } else {
        Some(
            "Model is set via an SDK model call in agent.rs, not a string literal; /model can't rewrite it. Edit `model` in agent.rs."
                .to_string(),
        )
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use crate::setup_bridge::{
        BridgeFuture, RegistryEntry, SetupBridge, SetupOutcome, UnavailableSetupBridge,
    };
    use crate::setup_flow::{
        ChannelSetupChoiceOptions, FlowFuture, LineTone, PlannerNavigation, SelectNotice,
        SetupEditableField, SetupEditableSelectResult, SetupFlowContent, SetupFlowIndicator,
        SetupFlowInterrupt, SetupFlowStatus, SetupSelectRequest, SetupSelectResult,
    };
    use crate::setup_panel::SetupPanelOption;

    /// A fresh, empty directory under the OS temp dir. `adam-tui` has no `tempfile` dev-dependency
    /// (this file must not edit `Cargo.toml`), so tests roll their own unique scratch directory
    /// instead; the directory is left behind for the OS to reap, same as any other test temp file.
    struct ScratchDir(std::path::PathBuf);
    impl ScratchDir {
        fn new() -> Self {
            static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let mut dir = std::env::temp_dir();
            dir.push(format!(
                "adam-tui-prompt-command-handler-{}-{n}",
                std::process::id()
            ));
            std::fs::create_dir_all(&dir).expect("create scratch dir");
            Self(dir)
        }
        fn path(&self) -> &std::path::Path {
            &self.0
        }
    }

    fn app_root() -> ScratchDir {
        ScratchDir::new()
    }

    fn local_target(root: &str) -> DevelopmentTuiTarget {
        DevelopmentTuiTarget::Local(crate::target::DevelopmentTargetBase {
            server_url: "http://localhost:3000".to_string(),
            workspace_root: root.to_string(),
            agent_root: None,
        })
    }

    fn remote_target(root: &str) -> DevelopmentTuiTarget {
        DevelopmentTuiTarget::Remote(crate::target::DevelopmentTargetBase {
            server_url: "https://example.com/".to_string(),
            workspace_root: root.to_string(),
            agent_root: None,
        })
    }

    fn workspace_target(workspace_root: &str, agent_root: &str) -> DevelopmentTuiTarget {
        DevelopmentTuiTarget::Local(crate::target::DevelopmentTargetBase {
            server_url: "http://localhost:3000".to_string(),
            workspace_root: workspace_root.to_string(),
            agent_root: Some(agent_root.to_string()),
        })
    }

    struct NoSetupFlowRenderer;
    impl PromptCommandRenderer for NoSetupFlowRenderer {
        fn setup_flow(&self) -> Option<&dyn SetupFlowRenderer> {
            None
        }
    }

    struct FakeFlowRenderer;
    impl SetupFlowRenderer for FakeFlowRenderer {
        fn begin(&self, _title: &str, _indicator: SetupFlowIndicator) {}
        fn set_navigation(&self, _navigation: Option<PlannerNavigation>) {}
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
            _request: crate::model_picker::ModelSettingsRequest,
        ) -> FlowFuture<'a, Option<crate::model_picker::ModelSettingsResult>> {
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
        fn render_line(&self, _text: &str, _tone: LineTone) {}
        fn replace_content(&self, _content: Option<SetupFlowContent>) {}
        fn render_output(&self, _text: &str) {}
        fn wait_for_interrupt(&self, _interruptible: bool) -> FlowFuture<'_, SetupFlowInterrupt> {
            Box::pin(std::future::pending())
        }
    }

    struct FakeFlowContext {
        flow: FakeFlowRenderer,
    }
    impl PromptCommandRenderer for FakeFlowContext {
        fn setup_flow(&self) -> Option<&dyn SetupFlowRenderer> {
            Some(&self.flow)
        }
    }

    /// Like [`FakeFlowRenderer`], but records whether `end` has been called — used to prove a
    /// command's flow panel stays open until an async `settle_outcome` resolves.
    struct RecordingFlowRenderer {
        ended: Arc<std::sync::atomic::AtomicBool>,
    }
    impl SetupFlowRenderer for RecordingFlowRenderer {
        fn begin(&self, _title: &str, _indicator: SetupFlowIndicator) {}
        fn set_navigation(&self, _navigation: Option<PlannerNavigation>) {}
        fn end(&self, _preserve_diagnostics: bool) {
            self.ended.store(true, std::sync::atomic::Ordering::SeqCst);
        }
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
            _request: crate::model_picker::ModelSettingsRequest,
        ) -> FlowFuture<'a, Option<crate::model_picker::ModelSettingsResult>> {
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
        fn render_line(&self, _text: &str, _tone: LineTone) {}
        fn replace_content(&self, _content: Option<SetupFlowContent>) {}
        fn render_output(&self, _text: &str) {}
        fn wait_for_interrupt(&self, _interruptible: bool) -> FlowFuture<'_, SetupFlowInterrupt> {
            Box::pin(std::future::pending())
        }
    }

    struct RecordingFlowContext {
        flow: RecordingFlowRenderer,
    }
    impl PromptCommandRenderer for RecordingFlowContext {
        fn setup_flow(&self) -> Option<&dyn SetupFlowRenderer> {
            Some(&self.flow)
        }
    }

    fn context(renderer: &dyn PromptCommandRenderer) -> PromptCommandHandlerContext<'_> {
        PromptCommandHandlerContext {
            renderer,
            title: "Weather Agent".to_string(),
            initial_model_step: false,
            on_onboarding_screen: None,
            chatgpt_account_label: None,
            settle_outcome: None,
            with_exclusive_terminal: None,
        }
    }

    fn extension(name: PromptCommandExtensionName, argument: &str) -> ExtensionCommand {
        ExtensionCommand {
            name,
            argument: argument.to_string(),
        }
    }

    /// eve `cli/dev/tui/prompt-command-handler.test.ts`: "applies an explicit model slug without
    /// opening the picker".
    #[tokio::test]
    async fn applies_an_explicit_model_slug_without_opening_the_picker() {
        let root = app_root();
        let handler = create_prompt_command_handler(PromptCommandHandlerOptions {
            target: local_target(root.path().to_str().unwrap()),
            bridge: Arc::new(UnavailableSetupBridge),
            apply_model: Some(Arc::new(|app_root, slug| {
                Box::pin(async move {
                    assert!(
                        !app_root.is_empty(),
                        "apply_model should receive the resolved app root"
                    );
                    ApplyModelOutcome::Changed { to: slug }
                })
            })),
            model_change_refusal: Some(Arc::new(|_| Box::pin(std::future::ready(None)))),
            model_flow: None,
            model_catalog: None,
        });

        let renderer = NoSetupFlowRenderer;
        let outcome = handler
            .handle(
                extension(
                    PromptCommandExtensionName::Model,
                    "anthropic/claude-opus-4.6",
                ),
                context(&renderer),
            )
            .await;
        assert_eq!(outcome.message, None);
        assert_eq!(
            outcome.summary.as_deref(),
            Some("Model set to anthropic/claude-opus-4.6")
        );
    }

    /// eve `cli/dev/tui/prompt-command-handler.test.ts`: "marks an unchanged model as neutral".
    #[tokio::test]
    async fn marks_an_unchanged_model_as_neutral() {
        let root = app_root();
        let handler = create_prompt_command_handler(PromptCommandHandlerOptions {
            target: local_target(root.path().to_str().unwrap()),
            bridge: Arc::new(UnavailableSetupBridge),
            apply_model: Some(Arc::new(|_, slug| {
                Box::pin(async move { ApplyModelOutcome::Unchanged { model: slug } })
            })),
            model_change_refusal: Some(Arc::new(|_| Box::pin(std::future::ready(None)))),
            model_flow: None,
            model_catalog: None,
        });
        let renderer = NoSetupFlowRenderer;
        let outcome = handler
            .handle(
                extension(PromptCommandExtensionName::Model, "openai/gpt-5.5"),
                context(&renderer),
            )
            .await;
        assert_eq!(outcome.message, None);
        assert_eq!(
            outcome.summary.as_deref(),
            Some("Model already set to openai/gpt-5.5")
        );
    }

    /// eve `cli/dev/tui/prompt-command-handler.test.ts`: "refuses an explicit model slug when the
    /// model is an external provider".
    #[tokio::test]
    async fn refuses_an_explicit_model_slug_when_the_model_is_an_external_provider() {
        let root = app_root();
        let called = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let called_writer = called.clone();
        let apply_model: ApplyModelFn = Arc::new(move |_, slug| {
            called_writer.store(true, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async move { ApplyModelOutcome::Changed { to: slug } })
        });
        let handler = create_prompt_command_handler(PromptCommandHandlerOptions {
            target: local_target(root.path().to_str().unwrap()),
            bridge: Arc::new(UnavailableSetupBridge),
            apply_model: Some(apply_model.clone()),
            model_change_refusal: Some(Arc::new(|_| {
                Box::pin(std::future::ready(Some(
                    "Model is pinned to the external provider `anthropic`.".to_string(),
                )))
            })),
            model_flow: None,
            model_catalog: None,
        });
        let renderer = NoSetupFlowRenderer;
        let outcome = handler
            .handle(
                extension(PromptCommandExtensionName::Model, "openai/gpt-5.4"),
                context(&renderer),
            )
            .await;
        assert_eq!(
            outcome,
            PromptCommandOutcome {
                message: Some("Model is pinned to the external provider `anthropic`.".to_string()),
                tone: Some(PromptCommandTone::Error),
                summary: Some("Couldn't change the model".to_string()),
                effect: None,
                cancelled: false,
            }
        );
        assert!(!called.load(std::sync::atomic::Ordering::SeqCst));
    }

    /// eve `cli/dev/tui/prompt-command-handler.test.ts`: "requires the inline drawer to complete
    /// a bare /model".
    #[tokio::test]
    async fn requires_the_inline_drawer_to_complete_a_bare_model() {
        let root = app_root();
        let called = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let called_writer = called.clone();
        let handler = create_prompt_command_handler(PromptCommandHandlerOptions {
            target: local_target(root.path().to_str().unwrap()),
            bridge: Arc::new(UnavailableSetupBridge),
            apply_model: Some(Arc::new(move |_, slug| {
                called_writer.store(true, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async move { ApplyModelOutcome::Changed { to: slug } })
            })),
            model_change_refusal: None,
            model_flow: None,
            model_catalog: None,
        });
        let renderer = NoSetupFlowRenderer;
        let outcome = handler
            .handle(
                extension(PromptCommandExtensionName::Model, ""),
                context(&renderer),
            )
            .await;
        assert_eq!(
            outcome,
            PromptCommandOutcome::message("Choose a model from the inline /model suggestions.")
        );
        assert!(!called.load(std::sync::atomic::Ordering::SeqCst));
    }

    /// eve `cli/dev/tui/prompt-command-handler.test.ts`: "reports that model changes need the
    /// local dev server".
    #[tokio::test]
    async fn reports_that_model_changes_need_the_local_dev_server() {
        let root = app_root();
        let handler = create_prompt_command_handler(PromptCommandHandlerOptions {
            target: remote_target(root.path().to_str().unwrap()),
            bridge: Arc::new(UnavailableSetupBridge),
            apply_model: None,
            model_change_refusal: None,
            model_flow: None,
            model_catalog: None,
        });
        let renderer = NoSetupFlowRenderer;
        let outcome = handler
            .handle(
                extension(PromptCommandExtensionName::Model, ""),
                context(&renderer),
            )
            .await;
        assert_eq!(
            outcome,
            PromptCommandOutcome::message(
                "/model needs eve dev running the local server (it is not available when connected to a remote agent)."
            )
        );
    }

    #[tokio::test]
    async fn rejects_a_local_only_command_on_a_remote_target() {
        let root = app_root();
        let handler = create_prompt_command_handler(PromptCommandHandlerOptions {
            target: remote_target(root.path().to_str().unwrap()),
            bridge: Arc::new(UnavailableSetupBridge),
            apply_model: None,
            model_change_refusal: None,
            model_flow: None,
            model_catalog: None,
        });
        let renderer = NoSetupFlowRenderer;
        let outcome = handler
            .handle(
                extension(PromptCommandExtensionName::Deploy, ""),
                context(&renderer),
            )
            .await;
        assert_eq!(
            outcome,
            PromptCommandOutcome::message(
                "/deploy needs eve dev running the local server (it is not available when connected to a remote agent)."
            )
        );
    }

    struct FakeBridge {
        login: fn() -> SetupOutcome,
    }

    /// A bridge whose host supplies eve's structured `/deploy` flow.
    struct StructuredBridge(FakeBridge);
    impl SetupBridge for StructuredBridge {
        fn login<'a>(
            &'a self,
            renderer: &'a dyn SetupFlowRenderer,
        ) -> BridgeFuture<'a, SetupOutcome> {
            self.0.login(renderer)
        }
        fn add<'a>(
            &'a self,
            renderer: &'a dyn SetupFlowRenderer,
            query: &'a str,
        ) -> BridgeFuture<'a, SetupOutcome> {
            self.0.add(renderer, query)
        }
        fn deploy<'a>(
            &'a self,
            _renderer: &'a dyn SetupFlowRenderer,
        ) -> BridgeFuture<'a, SetupOutcome> {
            panic!("the structured flow replaces the coarse deploy")
        }
        fn run_wizard<'a>(
            &'a self,
            renderer: &'a dyn SetupFlowRenderer,
        ) -> BridgeFuture<'a, SetupOutcome> {
            self.0.run_wizard(renderer)
        }
        fn refresh_credentials<'a>(
            &'a self,
            renderer: &'a dyn SetupFlowRenderer,
            provider: &'a str,
        ) -> BridgeFuture<'a, SetupOutcome> {
            self.0.refresh_credentials(renderer, provider)
        }
        fn setup_issues(&self) -> BridgeFuture<'_, Vec<crate::setup_issues::SetupIssue>> {
            self.0.setup_issues()
        }
        fn registry_entries<'a>(&'a self, query: &'a str) -> BridgeFuture<'a, Vec<RegistryEntry>> {
            self.0.registry_entries(query)
        }
        fn setup_flows(&self) -> crate::setup_commands::TuiSetupFlows {
            crate::setup_commands::TuiSetupFlows {
                run_deploy_flow: Some(Arc::new(|_input| {
                    Box::pin(std::future::ready(Ok(
                        crate::setup_commands::DeployFlowResult::Deployed {
                            production_url: Some("https://agent.example.com".into()),
                        },
                    )))
                })),
                ..Default::default()
            }
        }
    }

    #[tokio::test]
    async fn runs_the_hosts_structured_deploy_flow_instead_of_the_coarse_bridge() {
        let root = app_root();
        let handler = create_prompt_command_handler(PromptCommandHandlerOptions {
            target: local_target(root.path().to_str().unwrap()),
            bridge: Arc::new(StructuredBridge(FakeBridge {
                login: || SetupOutcome::Cancelled,
            })),
            apply_model: None,
            model_change_refusal: None,
            model_flow: None,
            model_catalog: None,
        });
        let renderer = FakeFlowContext {
            flow: FakeFlowRenderer,
        };
        let outcome = handler
            .handle(
                extension(PromptCommandExtensionName::Deploy, ""),
                context(&renderer),
            )
            .await;
        assert_eq!(outcome.message, None);
        assert_eq!(
            outcome.summary.as_deref(),
            Some("Deployed to https://agent.example.com")
        );
        assert_eq!(outcome.effect, Some(SetupCommandEffect::Deployed));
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
            Box::pin(std::future::ready(SetupOutcome::Cancelled))
        }
        fn deploy<'a>(
            &'a self,
            _renderer: &'a dyn SetupFlowRenderer,
        ) -> BridgeFuture<'a, SetupOutcome> {
            Box::pin(std::future::ready(SetupOutcome::Cancelled))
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

    /// A bridge whose host supplies eve's structured `/login` flow (`runModelLogin`), always
    /// ready.
    struct LoginFlowBridge;
    impl SetupBridge for LoginFlowBridge {
        fn login<'a>(
            &'a self,
            _renderer: &'a dyn SetupFlowRenderer,
        ) -> BridgeFuture<'a, SetupOutcome> {
            Box::pin(std::future::ready(SetupOutcome::Cancelled))
        }
        fn add<'a>(
            &'a self,
            _renderer: &'a dyn SetupFlowRenderer,
            _query: &'a str,
        ) -> BridgeFuture<'a, SetupOutcome> {
            Box::pin(std::future::ready(SetupOutcome::Cancelled))
        }
        fn deploy<'a>(
            &'a self,
            _renderer: &'a dyn SetupFlowRenderer,
        ) -> BridgeFuture<'a, SetupOutcome> {
            Box::pin(std::future::ready(SetupOutcome::Cancelled))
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
        fn setup_flows(&self) -> crate::setup_commands::TuiSetupFlows {
            crate::setup_commands::TuiSetupFlows {
                run_model_login: Some(Arc::new(|| {
                    Box::pin(std::future::ready(
                        crate::setup_commands::TuiModelLoginResult::Ready { reload: false },
                    ))
                })),
                ..Default::default()
            }
        }
    }

    /// A bridge whose host supplies eve's structured `/add` flow (`runRegistryFlow`), recording
    /// each call's `(app_root, install_root, initial_address)`.
    struct RegistryFlowBridge {
        calls: Arc<Mutex<Vec<(String, Option<String>, Option<String>)>>>,
    }
    impl RegistryFlowBridge {
        fn new() -> (
            Arc<Mutex<Vec<(String, Option<String>, Option<String>)>>>,
            Self,
        ) {
            let calls = Arc::new(Mutex::new(Vec::new()));
            (calls.clone(), Self { calls })
        }
    }
    impl SetupBridge for RegistryFlowBridge {
        fn login<'a>(
            &'a self,
            _renderer: &'a dyn SetupFlowRenderer,
        ) -> BridgeFuture<'a, SetupOutcome> {
            Box::pin(std::future::ready(SetupOutcome::Cancelled))
        }
        fn add<'a>(
            &'a self,
            _renderer: &'a dyn SetupFlowRenderer,
            _query: &'a str,
        ) -> BridgeFuture<'a, SetupOutcome> {
            Box::pin(std::future::ready(SetupOutcome::Cancelled))
        }
        fn deploy<'a>(
            &'a self,
            _renderer: &'a dyn SetupFlowRenderer,
        ) -> BridgeFuture<'a, SetupOutcome> {
            Box::pin(std::future::ready(SetupOutcome::Cancelled))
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
        fn setup_flows(&self) -> crate::setup_commands::TuiSetupFlows {
            let calls = self.calls.clone();
            crate::setup_commands::TuiSetupFlows {
                run_registry_flow: Some(Arc::new(
                    move |input: crate::setup_commands::RegistryFlowInput<'_>| {
                        calls.lock().unwrap().push((
                            input.app_root.clone(),
                            input.install_root.clone(),
                            input.initial_address.clone(),
                        ));
                        Box::pin(std::future::ready(Ok(
                            crate::setup_commands::RegistryFlowResult::Done {
                                result:
                                    crate::registry_result_message::RegistrySessionResult::default(),
                                deployed_production: false,
                            },
                        )))
                    },
                )),
                ..Default::default()
            }
        }
    }

    #[tokio::test]
    async fn forwards_automatic_provider_entry_and_model_access_changes_from_login() {
        let root = app_root();
        let handler = create_prompt_command_handler(PromptCommandHandlerOptions {
            target: local_target(root.path().to_str().unwrap()),
            bridge: Arc::new(FakeBridge {
                login: || SetupOutcome::Completed {
                    summary: "AI Gateway via API key selected.".to_string(),
                    requires_restart: true,
                },
            }),
            apply_model: None,
            model_change_refusal: None,
            model_flow: None,
            model_catalog: None,
        });
        let renderer = FakeFlowContext {
            flow: FakeFlowRenderer,
        };
        let mut ctx = context(&renderer);
        ctx.initial_model_step = true;
        let outcome = handler
            .handle(extension(PromptCommandExtensionName::Login, ""), ctx)
            .await;
        assert_eq!(
            outcome.message.as_deref(),
            Some("AI Gateway via API key selected.")
        );
        assert_eq!(
            outcome.effect,
            Some(SetupCommandEffect::ModelAccessChanged {
                reload: true,
                model: None
            })
        );
        assert!(!outcome.cancelled);
    }

    /// Drives eve `cli/dev/tui/prompt-command-handler.test.ts`'s `it.each` "holds login open
    /// through runtime refresh (failure: %s)" for one case; `fail` selects the case.
    async fn holds_login_open_through_runtime_refresh(fail: bool) -> PromptCommandOutcome {
        let root = app_root();
        let handler = create_prompt_command_handler(PromptCommandHandlerOptions {
            target: local_target(root.path().to_str().unwrap()),
            bridge: Arc::new(FakeBridge {
                login: || SetupOutcome::Completed {
                    summary: "Connected.".to_string(),
                    requires_restart: true,
                },
            }),
            apply_model: None,
            model_change_refusal: None,
            model_flow: None,
            model_catalog: None,
        });
        let ended = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let renderer = RecordingFlowContext {
            flow: RecordingFlowRenderer {
                ended: ended.clone(),
            },
        };
        let mut ctx = context(&renderer);
        let settled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let settled_writer = settled.clone();
        let ended_at_settle = ended.clone();
        ctx.settle_outcome = Some(Arc::new(move |_outcome| {
            settled_writer.store(true, std::sync::atomic::Ordering::SeqCst);
            assert!(
                !ended_at_settle.load(std::sync::atomic::Ordering::SeqCst),
                "the setup panel must stay open until settle_outcome resolves"
            );
            Box::pin(std::future::ready(if fail {
                PromptCommandOutcome {
                    message: Some("The agent could not reload.".to_string()),
                    tone: Some(PromptCommandTone::Error),
                    summary: None,
                    effect: None,
                    cancelled: false,
                }
            } else {
                PromptCommandOutcome::message("Connected.")
            }))
        }));
        let outcome = handler
            .handle(extension(PromptCommandExtensionName::Login, ""), ctx)
            .await;
        assert!(settled.load(std::sync::atomic::Ordering::SeqCst));
        assert!(ended.load(std::sync::atomic::Ordering::SeqCst));
        assert_eq!(outcome.effect, None);
        outcome
    }

    #[tokio::test]
    async fn holds_login_open_through_runtime_refresh_success() {
        let outcome = holds_login_open_through_runtime_refresh(false).await;
        assert_eq!(outcome.message.as_deref(), Some("Connected."));
        assert_eq!(outcome.tone, None);
    }

    #[tokio::test]
    async fn holds_login_open_through_runtime_refresh_failure() {
        let outcome = holds_login_open_through_runtime_refresh(true).await;
        assert_eq!(outcome.tone, Some(PromptCommandTone::Error));
        assert!(
            outcome
                .message
                .as_deref()
                .unwrap()
                .contains("could not reload"),
            "{:?}",
            outcome.message
        );
        assert!(
            !outcome
                .message
                .as_deref()
                .unwrap()
                .contains("private runtime failure")
        );
    }

    /// eve `cli/dev/tui/prompt-command-handler.test.ts`: "routes a /login argument to its
    /// connection".
    #[tokio::test]
    async fn routes_a_login_argument_to_its_connection() {
        let root = app_root();
        let handler = create_prompt_command_handler(PromptCommandHandlerOptions {
            target: local_target(root.path().to_str().unwrap()),
            bridge: Arc::new(LoginFlowBridge),
            apply_model: None,
            model_change_refusal: None,
            model_flow: None,
            model_catalog: None,
        });
        let renderer = FakeFlowContext {
            flow: FakeFlowRenderer,
        };
        let outcome = handler
            .handle(
                extension(PromptCommandExtensionName::Login, "openai-api-key"),
                context(&renderer),
            )
            .await;
        assert_eq!(
            outcome.summary.as_deref(),
            Some("Connected with OpenAI API Key")
        );
    }

    /// eve `cli/dev/tui/prompt-command-handler.test.ts`: "rejects an unknown /login connection".
    #[tokio::test]
    async fn rejects_an_unknown_login_connection() {
        let root = app_root();
        let handler = create_prompt_command_handler(PromptCommandHandlerOptions {
            target: local_target(root.path().to_str().unwrap()),
            bridge: Arc::new(UnavailableSetupBridge),
            apply_model: None,
            model_change_refusal: None,
            model_flow: None,
            model_catalog: None,
        });
        let renderer = FakeFlowContext {
            flow: FakeFlowRenderer,
        };
        let outcome = handler
            .handle(
                extension(PromptCommandExtensionName::Login, "other"),
                context(&renderer),
            )
            .await;
        assert_eq!(
            outcome,
            PromptCommandOutcome::message(
                "Use `/login vercel|chatgpt|vercel-api-key|openai-api-key|anthropic-api-key`."
            )
        );
    }

    /// eve `cli/dev/tui/prompt-command-handler.test.ts`: "routes a /add argument to the registry
    /// flow's initial address".
    #[tokio::test]
    async fn routes_an_add_argument_to_the_registry_flows_initial_address() {
        let (calls, bridge) = RegistryFlowBridge::new();
        let handler = create_prompt_command_handler(PromptCommandHandlerOptions {
            target: local_target("/tmp/weather-agent"),
            bridge: Arc::new(bridge),
            apply_model: None,
            model_change_refusal: None,
            model_flow: None,
            model_catalog: None,
        });
        let renderer = FakeFlowContext {
            flow: FakeFlowRenderer,
        };
        handler
            .handle(
                extension(PromptCommandExtensionName::Add, "channel/slack"),
                context(&renderer),
            )
            .await;
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].2.as_deref(), Some("channel/slack"));
    }

    /// eve `cli/dev/tui/prompt-command-handler.test.ts`: "installs /add items into the selected
    /// workspace agent".
    #[tokio::test]
    async fn installs_add_items_into_the_selected_workspace_agent() {
        let (calls, bridge) = RegistryFlowBridge::new();
        let handler = create_prompt_command_handler(PromptCommandHandlerOptions {
            target: workspace_target(
                "/tmp/weather-workspace",
                "/tmp/weather-workspace/agents/support",
            ),
            bridge: Arc::new(bridge),
            apply_model: None,
            model_change_refusal: None,
            model_flow: None,
            model_catalog: None,
        });
        let renderer = FakeFlowContext {
            flow: FakeFlowRenderer,
        };
        handler
            .handle(
                extension(PromptCommandExtensionName::Add, "channel/slack"),
                context(&renderer),
            )
            .await;
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "/tmp/weather-workspace");
        assert_eq!(
            calls[0].1.as_deref(),
            Some("/tmp/weather-workspace/agents/support")
        );
    }

    #[test]
    fn extension_command_conversion_narrows_the_prompt_command() {
        let command = PromptCommand::Extension {
            name: PromptCommandExtensionName::Add,
            argument: "channel/slack".to_string(),
        };
        assert_eq!(
            ExtensionCommand::try_from(command),
            Ok(ExtensionCommand {
                name: PromptCommandExtensionName::Add,
                argument: "channel/slack".to_string()
            })
        );
        assert!(ExtensionCommand::try_from(PromptCommand::Reset).is_err());
    }

    #[test]
    fn validate_model_slug_matches_eve() {
        assert_eq!(validate_model_slug("anthropic-api/claude-sonnet-5"), None);
        // Unlike eve, adam's model-helper system recognizes `chatgpt/<id>` as a full,
        // round-trippable selection (see the doc comment on `validate_model_slug`), so it is
        // accepted rather than rejected.
        assert_eq!(validate_model_slug("chatgpt/gpt-5.6"), None);
        assert_eq!(
            validate_model_slug("no-slash"),
            Some(
                "`no-slash` isn't a provider/model id (e.g. anthropic/claude-sonnet-5)."
                    .to_string()
            )
        );
        assert_eq!(validate_model_slug("openai/gpt-5.6"), None);
    }

    #[test]
    fn default_apply_model_rewrites_and_reports_unchanged() {
        let dir = ScratchDir::new();
        std::fs::write(
            dir.path().join("agent.rs"),
            "adam::agent! {\n    model: \"anthropic/claude-sonnet-5\",\n}\n",
        )
        .unwrap();
        let root = dir.path().to_str().unwrap();
        let outcome = default_apply_model(root, "openai/gpt-5.6");
        assert_eq!(
            outcome,
            ApplyModelOutcome::Changed {
                to: "openai/gpt-5.6".to_string()
            }
        );
        let outcome = default_apply_model(root, "openai/gpt-5.6");
        assert_eq!(
            outcome,
            ApplyModelOutcome::Unchanged {
                model: "openai/gpt-5.6".to_string()
            }
        );
    }

    #[test]
    fn default_apply_model_rejects_a_structurally_invalid_slug() {
        let dir = ScratchDir::new();
        std::fs::write(dir.path().join("agent.rs"), "adam::agent! { model: \"x\" }").unwrap();
        let outcome = default_apply_model(dir.path().to_str().unwrap(), "not-a-slug");
        assert!(matches!(outcome, ApplyModelOutcome::Rejected { .. }));
    }

    #[test]
    fn default_model_change_refusal_allows_editable_strings_and_blocks_computed_calls() {
        let dir = ScratchDir::new();
        std::fs::write(
            dir.path().join("agent.rs"),
            "adam::agent! { model: \"anthropic/claude-sonnet-5\" }",
        )
        .unwrap();
        assert_eq!(
            default_model_change_refusal(dir.path().to_str().unwrap()),
            None
        );

        std::fs::write(
            dir.path().join("agent.rs"),
            "adam::agent! { model: pick() }",
        )
        .unwrap();
        assert!(default_model_change_refusal(dir.path().to_str().unwrap()).is_some());
    }
}
