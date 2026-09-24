//! The library entry points `adam-cli` wraps (eve `setup/index.ts`).
//!
//! eve's `setup/index.ts` is a flat re-export of the primitives its CLI
//! composes; eve names no `init`/`setup` entry there itself (`cli/commands/
//! init.ts` and its target-resolution helpers are a *CLI*-tier concern, built
//! on `setup/scaffold/index.ts`'s `scaffoldBaseProject`/`addAgentToProject`,
//! not part of `setup/*`). adam follows the same split: this module adds one
//! named entry per command this crate fully owns — `init` (a fresh scaffold;
//! merging into an existing non-adam crate is [`crate::scaffold::
//! add_agent_to_project`], called directly once `adam-cli` has resolved the
//! target the way eve's `init-target.ts` does), `deploy`, `link`,
//! `integration list` / `integration add` (adam's name for eve's
//! `integration setup <kind>`) — so the CLI crate stays a thin argument
//! parser over this tier and the TUI can drive exactly the same entries
//! behind its `SetupBridge` seam.
//!
//! Every entry that prompts takes its terminal through an injected
//! [`crate::prompter::Prompter`], so the same call runs interactively
//! ([`crate::prompter::PlainPrompter`]), headlessly for CI
//! ([`crate::prompter::HeadlessPrompter`]), or inside the TUI.

use std::path::PathBuf;
use std::sync::Arc;

use crate::deploy::DeployTargetKind;
use crate::env::{SharedEnv, system_env};
use crate::integrations::{
    IntegrationSetupResult, IntegrationSetupRunnerDeps, RunIntegrationSetupOptions,
    run_integration_setup, setup_integrations,
};
use crate::prompter::Prompter;
use crate::scaffold::{CURRENT_DIRECTORY_PROJECT_NAME, ScaffoldBaseProjectOptions};
use crate::step::Signal;
use crate::{SetupError, SetupResult};

pub use crate::boxes::resolve_provisioning::TargetSelection;
pub use crate::flows::deploy::{DeployFlowOptions, DeployFlowResult, run_deploy_flow};
pub use crate::flows::install_cli::{InstallCliOptions, InstallCliResult, run_install_cli_flow};
pub use crate::flows::link::{
    CredentialResolution, LinkFlowOptions, LinkFlowResult, run_link_flow,
};
pub use crate::prompter::{HeadlessEvent, HeadlessNextStep, format_headless_event};

/// Terminal, environment and cancellation, shared by every entry.
#[derive(Clone)]
pub struct SetupServices {
    pub prompter: Arc<dyn Prompter>,
    pub env: SharedEnv,
    pub signal: Signal,
}

impl SetupServices {
    /// The interactive services the CLI builds for a tty.
    pub fn interactive() -> Self {
        Self {
            prompter: Arc::new(crate::prompter::PlainPrompter::stdio()),
            env: system_env(),
            signal: Signal::none(),
        }
    }

    /// The services a `--non-interactive` / CI run builds: every prompt
    /// refuses instead of blocking, and the refusal names the missing flag.
    pub fn headless() -> Self {
        Self {
            prompter: Arc::new(crate::prompter::HeadlessPrompter::stdout()),
            env: system_env(),
            signal: Signal::none(),
        }
    }

    pub fn new(prompter: Arc<dyn Prompter>) -> Self {
        Self {
            prompter,
            env: system_env(),
            signal: Signal::none(),
        }
    }

    #[must_use]
    pub fn with_signal(mut self, signal: Signal) -> Self {
        self.signal = signal;
        self
    }

    #[must_use]
    pub fn with_env(mut self, env: SharedEnv) -> Self {
        self.env = env;
        self
    }
}

// ---------------------------------------------------------------------------
// `adam init`
// ---------------------------------------------------------------------------

/// What `adam init` was asked to do: scaffold a fresh adam agent crate (eve
/// `scaffoldBaseProject`). `project_name` of
/// [`CURRENT_DIRECTORY_PROJECT_NAME`] (`"."`) scaffolds in place.
#[derive(Debug, Clone)]
pub struct InitRequest {
    pub project_name: String,
    pub target_directory: Option<PathBuf>,
    pub model: String,
    pub reasoning: Option<String>,
    pub overwrite_existing: bool,
    pub byok_provider: bool,
    pub with_web_chat: bool,
    /// Local adam checkout root (`--adam-path`): scaffolded crates depend on
    /// `adam`/`adam-build` by path under this root instead of by version.
    pub adam_path: Option<String>,
}

impl InitRequest {
    /// A fresh scaffold named `project_name`, using adam's default agent
    /// model, written under the current directory.
    pub fn new(project_name: impl Into<String>) -> Self {
        Self {
            project_name: project_name.into(),
            target_directory: None,
            model: crate::models::DEFAULT_AGENT_MODEL_ID.to_string(),
            reasoning: None,
            overwrite_existing: false,
            byok_provider: false,
            with_web_chat: false,
            adam_path: None,
        }
    }

    /// Scaffolds in place in the current directory instead of a named
    /// subdirectory (eve's [`CURRENT_DIRECTORY_PROJECT_NAME`] target).
    pub fn in_place() -> Self {
        Self::new(CURRENT_DIRECTORY_PROJECT_NAME)
    }

    #[must_use]
    pub fn with_target_directory(mut self, target_directory: impl Into<PathBuf>) -> Self {
        self.target_directory = Some(target_directory.into());
        self
    }

    #[must_use]
    pub fn with_model(mut self, model: impl Into<String>) -> Self {
        self.model = model.into();
        self
    }

    #[must_use]
    pub fn with_reasoning(mut self, reasoning: impl Into<String>) -> Self {
        self.reasoning = Some(reasoning.into());
        self
    }

    #[must_use]
    pub fn overwrite_existing(mut self, overwrite_existing: bool) -> Self {
        self.overwrite_existing = overwrite_existing;
        self
    }

    #[must_use]
    pub fn byok_provider(mut self, byok_provider: bool) -> Self {
        self.byok_provider = byok_provider;
        self
    }

    #[must_use]
    pub fn with_web_chat(mut self, with_web_chat: bool) -> Self {
        self.with_web_chat = with_web_chat;
        self
    }

    #[must_use]
    pub fn with_adam_path(mut self, adam_path: impl Into<String>) -> Self {
        self.adam_path = Some(adam_path.into());
        self
    }
}

/// Runs `adam init`: scaffolds a fresh agent crate at
/// `target_directory/project_name` (or in place, for
/// [`CURRENT_DIRECTORY_PROJECT_NAME`]). Merging an agent into an *existing*
/// non-adam crate is [`crate::scaffold::add_agent_to_project`] — `adam-cli`
/// calls it directly once it has resolved the target directory, mirroring
/// eve's `cli/commands/init-target.ts` split between `scaffoldBaseProject`
/// and `addAgentToProject`.
pub async fn init(request: InitRequest) -> SetupResult<PathBuf> {
    crate::scaffold::scaffold_base_project(ScaffoldBaseProjectOptions {
        project_name: &request.project_name,
        model: &request.model,
        reasoning: request.reasoning.as_deref(),
        target_directory: request.target_directory.as_deref(),
        overwrite_existing: request.overwrite_existing,
        on_overwrite_file: None,
        adam_version: None,
        adam_path: request.adam_path.as_deref(),
        workspace_probe_directory: None,
        workspace_root_mutations: None,
        byok_provider: request.byok_provider,
        with_web_chat: request.with_web_chat,
    })
    .await
}

// ---------------------------------------------------------------------------
// `adam deploy`
// ---------------------------------------------------------------------------

/// What `adam deploy` was asked to do.
#[derive(Debug, Clone)]
pub struct DeployRequest {
    pub app_root: PathBuf,
    /// False when there is no tty: an unlinked directory refuses instead of
    /// prompting.
    pub interactive: bool,
    /// The target a fresh link should use when the flow has to create one.
    pub default_target: DeployTargetKind,
}

impl DeployRequest {
    pub fn new(app_root: impl Into<PathBuf>) -> Self {
        Self {
            app_root: app_root.into(),
            interactive: true,
            default_target: DeployTargetKind::Docker,
        }
    }

    #[must_use]
    pub fn interactive(mut self, interactive: bool) -> Self {
        self.interactive = interactive;
        self
    }

    #[must_use]
    pub fn with_default_target(mut self, target: DeployTargetKind) -> Self {
        self.default_target = target;
        self
    }
}

/// Runs `adam deploy`.
pub async fn deploy(
    request: DeployRequest,
    services: &SetupServices,
) -> SetupResult<DeployFlowResult> {
    run_deploy_flow(
        DeployFlowOptions::new(request.app_root, Arc::clone(&services.prompter))
            .interactive(request.interactive)
            .with_default_target(request.default_target),
    )
    .await
}

// ---------------------------------------------------------------------------
// `adam link`
// ---------------------------------------------------------------------------

/// What `adam link` was asked to do.
#[derive(Debug, Clone)]
pub struct LinkRequest {
    pub app_root: PathBuf,
    /// Pre-answers the where-to-run gate; `None` asks it.
    pub target: Option<DeployTargetKind>,
    /// Whether the caller may only bind an existing deployment (`adam link`,
    /// the default) or may also create one.
    pub selection: TargetSelection,
}

impl LinkRequest {
    pub fn new(app_root: impl Into<PathBuf>) -> Self {
        Self {
            app_root: app_root.into(),
            target: None,
            selection: TargetSelection::ExistingOnly,
        }
    }

    #[must_use]
    pub fn with_target(mut self, target: DeployTargetKind) -> Self {
        self.target = Some(target);
        self
    }

    #[must_use]
    pub fn create_or_link(mut self) -> Self {
        self.selection = TargetSelection::CreateOrLink;
        self
    }
}

/// Runs `adam link`, binding a deploy target in `adam.toml [deploy]`.
pub async fn link(request: LinkRequest, services: &SetupServices) -> SetupResult<LinkFlowResult> {
    let mut options = LinkFlowOptions::new(request.app_root, Arc::clone(&services.prompter))
        .with_target_selection(request.selection);
    if let Some(target) = request.target {
        options = options.with_target(target);
    }
    options.signal = services.signal.clone();
    run_link_flow(options).await
}

/// The deploy targets `adam link --target` accepts, for the CLI's value parser
/// and its `--help`.
pub fn link_targets() -> Vec<(&'static str, &'static str, &'static str)> {
    DeployTargetKind::ALL
        .into_iter()
        .map(|kind| (kind.slug(), kind.label(), kind.hint()))
        .collect()
}

// ---------------------------------------------------------------------------
// `adam integration ...`
// ---------------------------------------------------------------------------

/// One row of `adam integration list`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IntegrationSummary {
    pub kind: String,
    pub label: String,
    pub hint: Option<String>,
}

/// Runs `adam integration list`, in the canonical picker order.
pub fn integration_list() -> Vec<IntegrationSummary> {
    setup_integrations()
        .iter()
        .map(|integration| IntegrationSummary {
            kind: integration.kind.to_string(),
            label: integration.label.to_string(),
            hint: integration.hint.map(str::to_string),
        })
        .collect()
}

/// What `adam integration add <kind>` was asked to do.
#[derive(Clone)]
pub struct IntegrationRequest {
    pub kind: String,
    /// The agent crate whose authored files are changed.
    pub app_root: PathBuf,
    /// The project root for shared dependencies and environment files.
    pub project_root: Option<PathBuf>,
    /// Overwrite files the integration already scaffolded.
    pub force: bool,
    /// `--non-interactive`: questions resolve headlessly, and a required one
    /// with no answer raises [`SetupError::InteractionRequired`].
    pub non_interactive: bool,
    /// `--yes`: take detected/recommended values (eve `withPolicy("assume")`).
    pub assume: bool,
    /// `--answer key=<JSON>` values (eve `withAnswers`).
    pub answers: crate::setup_answers::SetupAnswerMap,
    /// A headless caller's external-action announcer (eve's inline
    /// `nonInteractive ? (action) => {...} : undefined`); see
    /// [`crate::integrations::shared::ui::headless_begin_external_action`].
    pub begin_external_action: Option<crate::integrations::shared::ui::BeginExternalAction>,
}

impl std::fmt::Debug for IntegrationRequest {
    /// `begin_external_action` is a closure, not `Debug`; every other field
    /// prints normally.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IntegrationRequest")
            .field("kind", &self.kind)
            .field("app_root", &self.app_root)
            .field("project_root", &self.project_root)
            .field("force", &self.force)
            .field("non_interactive", &self.non_interactive)
            .field("assume", &self.assume)
            .field("answers", &self.answers)
            .field(
                "begin_external_action",
                &self.begin_external_action.is_some(),
            )
            .finish()
    }
}

impl IntegrationRequest {
    pub fn new(kind: impl Into<String>, app_root: impl Into<PathBuf>) -> Self {
        Self {
            kind: kind.into(),
            app_root: app_root.into(),
            project_root: None,
            force: false,
            non_interactive: false,
            assume: false,
            answers: crate::setup_answers::SetupAnswerMap::new(),
            begin_external_action: None,
        }
    }

    #[must_use]
    pub fn force(mut self, force: bool) -> Self {
        self.force = force;
        self
    }

    #[must_use]
    pub fn non_interactive(mut self, non_interactive: bool) -> Self {
        self.non_interactive = non_interactive;
        self
    }

    #[must_use]
    pub fn with_begin_external_action(
        mut self,
        action: crate::integrations::shared::ui::BeginExternalAction,
    ) -> Self {
        self.begin_external_action = Some(action);
        self
    }

    #[must_use]
    pub fn assume(mut self, assume: bool) -> Self {
        self.assume = assume;
        self
    }

    #[must_use]
    pub fn with_answers(mut self, answers: crate::setup_answers::SetupAnswerMap) -> Self {
        self.answers = answers;
        self
    }

    #[must_use]
    pub fn with_project_root(mut self, project_root: impl Into<PathBuf>) -> Self {
        self.project_root = Some(project_root.into());
        self
    }
}

/// The asker stack eve's `runIntegrationSetupCommand` composes:
/// `withAnswers(answers)(yes ? withPolicy("assume")(base) : base)` over a
/// headless or interactive base.
pub fn setup_command_asker(
    non_interactive: bool,
    assume: bool,
    answers: crate::setup_answers::SetupAnswerMap,
    services: &SetupServices,
) -> crate::ask::SharedAsker {
    let base = if non_interactive {
        crate::ask::headless_asker()
    } else {
        crate::ask::interactive_asker(Arc::clone(&services.prompter))
    };
    let policy = if assume {
        crate::ask::with_policy(base, crate::ask::AnswerPolicy::Assume)
    } else {
        base
    };
    crate::ask::with_answers(policy, answers, Arc::clone(&services.env))
}

/// Runs `adam integration add <kind>`.
pub async fn integration_add(
    request: IntegrationRequest,
    services: &SetupServices,
) -> SetupResult<IntegrationSetupResult> {
    let mut options =
        RunIntegrationSetupOptions::new(request.app_root, Arc::clone(&services.prompter));
    options.asker = Some(setup_command_asker(
        request.non_interactive,
        request.assume,
        request.answers,
        services,
    ));
    options.project_root = request.project_root;
    options.force = request.force;
    options.signal = services.signal.clone();
    options.begin_external_action = request.begin_external_action;
    run_integration_setup(
        &request.kind,
        options,
        &IntegrationSetupRunnerDeps::default(),
    )
    .await
}

// ---------------------------------------------------------------------------
// Headless reporting
// ---------------------------------------------------------------------------

/// Folds a setup failure into the `--json` lifecycle event a driver reads,
/// so an agent driving the CLI learns exactly what is missing.
pub fn headless_event_for(error: &SetupError) -> HeadlessEvent {
    match error {
        SetupError::HumanActionRequired(action) => {
            HeadlessEvent::action_required(action, Vec::new())
        }
        SetupError::InteractionRequired(question) => HeadlessEvent::Error {
            status: "error".to_string(),
            reason: "interaction_required".to_string(),
            message: error.to_string(),
            hint: Some(format!(
                "Answer \"{}\" with a flag and re-run.",
                question.key()
            )),
        },
        SetupError::PrerequisiteRequired(prerequisite) => HeadlessEvent::Error {
            status: "error".to_string(),
            reason: prerequisite.code().to_string(),
            message: prerequisite.message().to_string(),
            hint: None,
        },
        SetupError::HeadlessPrompt(_) => HeadlessEvent::Error {
            status: "error".to_string(),
            reason: "headless_prompt".to_string(),
            message: error.to_string(),
            hint: None,
        },
        SetupError::Cancelled => HeadlessEvent::error("cancelled", error.to_string()),
        other => HeadlessEvent::error("failed", other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ask::{Question, SelectOption};
    use crate::error::SetupPrerequisite;
    use crate::human_action::HumanAction;

    #[test]
    fn link_targets_lists_every_deploy_target() {
        let targets = link_targets();
        assert_eq!(targets.len(), 4);
        assert_eq!(targets[0].0, "docker");
        assert!(targets.iter().any(|(slug, _, _)| *slug == "ssh"));
        assert!(targets.iter().all(|(_, _, hint)| !hint.is_empty()));
    }

    #[test]
    fn integration_list_is_the_canonical_picker_order() {
        let listed = integration_list();
        assert!(!listed.is_empty());
        assert_eq!(listed[0].kind, setup_integrations()[0].kind);
        assert!(listed.iter().all(|row| !row.label.is_empty()));
    }

    #[test]
    fn a_human_action_becomes_an_action_required_event() {
        let event = headless_event_for(&SetupError::HumanActionRequired(Box::new(
            HumanAction::new("adam-link", "adam link", "needs a link"),
        )));
        let line = format_headless_event(&event);
        assert!(line.contains(r#""status":"action_required""#));
        assert!(line.contains("adam link"));
    }

    #[test]
    fn an_interaction_requirement_names_the_question_to_answer() {
        let question = Question::select(
            "model",
            "Pick a model",
            vec![SelectOption::id_valued("a", "A")],
        )
        .required(true);
        let event = headless_event_for(&SetupError::InteractionRequired(Box::new(question.into())));
        let HeadlessEvent::Error { reason, hint, .. } = event else {
            panic!("expected an error event");
        };
        assert_eq!(reason, "interaction_required");
        assert!(hint.expect("hint").contains("model"));
    }

    #[test]
    fn a_prerequisite_carries_its_own_code_and_message() {
        let event = headless_event_for(&SetupError::PrerequisiteRequired(Box::new(
            SetupPrerequisite::Environment {
                code: "token".to_string(),
                message: "Set DISCORD_BOT_TOKEN, then retry setup.".to_string(),
                variable: "DISCORD_BOT_TOKEN".to_string(),
                sensitive: true,
            },
        )));
        let HeadlessEvent::Error {
            reason, message, ..
        } = event
        else {
            panic!("expected an error event");
        };
        assert_eq!(reason, "token");
        assert!(message.contains("DISCORD_BOT_TOKEN"));
    }

    #[test]
    fn a_cancel_is_reported_as_cancelled_not_as_a_failure() {
        let HeadlessEvent::Error { reason, .. } = headless_event_for(&SetupError::Cancelled) else {
            panic!("expected an error event");
        };
        assert_eq!(reason, "cancelled");
    }

    #[test]
    fn requests_carry_their_defaults() {
        let deploy = DeployRequest::new("/tmp/a");
        assert!(deploy.interactive);
        assert_eq!(deploy.default_target, DeployTargetKind::Docker);

        let link = LinkRequest::new("/tmp/a");
        assert_eq!(link.selection, TargetSelection::ExistingOnly);
        assert!(
            LinkRequest::new("/tmp/a").create_or_link().selection == TargetSelection::CreateOrLink
        );

        let integration = IntegrationRequest::new("slack", "/tmp/a").force(true);
        assert_eq!(integration.kind, "slack");
        assert!(integration.force);
    }

    #[test]
    fn init_requests_default_to_the_built_in_agent_model() {
        let request = InitRequest::new("my-agent");
        assert_eq!(request.project_name, "my-agent");
        assert_eq!(request.model, crate::models::DEFAULT_AGENT_MODEL_ID);
        assert!(!request.overwrite_existing);

        let in_place = InitRequest::in_place().with_model("anthropic/claude-sonnet-5");
        assert_eq!(in_place.project_name, CURRENT_DIRECTORY_PROJECT_NAME);
        assert_eq!(in_place.model, "anthropic/claude-sonnet-5");
    }

    #[tokio::test]
    async fn init_scaffolds_a_fresh_project() {
        let dir = tempfile::tempdir().expect("tempdir");
        let target_root = init(
            InitRequest::new("my-agent")
                .with_target_directory(dir.path())
                .with_model("anthropic/claude-sonnet-5"),
        )
        .await
        .expect("init");

        assert!(target_root.join("agent/agent.rs").exists());
        assert!(target_root.join("Cargo.toml").exists());
        assert!(crate::scaffold::is_adam_project(&target_root).await);
    }

    /// Ports eve `integration-setup.test.ts` "passes force to the integration
    /// runner": a second `adam integration add web` skips the
    /// already-scaffolded client; `force: true` overwrites it instead. eve's
    /// own test only asserts the mocked runner saw `force: true`; adam has no
    /// separate runner to mock, so this exercises the real, observable
    /// difference `force` makes end to end.
    #[tokio::test]
    async fn force_makes_a_repeat_integration_add_overwrite_instead_of_skip() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(
            dir.path().join("Cargo.toml"),
            "[package]\nname = \"agent\"\nversion = \"0.1.0\"\n",
        )
        .expect("manifest");
        let services = headless_services();

        let IntegrationSetupResult::Done(first) =
            integration_add(IntegrationRequest::new("web", dir.path()), &services)
                .await
                .expect("first run")
        else {
            panic!("expected completion");
        };
        assert!(first.deployment_required);

        let IntegrationSetupResult::Done(repeat) =
            integration_add(IntegrationRequest::new("web", dir.path()), &services)
                .await
                .expect("repeat run")
        else {
            panic!("expected completion");
        };
        assert!(!repeat.deployment_required, "should skip without force");

        let IntegrationSetupResult::Done(forced) = integration_add(
            IntegrationRequest::new("web", dir.path()).force(true),
            &services,
        )
        .await
        .expect("forced run") else {
            panic!("expected completion");
        };
        assert!(forced.deployment_required, "force should overwrite");
    }

    // eve `runIntegrationSetupCommand`'s asker stack:
    // `withAnswers(answers)(yes ? withPolicy("assume")(base) : base)`. The next two tests port
    // "passes answer-backed headless setup to the runner" and "assumes recommended setup answers
    // with --yes in interactive mode".

    fn mode_question() -> Question {
        Question::select(
            "mode",
            "Mode?",
            vec![
                SelectOption::id_valued("portable", "Portable"),
                SelectOption::id_valued("native", "Native"),
            ],
        )
        .recommended(serde_json::json!("native"))
        .required(true)
    }

    fn headless_services() -> SetupServices {
        SetupServices::headless().with_env(Arc::new(crate::env::MapEnv::new()))
    }

    /// Ports eve `integration-setup.test.ts` "passes answer-backed headless
    /// setup to the runner" (the answered half) and "serializes structured
    /// missing input in headless JSON mode" (the blocked half; see
    /// `blocked_event_for`'s own tests in `setup_answers.rs` for the emitted
    /// event's exact shape).
    #[tokio::test]
    async fn a_headless_command_asker_takes_answers_and_blocks_without_them() {
        let services = headless_services();
        let answers: crate::setup_answers::SetupAnswerMap =
            [("mode".to_string(), serde_json::json!("portable"))]
                .into_iter()
                .collect();
        let asker = setup_command_asker(true, false, answers, &services);
        assert_eq!(
            asker.ask(&mode_question()).await.expect("answered"),
            serde_json::json!("portable")
        );

        let asker = setup_command_asker(true, false, Default::default(), &services);
        let error = asker.ask(&mode_question()).await.expect_err("required");
        assert!(matches!(error, SetupError::InteractionRequired(_)));
        assert!(crate::setup_answers::blocked_event_for(&error).is_some());
    }

    /// Ports eve `integration-setup.test.ts` "assumes recommended setup
    /// answers with --yes in interactive mode".
    #[tokio::test]
    async fn yes_takes_the_recommended_value_and_an_answer_still_wins() {
        let services = headless_services();
        let asker = setup_command_asker(true, true, Default::default(), &services);
        assert_eq!(
            asker.ask(&mode_question()).await.expect("assumed"),
            serde_json::json!("native")
        );
        let answers: crate::setup_answers::SetupAnswerMap =
            [("mode".to_string(), serde_json::json!("bogus"))]
                .into_iter()
                .collect();
        let asker = setup_command_asker(true, true, answers, &services);
        let error = asker.ask(&mode_question()).await.expect_err("invalid");
        assert_eq!(
            error.to_string(),
            "Invalid answer for \"mode\": bogus. Expected one of: portable, native."
        );
    }

    /// Ports eve `integration-setup.test.ts` "delegates registry-owned setup
    /// to the integration runner": eve asserts the mocked runner saw the
    /// right options and that its own `resolveVercelProject` reaches
    /// `ensureVercelProject`; adam has no separate runner to mock and its
    /// deploy-target resolver is `run_integration_setup`'s own
    /// `resolve_deploy_target` default (covered by `runner.rs`'s
    /// `checks_the_deploy_target_before_running_the_integration`), so this
    /// exercises the same delegation end to end instead.
    #[tokio::test]
    async fn a_non_interactive_web_setup_scaffolds_the_web_chat_client() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(
            dir.path().join("Cargo.toml"),
            "[package]\nname = \"my-agent\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
        )
        .expect("manifest");
        let request = IntegrationRequest::new("web", dir.path())
            .non_interactive(true)
            .assume(true);
        let result = integration_add(request, &headless_services())
            .await
            .expect("sets up");
        assert!(matches!(result, IntegrationSetupResult::Done(_)));
        assert!(dir.path().join("web/Cargo.toml").exists());
    }
}
