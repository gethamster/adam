//! eve's `cli/dev/tui/setup-commands.test.ts`, ported 1:1 against [`TuiSetupFlows`] (eve's
//! `flows` seam) and [`TuiSetupCommandInput::model_flow`] (eve's `runModelFlow` override).
//!
//! eve's `createFakePrompter({ single })` answers `prompter.select`; adam's setup prompter *is*
//! the renderer, so [`FakePanel`] answers `read_select` with the configured upgrade choice.

use std::sync::Arc;

use parking_lot::Mutex;

use super::*;
use crate::provider_picker::{ProviderPickerChoice, ProviderPickerRequest};
use crate::registry_result_message::{
    RegistryFact, RegistryFailure, RegistryInstalledItem, RegistryOutcome,
};
use crate::setup_bridge::{BridgeFuture, RegistryEntry};
use crate::setup_flow::{
    ChannelSetupChoiceOptions, FlowFuture, LineTone, PlannerNavigation, SelectNotice,
    SetupEditableField, SetupEditableSelectResult, SetupFlowContent,
};

const APP_ROOT: &str = "/tmp/weather-agent";

/// eve's `fakePanelRenderer()`: records calls, answers selects, fires interrupts on demand.
struct FakePanel {
    calls: Mutex<Vec<String>>,
    select_answer: Mutex<Option<String>>,
    interrupt: tokio::sync::Notify,
    interrupt_kind: Mutex<SetupFlowInterrupt>,
}

impl FakePanel {
    fn new() -> Self {
        Self {
            calls: Mutex::new(Vec::new()),
            select_answer: Mutex::new(None),
            interrupt: tokio::sync::Notify::new(),
            interrupt_kind: Mutex::new(SetupFlowInterrupt::Escape),
        }
    }

    fn answering(choice: &str) -> Self {
        let panel = Self::new();
        *panel.select_answer.lock() = Some(choice.to_string());
        panel
    }

    fn fire_interrupt(&self, kind: SetupFlowInterrupt) {
        *self.interrupt_kind.lock() = kind;
        self.interrupt.notify_one();
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().clone()
    }

    fn record(&self, call: impl Into<String>) {
        self.calls.lock().push(call.into());
    }
}

impl SetupFlowRenderer for FakePanel {
    fn begin(&self, _title: &str, _indicator: SetupFlowIndicator) {}
    fn set_navigation(&self, navigation: Option<PlannerNavigation>) {
        self.record(format!("navigation:{}", navigation.is_some()));
    }
    fn end(&self, _preserve_diagnostics: bool) {}
    fn read_select<'a>(
        &'a self,
        _request: SetupSelectRequest,
    ) -> FlowFuture<'a, SetupSelectResult> {
        self.record("select");
        let answer = self.select_answer.lock().clone();
        Box::pin(std::future::ready(match answer {
            Some(value) => SetupSelectResult::Chosen(vec![value]),
            None => SetupSelectResult::Chosen(Vec::new()),
        }))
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
        _request: ProviderPickerRequest,
    ) -> FlowFuture<'a, Option<ProviderPickerChoice>> {
        Box::pin(std::future::ready(None))
    }
    fn read_model_picker<'a>(
        &'a self,
        _request: ModelSettingsRequest,
    ) -> FlowFuture<'a, Option<ModelSettingsResult>> {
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
        Box::pin(std::future::ready(Some(String::new())))
    }
    fn read_acknowledge<'a>(&'a self, _message: String, _lines: Vec<String>) -> FlowFuture<'a, ()> {
        Box::pin(std::future::ready(()))
    }
    fn read_choice<'a>(
        &'a self,
        _options: ChannelSetupChoiceOptions,
    ) -> FlowFuture<'a, Option<String>> {
        Box::pin(std::future::ready(None))
    }
    fn set_status(&self, status: Option<SetupFlowStatus>) {
        match status {
            Some(SetupFlowStatus::Working(text)) => self.record(format!("status:{text}")),
            Some(SetupFlowStatus::ExternalAction { text, .. }) => {
                self.record(format!("status:{text}"));
            }
            None => self.record("status:none"),
        }
    }
    fn render_line(&self, _text: &str, _tone: LineTone) {}
    fn replace_content(&self, content: Option<SetupFlowContent>) {
        self.record(format!("content:{}", content.is_some()));
    }
    fn render_output(&self, _text: &str) {}
    fn wait_for_interrupt(&self, _interruptible: bool) -> FlowFuture<'_, SetupFlowInterrupt> {
        self.record("interrupt");
        Box::pin(async move {
            self.interrupt.notified().await;
            *self.interrupt_kind.lock()
        })
    }
}

/// A bridge the structured flows never reach.
struct NoBridge;

impl SetupBridge for NoBridge {
    fn login<'a>(&'a self, _renderer: &'a dyn SetupFlowRenderer) -> BridgeFuture<'a, SetupOutcome> {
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
}

/// eve's `fakeFlows()` defaults.
fn fake_flows() -> TuiSetupFlows {
    TuiSetupFlows {
        run_registry_flow: Some(registry(|| {
            Ok(registry_result(RegistrySessionResult::default()))
        })),
        run_deploy_flow: Some(Arc::new(|_input| {
            Box::pin(std::future::ready(Ok(DeployFlowResult::Deployed {
                production_url: Some("https://my-agent.vercel.app".into()),
            })))
        })),
        run_install_vercel_cli_flow: Some(install(|| Ok(InstallVercelCliResult::Installed))),
    }
}

fn registry_result(result: RegistrySessionResult) -> RegistryFlowResult {
    RegistryFlowResult::Done {
        result,
        deployed_production: false,
    }
}

fn registry(
    result: impl Fn() -> Result<RegistryFlowResult, SetupFlowError> + Send + Sync + 'static,
) -> RegistryFlowOverride {
    Arc::new(move |_input| Box::pin(std::future::ready(result())))
}

fn install(
    result: impl Fn() -> Result<InstallVercelCliResult, SetupFlowError> + Send + Sync + 'static,
) -> InstallVercelCliOverride {
    Arc::new(move |_input| Box::pin(std::future::ready(result())))
}

fn model_done(
    access_changed: bool,
    model_message: Option<&str>,
    provider_selection: Option<ProviderSelection>,
) -> ModelFlowResult {
    ModelFlowResult::Done {
        access_changed,
        model_message: model_message.map(str::to_string),
        provider_selection,
    }
}

const APPLY_LINE: &str = "Model changed to openai/gpt-5.5. Live on your next prompt.";

fn default_model() -> ModelFlowOverride {
    fixed_model(model_done(true, Some(APPLY_LINE), None))
}

fn fixed_model(result: ModelFlowResult) -> ModelFlowOverride {
    Arc::new(move |_input| Box::pin(std::future::ready(result.clone())))
}

fn input<'a>(
    command: TuiSetupCommand,
    renderer: &'a dyn SetupFlowRenderer,
    flows: TuiSetupFlows,
) -> TuiSetupCommandInput<'a> {
    TuiSetupCommandInput {
        command,
        app_root: APP_ROOT.to_string(),
        agent_root: None,
        renderer,
        bridge: &NoBridge,
        initial_model_step: false,
        initial_registry_address: None,
        on_onboarding_screen: None,
        chatgpt_account_label: None,
        with_exclusive_terminal: None,
        model_flow: Some(default_model()),
        model_catalog: None,
        flows,
    }
}

fn result(
    message: &str,
    tone: Option<SetupResultTone>,
    preserve: bool,
    effect: Option<SetupCommandEffect>,
) -> TuiSetupCommandResult {
    TuiSetupCommandResult {
        message: message.to_string(),
        cancelled: false,
        partial: false,
        tone,
        preserve_flow_diagnostics: preserve,
        effect,
    }
}

fn access_changed() -> Option<SetupCommandEffect> {
    Some(SetupCommandEffect::ModelAccessChanged {
        reload: true,
        model: None,
    })
}

fn cancelled_with(effect: Option<SetupCommandEffect>) -> TuiSetupCommandResult {
    TuiSetupCommandResult {
        message: String::new(),
        cancelled: true,
        partial: false,
        tone: None,
        preserve_flow_diagnostics: false,
        effect,
    }
}

fn item(title: &str) -> RegistryInstalledItem {
    RegistryInstalledItem {
        title: title.into(),
        facts: vec![],
        output: vec![],
    }
}

fn human_action(kind: &str, command: &str, reason: &str) -> SetupFlowError {
    SetupFlowError::HumanAction(HumanActionRequired {
        kind: kind.into(),
        command: command.into(),
        reason: reason.into(),
    })
}

fn cli_upgrade_required() -> SetupFlowError {
    human_action(
        "vercel-cli-upgrade",
        "vercel upgrade",
        "The installed Vercel CLI does not support the required team-list options.",
    )
}

/// Captures what a structured flow was called with.
#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<String>>>);

impl Captured {
    fn push(&self, value: String) {
        self.0.lock().push(value);
    }
    fn values(&self) -> Vec<String> {
        self.0.lock().clone()
    }
}

// describe("runTuiSetupCommand")

/// "arms the interrupt trap before an addressed add opens its confirmation"
#[tokio::test]
async fn arms_the_interrupt_trap_before_an_addressed_add_opens_its_confirmation() {
    let panel = FakePanel::answering("install");
    let mut flows = fake_flows();
    flows.run_registry_flow = Some(Arc::new(|input: RegistryFlowInput<'_>| {
        Box::pin(async move {
            input
                .renderer
                .read_select(SetupSelectRequest::Single {
                    base: SetupSelectRequestBase {
                        message: "Add eve/self-modification?".into(),
                        options: vec![SetupPanelOption::new("install", "Install and set up")],
                        ..SetupSelectRequestBase::default()
                    },
                    layout: SingleSelectLayout::Single,
                    initial_value: None,
                })
                .await;
            Ok(registry_result(RegistrySessionResult::default()))
        })
    }));
    run_tui_setup_command(input(TuiSetupCommand::Add, &panel, flows)).await;
    assert_eq!(panel.calls()[..2], ["interrupt", "select"]);
}

/// "describes dependency installation while adding an item"
#[tokio::test]
async fn describes_dependency_installation_while_adding_an_item() {
    let panel = FakePanel::new();
    let mut flows = fake_flows();
    flows.run_registry_flow = Some(Arc::new(|input: RegistryFlowInput<'_>| {
        (input.on_item_start)(
            &RegistryCatalogItem {
                name: "channel/web".into(),
                title: Some("Web Chat".into()),
            },
            0,
            4,
        );
        Box::pin(std::future::ready(Ok(registry_result(
            RegistrySessionResult::default(),
        ))))
    }));
    run_tui_setup_command(input(TuiSetupCommand::Add, &panel, flows)).await;
    let calls = panel.calls();
    assert!(calls.contains(&"navigation:false".to_string()));
    assert!(calls.contains(&"content:false".to_string()));
    assert!(calls.contains(&"status:Adding Web Chat · 1 of 4".to_string()));
}

/// "edits the selected workspace agent while configuring project-level provider access"
#[tokio::test]
async fn edits_the_selected_workspace_agent_while_configuring_project_level_provider_access() {
    let panel = FakePanel::new();
    let captured = Captured::default();
    let seen = captured.clone();
    let mut command = input(TuiSetupCommand::Model, &panel, fake_flows());
    command.agent_root = Some("/tmp/project/agents/researcher".into());
    command.model_flow = Some(Arc::new(move |input: ModelFlowInput<'_>| {
        seen.push(format!("{}|{}", input.app_root, input.environment_root));
        Box::pin(std::future::ready(model_done(true, Some(APPLY_LINE), None)))
    }));
    run_tui_setup_command(command).await;
    assert_eq!(
        captured.values(),
        [format!("/tmp/project/agents/researcher|{APP_ROOT}")]
    );
}

/// "does not rebuild model access after a rejected edit"
#[tokio::test]
async fn does_not_rebuild_model_access_after_a_rejected_edit() {
    let panel = FakePanel::new();
    let mut command = input(TuiSetupCommand::Model, &panel, fake_flows());
    command.model_flow = Some(fixed_model(model_done(
        false,
        Some("Couldn't confirm the id."),
        None,
    )));
    assert_eq!(
        run_tui_setup_command(command).await,
        result("Couldn't confirm the id.", None, false, None)
    );
}

/// "keeps model setup attached to the TUI panel"
#[tokio::test]
async fn keeps_model_setup_attached_to_the_tui_panel() {
    let panel = FakePanel::new();
    let exclusive_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = exclusive_calls.clone();
    let mut command = input(TuiSetupCommand::Model, &panel, fake_flows());
    command.with_exclusive_terminal = Some(Arc::new(move |task| {
        counter.fetch_add(1, Ordering::SeqCst);
        task
    }));
    run_tui_setup_command(command).await;
    assert_eq!(exclusive_calls.load(Ordering::SeqCst), 0);
}

/// "forwards an automatic provider entry to the model flow"
#[tokio::test]
async fn forwards_an_automatic_provider_entry_to_the_model_flow() {
    let panel = FakePanel::new();
    let captured = Captured::default();
    let seen = captured.clone();
    let mut command = input(TuiSetupCommand::Model, &panel, fake_flows());
    command.initial_model_step = true;
    command.model_flow = Some(Arc::new(move |input: ModelFlowInput<'_>| {
        seen.push(format!(
            "{}|{}",
            input.app_root, input.initial_step_provider
        ));
        Box::pin(std::future::ready(model_done(true, Some(APPLY_LINE), None)))
    }));
    run_tui_setup_command(command).await;
    assert_eq!(captured.values(), [format!("{APP_ROOT}|true")]);
}

/// "reports the selected API-key provider without claiming a connection"
#[tokio::test]
async fn reports_the_selected_api_key_provider_without_claiming_a_connection() {
    let panel = FakePanel::new();
    let mut command = input(TuiSetupCommand::Model, &panel, fake_flows());
    command.model_flow = Some(fixed_model(model_done(
        true,
        None,
        Some(ProviderSelection::AiGatewayKey),
    )));
    assert_eq!(
        run_tui_setup_command(command).await,
        result(
            "AI Gateway via API key selected.",
            None,
            false,
            access_changed()
        )
    );
}

/// "reports the selected ChatGPT subscription"
#[tokio::test]
async fn reports_the_selected_chatgpt_subscription() {
    let panel = FakePanel::new();
    let mut command = input(TuiSetupCommand::Model, &panel, fake_flows());
    command.model_flow = Some(fixed_model(model_done(
        true,
        None,
        Some(ProviderSelection::Chatgpt),
    )));
    assert_eq!(
        run_tui_setup_command(command).await,
        result(
            "ChatGPT subscription selected.",
            None,
            false,
            access_changed()
        )
    );
}

fn upgrade_command<'a>(
    panel: &'a FakePanel,
    install_result: InstallVercelCliOverride,
    captured: &Captured,
) -> TuiSetupCommandInput<'a> {
    let mut flows = fake_flows();
    let seen = captured.clone();
    flows.run_install_vercel_cli_flow = Some(Arc::new(move |input: InstallVercelCliInput<'_>| {
        seen.push(format!("{}|{}", input.app_root, input.upgrade));
        install_result(input)
    }));
    let mut command = input(TuiSetupCommand::Model, panel, flows);
    command.model_flow = Some(fixed_model(ModelFlowResult::Failed(cli_upgrade_required())));
    command
}

/// "prompts to upgrade an old Vercel CLI when setup reports it unsupported"
#[tokio::test]
async fn prompts_to_upgrade_an_old_vercel_cli_when_setup_reports_it_unsupported() {
    let panel = FakePanel::answering("upgrade");
    let captured = Captured::default();
    let command = upgrade_command(
        &panel,
        install(|| Ok(InstallVercelCliResult::Installed)),
        &captured,
    );
    assert_eq!(
        run_tui_setup_command(command).await,
        result(
            "Upgraded the Vercel CLI. Retry /model.",
            Some(SetupResultTone::Error),
            false,
            None
        )
    );
    assert_eq!(captured.values(), [format!("{APP_ROOT}|true")]);
}

/// "gives the manual upgrade command when the old-CLI prompt is declined"
#[tokio::test]
async fn gives_the_manual_upgrade_command_when_the_old_cli_prompt_is_declined() {
    let panel = FakePanel::answering("later");
    let captured = Captured::default();
    let command = upgrade_command(
        &panel,
        install(|| Ok(InstallVercelCliResult::Installed)),
        &captured,
    );
    assert_eq!(
        run_tui_setup_command(command).await,
        result(
            "The Vercel CLI needs an update — run `vercel upgrade`, then retry /model.",
            Some(SetupResultTone::Error),
            true,
            None
        )
    );
    assert!(captured.values().is_empty());
}

/// "prints a thrown upgrade error with the manual command"
#[tokio::test]
async fn prints_a_thrown_upgrade_error_with_the_manual_command() {
    let panel = FakePanel::answering("upgrade");
    let command = upgrade_command(
        &panel,
        install(|| Err(SetupFlowError::Failed("package manager failed".into()))),
        &Captured::default(),
    );
    assert_eq!(
        run_tui_setup_command(command).await,
        result(
            "Couldn't upgrade the Vercel CLI (package manager failed) — run `vercel upgrade`, then retry /model.",
            Some(SetupResultTone::Error),
            true,
            None
        )
    );
}

/// "prints the native CLI failure reason with the manual command"
#[tokio::test]
async fn prints_the_native_cli_failure_reason_with_the_manual_command() {
    let panel = FakePanel::answering("upgrade");
    let command = upgrade_command(
        &panel,
        install(|| {
            Ok(InstallVercelCliResult::Failed {
                reason: Some(
                    "ERR_PNPM_NO_GLOBAL_BIN_DIR Unable to find the global bin directory".into(),
                ),
            })
        }),
        &Captured::default(),
    );
    assert_eq!(
        run_tui_setup_command(command).await,
        result(
            "Couldn't upgrade the Vercel CLI (ERR_PNPM_NO_GLOBAL_BIN_DIR Unable to find the global bin directory) — run `vercel upgrade`, then retry /model.",
            Some(SetupResultTone::Error),
            true,
            None
        )
    );
}

/// "reports a %s registry flow"
#[tokio::test]
async fn reports_a_registry_flow() {
    let cases: Vec<(&str, RegistryFlowResult, &str)> = vec![
        (
            "added",
            registry_result(RegistrySessionResult {
                items: vec![item("Agent Browser")],
                ..RegistrySessionResult::default()
            }),
            "Added Agent Browser\n\n  ✓ Agent Browser\n    Installed.",
        ),
        (
            "empty",
            registry_result(RegistrySessionResult::default()),
            "No integrations selected.",
        ),
        (
            "deployed",
            RegistryFlowResult::Done {
                result: RegistrySessionResult::default(),
                deployed_production: true,
            },
            "No integrations selected.",
        ),
        ("cancelled", RegistryFlowResult::Cancelled, ""),
    ];
    for (case, flow_result, message) in cases {
        let panel = FakePanel::new();
        let captured = Captured::default();
        let seen = captured.clone();
        let returned = flow_result.clone();
        let mut flows = fake_flows();
        flows.run_registry_flow = Some(Arc::new(move |input: RegistryFlowInput<'_>| {
            seen.push(format!("{}|{:?}", input.app_root, input.install_root));
            Box::pin(std::future::ready(Ok(returned.clone())))
        }));
        let outcome = run_tui_setup_command(input(TuiSetupCommand::Add, &panel, flows)).await;
        assert_eq!(outcome.message, message, "{case}");
        let done = !matches!(flow_result, RegistryFlowResult::Cancelled);
        assert_eq!(outcome.preserve_flow_diagnostics, done, "{case}");
        if case == "added" {
            assert_eq!(outcome.tone, Some(SetupResultTone::Success));
        }
        if case == "deployed" {
            assert_eq!(outcome.effect, Some(SetupCommandEffect::Deployed));
        }
        assert_eq!(captured.values(), [format!("{APP_ROOT}|None")], "{case}");
    }
}

/// "keeps shared setup at the workspace root while installing into its agent"
#[tokio::test]
async fn keeps_shared_setup_at_the_workspace_root_while_installing_into_its_agent() {
    let panel = FakePanel::new();
    let captured = Captured::default();
    let seen = captured.clone();
    let mut flows = fake_flows();
    flows.run_registry_flow = Some(Arc::new(move |input: RegistryFlowInput<'_>| {
        seen.push(format!("{}|{:?}", input.app_root, input.install_root));
        Box::pin(std::future::ready(Ok(registry_result(
            RegistrySessionResult::default(),
        ))))
    }));
    let mut command = input(TuiSetupCommand::Add, &panel, flows);
    command.agent_root = Some("/tmp/project/agents/support".into());
    run_tui_setup_command(command).await;
    assert_eq!(
        captured.values(),
        [format!("{APP_ROOT}|Some(\"/tmp/project/agents/support\")")]
    );
}

/// "reports completed items and skipped failures together"
#[tokio::test]
async fn reports_completed_items_and_skipped_failures_together() {
    let panel = FakePanel::new();
    let mut flows = fake_flows();
    flows.run_registry_flow = Some(registry(|| {
        Ok(registry_result(RegistrySessionResult {
            items: vec![RegistryInstalledItem {
                title: "Photon iMessage".into(),
                output: vec![],
                facts: vec![RegistryFact {
                    label: "Agent phone number".into(),
                    value: "+15551234567".into(),
                }],
            }],
            failures: vec![RegistryFailure {
                title: "GitHub".into(),
                message: "Refusing to overwrite github.ts".into(),
            }],
            ..RegistrySessionResult::default()
        }))
    }));
    let outcome = run_tui_setup_command(input(TuiSetupCommand::Add, &panel, flows)).await;
    assert!(outcome.message.contains("⨯ GitHub"), "{}", outcome.message);
    assert!(outcome.preserve_flow_diagnostics);
}

/// "headlines a completely failed registry batch"
#[tokio::test]
async fn headlines_a_completely_failed_registry_batch() {
    let panel = FakePanel::new();
    let mut flows = fake_flows();
    flows.run_registry_flow = Some(registry(|| {
        Ok(registry_result(RegistrySessionResult {
            failures: vec![
                RegistryFailure {
                    title: "Web Chat".into(),
                    message: "Dependency installation failed.".into(),
                },
                RegistryFailure {
                    title: "Vercel".into(),
                    message: "Connector setup failed.".into(),
                },
            ],
            ..RegistrySessionResult::default()
        }))
    }));
    let outcome = run_tui_setup_command(input(TuiSetupCommand::Add, &panel, flows)).await;
    assert!(
        outcome
            .message
            .starts_with("/add failed — 2 additions: 2 failed"),
        "{}",
        outcome.message
    );
    assert_eq!(outcome.tone, Some(SetupResultTone::Error));
    assert!(outcome.preserve_flow_diagnostics);
}

/// "reports the production URL after a deploy"
#[tokio::test]
async fn reports_the_production_url_after_a_deploy() {
    let panel = FakePanel::new();
    let captured = Captured::default();
    let seen = captured.clone();
    let mut flows = fake_flows();
    flows.run_deploy_flow = Some(Arc::new(move |input: DeployFlowInput<'_>| {
        seen.push(format!("interactive:{}", input.interactive));
        Box::pin(std::future::ready(Ok(DeployFlowResult::Deployed {
            production_url: Some("https://my-agent.vercel.app".into()),
        })))
    }));
    assert_eq!(
        run_tui_setup_command(input(TuiSetupCommand::Deploy, &panel, flows)).await,
        result(
            "Deployed: https://my-agent.vercel.app",
            None,
            true,
            Some(SetupCommandEffect::Deployed)
        )
    );
    assert_eq!(captured.values(), ["interactive:true"]);
}

/// "limits an installation interrupt to the active registry item"
#[tokio::test]
async fn limits_an_installation_interrupt_to_the_active_registry_item() {
    let panel = FakePanel::new();
    let mut flows = fake_flows();
    flows.run_registry_flow = Some(Arc::new(|input: RegistryFlowInput<'_>| {
        Box::pin(async move {
            let item_signal = input.run_item.begin();
            item_signal.cancelled().await;
            drop(item_signal);
            Ok(registry_result(RegistrySessionResult {
                items: vec![item("Web Chat"), item("Notion")],
                outcomes: Some(vec![
                    RegistryOutcome::Installed {
                        title: "Web Chat".into(),
                        facts: vec![],
                        output: vec![],
                    },
                    RegistryOutcome::Cancelled {
                        title: "Slack".into(),
                    },
                    RegistryOutcome::Installed {
                        title: "Notion".into(),
                        facts: vec![],
                        output: vec![],
                    },
                ]),
                ..RegistrySessionResult::default()
            }))
        })
    }));
    let command = run_tui_setup_command(input(TuiSetupCommand::Add, &panel, flows));
    let fire = async {
        tokio::task::yield_now().await;
        panel.fire_interrupt(SetupFlowInterrupt::Escape);
    };
    let (outcome, ()) = tokio::join!(command, fire);
    assert_eq!(
        outcome,
        result(
            "3 additions: 2 added, 1 cancelled\n\n  ✓ Web Chat\n    Installed.\n\n  – Slack\n    Cancelled.\n\n  ✓ Notion\n    Installed.",
            None,
            true,
            None
        )
    );
}

/// "interrupts the whole add command on Ctrl-C during an installation"
#[tokio::test]
async fn interrupts_the_whole_add_command_on_ctrl_c_during_an_installation() {
    let panel = FakePanel::new();
    let mut flows = fake_flows();
    flows.run_registry_flow = Some(Arc::new(|input: RegistryFlowInput<'_>| {
        Box::pin(async move {
            let item_signal = input.run_item.begin();
            item_signal.cancelled().await;
            drop(item_signal);
            if input.signal.is_cancelled() {
                return Err(SetupFlowError::Cancelled);
            }
            Ok(registry_result(RegistrySessionResult::default()))
        })
    }));
    let command = run_tui_setup_command(input(TuiSetupCommand::Add, &panel, flows));
    let fire = async {
        tokio::task::yield_now().await;
        panel.fire_interrupt(SetupFlowInterrupt::CtrlC);
    };
    let (outcome, ()) = tokio::join!(command, fire);
    assert_eq!(outcome, cancelled_with(None));
}

/// "interrupts add while non-item work is in progress"
#[tokio::test]
async fn interrupts_add_while_non_item_work_is_in_progress() {
    let panel = FakePanel::new();
    let mut flows = fake_flows();
    flows.run_registry_flow = Some(Arc::new(|input: RegistryFlowInput<'_>| {
        Box::pin(async move {
            input.signal.cancelled().await;
            Err(SetupFlowError::Cancelled)
        })
    }));
    let command = run_tui_setup_command(input(TuiSetupCommand::Add, &panel, flows));
    let fire = async {
        tokio::task::yield_now().await;
        panel.fire_interrupt(SetupFlowInterrupt::Escape);
    };
    let (outcome, ()) = tokio::join!(command, fire);
    assert_eq!(outcome, cancelled_with(None));
}

/// "routes a vercel-login action error without dropping completed registry items"
#[tokio::test]
async fn routes_a_vercel_login_action_error_without_dropping_completed_registry_items() {
    let panel = FakePanel::new();
    let mut flows = fake_flows();
    flows.run_registry_flow = Some(registry(|| {
        Err(SetupFlowError::RegistryFailed {
            cause: Box::new(human_action(
                "vercel-login",
                "vercel login",
                "Provisioning requires Vercel authentication.",
            )),
            completed: RegistrySessionResult {
                items: vec![item("Web Chat")],
                ..RegistrySessionResult::default()
            },
        })
    }));
    let outcome = run_tui_setup_command(input(TuiSetupCommand::Add, &panel, flows)).await;
    assert!(
        outcome.message.starts_with("Added Web Chat"),
        "{}",
        outcome.message
    );
    assert!(outcome.message.contains("run /deploy"));
    assert!(outcome.partial);
    assert_eq!(outcome.tone, Some(SetupResultTone::Error));
}

fn deploy_failing(error: SetupFlowError) -> TuiSetupFlows {
    let mut flows = fake_flows();
    flows.run_deploy_flow = Some(Arc::new(move |_input| {
        Box::pin(std::future::ready(Err(error.clone())))
    }));
    flows
}

/// "routes a forbidden (SSO) scope error to /deploy with a re-auth message"
#[tokio::test]
async fn routes_a_forbidden_sso_scope_error_to_deploy_with_a_re_auth_message() {
    let panel = FakePanel::new();
    let flows = deploy_failing(human_action(
        "vercel-forbidden",
        "vercel login",
        "Vercel denied access to this scope. Re-authenticate to complete SSO.",
    ));
    assert_eq!(
        run_tui_setup_command(input(TuiSetupCommand::Deploy, &panel, flows)).await,
        result(
            "Vercel denied access to that team — check your team access and SSO, then retry /deploy.",
            Some(SetupResultTone::Error),
            true,
            None
        )
    );
}

/// "leaves a non-login human-action error as a generic failure"
#[tokio::test]
async fn leaves_a_non_login_human_action_error_as_a_generic_failure() {
    let panel = FakePanel::new();
    let flows = deploy_failing(human_action(
        "vercel-link",
        "vercel link",
        "Deployment needs this directory linked to a Vercel project.",
    ));
    let outcome = run_tui_setup_command(input(TuiSetupCommand::Deploy, &panel, flows)).await;
    assert!(
        outcome.message.starts_with("/deploy failed: "),
        "{}",
        outcome.message
    );
}

/// "routes a missing-CLI action to the install command instead of /deploy"
#[tokio::test]
async fn routes_a_missing_cli_action_to_the_install_command_instead_of_deploy() {
    let panel = FakePanel::new();
    let flows = deploy_failing(human_action(
        "vercel-cli-missing",
        "npm i -g vercel@latest",
        "Vercel CLI not found.",
    ));
    assert_eq!(
        run_tui_setup_command(input(TuiSetupCommand::Deploy, &panel, flows)).await,
        result(
            "The Vercel CLI isn't installed — run /deploy to install it, then retry /deploy.",
            Some(SetupResultTone::Error),
            true,
            None
        )
    );
}
