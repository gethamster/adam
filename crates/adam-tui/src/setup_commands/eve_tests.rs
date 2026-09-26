//! eve's `cli/dev/tui/setup-commands.test.ts`, ported 1:1 against [`TuiSetupFlows`] (eve's
//! `flows` seam) and [`TuiSetupCommandInput::model_flow`] (eve's `runModelFlow` override, an
//! adam-only extension: eve moved `/model` entirely out of `setup-commands.ts` and into
//! `prompt-command-handler.ts`, so the current eve file no longer has any `/model` case here —
//! adam keeps its own `TuiSetupCommand::Model` coverage in `setup_commands`'s own `mod tests`
//! instead).
//!
//! eve's `createFakePrompter({ single })` answers `prompter.select`; adam's setup prompter *is*
//! the renderer, so [`FakePanel`] answers `read_select` with the configured upgrade choice.

use std::sync::Arc;

use parking_lot::Mutex;

use super::*;
use crate::provider_picker::{ProviderPickerChoice, ProviderPickerRequest};
use crate::registry_result_message::{RegistryFact, RegistryOutcome};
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
        run_model_login: None,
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
    Arc::new(|_input| Box::pin(std::future::ready(model_done(true, Some(APPLY_LINE), None))))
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
        initial_login_connection: None,
        initial_registry_address: None,
        on_onboarding_screen: None,
        chatgpt_account_label: None,
        with_exclusive_terminal: None,
        model_flow: Some(default_model()),
        model_catalog: None,
        flows,
    }
}

fn human_action(kind: &str, command: &str, reason: &str) -> SetupFlowError {
    SetupFlowError::HumanAction(HumanActionRequired {
        kind: kind.into(),
        command: command.into(),
        reason: reason.into(),
    })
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

fn cancelled_with(effect: Option<SetupCommandEffect>) -> TuiSetupCommandResult {
    TuiSetupCommandResult {
        message: String::new(),
        cancelled: true,
        partial: false,
        tone: None,
        preserve_flow_diagnostics: false,
        effect,
        summary: None,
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

/// "suspends the runtime during registry installation"
#[tokio::test]
async fn suspends_the_runtime_during_registry_installation() {
    let panel = FakePanel::new();
    let calls = Captured::default();
    let mut flows = fake_flows();
    let seen = calls.clone();
    flows.run_registry_flow = Some(Arc::new(move |input: RegistryFlowInput<'_>| {
        let seen = seen.clone();
        Box::pin(async move {
            if let Some(with_exclusive_terminal) = input.with_exclusive_terminal.clone() {
                with_exclusive_terminal(Box::pin(async move {
                    seen.push("install".to_string());
                }))
                .await;
            }
            Ok(registry_result(RegistrySessionResult::default()))
        })
    }));
    let mut command = input(TuiSetupCommand::Add, &panel, flows);
    let recorder = calls.clone();
    command.with_exclusive_terminal = Some(Arc::new(move |task| {
        let recorder = recorder.clone();
        Box::pin(async move {
            recorder.push("suspend".to_string());
            task.await;
            recorder.push("resume".to_string());
        })
    }));
    run_tui_setup_command(command).await;
    assert_eq!(calls.values(), ["suspend", "install", "resume"]);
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

/// `it.each` "reports a %s registry flow": "reports a added registry flow", "reports a deployed
/// registry flow", "reports a empty registry flow", "reports a cancelled registry flow".
#[tokio::test]
async fn reports_a_registry_flow() {
    let installed = RegistryOutcome::Installed {
        title: "Agent Browser".to_string(),
        facts: Vec::new(),
        output: Vec::new(),
    };
    let cases: Vec<(
        &str,
        RegistryFlowResult,
        &str,
        bool,
        Option<SetupCommandEffect>,
    )> = vec![
        (
            "added",
            registry_result(RegistrySessionResult {
                outcomes: vec![installed.clone()],
                cancelled: None,
            }),
            "",
            false,
            None,
        ),
        (
            "deployed",
            RegistryFlowResult::Done {
                result: RegistrySessionResult {
                    outcomes: vec![installed],
                    cancelled: None,
                },
                deployed_production: true,
            },
            "",
            false,
            Some(SetupCommandEffect::Deployed),
        ),
        (
            "empty",
            registry_result(RegistrySessionResult::default()),
            "",
            true,
            None,
        ),
        ("cancelled", RegistryFlowResult::Cancelled, "", true, None),
    ];
    for (case, flow_result, message, cancelled, effect) in cases {
        let panel = FakePanel::new();
        let mut flows = fake_flows();
        let returned = flow_result.clone();
        flows.run_registry_flow = Some(Arc::new(move |_input: RegistryFlowInput<'_>| {
            Box::pin(std::future::ready(Ok(returned.clone())))
        }));
        let outcome = run_tui_setup_command(input(TuiSetupCommand::Add, &panel, flows)).await;
        assert_eq!(outcome.message, message, "{case}");
        assert_eq!(outcome.cancelled, cancelled, "{case}");
        assert_eq!(outcome.effect, effect, "{case}");
    }
}

/// "keeps flow warnings only as notes on the add outcome"
#[tokio::test]
async fn keeps_flow_warnings_only_as_notes_on_the_add_outcome() {
    let panel = FakePanel::new();
    let mut flows = fake_flows();
    flows.run_registry_flow = Some(Arc::new(|input: RegistryFlowInput<'_>| {
        input.renderer.render_line(
            "Wait for the Slack request to expire before retrying.",
            LineTone::Warning,
        );
        Box::pin(std::future::ready(Ok(registry_result(
            RegistrySessionResult {
                outcomes: vec![RegistryOutcome::Incomplete {
                    title: "channel/slack".to_string(),
                    resume_command: "eve add channel/slack --skip-install".to_string(),
                }],
                cancelled: None,
            },
        ))))
    }));
    let outcome = run_tui_setup_command(input(TuiSetupCommand::Add, &panel, flows)).await;
    assert_eq!(
        outcome,
        TuiSetupCommandResult {
            message: "Finish with `eve add channel/slack --skip-install`\n\
                      ⚠ Wait for the Slack request to expire before retrying."
                .to_string(),
            summary: Some("Added channel/slack · setup not finished".to_string()),
            cancelled: false,
            partial: false,
            tone: None,
            preserve_flow_diagnostics: false,
            effect: None,
        }
    );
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

/// "reports a failed installation as an error without its flow logs"
#[tokio::test]
async fn reports_a_failed_installation_as_an_error_without_its_flow_logs() {
    let panel = FakePanel::new();
    let mut flows = fake_flows();
    flows.run_registry_flow = Some(registry(|| {
        Ok(registry_result(RegistrySessionResult {
            outcomes: vec![RegistryOutcome::Failed {
                title: "connection/github".to_string(),
                message: "Refusing to overwrite github.ts".to_string(),
            }],
            cancelled: None,
        }))
    }));
    let outcome = run_tui_setup_command(input(TuiSetupCommand::Add, &panel, flows)).await;
    assert_eq!(
        outcome,
        TuiSetupCommandResult {
            message: "Refusing to overwrite github.ts".to_string(),
            summary: Some("Couldn't add connection/github".to_string()),
            cancelled: false,
            partial: false,
            tone: Some(SetupResultTone::Error),
            preserve_flow_diagnostics: false,
            effect: None,
        }
    );
}

/// "summarizes a login with its connection"
#[tokio::test]
async fn summarizes_a_login_with_its_connection() {
    let panel = FakePanel::new();
    let mut flows = fake_flows();
    flows.run_model_login = Some(Arc::new(|| {
        Box::pin(std::future::ready(TuiModelLoginResult::Ready {
            reload: false,
        }))
    }));
    let mut command = input(TuiSetupCommand::Login, &panel, flows);
    command.initial_login_connection = Some("vercel".to_string());
    let outcome = run_tui_setup_command(command).await;
    assert_eq!(outcome.message, "");
    assert_eq!(
        outcome.summary.as_deref(),
        Some("Connected with Vercel Account")
    );
}

/// "summarizes a cancelled login without the onboarding hint"
#[tokio::test]
async fn summarizes_a_cancelled_login_without_the_onboarding_hint() {
    let panel = FakePanel::new();
    let mut flows = fake_flows();
    flows.run_model_login = Some(Arc::new(|| {
        Box::pin(std::future::ready(TuiModelLoginResult::Cancelled))
    }));
    let outcome = run_tui_setup_command(input(TuiSetupCommand::Login, &panel, flows)).await;
    assert_eq!(
        outcome,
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
        TuiSetupCommandResult {
            message: String::new(),
            summary: Some("Deployed to https://my-agent.vercel.app".to_string()),
            cancelled: false,
            partial: false,
            tone: None,
            preserve_flow_diagnostics: true,
            effect: Some(SetupCommandEffect::Deployed),
        }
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
                outcomes: vec![RegistryOutcome::Cancelled {
                    title: "channel/slack".to_string(),
                }],
                cancelled: None,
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
        TuiSetupCommandResult {
            message: String::new(),
            summary: Some("channel/slack not added".to_string()),
            cancelled: true,
            partial: false,
            tone: None,
            preserve_flow_diagnostics: false,
            effect: None,
        }
    );
}

/// "summarizes an addressed add that fails before any item settles"
#[tokio::test]
async fn summarizes_an_addressed_add_that_fails_before_any_item_settles() {
    let panel = FakePanel::new();
    let mut flows = fake_flows();
    flows.run_registry_flow = Some(registry(|| {
        Err(SetupFlowError::Failed("Registry unavailable.".to_string()))
    }));
    let mut command = input(TuiSetupCommand::Add, &panel, flows);
    command.initial_registry_address = Some("connection/sentry".to_string());
    let outcome = run_tui_setup_command(command).await;
    assert_eq!(
        outcome,
        TuiSetupCommandResult {
            message: "Registry unavailable.".to_string(),
            summary: Some("Couldn't add connection/sentry".to_string()),
            cancelled: false,
            partial: false,
            tone: Some(SetupResultTone::Error),
            preserve_flow_diagnostics: false,
            effect: None,
        }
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
                outcomes: vec![RegistryOutcome::Installed {
                    title: "Web Chat".to_string(),
                    facts: vec![RegistryFact {
                        label: "URL".to_string(),
                        value: "http://localhost:3000".to_string(),
                    }],
                    output: Vec::new(),
                }],
                cancelled: None,
            },
        })
    }));
    let outcome = run_tui_setup_command(input(TuiSetupCommand::Add, &panel, flows)).await;
    assert!(
        outcome.message.starts_with("URL  http://localhost:3000\n"),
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
        TuiSetupCommandResult {
            message: "Vercel denied access to that team — check your team access and SSO, then retry /deploy."
                .to_string(),
            summary: Some("Couldn't deploy".to_string()),
            cancelled: false,
            partial: false,
            tone: Some(SetupResultTone::Error),
            preserve_flow_diagnostics: true,
            effect: None,
        }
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
    assert_eq!(
        outcome.message,
        "Human action required: `vercel link` — Deployment needs this directory linked to a Vercel project."
    );
    assert_eq!(outcome.tone, Some(SetupResultTone::Error));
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
        TuiSetupCommandResult {
            message:
                "The Vercel CLI isn't installed — run /deploy to install it, then retry /deploy."
                    .to_string(),
            summary: Some("Couldn't deploy".to_string()),
            cancelled: false,
            partial: false,
            tone: Some(SetupResultTone::Error),
            preserve_flow_diagnostics: true,
            effect: None,
        }
    );
}
