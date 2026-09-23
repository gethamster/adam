//! The `adam dev --onboard` telemetry hooks: eve's runner calls `onOnboardingStep` /
//! `onOnboardingTerminal` around `#runInitialAgentOnboarding` and on the session's first
//! assistant response (`cli/dev/tui/runner.ts`). adam reports the same stages through
//! [`RunnerOptions::on_onboarding`].

use std::collections::VecDeque;
use std::sync::Arc;

use parking_lot::Mutex;

use adam_tui::errors::TuiResult;
use adam_tui::model_picker::{ModelSettingsRequest, ModelSettingsResult};
use adam_tui::provider_picker::{ProviderPickerChoice, ProviderPickerRequest};
use adam_tui::runner::{
    AgentTUIInputQuestion, AgentTUIInputQuestionResponse, AgentTUIRenderer, AgentTUISessionOptions,
    AgentTUIStreamEvent, AgentTUIToolApprovalRequest, AgentTUIToolApprovalResponse,
    OnboardingEvent, OnboardingResult, OnboardingStep, RendererFuture, Runner, RunnerOptions,
    TurnSource,
};
use adam_tui::setup_bridge::{BridgeFuture, RegistryEntry, SetupBridge, SetupOutcome};
use adam_tui::setup_flow::{
    ChannelSetupChoiceOptions, FlowFuture, LineTone, PlannerNavigation, SelectNotice,
    SetupEditableField, SetupEditableSelectResult, SetupFlowContent, SetupFlowIndicator,
    SetupFlowInterrupt, SetupFlowRenderer, SetupFlowStatus, SetupSelectRequest, SetupSelectResult,
};
use adam_tui::setup_issues::SetupIssue;
use adam_tui::setup_panel::SetupPanelOption;
use adam_tui::target::{DevelopmentTargetBase, DevelopmentTuiTarget};

/// A setup panel that is never asked anything: the fake wizard settles on its own.
struct SilentPanel;

impl SetupFlowRenderer for SilentPanel {
    fn begin(&self, _title: &str, _indicator: SetupFlowIndicator) {}
    fn set_navigation(&self, _navigation: Option<PlannerNavigation>) {}
    fn end(&self, _preserve_diagnostics: bool) {}
    fn read_select<'a>(
        &'a self,
        _request: SetupSelectRequest,
    ) -> FlowFuture<'a, SetupSelectResult> {
        Box::pin(async { SetupSelectResult::Cancelled })
    }
    fn read_editable_select<'a>(
        &'a self,
        _message: String,
        _options: Vec<SetupPanelOption>,
        _initial_value: Option<String>,
        _editable: SetupEditableField,
    ) -> FlowFuture<'a, Option<SetupEditableSelectResult>> {
        Box::pin(async { None })
    }
    fn read_provider_picker<'a>(
        &'a self,
        _request: ProviderPickerRequest,
    ) -> FlowFuture<'a, Option<ProviderPickerChoice>> {
        Box::pin(async { None })
    }
    fn read_model_picker<'a>(
        &'a self,
        _request: ModelSettingsRequest,
    ) -> FlowFuture<'a, Option<ModelSettingsResult>> {
        Box::pin(async { None })
    }
    fn read_text<'a>(
        &'a self,
        _message: String,
        _placeholder: Option<String>,
        _default_value: Option<String>,
        _mask: bool,
        _notices: Vec<SelectNotice>,
    ) -> FlowFuture<'a, Option<String>> {
        Box::pin(async { None })
    }
    fn read_acknowledge<'a>(&'a self, _message: String, _lines: Vec<String>) -> FlowFuture<'a, ()> {
        Box::pin(async {})
    }
    fn read_choice<'a>(
        &'a self,
        _options: ChannelSetupChoiceOptions,
    ) -> FlowFuture<'a, Option<String>> {
        Box::pin(async { None })
    }
    fn set_status(&self, _status: Option<SetupFlowStatus>) {}
    fn render_line(&self, _text: &str, _tone: LineTone) {}
    fn replace_content(&self, _content: Option<SetupFlowContent>) {}
    fn render_output(&self, _text: &str) {}
    fn wait_for_interrupt(&self, _interruptible: bool) -> FlowFuture<'_, SetupFlowInterrupt> {
        Box::pin(std::future::pending())
    }
}

/// Answers prompts from a queue and exposes a setup panel so `--onboard` runs the wizard.
struct PromptRenderer {
    prompts: Mutex<VecDeque<String>>,
    panel: SilentPanel,
}

impl PromptRenderer {
    fn new(prompts: &[&str]) -> Arc<Self> {
        Arc::new(Self {
            prompts: Mutex::new(prompts.iter().map(|prompt| (*prompt).to_string()).collect()),
            panel: SilentPanel,
        })
    }
}

impl AgentTUIRenderer for PromptRenderer {
    fn read_prompt<'a>(
        &'a self,
        _options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, Option<String>> {
        let next = self.prompts.lock().pop_front();
        Box::pin(std::future::ready(next))
    }

    fn read_tool_approval<'a>(
        &'a self,
        _request: AgentTUIToolApprovalRequest,
        _options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, AgentTUIToolApprovalResponse> {
        Box::pin(std::future::pending())
    }

    fn read_input_question<'a>(
        &'a self,
        _question: AgentTUIInputQuestion,
        _options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, Option<AgentTUIInputQuestionResponse>> {
        Box::pin(std::future::ready(None))
    }

    fn render_stream<'a>(
        &'a self,
        _events: Vec<AgentTUIStreamEvent>,
        _options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, ()> {
        Box::pin(std::future::ready(()))
    }

    fn setup_flow(&self) -> Option<&dyn SetupFlowRenderer> {
        Some(&self.panel)
    }
}

/// Every turn answers with `reply` split into two assistant deltas.
struct ReplyTurns {
    reply: &'static str,
}

impl TurnSource for ReplyTurns {
    fn send<'a>(
        &'a self,
        _prompt: &'a str,
    ) -> RendererFuture<'a, TuiResult<Vec<AgentTUIStreamEvent>>> {
        let (head, tail) = self.reply.split_at(self.reply.len() / 2);
        let mut events: Vec<AgentTUIStreamEvent> = [head, tail]
            .into_iter()
            .filter(|chunk| !chunk.is_empty())
            .map(|chunk| AgentTUIStreamEvent::AssistantDelta {
                id: "text_1".into(),
                delta: chunk.to_string(),
            })
            .collect();
        events.push(AgentTUIStreamEvent::Finish { usage: None });
        Box::pin(std::future::ready(Ok(events)))
    }

    fn cancel(&self) {}
}

/// A bridge whose first-run wizard ends with a fixed outcome.
struct WizardBridge {
    outcome: SetupOutcome,
}

impl SetupBridge for WizardBridge {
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
        Box::pin(std::future::ready(self.outcome.clone()))
    }
    fn refresh_credentials<'a>(
        &'a self,
        _renderer: &'a dyn SetupFlowRenderer,
        _provider: &'a str,
    ) -> BridgeFuture<'a, SetupOutcome> {
        Box::pin(std::future::ready(SetupOutcome::Cancelled))
    }
    fn setup_issues(&self) -> BridgeFuture<'_, Vec<SetupIssue>> {
        Box::pin(std::future::ready(Vec::new()))
    }
    fn registry_entries<'a>(&'a self, _query: &'a str) -> BridgeFuture<'a, Vec<RegistryEntry>> {
        Box::pin(std::future::ready(Vec::new()))
    }
}

fn local_target() -> DevelopmentTuiTarget {
    DevelopmentTuiTarget::Local(DevelopmentTargetBase {
        server_url: "http://127.0.0.1:3000".into(),
        workspace_root: "/tmp/weather-agent".into(),
        agent_root: None,
    })
}

async fn run_onboarding(
    onboard: bool,
    outcome: SetupOutcome,
    prompts: &[&str],
    reply: &'static str,
) -> Vec<OnboardingEvent> {
    let events: Arc<Mutex<Vec<OnboardingEvent>>> = Arc::default();
    let sink = events.clone();
    let mut options = RunnerOptions::new(local_target());
    options.renderer = Some(PromptRenderer::new(prompts));
    options.turns = Some(Arc::new(ReplyTurns { reply }));
    options.ambient = adam_tui::env::Ambient::fake(0, Default::default());
    options.boot_detections = Vec::new();
    options.setup = Arc::new(WizardBridge { outcome });
    options.onboard = onboard;
    options.on_onboarding = Some(Arc::new(move |event| sink.lock().push(event)));
    Runner::new(options).run().await.unwrap();
    events.lock().clone()
}

#[tokio::test]
async fn reports_the_provider_step_connection_ready_and_the_first_response_once() {
    let events = run_onboarding(
        true,
        SetupOutcome::Completed {
            summary: "Connected".into(),
            requires_restart: false,
        },
        &["hello", "again"],
        "Hi there",
    )
    .await;
    assert_eq!(
        events,
        vec![
            OnboardingEvent::Step(OnboardingStep::ModelProvider),
            OnboardingEvent::Step(OnboardingStep::ConnectionReady),
            OnboardingEvent::Terminal {
                step: OnboardingStep::ModelProvider,
                result: OnboardingResult::Completed,
            },
            OnboardingEvent::Step(OnboardingStep::FirstResponse),
        ]
    );
}

#[tokio::test]
async fn a_cancelled_login_ends_the_provider_stage_as_cancelled_without_connection_ready() {
    let events = run_onboarding(true, SetupOutcome::Cancelled, &[], "").await;
    assert_eq!(
        events,
        vec![
            OnboardingEvent::Step(OnboardingStep::ModelProvider),
            OnboardingEvent::Terminal {
                step: OnboardingStep::ModelProvider,
                result: OnboardingResult::Cancelled,
            },
        ]
    );
}

#[tokio::test]
async fn a_failed_login_ends_the_provider_stage_in_error() {
    let events = run_onboarding(
        true,
        SetupOutcome::Failed {
            message: "boom".into(),
        },
        &[],
        "",
    )
    .await;
    assert_eq!(
        events.last(),
        Some(&OnboardingEvent::Terminal {
            step: OnboardingStep::ModelProvider,
            result: OnboardingResult::Error,
        })
    );
    assert!(!events.contains(&OnboardingEvent::Step(OnboardingStep::ConnectionReady)));
}

#[tokio::test]
async fn an_unchanged_login_still_counts_as_connection_ready() {
    let events = run_onboarding(
        true,
        SetupOutcome::NoChange {
            summary: "Already connected".into(),
        },
        &[],
        "",
    )
    .await;
    assert!(events.contains(&OnboardingEvent::Step(OnboardingStep::ConnectionReady)));
}

#[tokio::test]
async fn an_empty_reply_is_not_a_first_response() {
    let events = run_onboarding(
        true,
        SetupOutcome::Completed {
            summary: "Connected".into(),
            requires_restart: false,
        },
        &["hello"],
        "",
    )
    .await;
    assert!(!events.contains(&OnboardingEvent::Step(OnboardingStep::FirstResponse)));
}

#[tokio::test]
async fn reports_nothing_without_the_onboard_handoff() {
    let events = run_onboarding(
        false,
        SetupOutcome::Completed {
            summary: "Connected".into(),
            requires_restart: false,
        },
        &["hello"],
        "Hi there",
    )
    .await;
    assert!(events.is_empty(), "{events:?}");
}
