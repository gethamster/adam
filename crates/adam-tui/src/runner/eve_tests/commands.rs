//! 1:1 ports of eve's `runner.test.ts` command, teardown, onboarding and subagent cases
//! (`EveTUIRunner /traces`, `setup commands`, `command outcome rendering`, `renderer teardown`,
//! `gateway-auth failure rendering`, `command shutdown`, the registry-setup ordering and the
//! two top-level onboarding cases), driven through [`crate::runner::harness`].

use std::sync::Arc;
use std::sync::atomic::Ordering;

use futures::StreamExt;
use parking_lot::Mutex;
use serde_json::{Value, json};

use crate::prompt_command_handler::{PromptCommandHandlerOptions, create_prompt_command_handler};
use crate::runner::harness::{
    FakeEve, FakeHandler, FakeRenderer, FakeSession, FakeSetupFlow, FakeTraceViewer, PromptStep,
    RecordingView, held, lifecycle, never, options, outcome, ready, run, settle,
};
use crate::runner::{AgentTUIStreamEvent, ResultTone};
use crate::target::{DevelopmentTargetBase, DevelopmentTuiTarget};

const APP_ROOT: &str = "/tmp/weather-agent";

fn waiting() -> Value {
    json!({"type": "session.waiting", "data": {"continuationToken": "session-id", "wait": "next-user-message"}})
}

// ---- EveTUIRunner /traces -------------------------------------------------------------------

/// "opens the renderer's trace viewer with the app root and optional reference"
#[tokio::test(start_paused = true)]
async fn opens_the_renderers_trace_viewer_with_the_app_root_and_optional_reference() {
    let eve = FakeEve::new();
    let session = FakeSession::yielding("session_test", vec![waiting()]);
    let viewer = Arc::new(FakeTraceViewer::default());
    let renderer =
        FakeRenderer::submitting(&["/traces abc123", "/traces"]).with_traces(viewer.clone());
    let mut options = options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    );
    options.app_root = Some(APP_ROOT.into());
    run(options).await.expect("run");

    // adapted: eve passes `appRoot` to `open`; adam's viewer reads the spool through the
    // runner's trace store, which `adam dev` roots at the app root.
    assert_eq!(
        *viewer.opens.lock(),
        vec![
            (Some("session_test".to_string()), Some("abc123".to_string())),
            (Some("session_test".to_string()), None),
        ]
    );
}

// ---- EveTUIRunner setup commands ------------------------------------------------------------

/// "answers /deploy with an unsupported notice when the renderer cannot suspend"
#[tokio::test(start_paused = true)]
async fn answers_deploy_with_an_unsupported_notice_when_the_renderer_cannot_suspend() {
    let eve = FakeEve::new();
    let session = FakeSession::yielding("session_test", Vec::new());
    let renderer = FakeRenderer::submitting(&["/deploy"]);
    let mut options = options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    );
    options.app_root = Some(APP_ROOT.into());
    options.prompt_command_handler =
        Some(create_prompt_command_handler(PromptCommandHandlerOptions {
            target: DevelopmentTuiTarget::Local(DevelopmentTargetBase {
                server_url: "http://localhost:3000".into(),
                workspace_root: APP_ROOT.into(),
                agent_root: None,
            }),
            bridge: crate::setup_bridge::unavailable_bridge(),
            apply_model: None,
            model_change_refusal: None,
            model_flow: None,
            model_catalog: None,
        }));
    run(options).await.expect("run");

    // adapted: eve's fake renderer has no `renderCommandResult`, so the outcome falls back to a
    // notice; adam's renderer always carries the elbow outcome.
    let log = renderer.log.lock();
    assert_eq!(log.results.len(), 1, "{:?}", log.results);
    assert!(log.results[0].0.contains("not supported by this renderer"));
    assert!(session.sends.lock().is_empty());
}

// ---- EveTUIRunner command outcome rendering -------------------------------------------------

/// "renders /info from the local application inspector"
#[tokio::test(start_paused = true)]
async fn renders_info_from_the_local_application_inspector() {
    let eve = FakeEve::new();
    let session = FakeSession::yielding("session_test", Vec::new());
    let renderer = FakeRenderer::submitting(&["/info"]);
    let inspected = Arc::new(Mutex::new(Vec::new()));
    let seen = inspected.clone();
    let mut options = options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    );
    options.app_root = Some(APP_ROOT.into());
    // adapted: eve injects `inspectApplication` and renders it with `renderApplicationInfo`;
    // adam's seam returns the rendered report (the renderer lives in `adam-cli`'s `adam info`).
    options.inspect_application = Some(Arc::new(move |app_root: String| {
        seen.lock().push(app_root);
        Box::pin(std::future::ready(Ok(
            "Application\n  App Root  /tmp/weather-agent".to_string(),
        )))
    }));
    run(options).await.expect("run");

    assert_eq!(*inspected.lock(), vec![APP_ROOT.to_string()]);
    let log = renderer.log.lock();
    assert_eq!(log.results.len(), 1);
    assert!(log.results[0].0.starts_with("Application\n"));
    assert!(session.sends.lock().is_empty());
}

/// "prefers the elbow-styled command result over a plain notice"
#[tokio::test(start_paused = true)]
async fn prefers_the_elbow_styled_command_result_over_a_plain_notice() {
    let eve = FakeEve::new();
    let session = FakeSession::yielding("session_test", Vec::new());
    let renderer = FakeRenderer::submitting(&["/deploy"]);
    let mut options = options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    );
    options.prompt_command_handler =
        Some(create_prompt_command_handler(PromptCommandHandlerOptions {
            target: DevelopmentTuiTarget::Remote(DevelopmentTargetBase {
                server_url: "https://example.com/".into(),
                workspace_root: APP_ROOT.into(),
                agent_root: None,
            }),
            bridge: crate::setup_bridge::unavailable_bridge(),
            apply_model: None,
            model_change_refusal: None,
            model_flow: None,
            model_catalog: None,
        }));
    run(options).await.expect("run");

    let log = renderer.log.lock();
    assert_eq!(log.results.len(), 1);
    assert!(log.results[0].0.contains("connected to a remote agent"));
    assert!(log.notices.is_empty());
}

// ---- EveTUIRunner renderer teardown ---------------------------------------------------------

/// "shuts the renderer down when the run loop exits with an error"
#[tokio::test(start_paused = true)]
async fn shuts_the_renderer_down_when_the_run_loop_exits_with_an_error() {
    let eve = FakeEve::new();
    let session = FakeSession::yielding("session_test", Vec::new());
    let renderer = FakeRenderer::new(vec![PromptStep::Submit("hello".into())])
        .on_stream(|_| panic!("renderer exploded"));
    let options = options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    );
    // adapted: eve's renderer throws and `run()` rejects; a Rust renderer fails by panicking,
    // and the runner's teardown still restores the terminal exactly once as it unwinds.
    let outcome = tokio::spawn(run(options)).await;
    let panic = outcome.expect_err("the renderer's failure propagates");
    assert!(panic.is_panic());
    assert_eq!(renderer.log.lock().shutdowns, 1);
}

/// "propagates command-handler errors after restoring the renderer"
#[tokio::test(start_paused = true)]
async fn propagates_command_handler_errors_after_restoring_the_renderer() {
    let eve = FakeEve::new();
    let session = FakeSession::yielding("session_test", Vec::new());
    let renderer = FakeRenderer::submitting(&["/model"]);
    let mut options = options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    );
    options.app_root = Some(APP_ROOT.into());
    options.prompt_command_handler = Some(FakeHandler::new(|_| {
        Box::pin(async { panic!("command implementation failed") })
    }));
    let outcome = tokio::spawn(run(options)).await;
    let panic = outcome.expect_err("the handler's failure propagates");
    assert!(panic.is_panic());
    assert_eq!(renderer.log.lock().shutdowns, 1);
}

// ---- subagent sections ----------------------------------------------------------------------

fn subagent_called(name: &str) -> Value {
    json!({"type": "subagent.called", "data": {
        "callId": "call-child",
        "childSessionId": "child-session",
        "childStreamPath": "/eve/v1/session/child-session/stream",
        "name": name,
        "sequence": 0,
        "sessionId": "parent-session",
        "toolName": name,
        "turnId": "turn-parent",
        "workflowId": "workflow-parent",
    }})
}

fn parent_turn_completed() -> Value {
    json!({"type": "turn.completed", "data": {"sequence": 0, "turnId": "turn-parent"}})
}

/// "keeps a subagent section open when action.result returns a working receipt"
#[tokio::test(start_paused = true)]
async fn keeps_a_subagent_section_open_when_action_result_returns_a_working_receipt() {
    let eve = FakeEve::new();
    let session = FakeSession::yielding(
        "session_test",
        vec![
            subagent_called("researcher"),
            json!({"type": "action.result", "data": {
                "task": {
                    "kind": "subagent", "sessionId": "parent-session",
                    "turnId": "turn-parent", "callId": "call-child", "taskId": "task_123",
                    "ownerTurnId": "turn-parent", "ownerCallId": "call-child", "phase": "receipt"
                },
                "status": "completed",
                "sequence": 1,
                "stepIndex": 0,
                "turnId": "turn-parent",
                "result": {
                    "kind": "tool-result",
                    "callId": "call-child",
                    "output": {"agentId": "agent-1", "status": "working", "taskId": "task_123"},
                    "toolName": "researcher",
                },
            }}),
            parent_turn_completed(),
            json!({"type": "session.waiting", "data": {"wait": "next-user-message"}}),
        ],
    );
    // eve's case has no client, so no child stream is followed; here the child session holds
    // its stream open until the pump is aborted.
    eve.attach(
        &FakeSession::stub("child-session")
            .on_stream(|_| ready(crate::runner::harness::Reply::Events(held(Vec::new())))),
    );
    let view = Arc::new(RecordingView::default());
    let renderer = FakeRenderer::submitting(&["delegate"]).with_view(view.clone());
    run(options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    ))
    .await
    .expect("run");

    let calls = view.calls.lock().clone();
    assert!(
        calls.contains(&"background call-child".to_string()),
        "{calls:?}"
    );
    assert!(
        !calls.iter().any(|call| call.starts_with("complete ")),
        "{calls:?}"
    );
}

/// "aborts child-session streams when Ctrl-C exits the runner"
#[tokio::test(start_paused = true)]
async fn aborts_child_session_streams_when_ctrl_c_exits_the_runner() {
    let eve = FakeEve::new();
    let session = FakeSession::yielding(
        "session_test",
        vec![
            subagent_called("weather-child"),
            parent_turn_completed(),
            waiting(),
        ],
    );
    eve.attach(
        &FakeSession::stub("child-session")
            .on_stream(|_| ready(crate::runner::harness::Reply::Events(held(Vec::new())))),
    );
    let renderer = FakeRenderer::new(vec![
        PromptStep::Submit("delegate".into()),
        // eve's `mockRejectedValueOnce(interruptedError())`.
        PromptStep::Close,
    ]);
    let child_opened = {
        let eve = eve.clone();
        move || {
            !eve.requests_to("/eve/v1/session/child-session/stream")
                .is_empty()
        }
    };
    let runner = run(options(
        &renderer,
        eve.source(Some(&session), false),
        "Weather Agent",
    ));
    runner.await.expect("run");
    settle().await;
    let reads = eve.requests_to("/eve/v1/session/child-session/stream");
    assert!(child_opened(), "the pump followed the child session");
    assert!(
        reads.iter().all(|read| read
            .signal
            .as_ref()
            .is_some_and(|signal| signal.is_cancelled())),
        "every child stream read was aborted"
    );
}

// ---- EveTUIRunner gateway-auth failure rendering --------------------------------------------

async fn error_events_for(app_root: Option<&str>) -> Vec<(String, Option<String>)> {
    let eve = FakeEve::new();
    let session = FakeSession::yielding(
        "session_test",
        vec![
            json!({"type": "step.failed", "data": {
                "code": "MODEL_CALL_FAILED",
                "message": "AI Gateway received no credentials.",
                "details": {
                    "errorId": "err-1",
                    "name": "AI Gateway authentication failed",
                    "semanticErrorId": "gateway-auth-missing-credentials",
                    "hint": "Run `eve link` to populate `VERCEL_OIDC_TOKEN`, or set `AI_GATEWAY_API_KEY`…",
                },
                "sequence": 0,
                "stepIndex": 0,
                "turnId": "t0",
            }}),
            waiting(),
        ],
    );
    let renderer = FakeRenderer::submitting(&["hello"]);
    // eve's `failureHintOverride` is set exactly when the runner has an `appRoot`; adam fixes it
    // on the session source, which `adam dev` builds the same way.
    let mut options = options(
        &renderer,
        eve.source(Some(&session), app_root.is_some()),
        "Weather Agent",
    );
    options.app_root = app_root.map(str::to_string);
    run(options).await.expect("run");
    let log = renderer.log.lock();
    log.stream_events
        .iter()
        .filter_map(|event| match event {
            AgentTUIStreamEvent::Error {
                error_text, hint, ..
            } => Some((error_text.clone(), hint.clone())),
            _ => None,
        })
        .collect()
}

/// "swaps the hint for the local /model fix when setup commands are available"
#[tokio::test(start_paused = true)]
async fn swaps_the_hint_for_the_local_model_fix_when_setup_commands_are_available() {
    let errors = error_events_for(Some(APP_ROOT)).await;
    assert_eq!(errors.len(), 1);
    assert!(errors[0].0.contains("MODEL_CALL_FAILED"));
    assert_eq!(
        errors[0].1.as_deref(),
        Some(
            "Run /model to connect this to a project and refresh AI Gateway credentials, or set AI_GATEWAY_API_KEY manually in .env.local."
        )
    );
}

/// "keeps the harness hint when the TUI has no local project to link"
#[tokio::test(start_paused = true)]
async fn keeps_the_harness_hint_when_the_tui_has_no_local_project_to_link() {
    let errors = error_events_for(None).await;
    assert_eq!(errors.len(), 1);
    assert!(errors[0].0.contains("MODEL_CALL_FAILED"));
    let hint = errors[0].1.clone().unwrap_or_default();
    assert!(hint.contains("eve link"), "{hint}");
    assert!(!hint.contains("/model"));
}

// ---- registryHandoffAddress -----------------------------------------------------------------

/// "submits a parallel approval response before opening queued setup"
#[tokio::test(start_paused = true)]
async fn submits_a_parallel_approval_response_before_opening_queued_setup() {
    let eve = FakeEve::new();
    let order = Arc::new(Mutex::new(Vec::<String>::new()));
    let session = FakeSession::yielding_turns(
        "session_test",
        vec![
            vec![
                json!({"type": "actions.requested", "data": {"actions": [{
                    "callId": "registry-add",
                    "input": {"address": "channel/slack"},
                    "kind": "tool-call",
                    "toolName": "selfmod__registry_add",
                }]}}),
                // adam's wire schema requires the result's `toolName`, which eve's literal omits.
                json!({"type": "action.result", "data": {"result": {
                    "callId": "registry-add",
                    "kind": "tool-result",
                    "output": {"status": "needs-terminal", "address": "channel/slack"},
                    "toolName": "selfmod__registry_add",
                }, "status": "completed"}}),
                json!({"type": "input.requested", "data": {"requests": [{
                    "action": {"callId": "write-file", "input": {"path": "agent.ts"}, "kind": "tool-call", "toolName": "write_file"},
                    "display": "confirmation",
                    "kind": "tool-approval",
                    "options": [{"id": "approve", "label": "Approve"}, {"id": "cancel", "label": "Cancel"}],
                    "prompt": "Approve write_file",
                    "requestId": "approval-1",
                }]}}),
                waiting(),
            ],
            vec![json!({"type": "session.completed"})],
        ],
    );
    let responded = order.clone();
    session.on_post(move |body| {
        if body.get("inputResponses").is_some() {
            responded.lock().push("respond".into());
        }
        None
    });
    let setup = order.clone();
    let handler = FakeHandler::new(move |_| {
        setup.lock().push("setup".into());
        ready(outcome("done"))
    });
    let renderer = FakeRenderer::submitting(&["add slack"]);
    let mut options = options(&renderer, eve.source(Some(&session), true), "Weather Agent");
    options.app_root = Some(APP_ROOT.into());
    options.prompt_command_handler = Some(handler);
    run(options).await.expect("run");

    assert_eq!(*order.lock(), vec!["respond", "setup"]);
    assert_eq!(
        session.responds.lock()[0]["inputResponses"],
        json!([{"optionId": "approve", "requestId": "approval-1"}])
    );
}

// ---- EveTUIRunner command shutdown ----------------------------------------------------------

/// "unwinds a blocked prompt"
#[tokio::test(start_paused = true)]
async fn unwinds_a_blocked_prompt() {
    let eve = FakeEve::new();
    eve.info_always(|_| crate::runner::harness::info_reply(crate::runner::harness::weather_info()));
    let session = FakeSession::stub("session_test");
    let renderer = FakeRenderer::new(vec![PromptStep::Await(never())]).interrupting();
    let (lifecycle, signal, _) = lifecycle();
    let mut options = options(&renderer, eve.source(Some(&session), false), "adam");
    options.lifecycle = Some(lifecycle);
    let run = tokio::spawn(run(options));
    settle().await;
    signal.cancel();
    run.await.expect("joins").expect("run");
    assert_eq!(renderer.log.lock().interrupts, 1);
}

// ---- onboarding -----------------------------------------------------------------------------

/// "starts onboarding without login history and preserves the input draft"
#[tokio::test(start_paused = true)]
async fn starts_onboarding_without_login_history_and_preserves_the_input_draft() {
    let eve = FakeEve::new();
    let order = Arc::new(Mutex::new(Vec::<String>::new()));
    let handled = order.clone();
    let handler = FakeHandler::new(move |command| {
        handled.lock().push(command.name.to_string());
        ready(outcome("Connected."))
    });
    let renderer = FakeRenderer::new(Vec::new()).with_setup(FakeSetupFlow::new());
    let log = renderer.log.clone();
    let session = FakeSession::yielding("session_test", Vec::new());
    let mut options = options(&renderer, eve.source(Some(&session), false), "Agent");
    options.app_root = Some("/tmp/agent".into());
    options.onboard = true;
    options.initial_input = Some("Hello Alice".into());
    options.prompt_command_handler = Some(handler);
    run(options).await.expect("run");

    let log = log.lock();
    let mut timeline = order.lock().clone();
    timeline.extend(log.prompt_reads.iter().map(|_| "prompt".to_string()));
    assert_eq!(timeline, vec!["login", "prompt"]);
    assert_eq!(
        log.prompt_reads[0].initial_draft.as_deref(),
        Some("Hello Alice")
    );
    assert!(log.invocations.is_empty());
    assert!(log.results.is_empty());
}

/// "keeps the result of an explicit login command after onboarding"
#[tokio::test(start_paused = true)]
async fn keeps_the_result_of_an_explicit_login_command_after_onboarding() {
    let eve = FakeEve::new();
    let handler = FakeHandler::new(|_| ready(outcome("Connected.")));
    let renderer = FakeRenderer::submitting(&["/login"]).with_setup(FakeSetupFlow::new());
    let session = FakeSession::yielding("session_test", Vec::new());
    let mut options = options(&renderer, eve.source(Some(&session), false), "eve");
    options.app_root = Some("/tmp/agent".into());
    options.onboard = true;
    options.prompt_command_handler = Some(handler.clone());
    run(options).await.expect("run");

    assert_eq!(handler.handled.lock().len(), 2);
    assert_eq!(
        renderer.log.lock().results,
        vec![("Connected.".to_string(), ResultTone::Neutral)]
    );
}

/// Keeps a streaming helper referenced for the tests that need it.
#[allow(dead_code)]
async fn drain(mut events: crate::runner::AgentTUIEventStream) {
    while events.next().await.is_some() {}
    let _ = Ordering::SeqCst;
}

// ---- onboarding telemetry (`onOnboardingStep` / `onOnboardingTerminal`) ----------------------

/// Records every onboarding stage as `step:<name>` / `terminal:<step>:<result>`.
fn recording_reporter() -> (crate::runner::OnboardingReporter, Arc<Mutex<Vec<String>>>) {
    let events = Arc::new(Mutex::new(Vec::<String>::new()));
    let (steps, terminals) = (events.clone(), events.clone());
    let reporter = crate::runner::OnboardingReporter {
        step: Arc::new(move |step| steps.lock().push(format!("step:{step}"))),
        terminal: Arc::new(move |step, result| {
            terminals.lock().push(format!("terminal:{step}:{result}"))
        }),
    };
    (reporter, events)
}

/// adam addition: the stages `adam dev --onboard` reports into the CLI's setup telemetry
/// (eve's `#runInitialAgentOnboarding` and `onAssistantResponse`).
#[tokio::test(start_paused = true)]
async fn reports_onboarding_stages_and_the_first_response_once() {
    let eve = FakeEve::new();
    let handler = FakeHandler::new(|_| ready(outcome("Connected.")));
    let renderer = FakeRenderer::submitting(&["hello", "again"]).with_setup(FakeSetupFlow::new());
    let session = FakeSession::yielding("session_test", vec![waiting()]);
    let (reporter, events) = recording_reporter();
    let mut options = options(&renderer, eve.source(Some(&session), false), "Agent");
    options.app_root = Some("/tmp/agent".into());
    options.onboard = true;
    options.prompt_command_handler = Some(handler);
    options.on_onboarding = Some(reporter);
    run(options).await.expect("run");

    assert_eq!(
        *events.lock(),
        vec![
            "step:model_provider",
            "step:connection_ready",
            "terminal:model_provider:completed",
            "step:first_response",
        ]
    );
}

/// adam addition: a cancelled login ends the provider stage as cancelled, without
/// `connection_ready`.
#[tokio::test(start_paused = true)]
async fn reports_a_cancelled_onboarding_login_without_connection_ready() {
    let eve = FakeEve::new();
    let handler = FakeHandler::new(|_| {
        ready(crate::prompt_command_handler::PromptCommandOutcome {
            cancelled: true,
            ..outcome("Cancelled.")
        })
    });
    let renderer = FakeRenderer::new(Vec::new()).with_setup(FakeSetupFlow::new());
    let session = FakeSession::yielding("session_test", Vec::new());
    let (reporter, events) = recording_reporter();
    let mut options = options(&renderer, eve.source(Some(&session), false), "Agent");
    options.app_root = Some("/tmp/agent".into());
    options.onboard = true;
    options.prompt_command_handler = Some(handler);
    options.on_onboarding = Some(reporter);
    run(options).await.expect("run");

    assert_eq!(
        *events.lock(),
        vec!["step:model_provider", "terminal:model_provider:cancelled"]
    );
}
