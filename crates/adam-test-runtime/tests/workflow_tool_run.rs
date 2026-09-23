//! `execution/tools/workflow/workflow-tool-run.integration.test.ts`.
//!
//! eve registers one fixture workflow (`internal/testing/workflow-tool-fixtures.ts`) as an
//! authored tool per case, starts `workflowEntry` on the shared world, and reads the session's
//! stream turn by turn. Here each case compiles a one-tool app on [`TestRuntime`] (a real engine
//! over SQLite with a live worker, the session runtime, the subagent tier and the tool registry),
//! starts the session through the runtime, and reads its live stream the same way. The fixture
//! bodies are ported as Rust workflow bodies: a `"use step"` helper is a [`WorkflowToolContext::step`],
//! a `yield` is one item of the body's output stream.

// The cases observe a live worker: bounded wall-clock waits are the only way to do so.
#![allow(clippy::disallowed_methods)]

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_channel::adapter::ChannelAdapter;
use adam_channel::runtime::{RunInput, RunInputMessage};
use adam_definitions::tool::{
    ToolError, ToolOutcome, WorkflowStepFn, WorkflowToolContext, WorkflowToolExecuteFn,
};
use adam_protocol::{RunMode, SessionAuthContext, SessionCapabilities, UserContent};
use adam_test_runtime::{
    TestApp, TestRuntime, TestSession, events_of, workflow_tool, workflow_tool_run_workflow_id,
};
use adam_workflow::RunStatus;
use serde_json::{Value, json};

// ---------------------------------------------------------------------------------------------
// Fixture workflow bodies (`internal/testing/workflow-tool-fixtures.ts`)
// ---------------------------------------------------------------------------------------------

fn deploy_input_schema() -> Value {
    json!({
        "additionalProperties": false,
        "properties": { "service": { "type": "string" } },
        "required": ["service"],
        "type": "object",
    })
}

fn service_of(input: &Value) -> String {
    input["service"].as_str().unwrap_or_default().to_string()
}

fn step_fn(
    body: impl Fn(Value) -> Result<Value, ToolError> + Send + Sync + 'static,
) -> WorkflowStepFn {
    let body = Arc::new(body);
    Arc::new(move |input| {
        let body = body.clone();
        Box::pin(async move { body(input) })
    })
}

/// `planDeployStep`: `plan:<service>`, as a durable step.
async fn plan_deploy_step(
    ctx: &Arc<dyn WorkflowToolContext>,
    service: &str,
) -> Result<String, ToolError> {
    let plan = ctx
        .step(
            "planDeployStep",
            json!(service),
            step_fn(|input| {
                Ok(json!(format!(
                    "plan:{}",
                    input.as_str().unwrap_or_default()
                )))
            }),
        )
        .await?;
    Ok(plan.as_str().unwrap_or_default().to_string())
}

/// `deployServiceWorkflow`.
fn deploy_service_workflow() -> WorkflowToolExecuteFn {
    Arc::new(|input, ctx| {
        Box::pin(async move {
            let plan = plan_deploy_step(&ctx, &service_of(&input)).await?;
            Ok(ToolOutcome::Value(json!({
                "callId": ctx.call_id(),
                "plan": plan,
                "sessionId": ctx.session().id,
            })))
        })
    })
}

/// `failingDeployWorkflow`.
fn failing_deploy_workflow() -> WorkflowToolExecuteFn {
    Arc::new(|input, ctx| {
        Box::pin(async move {
            let service = service_of(&input);
            plan_deploy_step(&ctx, &service).await?;
            Err(ToolError::message(format!("deploy of {service} exploded")))
        })
    })
}

/// `reportingDeployWorkflow`: yields `planned <service>`, returns `{ plan }`.
///
/// adam's streaming body evaluates to its stream whose last item is the return value; a
/// progress item is every item before it.
fn reporting_deploy_workflow() -> WorkflowToolExecuteFn {
    Arc::new(|input, ctx| {
        Box::pin(async move {
            let service = service_of(&input);
            let stream = async_stream::stream! {
                let plan = match plan_deploy_step(&ctx, &service).await {
                    Ok(plan) => plan,
                    Err(error) => {
                        yield Err(error);
                        return;
                    }
                };
                yield Ok(json!(format!("planned {service}")));
                yield Ok(json!({ "plan": plan }));
            };
            Ok(ToolOutcome::Stream(Box::pin(stream)))
        })
    })
}

/// The `approve` / `cancel` confirmation `confirmDeployWorkflow` and `askThenRaceWorkflow` ask.
fn confirmation(prompt: String) -> adam_definitions::tool::ToolInputRequest {
    use adam_protocol::input::{InputDisplay, InputOption, InputOptionStyle};
    adam_definitions::tool::ToolInputRequest {
        allow_freeform: None,
        display: Some(InputDisplay::Confirmation),
        options: Some(vec![
            InputOption {
                description: None,
                id: "approve".into(),
                label: "Deploy".into(),
                style: Some(InputOptionStyle::Primary),
            },
            InputOption {
                description: None,
                id: "cancel".into(),
                label: "Cancel".into(),
                style: None,
            },
        ]),
        prompt,
    }
}

/// `confirmDeployWorkflow`: yields `awaiting approval`, asks, yields `approval received`, and
/// returns `{ approved, service }`.
fn confirm_deploy_workflow() -> WorkflowToolExecuteFn {
    Arc::new(|input, ctx| {
        Box::pin(async move {
            let service = service_of(&input);
            let stream = async_stream::stream! {
                let plan = match plan_deploy_step(&ctx, &service).await {
                    Ok(plan) => plan,
                    Err(error) => {
                        yield Err(error);
                        return;
                    }
                };
                yield Ok(json!("awaiting approval"));
                let answer = match ctx.ask(confirmation(format!("Apply {plan}?"))).await {
                    Ok(answer) => answer,
                    Err(error) => {
                        yield Err(error);
                        return;
                    }
                };
                yield Ok(json!("approval received"));
                let approved = answer.option_id.as_deref() == Some("approve");
                yield Ok(json!({ "approved": approved, "service": service }));
            };
            Ok(ToolOutcome::Stream(Box::pin(stream)))
        })
    })
}

/// `backgroundDeployWorkflow`: yields `planned <service>` and `review <plan>`, returns `{ plan }`.
fn background_deploy_workflow() -> WorkflowToolExecuteFn {
    Arc::new(|input, ctx| {
        Box::pin(async move {
            let service = service_of(&input);
            let stream = async_stream::stream! {
                let plan = match plan_deploy_step(&ctx, &service).await {
                    Ok(plan) => plan,
                    Err(error) => {
                        yield Err(error);
                        return;
                    }
                };
                yield Ok(json!(format!("planned {service}")));
                yield Ok(json!(format!("review {plan}")));
                yield Ok(json!({ "plan": plan }));
            };
            Ok(ToolOutcome::Stream(Box::pin(stream)))
        })
    })
}

/// `stepThenRaceWorkflow`: a hook raced against a 50ms sleep. `createHook()` is a durable hook the
/// body owns; adam's workflow tool context opens one as a webhook.
fn step_then_race_workflow() -> WorkflowToolExecuteFn {
    Arc::new(|input, ctx| {
        Box::pin(async move {
            let service = service_of(&input);
            let gate = ctx.create_webhook(Default::default())?;
            plan_deploy_step(&ctx, &service).await?;
            let decided = tokio::select! {
                biased;
                _ = gate.next() => "answered",
                slept = ctx.sleep(50) => { slept?; "timed out" }
            };
            Ok(ToolOutcome::Value(
                json!({ "decided": decided, "service": service }),
            ))
        })
    })
}

/// `askThenRaceWorkflow`: an unanswered `ctx.ask` raced against a 50ms sleep.
fn ask_then_race_workflow() -> WorkflowToolExecuteFn {
    Arc::new(|input, ctx| {
        Box::pin(async move {
            let service = service_of(&input);
            let decided = tokio::select! {
                biased;
                _ = ctx.ask(confirmation(format!("Apply {service}?"))) => "answered",
                slept = ctx.sleep(50) => { slept?; "timed out" }
            };
            Ok(ToolOutcome::Value(
                json!({ "decided": decided, "service": service }),
            ))
        })
    })
}

/// `holdUntilAbortedWorkflow`: holds until `ctx.abortSignal` fires, then cleans up in `finally`
/// (`releaseStep`) and rethrows the abort.
fn hold_until_aborted_workflow() -> WorkflowToolExecuteFn {
    Arc::new(|input, ctx| {
        Box::pin(async move {
            let service = service_of(&input);
            let abort = ctx.abort().clone();
            let held: Result<(), ToolError> = tokio::select! {
                () = abort.cancelled() => Err(ToolError::Cancelled),
                slept = ctx.sleep(60_000) => slept,
            };
            ctx.step(
                "releaseStep",
                json!(service),
                step_fn(|input| {
                    Ok(json!(format!(
                        "released {}",
                        input.as_str().unwrap_or_default()
                    )))
                }),
            )
            .await?;
            held?;
            Ok(ToolOutcome::Value(json!({ "held": true })))
        })
    })
}

/// `stepReferenceWorkflow`: steps invoked with a bound argument and with a receiver. A Rust step
/// is a closure, so the "reference" is the step function value the body passes through and
/// invokes; its argument and receiver are what the step closes over or receives.
fn step_reference_workflow() -> WorkflowToolExecuteFn {
    Arc::new(|input, ctx| {
        Box::pin(async move {
            let service = service_of(&input);
            let by_argument = {
                let service = service.clone();
                step_fn(move |_| Ok(json!(format!("plan:{service}"))))
            };
            let receiver = json!({ "service": service });
            let by_receiver = step_fn(|this| Ok(this["service"].clone()));
            let argument = ctx.step("planDeployStep", Value::Null, by_argument).await?;
            let receiver = ctx.step("readServiceStep", receiver, by_receiver).await?;
            Ok(ToolOutcome::Value(
                json!({ "argument": argument, "receiver": receiver }),
            ))
        })
    })
}

// ---------------------------------------------------------------------------------------------
// Harness (`createWorkflowToolRuntime`, `buildSerializedContext`)
// ---------------------------------------------------------------------------------------------

async fn workflow_tool_runtime(
    agent_name: &str,
    tool_name: &str,
    background: bool,
    execute: WorkflowToolExecuteFn,
    input_schema: Option<Value>,
) -> TestRuntime {
    TestRuntime::start(TestApp::named(agent_name).with_tool(
        tool_name,
        workflow_tool(
            &format!("{agent_name}/{tool_name}"),
            &format!("Deploys a service ({tool_name})."),
            input_schema.unwrap_or_else(deploy_input_schema),
            background,
            execute,
        ),
    ))
    .await
}

fn user_1() -> SessionAuthContext {
    SessionAuthContext {
        attributes: Default::default(),
        authenticator: "test-idp".into(),
        issuer: Some("test-idp".into()),
        principal_id: "user-1".into(),
        principal_type: "user".into(),
        subject: None,
    }
}

struct Start<'a> {
    message: &'a str,
    continuation_token: &'a str,
    mode: RunMode,
    request_input: bool,
    auth: Option<SessionAuthContext>,
}

impl<'a> Start<'a> {
    fn task(message: &'a str, continuation_token: &'a str) -> Self {
        Self {
            message,
            continuation_token,
            mode: RunMode::Task,
            request_input: false,
            auth: None,
        }
    }
    fn conversation(message: &'a str, continuation_token: &'a str) -> Self {
        Self {
            mode: RunMode::Conversation,
            ..Self::task(message, continuation_token)
        }
    }
    fn requesting_input(mut self) -> Self {
        self.request_input = true;
        self
    }
    fn as_user_1(mut self) -> Self {
        self.auth = Some(user_1());
        self
    }
}

async fn start(runtime: &TestRuntime, start: Start<'_>) -> TestSession {
    let mut input = RunInput::new(
        ChannelAdapter::bare("http"),
        start.auth,
        RunInputMessage {
            message: Some(UserContent::text(start.message)),
            ..Default::default()
        },
        start.mode,
    );
    input.continuation_token = Some(start.continuation_token.to_string());
    input.capabilities = Some(SessionCapabilities {
        request_input: Some(start.request_input),
    });
    runtime.create_session(input).await
}

/// eve's `String((await run.returnValue).output)`.
async fn task_output(runtime: &TestRuntime, session: &TestSession) -> String {
    let output = runtime.return_value(&session.session_id).await;
    match &output["output"] {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

fn outputs(events: &[Value], kind: &str) -> Vec<String> {
    events_of(events, kind)
        .into_iter()
        .map(|event| event["data"]["result"]["output"].to_string())
        .collect()
}

// ---------------------------------------------------------------------------------------------
// describe("workflow tools")
// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn parks_the_turn_on_a_workflow_tool_and_resumes_with_its_return_value() {
    let runtime = workflow_tool_runtime(
        "workflow-tool-wait",
        "deploy_service",
        false,
        deploy_service_workflow(),
        None,
    )
    .await;
    let session = start(
        &runtime,
        Start::task(
            "Run deploy_service with service \"api\"",
            "http:workflow-tool-wait",
        ),
    )
    .await;
    let output = task_output(&runtime, &session).await;
    assert!(output.contains(r#""plan":"plan:api""#), "{output}");
    assert!(
        output.contains(r#""callId":"call_deploy_service"#),
        "{output}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn settles_the_call_with_an_error_when_the_workflow_body_throws() {
    let runtime = workflow_tool_runtime(
        "workflow-tool-fail",
        "deploy_service",
        false,
        failing_deploy_workflow(),
        None,
    )
    .await;
    let session = start(
        &runtime,
        Start::task(
            "Run deploy_service with service \"api\"",
            "http:workflow-tool-fail",
        ),
    )
    .await;
    let output = task_output(&runtime, &session).await;
    assert!(output.contains("deploy of api exploded"), "{output}");
}

#[tokio::test(flavor = "multi_thread")]
async fn streams_a_waiting_tools_yields_as_action_partial_and_settles_with_its_return() {
    let runtime = workflow_tool_runtime(
        "workflow-tool-progress",
        "deploy_service",
        false,
        reporting_deploy_workflow(),
        None,
    )
    .await;
    let mut session = start(
        &runtime,
        Start::conversation(
            "Run deploy_service with service \"api\"",
            "http:workflow-tool-progress",
        ),
    )
    .await;
    let settled = session.next_turn().await;
    let partials = outputs(&settled, "action.partial");
    assert!(
        partials.contains(&json!("planned api").to_string()),
        "{settled:#?}"
    );
    let results = outputs(&settled, "action.result");
    assert!(
        results.contains(&json!({ "plan": "plan:api" }).to_string()),
        "{settled:#?}"
    );
    assert!(events_of(&settled, "turn.failed").is_empty());
    session.cancel().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn invokes_restored_step_references_with_bound_arguments_and_receivers() {
    let runtime = workflow_tool_runtime(
        "workflow-step-reference",
        "deploy_service",
        false,
        step_reference_workflow(),
        None,
    )
    .await;
    let session = start(
        &runtime,
        Start::task(
            "Run deploy_service with service \"api\"",
            "http:step-reference",
        ),
    )
    .await;
    let output = task_output(&runtime, &session).await;
    assert!(output.contains(r#""argument":"plan:api""#), "{output}");
    assert!(output.contains(r#""receiver":"api""#), "{output}");
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_the_framework_sleep_tool_through_the_workflow_tool_path() {
    let runtime = TestRuntime::start(
        TestApp::named("workflow-tool-sleep").with_tool("sleep", adam_tools::tools::sleep::sleep()),
    )
    .await;
    let session = start(
        &runtime,
        Start::task("Run sleep", "http:workflow-tool-sleep"),
    )
    .await;
    let output = task_output(&runtime, &session).await;
    assert!(output.contains(r#""waitedSeconds":1"#), "{output}");
}

#[tokio::test(flavor = "multi_thread")]
async fn routes_workflow_reports_human_input_and_outcome_through_the_session_owner() {
    let runtime = workflow_tool_runtime(
        "workflow-tool-hitl",
        "confirm_deploy",
        false,
        confirm_deploy_workflow(),
        None,
    )
    .await;
    let mut session = start(
        &runtime,
        Start::conversation(
            "Run confirm_deploy with service \"api\"",
            "http:workflow-tool-hitl",
        )
        .requesting_input(),
    )
    .await;

    let asked = session.next_turn().await;
    assert_eq!(
        outputs(&asked, "action.partial"),
        vec![json!("awaiting approval").to_string()],
        "{asked:#?}"
    );
    let requested = events_of(&asked, "input.requested");
    assert_eq!(requested.len(), 1, "{asked:#?}");
    let request = requested[0]["data"]["requests"][0].clone();
    assert_eq!(request["action"]["input"], json!({ "service": "api" }));
    assert_eq!(request["action"]["kind"], "tool-call");
    assert_eq!(request["action"]["toolName"], "confirm_deploy");
    assert_eq!(request["display"], "confirmation");
    assert_eq!(request["kind"], "question");
    assert_eq!(request["prompt"], "Apply plan:api?");
    let option_ids: Vec<&Value> = request["options"]
        .as_array()
        .expect("options")
        .iter()
        .map(|option| &option["id"])
        .collect();
    assert_eq!(option_ids, vec!["approve", "cancel"]);

    runtime
        .resume_session_inbox(
            &session.command_token(),
            json!({
                "kind": "send",
                "payload": {
                    "inputResponses": [{ "optionId": "approve", "requestId": request["requestId"] }],
                },
            }),
        )
        .await;

    let answered = session.next_turn().await;
    let progress = answered.iter().position(|event| {
        event["type"] == "action.partial"
            && event["data"]["result"]["output"] == "approval received"
    });
    let result_index = answered.iter().position(|event| {
        event["type"] == "action.result"
            && event["data"]["result"]["kind"] == "tool-result"
            && event["data"]["result"]["toolName"] == "confirm_deploy"
    });
    let progress = progress.unwrap_or_else(|| panic!("{answered:#?}"));
    assert!(
        result_index.is_some_and(|index| index > progress),
        "{answered:#?}"
    );
    assert!(
        outputs(&answered, "action.result")
            .contains(&json!({ "approved": true, "service": "api" }).to_string()),
        "{answered:#?}"
    );
    assert!(events_of(&answered, "turn.failed").is_empty());
    session.cancel().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn times_out_a_hook_raced_against_a_sleep_when_it_is_not_resumed() {
    let runtime = workflow_tool_runtime(
        "workflow-tool-deadline",
        "deploy_service",
        false,
        step_then_race_workflow(),
        None,
    )
    .await;
    let mut session = start(
        &runtime,
        Start::conversation("Run deploy_service", "http:workflow-tool-deadline"),
    )
    .await;
    let settled = session.next_turn().await;
    assert!(
        outputs(&settled, "action.result")
            .iter()
            .any(|output| output.contains(r#""decided":"timed out""#)),
        "{settled:#?}"
    );
    assert!(events_of(&settled, "turn.failed").is_empty());
    session.cancel().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn lets_a_deadline_win_a_race_against_an_unanswered_ask() {
    let runtime = workflow_tool_runtime(
        "workflow-tool-ask-deadline",
        "confirm_deploy",
        false,
        ask_then_race_workflow(),
        None,
    )
    .await;
    let mut session = start(
        &runtime,
        Start::conversation(
            "Run confirm_deploy with service \"api\"",
            "http:workflow-tool-ask-deadline",
        )
        .requesting_input(),
    )
    .await;
    // Asking parks the turn; the sleep then wins and the same turn resumes.
    let asked = session.next_turn().await;
    assert_eq!(events_of(&asked, "input.requested").len(), 1, "{asked:#?}");

    let mut results = Vec::new();
    // A replayed parked boundary may arrive before the deadline result.
    for _ in 0..5 {
        if !results.is_empty() {
            break;
        }
        let resumed = session.next_turn().await;
        assert!(
            events_of(&resumed, "turn.failed").is_empty(),
            "{resumed:#?}"
        );
        assert!(
            events_of(&resumed, "session.failed").is_empty(),
            "{resumed:#?}"
        );
        results.extend(outputs(&resumed, "action.result"));
    }
    assert!(
        results
            .iter()
            .any(|output| output.contains(r#""decided":"timed out""#)),
        "{results:?}"
    );
    session.cancel().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cancels_the_run_when_the_waiting_turn_is_cancelled_and_lets_the_body_clean_up() {
    let runtime = workflow_tool_runtime(
        "workflow-tool-cancel",
        "deploy_service",
        false,
        hold_until_aborted_workflow(),
        None,
    )
    .await;
    let before = runtime.run_ids_of(&workflow_tool_run_workflow_id()).await;
    let mut session = start(
        &runtime,
        Start::conversation(
            "Run deploy_service with service \"api\"",
            "http:workflow-tool-cancel",
        ),
    )
    .await;
    let tool_run = runtime
        .wait_for_new_run(&workflow_tool_run_workflow_id(), &before)
        .await;
    runtime.wait_for_hook(&tool_run, None).await;
    runtime
        .resume_session_inbox(
            &session.command_token(),
            json!({ "kind": "cancel", "turnId": "turn_0" }),
        )
        .await;

    // The body holds until its abort fires, so the run ends well inside its grace period once
    // the hold returns and the cleanup step runs; a run that ignored the abort would still be
    // sleeping.
    assert_eq!(
        runtime.wait_for_terminal(&tool_run).await,
        RunStatus::Completed
    );
    assert!(
        runtime
            .steps(&tool_run)
            .await
            .iter()
            .any(|step| step.step_name.ends_with("releaseStep")),
        "the body's cleanup ran"
    );

    runtime
        .resume_session_inbox(
            &session.command_token(),
            json!({ "kind": "send", "payload": { "message": "Thanks, no deploy today." } }),
        )
        .await;
    let mut next = session.next_turn().await;
    // The cancelled turn's own boundary may precede the next turn.
    if events_of(&next, "turn.started").is_empty() {
        next = session.next_turn().await;
    }
    assert_eq!(events_of(&next, "turn.started").len(), 1, "{next:#?}");
    assert!(events_of(&next, "turn.failed").is_empty(), "{next:#?}");
    assert_eq!(
        next.last().map(|event| &event["type"]),
        Some(&json!("session.waiting"))
    );
    session.cancel().await;
}

/// eve's `eventsText(filterEventsByType(events, "message.received"))`.
fn received_text(events: &[Value]) -> String {
    events_of(events, "message.received")
        .into_iter()
        .map(|event| event["data"].to_string())
        .collect::<Vec<_>>()
        .join("\n")
}

/// Reads up to three woken turns until one's received messages satisfy `done`.
async fn wake_until(session: &mut TestSession, done: impl Fn(&str) -> bool) -> String {
    let mut notifications: Vec<String> = Vec::new();
    for _ in 0..3 {
        if notifications.iter().any(|text| done(text)) {
            break;
        }
        let woken = session.next_turn().await;
        assert!(events_of(&woken, "turn.failed").is_empty(), "{woken:#?}");
        notifications.push(received_text(&woken));
    }
    notifications.join("\n")
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_a_session_owned_background_workflow_invocation() {
    let runtime = workflow_tool_runtime(
        "workflow-tool-background",
        "report_deploy",
        true,
        background_deploy_workflow(),
        None,
    )
    .await;
    let mut session = start(
        &runtime,
        Start::conversation(
            "Run report_deploy with service \"api\"",
            "http:workflow-tool-background",
        ),
    )
    .await;
    let receipt_turn = session.next_turn().await;
    let receipt = events_of(&receipt_turn, "action.result")
        .into_iter()
        .find(|event| event["data"]["result"]["kind"] == "tool-result")
        .unwrap_or_else(|| panic!("{receipt_turn:#?}"));
    assert_eq!(receipt["data"]["result"]["output"]["status"], "working");
    assert!(events_of(&receipt_turn, "turn.failed").is_empty());

    let text = wake_until(&mut session, |text| text.contains("is completed")).await;
    assert!(!text.contains("Review plan:api"), "{text}");
    assert!(!text.contains("update: planned api"), "{text}");
    assert!(text.contains("is completed"), "{text}");
    assert!(text.contains("plan:api"), "{text}");
    session.cancel().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn wakes_the_agent_with_the_failure_when_a_background_workflow_tool_throws() {
    let runtime = workflow_tool_runtime(
        "workflow-tool-background-fail",
        "deploy_service",
        true,
        failing_deploy_workflow(),
        None,
    )
    .await;
    let mut session = start(
        &runtime,
        Start::conversation(
            "Run deploy_service with service \"api\"",
            "http:workflow-tool-background-fail",
        ),
    )
    .await;
    let receipt_turn = session.next_turn().await;
    assert!(events_of(&receipt_turn, "turn.failed").is_empty());
    let text = wake_until(&mut session, |text| text.contains("failed")).await;
    assert!(text.contains("(deploy_service) failed."), "{text}");
    assert!(text.contains("deploy of api exploded"), "{text}");
    session.cancel().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn lets_a_background_workflow_tool_ask_now_and_act_when_answered() {
    let runtime = workflow_tool_runtime(
        "workflow-tool-background-hitl",
        "confirm_deploy",
        true,
        confirm_deploy_workflow(),
        None,
    )
    .await;
    let mut session = start(
        &runtime,
        Start::conversation(
            "Run confirm_deploy with service \"api\"",
            "http:workflow-tool-background-hitl",
        )
        .requesting_input(),
    )
    .await;
    let receipt_turn = session.next_turn().await;
    assert!(events_of(&receipt_turn, "turn.failed").is_empty());
    assert!(
        events_of(&receipt_turn, "action.result")
            .iter()
            .any(|event| {
                event["data"]["result"]["kind"] == "tool-result"
                    && event["data"]["result"]["output"].get("taskId").is_some()
            }),
        "{receipt_turn:#?}"
    );

    // The question arrives after the turn that called the tool ended.
    let mut request: Option<Value> = None;
    for _ in 0..3 {
        if request.is_some() {
            break;
        }
        let woken = session.next_turn().await;
        assert!(events_of(&woken, "turn.failed").is_empty(), "{woken:#?}");
        request = events_of(&woken, "input.requested")
            .first()
            .map(|event| event["data"]["requests"][0].clone());
    }
    let request = request.expect("the background task asked");
    assert_eq!(request["kind"], "question");
    assert_eq!(request["prompt"], "Apply plan:api?");

    runtime
        .resume_session_inbox(
            &session.command_token(),
            json!({
                "kind": "send",
                "payload": {
                    "inputResponses": [{ "optionId": "approve", "requestId": request["requestId"] }],
                },
            }),
        )
        .await;
    let text = wake_until(&mut session, |text| text.contains("is completed")).await;
    assert!(text.contains("is completed"), "{text}");
    assert!(text.contains(r#"\"approved\":true"#), "{text}");
    session.cancel().await;
}

#[allow(dead_code)]
fn unused(_: BTreeMap<String, String>) {}
