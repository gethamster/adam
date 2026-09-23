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
            step_fn(|input| Ok(json!(format!("plan:{}", input.as_str().unwrap_or_default())))),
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
    assert!(output.contains(r#""callId":"call_deploy_service"#), "{output}");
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
    assert!(partials.contains(&json!("planned api").to_string()), "{settled:#?}");
    let results = outputs(&settled, "action.result");
    assert!(
        results.contains(&json!({ "plan": "plan:api" }).to_string()),
        "{settled:#?}"
    );
    assert!(events_of(&settled, "turn.failed").is_empty());
    session.cancel().await;
}

#[allow(dead_code)]
fn unused(_: BTreeMap<String, String>, _: RunStatus, _: &str) -> String {
    workflow_tool_run_workflow_id()
}
