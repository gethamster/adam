//! eve's `tools/provided/workflow.test.ts`, ported 1:1, plus the adapter test its
//! `executeWorkflowProgram` mock stands in for: adam runs the real sandbox here.

use std::sync::{Arc, Mutex};

use adam_definitions::BoxFuture;
use adam_definitions::connection::{
    ConnectionAuthError, TokenResult, ToolAuthOptions, ToolAuthProvider,
};
use adam_definitions::context::{CancelToken, SessionContext, SessionInfo};
use adam_definitions::sandbox::RuntimeSandboxSession;
use adam_definitions::skill::SkillHandle;
use adam_definitions::tool::{
    AgentInput, ToolContext, ToolError, ToolExecution, ToolInputRequest, ToolInputResponse,
    ToolOutcome, WorkflowAgentMetadata, WorkflowProgramOptions, WorkflowToolContext,
};
use adam_protocol::JsonValue;
use adam_tools::tools::workflow::{WorkflowToolOptions, workflow};
use serde_json::json;

type AgentFn = Box<dyn Fn(&str, &AgentInput) -> Result<JsonValue, ToolError> + Send + Sync>;

struct TestWorkflowContext {
    abort: CancelToken,
    agent: AgentFn,
    calls: Mutex<Vec<(String, String, Option<String>)>>,
    session: SessionInfo,
}

impl TestWorkflowContext {
    fn new(agent: AgentFn) -> Arc<Self> {
        Arc::new(TestWorkflowContext {
            abort: CancelToken::new(),
            agent,
            calls: Mutex::new(Vec::new()),
            session: SessionInfo {
                id: "session".to_string(),
                auth: Default::default(),
                turn: adam_protocol::SessionTurn {
                    id: "turn".to_string(),
                    sequence: 0,
                },
                parent: None,
            },
        })
    }
}

impl SessionContext for TestWorkflowContext {
    fn session(&self) -> &SessionInfo {
        &self.session
    }
    fn get_sandbox(
        &self,
    ) -> BoxFuture<'_, Result<Arc<dyn RuntimeSandboxSession>, adam_definitions::BoxError>> {
        Box::pin(async { Err("no sandbox in this test".into()) })
    }
    fn get_skill(
        &self,
        _identifier: &str,
    ) -> Result<Box<dyn SkillHandle>, adam_definitions::BoxError> {
        Err("no skills in this test".into())
    }
}

impl ToolContext for TestWorkflowContext {
    fn abort(&self) -> &CancelToken {
        &self.abort
    }
    fn call_id(&self) -> &str {
        "workflow-call"
    }
    fn tool_name(&self) -> &str {
        "workflow"
    }
    fn get_token(
        &self,
        _provider: ToolAuthProvider,
        _options: Option<ToolAuthOptions>,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
        Box::pin(async { Err(ConnectionAuthError::required("test")) })
    }
    fn require_auth(
        &self,
        _provider: ToolAuthProvider,
        _options: Option<ToolAuthOptions>,
    ) -> ToolError {
        ToolError::message("no connections in this test")
    }
}

impl WorkflowToolContext for TestWorkflowContext {
    fn agent(
        &self,
        target: &str,
        input: AgentInput,
    ) -> BoxFuture<'_, Result<JsonValue, ToolError>> {
        let message = match &input.message {
            adam_protocol::UserContent::Text(text) => text.clone(),
            other => serde_json::to_string(other).unwrap_or_default(),
        };
        self.calls
            .lock()
            .unwrap()
            .push((target.to_string(), message, input.agent_id.clone()));
        let result = (self.agent)(target, &input);
        Box::pin(async move { result })
    }
    fn agents(&self) -> std::collections::BTreeMap<String, WorkflowAgentMetadata> {
        Default::default()
    }
    fn ask(
        &self,
        _request: ToolInputRequest,
    ) -> BoxFuture<'_, Result<ToolInputResponse, ToolError>> {
        Box::pin(async { Err(ToolError::message("no input requests in this test")) })
    }
    fn sleep(&self, _ms: u64) -> BoxFuture<'_, Result<(), ToolError>> {
        Box::pin(async { Ok(()) })
    }
}

async fn run(
    ctx: Arc<TestWorkflowContext>,
    options: WorkflowToolOptions,
    input: JsonValue,
) -> Result<JsonValue, ToolError> {
    let definition = workflow(options).unwrap();
    let ToolExecution::Workflow { execute, .. } = &definition.execution else {
        panic!("the workflow tool runs as a durable workflow");
    };
    match execute(input, ctx as Arc<dyn WorkflowToolContext>).await? {
        ToolOutcome::Value(value) => Ok(value),
        _ => panic!("the workflow tool returns one value"),
    }
}

#[test]
fn defines_a_branded_tool_with_detailed_function_body_and_agent_result_guidance() {
    let definition = workflow(WorkflowToolOptions {
        max_subagents: Some(7),
    })
    .unwrap();
    assert!(matches!(
        definition.execution,
        ToolExecution::Workflow { .. }
    ));
    for fragment in [
        "ctx.agent(name, { message: string, agentId?: string, outputSchema?: object })",
        "resolves directly to the child's JSON-serializable output",
        "does not return an agent metadata wrapper",
        "owning agent resolves the target",
        "return await ctx.agent(\"researcher\", { message: \"Describe the task\" })",
        "at most 7 agents",
    ] {
        assert!(
            definition.description.contains(fragment),
            "description is missing {fragment:?}"
        );
    }
    assert!(!definition.description.contains("Available agents"));

    let schema = serde_json::to_value(&definition.input_schema).unwrap();
    assert_eq!(schema["type"], json!("object"));
    assert_eq!(schema["additionalProperties"], json!(false));
    assert_eq!(schema["required"], json!(["js"]));
    assert_eq!(schema["properties"]["js"]["type"], json!("string"));
    let description = schema["properties"]["js"]["description"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    assert!(description.contains(
        "Supply only the body, without a surrounding function declaration or arrow function"
    ));
    assert!(description.contains("resolves directly to the child's JSON-serializable output"));
    assert_eq!(
        definition.workflow_program,
        Some(WorkflowProgramOptions { max_subagents: 7 })
    );
}

#[test]
fn defaults_and_validates_the_trusted_call_budget() {
    assert_eq!(
        workflow(WorkflowToolOptions::default())
            .unwrap()
            .workflow_program,
        Some(WorkflowProgramOptions { max_subagents: 100 })
    );
    for invalid in [0, 129] {
        let error = workflow(WorkflowToolOptions {
            max_subagents: Some(invalid),
        })
        .unwrap_err();
        assert!(error.contains("between 1 and 128"), "{error}");
    }
}

#[tokio::test]
async fn routes_pinned_executor_input_to_the_private_javascript_adapter() {
    let ctx = TestWorkflowContext::new(Box::new(|_, _| Ok(JsonValue::Null)));
    let output = run(
        ctx,
        WorkflowToolOptions::default(),
        json!({ "js": "return { ok: true };", "maxSubagents": 3 }),
    )
    .await
    .unwrap();
    assert_eq!(output, json!({ "ok": true }));
}

#[tokio::test]
async fn rejects_input_without_a_js_string() {
    let ctx = TestWorkflowContext::new(Box::new(|_, _| Ok(JsonValue::Null)));
    let error = run(ctx, WorkflowToolOptions::default(), json!({ "js": 42 }))
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("requires a \"js\" string"),
        "{error}"
    );
}

#[tokio::test]
async fn dispatches_ctx_agent_calls_through_the_owning_workflow_context() {
    let ctx = TestWorkflowContext::new(Box::new(|target, input| {
        Ok(JsonValue::from(format!(
            "{target}:{}",
            match &input.message {
                adam_protocol::UserContent::Text(text) => text.clone(),
                _ => String::new(),
            }
        )))
    }));
    let output = run(
        ctx.clone(),
        WorkflowToolOptions::default(),
        json!({
            "js": "const first = await ctx.agent(\"researcher\", { message: \"alpha\", agentId: \"agent-1\" });\nreturn { first, second: await ctx.agent(\"reviewer\", { message: first }) };",
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        output,
        json!({ "first": "researcher:alpha", "second": "reviewer:researcher:alpha" })
    );
    assert_eq!(
        *ctx.calls.lock().unwrap(),
        vec![
            (
                "researcher".to_string(),
                "alpha".to_string(),
                Some("agent-1".to_string())
            ),
            ("reviewer".to_string(), "researcher:alpha".to_string(), None),
        ]
    );
}

#[tokio::test]
async fn surfaces_owner_cancellation_as_a_cancelled_tool_call() {
    let ctx = TestWorkflowContext::new(Box::new(|_, _| Err(ToolError::Cancelled)));
    let abort = {
        let ctx = ctx.clone();
        ctx.abort.clone()
    };
    abort.cancel();
    let error = run(
        ctx,
        WorkflowToolOptions::default(),
        json!({ "js": "return await ctx.agent(\"sleeper\", { message: \"wait\" });" }),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, ToolError::Cancelled), "{error}");
}

#[tokio::test]
async fn honors_the_authored_subagent_budget() {
    let ctx = TestWorkflowContext::new(Box::new(|_, _| Ok(JsonValue::from("ok"))));
    let output = run(
        ctx.clone(),
        WorkflowToolOptions {
            max_subagents: Some(1),
        },
        json!({
            "js": "try {\n  await ctx.agent(\"a\", { message: \"one\" });\n  await ctx.agent(\"b\", { message: \"two\" });\n  return \"unexpected\";\n} catch (error) {\n  return error.message;\n}",
        }),
    )
    .await
    .unwrap();
    assert!(
        output
            .as_str()
            .unwrap_or_default()
            .contains("WORKFLOW_PROGRAM_SUBAGENT_LIMIT_REACHED"),
        "{output}"
    );
    assert_eq!(ctx.calls.lock().unwrap().len(), 1);
}
