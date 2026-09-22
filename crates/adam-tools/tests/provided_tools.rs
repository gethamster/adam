//! 1:1 ports of eve's small provided/framework tool tests:
//! `tools/provided/sleep.test.ts`, `tools/provided/web-search.test.ts`,
//! `tools/framework/ask-question.test.ts`, `execution/sandbox/bash.test.ts`,
//! `tools/tool-label.test.ts` and `tools/provided/agent-router.test.ts`.

mod common;

use std::sync::{Arc, Mutex};

use adam_definitions::connection::{
    ConnectionAuthError, TokenResult, ToolAuthOptions, ToolAuthProvider,
};
use adam_definitions::context::{CancelToken, SessionContext, SessionInfo};
use adam_definitions::sandbox::RuntimeSandboxSession;
use adam_definitions::skill::SkillHandle;
use adam_definitions::tool::{
    AgentInput, ToolContext, ToolError, ToolExecution, ToolInputRequest, ToolInputResponse,
    ToolOutcome, WebSearchProvider, WorkflowAgentMetadata, WorkflowToolContext,
};
use adam_definitions::{BoxError, BoxFuture, Export};
use adam_model::web_search::resolve_web_search_activity_label;
use adam_model::{MockModel, ModelResolver};
use adam_protocol::JsonValue;
use adam_tools::tools::{
    AgentRouterInput, BashInput, BashResult, WEB_SEARCH_TOOL_KIND, agent_router,
    agent_router_input_schema, ask_question, ask_question_input_schema, bash,
    execute_bash_on_sandbox, glob, grep, load_skill, read_file, sleep, web_fetch, web_search,
    write_file,
};
use common::FakeSandbox;
use serde_json::json;

// ---- tools/provided/sleep.test.ts ----

/// A workflow tool context recording `ctx.sleep` and `ctx.agent` calls. Sleep wakes are gated so
/// a test observes the call before the tool resolves (eve's deferred `workflowSleep` mock).
struct TestWorkflowContext {
    abort: CancelToken,
    session: SessionInfo,
    sleeps: Mutex<Vec<u64>>,
    wake: tokio::sync::Notify,
    agents: std::collections::BTreeMap<String, WorkflowAgentMetadata>,
    agent_result: JsonValue,
    agent_calls: Mutex<Vec<(String, AgentInput)>>,
}

impl TestWorkflowContext {
    fn new(agents: &[(&str, &str)], agent_result: JsonValue) -> Arc<Self> {
        Arc::new(Self {
            abort: CancelToken::new(),
            session: SessionInfo {
                id: "session".into(),
                auth: Default::default(),
                turn: adam_protocol::SessionTurn {
                    id: "turn".into(),
                    sequence: 0,
                },
                parent: None,
            },
            sleeps: Mutex::new(Vec::new()),
            wake: tokio::sync::Notify::new(),
            agents: agents
                .iter()
                .map(|(name, description)| {
                    (
                        name.to_string(),
                        WorkflowAgentMetadata {
                            description: description.to_string(),
                        },
                    )
                })
                .collect(),
            agent_result,
            agent_calls: Mutex::new(Vec::new()),
        })
    }
}

impl SessionContext for TestWorkflowContext {
    fn session(&self) -> &SessionInfo {
        &self.session
    }
    fn get_sandbox(&self) -> BoxFuture<'_, Result<Arc<dyn RuntimeSandboxSession>, BoxError>> {
        Box::pin(async { Err("no sandbox in this test".into()) })
    }
    fn get_skill(&self, _identifier: &str) -> Result<Box<dyn SkillHandle>, BoxError> {
        Err("no skills in this test".into())
    }
}

impl ToolContext for TestWorkflowContext {
    fn abort(&self) -> &CancelToken {
        &self.abort
    }
    fn call_id(&self) -> &str {
        "sleep-call"
    }
    fn tool_name(&self) -> &str {
        "sleep"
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
        self.agent_calls
            .lock()
            .unwrap()
            .push((target.to_string(), input));
        let result = self.agent_result.clone();
        Box::pin(async move { Ok(result) })
    }
    fn agents(&self) -> std::collections::BTreeMap<String, WorkflowAgentMetadata> {
        self.agents.clone()
    }
    fn ask(
        &self,
        _request: ToolInputRequest,
    ) -> BoxFuture<'_, Result<ToolInputResponse, ToolError>> {
        Box::pin(async { Err(ToolError::message("no input requests in this test")) })
    }
    fn sleep(&self, ms: u64) -> BoxFuture<'_, Result<(), ToolError>> {
        self.sleeps.lock().unwrap().push(ms);
        Box::pin(async move {
            self.wake.notified().await;
            Ok(())
        })
    }
}

#[test]
fn defines_a_model_facing_tool() {
    let definition = sleep();
    assert!(matches!(
        definition.execution,
        ToolExecution::Workflow { .. }
    ));
    assert!(definition.description.contains("before continuing"));
}

#[tokio::test]
async fn waits_for_the_requested_number_of_seconds_in_its_workflow_body() {
    let ctx = TestWorkflowContext::new(&[], JsonValue::Null);
    let definition = sleep();
    let ToolExecution::Workflow { execute, .. } = &definition.execution else {
        panic!("sleep runs as a durable workflow");
    };
    let output = tokio::spawn(execute(
        json!({ "seconds": 2.5001 }),
        Arc::clone(&ctx) as Arc<dyn WorkflowToolContext>,
    ));
    for _ in 0..100 {
        if !ctx.sleeps.lock().unwrap().is_empty() {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(*ctx.sleeps.lock().unwrap(), vec![2_501]);
    ctx.wake.notify_one();
    let ToolOutcome::Value(value) = output.await.unwrap().unwrap() else {
        panic!("sleep returns one value");
    };
    assert_eq!(value, json!({ "waitedSeconds": 2.5001 }));
}

// ---- tools/provided/web-search.test.ts ----

#[test]
fn configures_the_provider() {
    for (provider, name) in [
        (WebSearchProvider::Parallel, "parallel"),
        (WebSearchProvider::Exa, "exa"),
    ] {
        let Export::WebSearch(configured) = web_search(provider) else {
            panic!("web_search() exports a web search configuration");
        };
        assert_eq!(configured, provider);
        assert_eq!(serde_json::to_value(configured).unwrap(), json!(name));
    }
    assert_eq!(WEB_SEARCH_TOOL_KIND, "eve:web-search-tool");
}

// ---- tools/framework/ask-question.test.ts ----

#[test]
fn is_derived_from_the_input_request_schema() {
    let schema = serde_json::to_value(ask_question_input_schema()).unwrap();
    assert_eq!(
        schema,
        json!({
            "additionalProperties": false,
            "properties": {
                "allowFreeform": {
                    "description": "Whether the user may answer with freeform text instead of selecting one of the provided options.",
                    "type": "boolean",
                },
                "options": {
                    "description": "Selectable answer options to present to the user.",
                    "items": {
                        "additionalProperties": false,
                        "properties": {
                            "description": {
                                "description": "Optional additional context for this option.",
                                "type": "string",
                            },
                            "id": {
                                "description": "Stable identifier for the option.",
                                "type": "string",
                            },
                            "label": {
                                "description": "User-facing label for the option.",
                                "type": "string",
                            },
                            "style": {
                                "description": "Visual treatment hint for the option.",
                                "enum": ["primary", "danger", "default"],
                                "type": "string",
                            },
                        },
                        "required": ["id", "label"],
                        "type": "object",
                    },
                    "type": "array",
                },
                "prompt": {
                    "description": "The prompt to present to the user.",
                    "type": "string",
                },
            },
            "required": ["prompt"],
            "type": "object",
        })
    );
    assert_eq!(
        serde_json::to_value(&ask_question().input_schema).unwrap(),
        schema
    );
}

// ---- execution/sandbox/bash.test.ts ----

/// eve asserts the dev-mode progress lines on `console.log`; adam emits them through `tracing`
/// (not captured here), so this port pins the result contract.
#[tokio::test]
async fn logs_sandbox_command_progress_in_dev_without_adding_to_stderr() {
    let sandbox =
        FakeSandbox::new("test-sandbox").respond("ls -la /workspace", 0, "weather-codes.md\n", "");
    let result = execute_bash_on_sandbox(
        &*sandbox,
        &BashInput {
            command: "ls -la /workspace".into(),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        result,
        BashResult {
            exit_code: 0,
            stderr: String::new(),
            stdout: "weather-codes.md\n".into(),
            truncated: false,
        }
    );
}

// ---- tools/tool-label.test.ts ----

fn start_label(definition: adam_definitions::tool::ToolDefinition, input: JsonValue) -> String {
    let label = definition.label.expect("tool has a label");
    (label.start.expect("tool has a start label"))(&input)
}

#[test]
fn labels_every_tool_previously_formatted_by_slack() {
    assert_eq!(
        start_label(bash(), json!({ "command": "pnpm test" })),
        "Run pnpm test"
    );
    assert_eq!(
        start_label(glob(), json!({ "pattern": "**/*.ts" })),
        "Find **/*.ts"
    );
    assert_eq!(
        start_label(grep(), json!({ "pattern": "slackActivityMessage" })),
        "Search slackActivityMessage"
    );
    assert_eq!(
        start_label(load_skill(), json!({ "skill": "technical-writing" })),
        "Load technical-writing"
    );
    assert_eq!(
        start_label(
            read_file(),
            json!({ "filePath": "channels/slack/activity.ts" })
        ),
        "Read channels/slack/activity.ts"
    );
    assert_eq!(
        start_label(web_fetch(), json!({ "url": "https://docs.slack.dev" })),
        "Fetch https://docs.slack.dev"
    );
    assert_eq!(
        resolve_web_search_activity_label(&json!({ "query": "Slack plan blocks" })),
        "Search Slack plan blocks"
    );
    assert_eq!(
        start_label(
            write_file(),
            json!({ "content": "", "filePath": "activity.ts" })
        ),
        "Write activity.ts"
    );
}

#[test]
fn handles_provider_specific_web_search_inputs() {
    assert_eq!(
        resolve_web_search_activity_label(&json!({ "objective": "Find Slack docs" })),
        "Search Find Slack docs"
    );
    assert_eq!(
        resolve_web_search_activity_label(
            &json!({ "action": { "queries": ["Slack docs", "Block Kit"] } })
        ),
        "Search Slack docs"
    );
}

// ---- tools/provided/agent-router.test.ts ----

/// Binds a model resolver whose every model is `model`, plus a static effective model, so the
/// router's `evaluate` call (the session's effective model) answers from the mock.
fn evaluation_scope(model: MockModel) -> adam_context::SharedContext {
    struct Resolver(MockModel);
    impl ModelResolver for Resolver {
        fn resolve(
            &self,
            _reference: &adam_context::RuntimeModelReference,
            _instance: Option<&adam_definitions::agent::ModelInstance>,
        ) -> BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
            let model: adam_model::SharedModel = Arc::new(self.0.clone());
            Box::pin(async move { Ok(model) })
        }
        fn resolve_id(
            &self,
            _id: &str,
        ) -> BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
            let model: adam_model::SharedModel = Arc::new(self.0.clone());
            Box::pin(async move { Ok(model) })
        }
    }
    let mut container = adam_context::ContextContainer::new();
    container.set(
        &adam_model::MODEL_RESOLVER_KEY,
        Arc::new(Resolver(model)) as Arc<dyn ModelResolver>,
    );
    container.set(
        &adam_context::STATIC_MODEL_REFERENCE_KEY,
        Some(adam_model::reference_for_id("test/evaluator")),
    );
    adam_context::share(container)
}

async fn route(
    ctx: &Arc<TestWorkflowContext>,
    input: JsonValue,
    model: MockModel,
) -> Result<JsonValue, ToolError> {
    let definition = agent_router();
    let ToolExecution::Workflow { execute, .. } = &definition.execution else {
        panic!("agent_router runs as a durable workflow");
    };
    let run = execute(input, Arc::clone(ctx) as Arc<dyn WorkflowToolContext>);
    match adam_context::scoped(evaluation_scope(model), run).await? {
        ToolOutcome::Value(value) => Ok(value),
        _ => panic!("agent_router returns one value"),
    }
}

fn text(input: &AgentInput) -> &str {
    match &input.message {
        adam_protocol::UserContent::Text(text) => text,
        other => panic!("expected a text message, got {other:?}"),
    }
}

#[test]
fn defines_a_workflow_tool() {
    let definition = agent_router();
    assert_eq!(definition.available_in_subagents, Some(false));
    assert!(definition.description.contains("best available subagent"));
    assert!(matches!(
        definition.execution,
        ToolExecution::Workflow { .. }
    ));
}

#[test]
fn advertises_arbitrary_output_schemas_without_property_names() {
    let serialized = serde_json::to_value(agent_router_input_schema()).unwrap();
    assert_eq!(
        serialized["properties"]["outputSchema"]["type"],
        json!("object")
    );
    assert!(!serialized.to_string().contains("\"propertyNames\""));
    let input: AgentRouterInput = serde_json::from_value(json!({
        "message": "Return a structured result",
        "outputSchema": {
            "$defs": { "answer": { "type": "string" } },
            "properties": { "answer": { "$ref": "#/$defs/answer" } },
            "type": "object",
        },
    }))
    .unwrap();
    assert!(input.output_schema.is_some());
}

#[tokio::test]
async fn routes_through_all_workflow_agent_descriptions() {
    let ctx = TestWorkflowContext::new(
        &[
            ("operator", "Execute operational changes."),
            ("researcher", "Investigate and explain."),
        ],
        json!("operated"),
    );
    let model = MockModel::text(r#"{"route": {"choice": "operator"}}"#);
    let output = route(
        &ctx,
        json!({ "message": "Deploy the service" }),
        model.clone(),
    )
    .await
    .unwrap();
    assert_eq!(output, json!("operated"));
    let prompt = model.calls()[0].last_user_message.clone().unwrap();
    assert!(
        prompt.contains(r#""message": "Deploy the service""#),
        "{prompt}"
    );
    assert!(prompt.contains("- route (choice): Which subagent should handle this task?"));
    assert!(prompt.contains("  - operator: Execute operational changes."));
    assert!(prompt.contains("  - researcher: Investigate and explain."));
    let calls = ctx.agent_calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "operator");
    assert_eq!(text(&calls[0].1), "Deploy the service");
    assert_eq!(calls[0].1.output_schema, None);
}

#[tokio::test]
async fn ignores_agents_without_descriptions() {
    let ctx = TestWorkflowContext::new(
        &[("agent", ""), ("researcher", "Investigate and explain.")],
        json!("researched"),
    );
    let model = MockModel::text("{}");
    let output = route(&ctx, json!({ "message": "Investigate" }), model.clone())
        .await
        .unwrap();
    assert_eq!(output, json!("researched"));
    assert!(model.calls().is_empty());
    let calls = ctx.agent_calls.lock().unwrap();
    assert_eq!(calls[0].0, "researcher");
    assert_eq!(text(&calls[0].1), "Investigate");
}

#[tokio::test]
async fn invokes_the_only_available_described_agent_without_evaluation() {
    let ctx = TestWorkflowContext::new(
        &[("researcher", "Investigate and explain.")],
        json!("researched"),
    );
    let model = MockModel::text("{}");
    let output = route(&ctx, json!({ "message": "Investigate" }), model.clone())
        .await
        .unwrap();
    assert_eq!(output, json!("researched"));
    assert!(model.calls().is_empty());
    assert_eq!(ctx.agent_calls.lock().unwrap()[0].0, "researcher");
}

#[tokio::test]
async fn forwards_an_output_schema_to_the_selected_agent() {
    let ctx = TestWorkflowContext::new(
        &[("researcher", "Investigate and explain.")],
        json!({ "answer": "done" }),
    );
    let output_schema = json!({
        "additionalProperties": false,
        "properties": { "answer": { "type": "string" } },
        "required": ["answer"],
        "type": "object",
    });
    route(
        &ctx,
        json!({ "message": "Investigate", "outputSchema": output_schema }),
        MockModel::text("{}"),
    )
    .await
    .unwrap();
    let calls = ctx.agent_calls.lock().unwrap();
    assert_eq!(calls[0].0, "researcher");
    assert_eq!(text(&calls[0].1), "Investigate");
    assert_eq!(
        calls[0].1.output_schema.clone().map(JsonValue::Object),
        Some(output_schema)
    );
}

#[tokio::test]
async fn rejects_an_agent_map_without_descriptions_before_evaluation() {
    let ctx = TestWorkflowContext::new(&[("agent", "  ")], JsonValue::Null);
    let model = MockModel::text("{}");
    let error = route(&ctx, json!({ "message": "Route me" }), model.clone())
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("agentRouter requires at least one available agent with a description."),
        "{error}"
    );
    assert!(model.calls().is_empty());
}
