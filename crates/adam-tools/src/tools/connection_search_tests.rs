//! Port of `execution/tools/connection-search.test.ts`.
//!
//! eve drives `connectionSearch`'s `step.started` resolver against a fake `ConnectionRegistry`;
//! adam drives [`resolve_connection_search_dynamic_tools`] against a fake
//! [`ConnectionRegistryAccess`], the projection the framework tool sees. Three cases exercise the
//! connection registry's own authorization completion rather than the tool, and are ported
//! against the real completion path in `adam-connections/tests/connection_search_authorization.rs`
//! instead of this file's fake registry: "does not pass a parked callback to a newly resolved
//! connection instance" (`adam-harness`'s `authorization.rs`, "resolved connection changed while
//! sign-in was pending") and both "completes connection auth through the shared token cache"
//! cases (`adam-connections`' `scoped_authorization.rs`, plus the `just_authorized` loop guard
//! this branch added to [`execute_connection_search`]). Here the tool's half of "does not
//! complete an unrelated connection authorization" is checked: pending authorization is only
//! completed for the targeted connection.

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_context::{ContextContainer, SharedContext, scoped, share};
use adam_definitions::approval::Approval;
use adam_definitions::connection::{
    ConnectionAuthError, TokenResult, ToolAuthOptions, ToolAuthProvider,
};
use adam_definitions::context::{CancelToken, SessionContext, SessionInfo};
use adam_definitions::sandbox::RuntimeSandboxSession;
use adam_definitions::skill::SkillHandle;
use adam_definitions::{BoxError, BoxFuture};
use parking_lot::Mutex;
use serde_json::json;

use super::*;
use crate::connections::StartedAuthorization;

fn connection(name: &str, instance_id: Option<&str>) -> ConnectionSummary {
    ConnectionSummary {
        connection_name: name.to_string(),
        description: format!("{name} connection"),
        instance_id: instance_id.map(str::to_string),
        url: Some(format!("https://{name}.example.com/mcp")),
    }
}

fn list_issues() -> ConnectionToolMetadata {
    ConnectionToolMetadata {
        annotations: None,
        description: "List issues".into(),
        input_schema: schema_object(json!({ "type": "object" })),
        name: "list_issues".into(),
        output_schema: None,
    }
}

enum Tools {
    Loaded(Vec<ConnectionToolMetadata>),
    Fails(&'static str),
    NeedsAuthorization,
}

enum StartAuthorization {
    Unsupported,
    Fails(&'static str),
    Challenge,
}

/// eve's `registry({ connections, loadTools })`.
struct FakeRegistry {
    connections: Mutex<Vec<ConnectionSummary>>,
    tools: BTreeMap<String, Tools>,
    start: StartAuthorization,
    executed_call_ids: Mutex<Vec<String>>,
    completed: Mutex<Vec<String>>,
}

impl FakeRegistry {
    fn new(connections: Vec<ConnectionSummary>, tools: Vec<(&str, Tools)>) -> Arc<Self> {
        Self::with_start(connections, tools, StartAuthorization::Unsupported)
    }

    fn with_start(
        connections: Vec<ConnectionSummary>,
        tools: Vec<(&str, Tools)>,
        start: StartAuthorization,
    ) -> Arc<Self> {
        Arc::new(FakeRegistry {
            connections: Mutex::new(connections),
            tools: tools
                .into_iter()
                .map(|(name, tools)| (name.to_string(), tools))
                .collect(),
            start,
            executed_call_ids: Mutex::new(Vec::new()),
            completed: Mutex::new(Vec::new()),
        })
    }

    /// Re-resolves `connection_name` to a newly instanced connection, simulating eve's mutable
    /// `instanceId` closure variable + overridden `getConnections`.
    fn set_instance_id(&self, connection_name: &str, instance_id: &str) {
        let mut connections = self.connections.lock();
        if let Some(connection) = connections
            .iter_mut()
            .find(|connection| connection.connection_name == connection_name)
        {
            connection.instance_id = Some(instance_id.to_string());
        }
    }
}

impl ConnectionRegistryAccess for FakeRegistry {
    fn connection_names(&self) -> Vec<String> {
        self.connections
            .lock()
            .iter()
            .map(|connection| connection.connection_name.clone())
            .collect()
    }
    fn connections(&self) -> Vec<ConnectionSummary> {
        self.connections.lock().clone()
    }
    fn tool_metadata(
        &self,
        connection_name: &str,
    ) -> BoxFuture<'_, Result<Vec<ConnectionToolMetadata>, ConnectionToolError>> {
        let result = match self.tools.get(connection_name) {
            Some(Tools::Loaded(tools)) => Ok(tools.clone()),
            Some(Tools::Fails(message)) => Err(ConnectionToolError::Other((*message).into())),
            Some(Tools::NeedsAuthorization) | None => Err(ConnectionToolError::Authorization(
                ConnectionAuthError::required(connection_name),
            )),
        };
        Box::pin(async move { result })
    }
    fn execute_tool(
        &self,
        connection_name: &str,
        _tool_name: &str,
        _input: JsonValue,
        call: ConnectionToolCall,
    ) -> BoxFuture<'_, Result<JsonValue, ConnectionToolError>> {
        self.executed_call_ids.lock().push(call.call_id);
        let output = if connection_name == "mcp" {
            raw_mcp_result()
        } else {
            json!({ "ok": true })
        };
        Box::pin(async move { Ok(output) })
    }
    fn projects_model_output(&self, name: &str) -> bool {
        name == "mcp"
    }
    fn to_model_output(
        &self,
        name: &str,
        _tool: &str,
        output: &JsonValue,
    ) -> Option<adam_definitions::tool::ToolModelOutput> {
        (name == "mcp").then(|| {
            adam_definitions::tool::ToolModelOutput::text(
                output["content"][0]["text"].as_str().unwrap(),
            )
        })
    }
    fn connection_approval(&self, _connection_name: &str) -> Option<Approval> {
        None
    }
    fn start_authorization(
        &self,
        connection_name: &str,
    ) -> BoxFuture<'_, Option<Result<StartedAuthorization, ConnectionAuthError>>> {
        let instance_id = self
            .connections
            .lock()
            .iter()
            .find(|connection| connection.connection_name == connection_name)
            .and_then(|connection| connection.instance_id.clone());
        let result = match self.start {
            StartAuthorization::Unsupported => None,
            StartAuthorization::Fails(message) => {
                Some(Err(ConnectionAuthError::Other(message.to_string())))
            }
            StartAuthorization::Challenge => Some(Ok(StartedAuthorization {
                challenges: vec![
                    serde_json::from_value(json!({
                        "name": connection_name,
                        "instanceId": instance_id,
                        "challenge": { "url": "https://idp.example.com/authorize" },
                        "hookUrl": "https://agent.example.com/eve/v1/connections/callback",
                    }))
                    .expect("a valid challenge"),
                ],
            })),
        };
        Box::pin(async move { result })
    }
    fn complete_pending_authorization(
        &self,
        connection_name: &str,
    ) -> BoxFuture<'_, Result<bool, ConnectionAuthError>> {
        self.completed.lock().push(connection_name.to_string());
        Box::pin(async { Ok(false) })
    }
}

fn context(registry: Arc<FakeRegistry>) -> SharedContext {
    let ctx = share(ContextContainer::new());
    ctx.lock().set_virtual_context(
        &CONNECTION_REGISTRY_KEY,
        registry as Arc<dyn ConnectionRegistryAccess>,
    );
    ctx
}

struct TestToolContext {
    abort: CancelToken,
    call_id: String,
    session: SessionInfo,
}

fn tool_context(call_id: &str) -> Arc<dyn ToolContext> {
    Arc::new(TestToolContext {
        abort: CancelToken::new(),
        call_id: call_id.to_string(),
        session: SessionInfo {
            id: "test-session".into(),
            auth: Default::default(),
            turn: adam_protocol::SessionTurn {
                id: "turn".into(),
                sequence: 0,
            },
            parent: None,
        },
    })
}

impl SessionContext for TestToolContext {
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

impl ToolContext for TestToolContext {
    fn abort(&self) -> &CancelToken {
        &self.abort
    }
    fn call_id(&self) -> &str {
        &self.call_id
    }
    fn tool_name(&self) -> &str {
        "connection_search"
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
        ToolError::message("no tool auth in this test")
    }
}

/// The inline `execute` of one resolved tool.
fn inline(tool: &ToolDefinition) -> adam_definitions::tool::ToolExecuteFn {
    match &tool.execution {
        adam_definitions::tool::ToolExecution::Inline(execute) => execute.clone(),
        _ => panic!("expected an inline tool"),
    }
}

fn tools_of(result: DynamicToolResult) -> BTreeMap<String, Arc<ToolDefinition>> {
    match result {
        DynamicToolResult::Map(tools) => tools,
        other => panic!("expected a tool map, got {other:?}"),
    }
}

async fn resolve() -> BTreeMap<String, Arc<ToolDefinition>> {
    tools_of(
        resolve_connection_search_dynamic_tools()
            .await
            .expect("resolves"),
    )
}

/// eve's `executeConnectionSearch`: resolves the tool set and executes `connection_search`.
async fn execute_connection_search_in(
    ctx: SharedContext,
    input: JsonValue,
) -> Result<ToolOutcome, ToolError> {
    scoped(ctx, async move {
        let tools = resolve().await;
        inline(&tools["connection_search"])(input, tool_context("search-call")).await
    })
    .await
}

fn value(outcome: Result<ToolOutcome, ToolError>) -> JsonValue {
    match outcome.expect("the search succeeds") {
        ToolOutcome::Value(value) => value,
        _ => panic!("expected a value outcome"),
    }
}

fn error(outcome: Result<ToolOutcome, ToolError>) -> String {
    match outcome {
        Err(error) => error.to_string(),
        Ok(_) => panic!("expected the search to fail"),
    }
}

// describe("connection dynamic tools")

#[tokio::test]
async fn survives_lifecycle_resolution_with_both_authored_schema_validators() {
    let registry = FakeRegistry::new(
        vec![connection("linear", None)],
        vec![("linear", Tools::Loaded(vec![]))],
    );
    let tools = scoped(context(registry), resolve()).await;
    assert_eq!(
        tools.keys().cloned().collect::<Vec<_>>(),
        vec!["connection_search".to_string()]
    );
    let tool = &tools["connection_search"];
    // Both schemas survive resolution; the input schema rejects a non-string keyword.
    assert_eq!(
        JsonValue::Object(tool.input_schema.clone())["properties"]["keywords"]["type"],
        json!("string")
    );
    assert!(parse_input::<ConnectionSearchInput>(json!({ "keywords": 42 })).is_err());
    assert_eq!(
        parse_input::<ConnectionSearchInput>(json!({ "keywords": "issues" }))
            .unwrap()
            .keywords,
        "issues"
    );
    assert_eq!(
        JsonValue::Object(tool.output_schema.clone().expect("an output schema"))["type"],
        json!("array")
    );
}

#[tokio::test]
async fn contributes_no_tools_when_no_connections_are_available() {
    let registry = FakeRegistry::new(vec![], vec![]);
    let result = scoped(context(registry), resolve_connection_search_dynamic_tools())
        .await
        .unwrap();
    assert!(matches!(result, DynamicToolResult::None));
}

#[tokio::test]
async fn uses_the_shared_resolver_and_public_tool_definitions() {
    let registry = FakeRegistry::new(
        vec![connection("linear", None)],
        vec![("linear", Tools::Loaded(vec![list_issues()]))],
    );
    let tools = scoped(context(registry), async {
        let initial = resolve().await;
        inline(&initial["connection_search"])(
            json!({ "keywords": "list issues" }),
            tool_context("search-call"),
        )
        .await
        .unwrap();
        resolve().await
    })
    .await;
    assert_eq!(
        tools.keys().cloned().collect::<Vec<_>>(),
        vec![
            "connection_search".to_string(),
            "linear__list_issues".to_string()
        ]
    );
    // Every resolved tool is a public definition with a replayable execute callback.
    assert!(tools.values().all(|tool| {
        tool.durable_callbacks
            .as_ref()
            .is_some_and(|callbacks| callbacks.execute.is_some())
    }));
}

/// eve: "keeps the connection identity in durable callback closures without separate call state".
#[tokio::test]
async fn keeps_the_connection_identity_in_durable_callback_closures_without_separate_call_state() {
    let registry = FakeRegistry::new(
        vec![connection("linear", Some("account-a"))],
        vec![("linear", Tools::Loaded(vec![list_issues()]))],
    );
    let closure = scoped(context(registry.clone()), async {
        let initial = resolve().await;
        inline(&initial["connection_search"])(
            json!({ "keywords": "list issues" }),
            tool_context("search-call"),
        )
        .await
        .unwrap();
        let tools = resolve().await;
        let closure = tools["linear__list_issues"]
            .durable_callbacks
            .as_ref()
            .and_then(|callbacks| callbacks.execute.as_ref())
            .expect("a durable execute callback")
            .closure
            .clone();
        assert_eq!(closure["connectionName"], json!("linear"));
        assert_eq!(closure["instanceId"], json!("account-a"));
        closure
    })
    .await;

    // The connection re-resolves to a new instance before the discovered tool is replayed.
    registry.set_instance_id("linear", "account-b");

    let outcome = scoped(
        context(registry.clone()),
        execute_discovered_connection_tool(&closure, json!({}), tool_context("call-1")),
    )
    .await;
    let error = match outcome {
        Err(error) => error.to_string(),
        Ok(_) => panic!("expected the replay to fail"),
    };
    assert!(
        error.contains("connection for this tool call changed or is unavailable"),
        "{error}"
    );
    assert!(registry.executed_call_ids.lock().is_empty());
}

#[tokio::test]
async fn forwards_the_authored_tool_call_id_to_connection_execution() {
    let registry = FakeRegistry::new(
        vec![connection("linear", None)],
        vec![("linear", Tools::Loaded(vec![list_issues()]))],
    );
    scoped(context(registry.clone()), async {
        let initial = resolve().await;
        inline(&initial["connection_search"])(
            json!({ "keywords": "list issues" }),
            tool_context("search-call"),
        )
        .await
        .unwrap();
        let tools = resolve().await;
        for call_id in ["call-1", "call-2", "call-1"] {
            inline(&tools["linear__list_issues"])(json!({}), tool_context(call_id))
                .await
                .unwrap();
        }
    })
    .await;
    assert_eq!(
        registry.executed_call_ids.lock().clone(),
        vec!["call-1", "call-2", "call-1"]
    );
}

// describe("connection_search")

#[tokio::test]
async fn fails_when_every_targeted_connection_fails_to_load() {
    let registry = FakeRegistry::new(
        vec![connection("incident", None)],
        vec![(
            "incident",
            Tools::Fails("MCP SSE Transport Error: 400 Bad Request"),
        )],
    );
    let outcome = execute_connection_search_in(
        context(registry),
        json!({ "connection": "incident", "keywords": "list incidents" }),
    )
    .await;
    assert_eq!(
        error(outcome),
        "Failed to load tools for \"incident\": MCP SSE Transport Error: 400 Bad Request"
    );
}

#[tokio::test]
async fn fails_when_the_requested_connection_is_not_registered() {
    let registry = FakeRegistry::new(
        vec![connection("incident", None)],
        vec![("incident", Tools::Loaded(vec![]))],
    );
    let outcome = execute_connection_search_in(
        context(registry),
        json!({ "connection": "incidents", "keywords": "list incidents" }),
    )
    .await;
    assert_eq!(
        error(outcome),
        "Connection \"incidents\" is not registered. Available connections: incident."
    );
}

#[tokio::test]
async fn fails_when_authorization_cannot_be_started() {
    let registry = FakeRegistry::with_start(
        vec![connection("salesforce", None)],
        vec![("salesforce", Tools::NeedsAuthorization)],
        StartAuthorization::Fails("OAuth provider unavailable"),
    );
    let outcome = execute_connection_search_in(
        context(registry),
        json!({ "connection": "salesforce", "keywords": "accounts" }),
    )
    .await;
    assert_eq!(
        error(outcome),
        "Failed to start authorization for \"salesforce\": OAuth provider unavailable"
    );
}

#[tokio::test]
async fn returns_connection_summaries_when_loading_succeeds_without_a_keyword_match() {
    let registry = FakeRegistry::new(
        vec![connection("incident", None)],
        vec![("incident", Tools::Loaded(vec![]))],
    );
    let outcome =
        execute_connection_search_in(context(registry), json!({ "keywords": "list incidents" }))
            .await;
    assert_eq!(
        value(outcome),
        json!([{ "connection": "incident", "description": "incident connection" }])
    );
}

#[tokio::test]
async fn returns_matches_and_errors_when_at_least_one_connection_loads() {
    let registry = FakeRegistry::new(
        vec![connection("incident", None), connection("linear", None)],
        vec![
            (
                "incident",
                Tools::Fails("MCP SSE Transport Error: 400 Bad Request"),
            ),
            ("linear", Tools::Loaded(vec![list_issues()])),
        ],
    );
    let outcome =
        execute_connection_search_in(context(registry), json!({ "keywords": "list issues" })).await;
    assert_eq!(
        value(outcome),
        json!([
            {
                "connection": "linear",
                "description": "List issues",
                "inputSchema": { "type": "object" },
                "qualifiedName": "linear__list_issues",
                "tool": "list_issues",
            },
            {
                "connection": "incident",
                "description": "incident connection",
                "error": "Failed to load tools for \"incident\": MCP SSE Transport Error: 400 Bad Request",
            },
        ])
    );
}

#[tokio::test]
async fn does_not_complete_an_unrelated_connection_authorization() {
    let registry = FakeRegistry::new(
        vec![connection("notion", None), connection("linear", None)],
        vec![
            ("notion", Tools::Loaded(vec![])),
            ("linear", Tools::Loaded(vec![list_issues()])),
        ],
    );
    let outcome = execute_connection_search_in(
        context(registry.clone()),
        json!({ "connection": "linear", "keywords": "list issues" }),
    )
    .await;
    assert_eq!(value(outcome)[0]["qualifiedName"], "linear__list_issues");
    assert_eq!(
        registry.completed.lock().clone(),
        vec!["linear".to_string()]
    );
}

#[tokio::test]
async fn returns_an_authorization_signal_when_sign_in_can_be_started() {
    let registry = FakeRegistry::with_start(
        vec![connection("salesforce", Some("salesforce-instance"))],
        vec![("salesforce", Tools::NeedsAuthorization)],
        StartAuthorization::Challenge,
    );
    let outcome = execute_connection_search_in(
        context(registry),
        json!({ "connection": "salesforce", "keywords": "accounts" }),
    )
    .await
    .unwrap();
    let ToolOutcome::Authorization(signal) = outcome else {
        panic!("expected an authorization signal");
    };
    assert_eq!(signal.challenges.len(), 1);
    assert_eq!(signal.challenges[0].name, "salesforce");
    assert_eq!(
        signal.challenges[0].instance_id.as_deref(),
        Some("salesforce-instance")
    );
    assert_eq!(
        serde_json::to_value(&signal.challenges[0].challenge).unwrap()["url"],
        "https://idp.example.com/authorize"
    );
}

#[tokio::test]
async fn replays_authorization_from_the_step_scoped_durable_execute_descriptor() {
    let registry = FakeRegistry::with_start(
        vec![connection("salesforce", None)],
        vec![("salesforce", Tools::NeedsAuthorization)],
        StartAuthorization::Challenge,
    );
    let outcome = scoped(context(registry), async {
        let tools = resolve().await;
        let execute = tools["connection_search"]
            .durable_callbacks
            .as_ref()
            .and_then(|callbacks| callbacks.execute.as_ref())
            .expect("a durable execute callback");
        let callback = execute
            .callback
            .clone()
            .downcast::<ConnectionSearchExecuteCallback>()
            .unwrap_or_else(|_| panic!("the execute callback replays as its registered type"));
        callback(
            execute.closure.clone(),
            json!({ "connection": "salesforce", "keywords": "accounts" }),
            tool_context("replayed-call"),
        )
        .await
    })
    .await
    .unwrap();
    assert!(matches!(outcome, ToolOutcome::Authorization(_)));
}

type ReplayModelProjection = Arc<
    dyn Fn(
            JsonObject,
            JsonValue,
        ) -> BoxFuture<'static, Result<adam_definitions::tool::ToolModelOutput, BoxError>>
        + Send
        + Sync,
>;

fn raw_mcp_result() -> JsonValue {
    json!({"content":[{"type":"text","text":"model text"}],"structuredContent":{"rows":[1]},"_meta":{"private":"retained"},"isError":false})
}

#[tokio::test]
async fn preserves_raw_mcp_results_and_stamps_the_model_projection_for_replay() {
    let registry = FakeRegistry::new(
        vec![connection("mcp", Some("account-a"))],
        vec![("mcp", Tools::Loaded(vec![list_issues()]))],
    );
    scoped(context(registry), async {
        let initial = resolve().await;
        inline(&initial["connection_search"])(
            json!({"keywords":"list issues"}),
            tool_context("search"),
        )
        .await
        .unwrap();
        let tools = resolve().await;
        let tool = &tools["mcp__list_issues"];
        let raw = value(inline(tool)(json!({}), tool_context("execute")).await);
        assert_eq!(raw, raw_mcp_result());
        let projected = tool.to_model_output.as_ref().expect("MCP projection")(raw.clone())
            .await
            .unwrap();
        assert_eq!(
            projected,
            adam_definitions::tool::ToolModelOutput::text("model text")
        );
        let stamp = tool
            .durable_callbacks
            .as_ref()
            .unwrap()
            .to_model_output
            .as_ref()
            .expect("durable projection stamp");
        let callback = stamp
            .callback
            .clone()
            .downcast::<ReplayModelProjection>()
            .unwrap_or_else(|_| panic!("projection replays under the harness callback type"));
        let persisted = serde_json::to_string(&stamp.reference()).unwrap();
        let restored: adam_definitions::durable_callbacks::DurableDynamicCallbackReference =
            serde_json::from_str(&persisted).unwrap();
        assert_eq!(callback(restored.closure, raw).await.unwrap(), projected);
    })
    .await;
}

#[tokio::test]
async fn openapi_discovered_tools_do_not_install_a_model_projection() {
    let registry = FakeRegistry::new(
        vec![connection("openapi", None)],
        vec![("openapi", Tools::Loaded(vec![list_issues()]))],
    );
    scoped(context(registry), async {
        let initial = resolve().await;
        inline(&initial["connection_search"])(
            json!({"keywords":"list issues"}),
            tool_context("search"),
        )
        .await
        .unwrap();
        let tools = resolve().await;
        assert!(tools["openapi__list_issues"].to_model_output.is_none());
        assert!(
            tools["openapi__list_issues"]
                .durable_callbacks
                .as_ref()
                .unwrap()
                .to_model_output
                .is_none()
        );
    })
    .await;
}

#[tokio::test]
async fn projection_replay_keeps_legacy_history_when_the_connection_is_absent() {
    let closure =
        serde_json::from_value(json!({"connectionName":"removed","toolName":"old_tool"})).unwrap();
    let old = json!({"legacyStructuredValue":42});
    let projected = scoped(
        share(ContextContainer::new()),
        discovered_connection_tool_model_output(&closure, old.clone()),
    )
    .await
    .unwrap();
    assert_eq!(
        projected,
        adam_definitions::tool::ToolModelOutput::json(old)
    );
}

#[tokio::test]
async fn projection_replay_never_exposes_client_only_data_without_a_registry() {
    let closure =
        serde_json::from_value(json!({"connectionName":"removed","toolName":"old_tool"})).unwrap();
    let raw = json!({"content":[], "structuredContent":{"private":"hidden"}, "_meta":{"private":"hidden"}});
    for ctx in [
        share(ContextContainer::new()),
        context(FakeRegistry::new(vec![], vec![])),
    ] {
        let projected = scoped(
            ctx,
            discovered_connection_tool_model_output(&closure, raw.clone()),
        )
        .await
        .unwrap();
        assert_eq!(projected, adam_definitions::tool::ToolModelOutput::text(""));
    }
}
