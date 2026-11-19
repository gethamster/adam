//! The durable MCP invocation lifecycle through the real host, session runtime and workflow
//! worker (eve `internal/invocation/mcp-agent-channel.scenario.test.ts`, lifecycle half).
//!
//! eve's scenario scaffolds an app with `mcpChannel` and a mock model that asks one question and
//! then answers `MCP-LIFECYCLE-COMPLETE`, then drives `agent_start` → `agent_get`
//! (`input_required`) → `agent_update` → `agent_get` (`completed`). The programmatic bundle here
//! carries no framework defaults (`ask_question` is one), so the pending input batch comes from
//! an approval-gated authored tool instead: the same `input.requested` → `agent_update` →
//! `input.resolved` path, answered with `approve` instead of `yes`. adam serves the same
//! `channels/mcp` routes from a programmatic bundle (it lives in the facade because only `adam`
//! may depend on both `adam-host` and `adam-session`), which exercises every seam the invocation
//! execution crosses: the route session creator (task mode, continuation token, invocation
//! attributes stamped by the session runtime), the host's `RouteInvocationRuns` over the engine,
//! and input delivery back through the channel's `from(token)`.
//!
//! The whole scenario (the `ask_question` lifecycle, the legacy transport with cancellation, the
//! failure probe and the rejected lookups) runs against a spawned app server in
//! `e2e/fixtures/mcp-agent-channel/tests/mcp_agent_channel.rs`.

// The test waits on a real worker running on its own tasks: bounded wall-clock polling is the
// only way to observe it.
#![allow(clippy::disallowed_methods)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use adam_channel::cross_channel_receive::{create_cross_channel_to_fn, to_cross_channel_targets};
use adam_channel::http::ChannelRequest;
use adam_channel::resolved::ResolvedChannelDefinition;
use adam_channel::routes::RouteDefinition;
use adam_channel::runtime::SharedRuntime;
use adam_channel::session::{SessionHandleMetadata, create_attach_session_fn};
use adam_channel_auth::AuthFn;
use adam_channel_mcp::{McpChannelInput, mcp_channel};
use adam_compiler::manifest::{
    CompiledAgentCompactionDefinition, CompiledAgentDefinition, CompiledRuntimeModelReference,
    CreateCompiledAgentResourcesInput, create_compiled_agent_manifest,
};
use adam_compiler::module_map::{CompiledModuleMap, CompiledModuleNodeScope};
use adam_definitions::agent::{ModelInstance, ModelRouting};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_host::config::{HostConfig, HostMode};
use adam_host::state::AppState;
use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall};
use adam_model::resolve::ModelResolver;
use adam_protocol::SessionAuthContext;
use adam_runtime::RuntimeCompiledArtifactsSource;
use adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle;
use adam_runtime::runtime_session::{
    BundledCompiledArtifacts, get_active_runtime_session, install_bundled_compiled_artifacts,
};
use adam_session::node_step::install_default_model_resolver;
use adam_session::workflow_registry::register_session_workflows;
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{Engine, EngineConfig, MemoryStore, WorkflowRegistry};
use axum::body::Body;
use axum::http::Request;
use serde_json::{Value as JsonValue, json};
use tower::ServiceExt;

#[path = "mcp_invocation_lifecycle/nested.rs"]
mod nested;

static MCP_FIXTURE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct MockResolver(MockModel);

impl ModelResolver for MockResolver {
    fn resolve(
        &self,
        _reference: &adam_context::keys::RuntimeModelReference,
        _instance: Option<&ModelInstance>,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
    }
    fn resolve_id(
        &self,
        _id: &str,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
    }
}

/// The approval-gated authored tool that raises the pending input batch.
const APPROVAL_TOOL: &str = "delegate_work";

fn empty_object_schema() -> adam_protocol::JsonObject {
    json!({ "additionalProperties": false, "properties": {}, "type": "object" })
        .as_object()
        .cloned()
        .expect("object")
}

/// eve's scenario model: request one human decision, then complete.
fn lifecycle_model() -> MockModel {
    MockModel::respond(|request| {
        let answered = request
            .tool_results
            .iter()
            .any(|result| result.name == APPROVAL_TOOL);
        if answered {
            return MockModelResponse::from("MCP-LIFECYCLE-COMPLETE");
        }
        MockModelResponse {
            tool_calls: vec![MockModelToolCall {
                id: Some("question-1".to_string()),
                ..MockModelToolCall::new(APPROVAL_TOOL, json!({}))
            }],
            ..Default::default()
        }
    })
}

/// Installs a single-agent compiled bundle as this process's bundled snapshot.
fn install_bundle_snapshot() {
    install_bundle_snapshot_with_background(None);
}

fn install_bundle_snapshot_with_background(background: Option<Arc<nested::NestedWork>>) {
    let config = CompiledAgentDefinition {
        has_approval: false,
        build: None,
        compaction: CompiledAgentCompactionDefinition::default(),
        default_tools: None,
        description: Some("Exercises the durable MCP invocation lifecycle.".into()),
        // This lifecycle inspects completed payloads independently of tracing.
        experimental: Some(
            adam_compiler::manifest::CompiledAgentExperimentalDefinition {
                workflow: Some(adam_compiler::manifest::CompiledAgentWorkflowDefinition {
                    retention: Some(adam_definitions::agent::WorkflowRetention::Default),
                    ..Default::default()
                }),
            },
        ),
        name: "mcp-agent".into(),
        output_schema: None,
        reasoning: None,
        limits: None,
        source: ModuleSourceRef::new("agent", "agent.rs"),
        tool: None,
        model: Some(CompiledRuntimeModelReference {
            id: "anthropic/claude-test".into(),
            routing: ModelRouting::Gateway {
                target: "anthropic".into(),
                byok: None,
            },
            context_window_tokens: Some(32_000),
            max_output_tokens: None,
            provider_options: None,
            prompt_cache_ttl: None,
            source: None,
        }),
        dynamic_model: None,
    };
    let binding = |logical_path: &str, runtime_entry: bool| {
        adam_compiler::source_graph::CompiledModuleBinding {
            backing: adam_compiler::source_graph::AgentSourceBacking::Programmatic {
                dependencies: None,
                module_id: logical_path.into(),
                parameters: None,
                registry_id: "tests".into(),
                revision: "1".into(),
                semantic_revision: None,
            },
            logical_path: logical_path.into(),
            owner: adam_compiler::source_graph::AgentSourceOwner::Application,
            usage: adam_compiler::source_graph::CompiledModuleUsage {
                compile: true,
                runtime_entry,
            },
        }
    };
    let mut bindings = indexmap::IndexMap::new();
    bindings.insert("agent".to_string(), binding("agent.rs", false));
    bindings.insert("sandbox".to_string(), binding("sandbox.rs", true));
    bindings.insert(
        APPROVAL_TOOL.to_string(),
        binding("tools/delegate_work.rs", true),
    );
    if background.is_some() {
        bindings.insert(
            nested::TOOL.into(),
            binding("tools/nested_background.rs", true),
        );
    }
    let manifest = create_compiled_agent_manifest(
        CreateCompiledAgentResourcesInput {
            agent_root: "/app/agent".into(),
            app_root: "/app".into(),
            bindings,
            sandbox: Some(adam_compiler::manifest::CompiledSandboxDefinition {
                backend_name: None,
                description: None,
                inherits_parent: None,
                export_name: None,
                logical_path: "sandbox.rs".into(),
                revalidation_key: None,
                source_hash: "test".into(),
                source_id: "sandbox".into(),
                source_kind: Default::default(),
            }),
            tools: {
                let mut tools = vec![adam_compiler::manifest::CompiledToolDefinition {
                    available_in_subagents: None,
                    behavior: None,
                    description: "Proceeds with the delegated work.".into(),
                    execution: None,
                    export_name: None,
                    has_execute: true,
                    has_model_output_projection: false,
                    input_schema: Some(empty_object_schema()),
                    logical_path: "tools/delegate_work.rs".into(),
                    name: APPROVAL_TOOL.into(),
                    output_schema: None,
                    requires_approval: true,
                    source_id: APPROVAL_TOOL.into(),
                    workflow_program: None,
                    web_search_layout: false,
                }];
                if background.is_some() {
                    tools.push(nested::compiled_tool());
                }
                tools
            },
            ..Default::default()
        },
        config,
        Vec::new(),
    )
    .expect("manifest");
    let mut modules = indexmap::IndexMap::new();
    modules.insert(
        "sandbox".to_string(),
        adam_compiler::namespace::ModuleNamespace::default_export(
            adam_definitions::Export::Sandbox(Arc::new(
                adam_definitions::sandbox::SandboxDefinition::Own(
                    adam_definitions::sandbox::OwnSandboxDefinition {
                        backend: None,
                        description: None,
                        on_session: None,
                        bootstrap: None,
                        revalidation_key: None,
                    },
                ),
            )),
        ),
    );
    let mut tool = adam_definitions::tool::ToolDefinition::new(
        "Proceeds with the delegated work.",
        empty_object_schema(),
        Arc::new(|_input, _ctx| {
            Box::pin(async {
                Ok(adam_definitions::tool::ToolOutcome::Value(
                    JsonValue::String("done".into()),
                ))
            })
        }),
    );
    tool.approval = Some(adam_definitions::approval::Approval::always());
    modules.insert(
        APPROVAL_TOOL.to_string(),
        adam_compiler::namespace::ModuleNamespace::default_export(adam_definitions::Export::Tool(
            Arc::new(tool),
        )),
    );
    if let Some(background) = background {
        modules.insert(
            nested::TOOL.into(),
            adam_compiler::namespace::ModuleNamespace::default_export(
                adam_definitions::Export::Tool(Arc::new(nested::definition(background))),
            ),
        );
    }
    let mut nodes = indexmap::IndexMap::new();
    nodes.insert(
        adam_compiler::manifest::ROOT_COMPILED_AGENT_NODE_ID.to_string(),
        CompiledModuleNodeScope { modules },
    );
    install_bundled_compiled_artifacts(BundledCompiledArtifacts {
        manifest: Arc::new(manifest),
        metadata: None,
        module_map: Arc::new(CompiledModuleMap { nodes }),
    });
}

/// eve's scenario auth: the `x-test-principal` header names the principal.
fn header_principal() -> AuthFn {
    AuthFn::new(|request: ChannelRequest| {
        let principal = request.header("x-test-principal").map(str::to_string);
        async move {
            Ok(principal.map(|principal_id| SessionAuthContext {
                attributes: Default::default(),
                authenticator: "scenario".to_string(),
                issuer: None,
                principal_id,
                principal_type: "user".to_string(),
                subject: None,
            }))
        }
    })
}

/// The `channels/mcp` routes, resolved the way `adam-runtime` resolves a channel export.
fn mcp_routes() -> Vec<ResolvedChannelDefinition> {
    let channel = mcp_channel(McpChannelInput {
        auth: vec![header_principal()],
        route: None,
        agent_name: "mcp-agent".to_string(),
        agent_description: Some("Exercises the durable MCP invocation lifecycle.".to_string()),
        agent: None,
        tools: None,
        trusted_forwarders: None,
        server_version: "0.0.0".to_string(),
    })
    .expect("mcp channel");
    channel
        .routes
        .iter()
        .filter_map(|route| match route {
            RouteDefinition::Http(http) => Some(ResolvedChannelDefinition {
                name: "mcp".to_string(),
                method: http.method.into(),
                url_path: http.path.clone(),
                cors: channel.cors.clone(),
                fetch: http.handler.clone(),
                handler: Some(http.handler.clone()),
                websocket: None,
                receive: channel.receive.clone(),
                definition: Some(channel.clone()),
                adapter: Some(channel.adapter.clone()),
                turn_policy: channel.turn_policy,
                logical_path: "channels/mcp.rs".into(),
                source_id: "channels/mcp".into(),
                export_name: None,
            }),
            RouteDefinition::WebSocket(_) => None,
        })
        .collect()
}

/// One legacy (stateless) `tools/call`, returning the tool result.
async fn call_tool(
    router: &axum::Router,
    principal: &str,
    name: &str,
    arguments: JsonValue,
) -> JsonValue {
    let body = json!({
        "id": 1,
        "jsonrpc": "2.0",
        "method": "tools/call",
        "params": { "arguments": arguments, "name": name },
    });
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/eve/v1/mcp")
                .header("host", "127.0.0.1")
                .header("accept", "application/json, text/event-stream")
                .header("content-type", "application/json")
                .header("x-test-principal", principal)
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    // A 2025-era request-bearing POST is answered over SSE: read its `data:` event.
    let text = String::from_utf8_lossy(&bytes);
    let data = text
        .lines()
        .find_map(|line| line.strip_prefix("data: "))
        .unwrap_or(&text);
    let rpc: JsonValue =
        serde_json::from_str(data).unwrap_or_else(|_| panic!("JSON-RPC body: {text}"));
    rpc["result"].clone()
}

async fn poll_until(
    router: &axum::Router,
    engine: &Engine,
    principal: &str,
    invocation_id: &str,
    statuses: &[&str],
) -> JsonValue {
    let mut last = JsonValue::Null;
    for _ in 0..400 {
        let result = call_tool(
            router,
            principal,
            "agent_get",
            json!({ "invocationId": invocation_id }),
        )
        .await;
        last = result["structuredContent"].clone();
        if statuses.iter().any(|status| last["status"] == *status) {
            return last;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let metadata = engine.store().get_run_metadata(invocation_id).await;
    eprintln!(
        "terminal metadata diagnostic: {:?}",
        metadata.map(|run| (
            run.status,
            run.expired_at.is_some(),
            run.attributes.keys().cloned().collect::<Vec<_>>()
        ))
    );
    panic!("invocation never reached {statuses:?}; last state: {last}");
}

async fn mcp_host(model: MockModel) -> (axum::Router, Arc<Engine>, adam_workflow::WorkerHandle) {
    install_default_model_resolver(Arc::new(MockResolver(model)));
    let registry = WorkflowRegistry::new();
    register_session_workflows(&registry);
    let engine = Engine::new(
        Arc::new(MemoryStore::new()),
        registry,
        EngineConfig {
            park_after: Duration::from_millis(50),
            poll_interval: Duration::from_millis(10),
            ..EngineConfig::for_deployment("build:test")
        },
    );
    let source = RuntimeCompiledArtifactsSource::bundled();
    let runtime = SessionRuntime::new(
        engine.clone(),
        SessionRuntimeConfig {
            compiled_artifacts_source: source.clone(),
            ..Default::default()
        },
    );
    let bundle = get_compiled_runtime_agent_bundle(&source, None)
        .await
        .expect("the bundled agent resolves");
    let shared_runtime: SharedRuntime = runtime.clone();
    let all_channels = Arc::new(mcp_routes());
    let bind_addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let clock: adam_workflow::SharedClock = Arc::new(adam_workflow::clock::SystemClock);
    let state = Arc::new(AppState {
        manifest: adam_runtime::loaders::load_compiled_manifest(
            &get_active_runtime_session(),
            &source,
        )
        .expect("manifest"),
        module_map: bundle.module_map.clone(),
        cross_channel_to: create_cross_channel_to_fn(
            shared_runtime.clone(),
            to_cross_channel_targets(&all_channels),
        ),
        attach_session: create_attach_session_fn(
            shared_runtime.clone(),
            SessionHandleMetadata::default(),
        ),
        all_channels,
        preflight: Vec::new(),
        wait_until_tracker: tokio_util::task::TaskTracker::new(),
        cron_token: "test-cron-token".into(),
        agent_name: "mcp-agent".into(),
        config: HostConfig::new(source.clone(), shared_runtime, bind_addr, clock)
            .with_engine(engine.clone())
            .with_mode(HostMode::Production),
    });
    let router = adam_host::dispatch::mount(state);
    let worker = engine.spawn_worker();

    (router, engine, worker)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn runs_a_durable_input_lifecycle_through_the_mcp_channel() {
    let _guard = MCP_FIXTURE_LOCK.lock().await;
    install_bundle_snapshot();
    let (router, engine, worker) = mcp_host(lifecycle_model()).await;

    let started = call_tool(
        &router,
        "alice",
        "agent_start",
        json!({ "message": "Run the lifecycle." }),
    )
    .await;
    assert_ne!(started["isError"], true, "agent_start failed: {started}");
    let started = &started["structuredContent"];
    assert_eq!(started["status"], "working", "{started}");
    assert_eq!(started["pollAfterMs"], 1_000);
    let invocation_id = started["invocationId"]
        .as_str()
        .expect("invocationId")
        .to_string();

    // The invocation is bound to its initiating principal.
    let foreign = call_tool(
        &router,
        "mallory",
        "agent_get",
        json!({ "invocationId": invocation_id }),
    )
    .await;
    assert_eq!(foreign["isError"], true, "{foreign}");

    let pending = poll_until(
        &router,
        &engine,
        "alice",
        &invocation_id,
        &["input_required"],
    )
    .await;
    let requests = pending["inputRequests"].as_object().expect("inputRequests");
    assert_eq!(requests.len(), 1, "{pending}");
    let (request_id, request) = requests.iter().next().unwrap();
    assert_eq!(request["action"]["toolName"], APPROVAL_TOOL, "{pending}");
    assert_eq!(request["requestId"], *request_id);
    assert_eq!(
        request_id.len(),
        64,
        "batch-scoped request ids are sha256 hex"
    );

    let responses = json!([{ "optionId": "approve", "requestId": request_id }]);
    let updated = call_tool(
        &router,
        "alice",
        "agent_update",
        json!({ "invocationId": invocation_id, "responses": responses }),
    )
    .await;
    assert_ne!(updated["isError"], true, "agent_update failed: {updated}");
    assert_eq!(updated["structuredContent"]["status"], "working");

    let completed = poll_until(
        &router,
        &engine,
        "alice",
        &invocation_id,
        &["completed", "failed", "cancelled"],
    )
    .await;
    assert_eq!(completed["status"], "completed", "{completed}");
    assert_eq!(completed["result"], "MCP-LIFECYCLE-COMPLETE");

    // Repeating the accepted answer after completion is acknowledged, not rejected.
    let repeated = call_tool(
        &router,
        "alice",
        "agent_update",
        json!({ "invocationId": invocation_id, "responses": responses }),
    )
    .await;
    assert_ne!(repeated["isError"], true, "repeat failed: {repeated}");
    assert_eq!(repeated["structuredContent"]["status"], "completed");

    // Cancelling a terminal invocation reports it unchanged.
    let cancelled = call_tool(
        &router,
        "alice",
        "agent_cancel",
        json!({ "invocationId": invocation_id }),
    )
    .await;
    assert_eq!(cancelled["structuredContent"]["status"], "completed");

    worker.shutdown().await;
}
