//! End-to-end local subagent HITL proxy (`subagents/hitl-proxy.integration.test.ts`).
//!
//! One real child session on a `MemoryStore` with a `MockModel`: the parent dispatches a local
//! subagent, the child parks on a tool approval, the child's `input.requested` batch is forwarded
//! to the parent by the subagent adapter and re-emitted verbatim on the *parent's* stream, the
//! human's answer is routed back down without opening a parent turn, and the child's terminal
//! answer arrives on the parent's hook as a `subagent-result`.

#![allow(clippy::result_large_err)]

use std::sync::{Arc, Mutex};

use adam_channel::adapter::ChannelAdapter;
use adam_compiler::manifest::{
    CompiledAgentCompactionDefinition, CompiledAgentDefinition, CompiledRuntimeModelReference,
    CompiledToolDefinition, CreateCompiledAgentResourcesInput, create_compiled_agent_manifest,
};
use adam_compiler::module_map::{CompiledModuleMap, CompiledModuleNodeScope};
use adam_definitions::agent::{ModelInstance, ModelRouting};
use adam_definitions::approval::Approval;
use adam_definitions::source_ref::ModuleSourceRef;
use adam_definitions::tool::{ToolDefinition, ToolOutcome};
use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall};
use adam_model::resolve::ModelResolver;
use adam_protocol::{
    DeliverHookPayload, DeliverPayload, HookPayload, InputResponse, JsonObject, JsonValue, RunMode,
    StreamEvent, UserContent,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_session::BundledCompiledArtifacts;
use adam_session::child_session_runtime::RoutedDelivery;
use adam_session::durable_session_store::{DurableSessionState, create_durable_session_state};
use adam_session::node_step::install_default_model_resolver;
use adam_session::workflow_registry::register_session_workflows;
use adam_subagents::adapter::framework_adapters;
use adam_subagents::child_runtime::SubagentTierConfig;
use adam_subagents::invocation::SubagentParentContext;
use adam_subagents::runtime::install_subagent_runtime;
use adam_subagents::start_local::{StartLocalSubagent, start_local_subagent};
use adam_subagents::tool::{BuildSubagentRunInput, SubagentInputSource};
use adam_workflow::{
    Engine, EngineConfig, HookOptions, JsonValue as WorkflowJson, MemoryStore, RunReadableOptions,
    WorkflowCtx, WorkflowError, WorkflowRegistry,
};
use futures::StreamExt;

const PARENT_HOOK_TOKEN: &str = "parent:conversation-1";
const PARENT_COLLECTOR_WORKFLOW: &str = "workflow//tests//parentCollector";
const APPROVAL_TOOL: &str = "send_email";

/// Every payload the parent's hook received, in delivery order.
static PARENT_PAYLOADS: Mutex<Vec<JsonValue>> = Mutex::new(Vec::new());
/// Serializes the tests that share [`PARENT_PAYLOADS`].
static PARENT_PAYLOADS_ORDER: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn parent_payloads() -> Vec<JsonValue> {
    PARENT_PAYLOADS.lock().expect("not poisoned").clone()
}

fn host_grant(
    session: &adam_harness::types::HarnessSession,
    parent: &SubagentParentContext,
    action: &adam_protocol::RuntimeAgentDispatchRequest,
) -> adam_protocol::LocalInvocationAllowance {
    use sha2::{Digest, Sha256};
    let (call_id, node_id, _, _) = adam_subagents::tool::read_dispatch_action(action);
    let operation_id = adam_harness::handles::operation_id::derive_agent_operation_id(
        call_id,
        &session.session_id,
        parent
            .lineage
            .as_ref()
            .map(|lineage| lineage.turn.id.as_str())
            .unwrap_or_default(),
    );
    adam_protocol::LocalInvocationAllowance {
        identity: adam_protocol::LocalInvocationIdentity {
            parent_session_id: session.session_id.clone(),
            child_session_id: format!("wrun_local_{operation_id}"),
            operation_id,
            owner_id: session.session_id.clone(),
            node_id: node_id.to_owned(),
            request_fingerprint: hex::encode(Sha256::digest(serde_json::to_vec(action).unwrap())),
            call_id: call_id.to_owned(),
        },
        generation: 1,
        limits: adam_harness::local_allowance::unreserved_quota(session)
            .unwrap()
            .limits(),
    }
}

// ---------------------------------------------------------------------------------------------
// Bundle
// ---------------------------------------------------------------------------------------------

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

fn model_reference() -> CompiledRuntimeModelReference {
    CompiledRuntimeModelReference {
        id: "anthropic/claude-test".into(),
        routing: ModelRouting::Gateway {
            target: "anthropic".into(),
            byok: None,
        },
        context_window_tokens: Some(200_000),
        max_output_tokens: None,
        provider_options: None,
        prompt_cache_ttl: None,
        source: None,
    }
}

fn empty_object_schema() -> JsonObject {
    serde_json::json!({"additionalProperties": false, "properties": {}, "type": "object"})
        .as_object()
        .cloned()
        .expect("object")
}

/// A single-agent bundle whose only tool always requires approval.
fn install_bundle() {
    let config = CompiledAgentDefinition {
        build: None,
        compaction: CompiledAgentCompactionDefinition::default(),
        default_tools: Some(false),
        description: Some("writes drafts".into()),
        experimental: None,
        name: "test-agent".into(),
        output_schema: None,
        reasoning: None,
        limits: None,
        source: ModuleSourceRef::new("agent", "agent.rs"),
        tool: None,
        model: Some(model_reference()),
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
        binding("tools/send_email.rs", true),
    );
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
            tools: vec![CompiledToolDefinition {
                available_in_subagents: None,
                behavior: None,
                description: "Sends an email.".into(),
                execution: None,
                export_name: None,
                has_execute: true,
                has_model_output_projection: false,
                input_schema: Some(empty_object_schema()),
                logical_path: "tools/send_email.rs".into(),
                name: APPROVAL_TOOL.into(),
                output_schema: None,
                requires_approval: true,
                source_id: APPROVAL_TOOL.into(),
                workflow_program: None,
                web_search_layout: false,
            }],
            ..Default::default()
        },
        config,
        Vec::new(),
    )
    .expect("manifest");

    let mut tool = ToolDefinition::new(
        "Sends an email.",
        empty_object_schema(),
        Arc::new(|_input, _ctx| {
            Box::pin(async { Ok(ToolOutcome::Value(JsonValue::String("sent".into()))) })
        }),
    );
    tool.approval = Some(Approval::always());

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
    modules.insert(
        APPROVAL_TOOL.to_string(),
        adam_compiler::namespace::ModuleNamespace::default_export(adam_definitions::Export::Tool(
            Arc::new(tool),
        )),
    );
    let mut nodes = indexmap::IndexMap::new();
    nodes.insert(
        adam_compiler::manifest::ROOT_COMPILED_AGENT_NODE_ID.to_string(),
        CompiledModuleNodeScope { modules },
    );
    adam_runtime::runtime_session::install_bundled_compiled_artifacts(BundledCompiledArtifacts {
        manifest: Arc::new(manifest),
        metadata: None,
        module_map: Arc::new(CompiledModuleMap { nodes }),
    });
}

// ---------------------------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------------------------

/// A stand-in for the delegating parent: it owns [`PARENT_HOOK_TOKEN`] and records every payload
/// the child's adapter and the child's session tier resume it with.
async fn parent_collector(
    ctx: WorkflowCtx,
    _input: WorkflowJson,
) -> Result<WorkflowJson, WorkflowError> {
    let hook = ctx.create_hook(HookOptions {
        token: Some(PARENT_HOOK_TOKEN.to_string()),
        ..Default::default()
    });
    loop {
        let payload = hook.next().await?;
        PARENT_PAYLOADS
            .lock()
            .expect("not poisoned")
            .push(payload.clone());
        if payload.get("kind").and_then(JsonValue::as_str) == Some("runtime-action-result") {
            hook.dispose();
            return Ok(JsonValue::Null);
        }
    }
}

struct Harness {
    engine: Arc<Engine>,
}

fn harness(model: MockModel) -> Harness {
    install_default_model_resolver(Arc::new(MockResolver(model)));
    let registry = WorkflowRegistry::new();
    register_session_workflows(&registry);
    registry.register_fn(PARENT_COLLECTOR_WORKFLOW, |ctx, input| {
        Box::pin(parent_collector(ctx, input))
    });
    let engine = Engine::new(
        Arc::new(MemoryStore::new()),
        registry,
        EngineConfig {
            park_after: std::time::Duration::from_millis(50),
            poll_interval: std::time::Duration::from_millis(10),
            ..EngineConfig::for_deployment("build:test")
        },
    );
    install_subagent_runtime(
        SubagentTierConfig::new(engine.clone(), RuntimeCompiledArtifactsSource::bundled())
            .with_callback_base_url("https://parent.example"),
    );
    Harness { engine }
}

/// The parent's own durable session snapshot, as the proxy step sees it.
fn parent_session_state() -> DurableSessionState {
    create_durable_session_state(&adam_harness::types::HarnessSession {
        continuation_token: PARENT_HOOK_TOKEN.into(),
        session_id: "parent-session".into(),
        ..Default::default()
    })
}

fn parent_context(session_id: &str) -> JsonObject {
    serde_json::json!({
        "eve.bundle": { "nodeId": adam_runtime::graph::ROOT_RUNTIME_AGENT_NODE_ID, "source": {"kind": "bundled"} },
        "eve.sessionId": session_id,
        "eve.auth": null,
        "eve.continuationToken": PARENT_HOOK_TOKEN,
        "eve.mode": "conversation",
        "eve.channel": { "kind": "http" },
    })
    .as_object()
    .cloned()
    .expect("object")
}

async fn events(engine: &Arc<Engine>, run_id: &str) -> Vec<StreamEvent> {
    let name = adam_workflow::stream_name(None);
    let tail = engine
        .store()
        .stream_info(run_id, &name)
        .await
        .expect("stream info")
        .tail_index;
    if tail < 0 {
        return Vec::new();
    }
    let mut stream = adam_session::ndjson_stream::parse_ndjson_event_stream(
        engine.readable(run_id, RunReadableOptions::default()),
    );
    let mut events = Vec::new();
    while events.len() as i64 <= tail {
        match stream.next().await {
            Some(Ok(event)) => events.push(event),
            _ => break,
        }
    }
    events
}

fn event_types(events: &[StreamEvent]) -> Vec<&'static str> {
    events.iter().map(StreamEvent::event_type).collect()
}

// ---------------------------------------------------------------------------------------------
// The test
// ---------------------------------------------------------------------------------------------

/// A real local child dispatched with an explicit host grant and parked on its approval.
struct ParkedChild {
    harness: Harness,
    model: MockModel,
    parent_run_id: String,
    child_session_id: String,
    child_continuation_token: String,
    grant: adam_protocol::LocalInvocationAllowance,
}

async fn start_child_parked_on_approval() -> ParkedChild {
    // The child calls the approval-gated tool once, then answers.
    let model = MockModel::respond(|request| {
        if request.tool_results.is_empty() {
            MockModelResponse {
                tool_calls: vec![MockModelToolCall::new(APPROVAL_TOOL, serde_json::json!({}))],
                ..Default::default()
            }
        } else {
            MockModelResponse::from("the email is sent")
        }
    });
    let harness = harness(model.clone());

    // The parent claims its hook before the child can forward anything to it.
    let parent = harness
        .engine
        .start(
            PARENT_COLLECTOR_WORKFLOW,
            JsonValue::Null,
            Default::default(),
        )
        .await
        .expect("parent run");
    let parent_run_id = parent.run_id().to_string();
    harness
        .engine
        .drive(&parent_run_id)
        .await
        .expect("drive parent");

    // --- dispatch: the parent starts a local subagent -----------------------------------------
    let action = adam_protocol::RuntimeAgentDispatchRequest::SubagentCall {
        call_id: "call-1".into(),
        description: "writes drafts".into(),
        input: serde_json::json!({"message": "draft the note"})
            .as_object()
            .cloned()
            .expect("object"),
        name: "writer".into(),
        node_id: adam_runtime::graph::ROOT_RUNTIME_AGENT_NODE_ID.into(),
        subagent_name: "writer".into(),
    };
    let parent_harness_session = adam_harness::types::HarnessSession {
        continuation_token: PARENT_HOOK_TOKEN.into(),
        session_id: "parent-session".into(),
        ..Default::default()
    };
    let parent_lineage = SubagentParentContext {
        conversation_id: None,
        lineage: Some(adam_protocol::SessionParent {
            call_id: "call-1".into(),
            root_session_id: "parent-session".into(),
            session_id: "parent-session".into(),
            turn: adam_protocol::SessionTurn {
                id: "turn-1".into(),
                sequence: 0,
            },
        }),
        continuation_token: Some(PARENT_HOOK_TOKEN.into()),
        trace_context: None,
        origin_audience: None,
    };
    let source = SubagentInputSource::Local {
        description: "writes drafts".into(),
        output_schema: None,
    };
    let subagent_adapter = framework_adapters()
        .into_iter()
        .find(|adapter| adapter.kind == "subagent")
        .expect("the subagent adapter is a framework adapter");
    let tier = SubagentTierConfig::new(
        harness.engine.clone(),
        RuntimeCompiledArtifactsSource::bundled(),
    );
    let grant = host_grant(&parent_harness_session, &parent_lineage, &action);
    let outcome = start_local_subagent(StartLocalSubagent {
        action: &action,
        build: BuildSubagentRunInput {
            action: &action,
            auth: None,
            capabilities: Some(adam_protocol::SessionCapabilities {
                request_input: Some(true),
            }),
            channel_metadata: None,
            inherited_conversation: None,
            allowance: grant.clone(),
            initiator_auth: None,
            graph: None,
            sandbox_session_id: None,
            self_agent: false,
            parent: &parent_lineage,
            activity_observer: None,
            session: &parent_harness_session,
            source: &source,
            task_id: None,
            adapter: subagent_adapter,
        },
        current_session: parent_harness_session.clone(),
        dynamic_subagent_agent_config: None,
        runtimes: &tier,
        source: &source,
    })
    .await;

    let (child_session_id, child_continuation_token) = match &outcome {
        adam_subagents::handle_dispatch::DispatchOutcome::Called { address, .. } => (
            address.session_id().to_string(),
            address
                .continuation_token()
                .expect("a local child is addressed by its continuation token")
                .to_string(),
        ),
        other => panic!("the local subagent did not start: {other:?}"),
    };

    // --- the child parks on the approval ------------------------------------------------------
    harness
        .engine
        .drive(&child_session_id)
        .await
        .expect("drive child");
    harness.engine.drive(&parent_run_id).await.ok();

    ParkedChild {
        harness,
        model,
        parent_run_id,
        child_session_id,
        child_continuation_token,
        grant,
    }
}

#[tokio::test]
async fn a_local_child_parks_on_an_approval_proxied_to_its_parent_and_settles_after_the_answer() {
    let _order = PARENT_PAYLOADS_ORDER.lock().await;
    install_bundle();
    PARENT_PAYLOADS.lock().expect("not poisoned").clear();
    let ParkedChild {
        harness,
        parent_run_id,
        child_session_id,
        child_continuation_token,
        ..
    } = start_child_parked_on_approval().await;

    let child_events = events(&harness.engine, &child_session_id).await;
    assert!(
        event_types(&child_events).contains(&"input.requested"),
        "the child never parked on the approval: {:?} (run: {:?})",
        event_types(&child_events),
        harness.engine.get_run(&child_session_id).get().await
    );

    // The subagent adapter forwarded the batch to the parent's hook, verbatim.
    let forwarded = parent_payloads()
        .into_iter()
        .find(|payload| {
            payload.get("kind").and_then(JsonValue::as_str) == Some("subagent-input-request")
        })
        .expect("the child's HITL batch never reached the parent");
    assert_eq!(forwarded["callId"], serde_json::json!("call-1"));
    assert_eq!(forwarded["subagentName"], serde_json::json!("writer"));
    assert_eq!(
        forwarded["childContinuationToken"],
        serde_json::json!(child_continuation_token)
    );
    assert_eq!(
        forwarded["childSessionId"],
        serde_json::json!(child_session_id)
    );
    assert_eq!(
        forwarded["event"]["requests"][0]["kind"],
        serde_json::json!("tool-approval")
    );
    let request_id = forwarded["event"]["requests"][0]["requestId"]
        .as_str()
        .expect("request id")
        .to_string();

    // --- the parent re-emits it on its own stream ---------------------------------------------
    let children = adam_session::child_session_runtime::default_child_session_runtime()
        .expect("the subagent runtime is installed process-wide");
    let payload: adam_protocol::SubagentInputRequestHookPayload =
        serde_json::from_value(forwarded.clone()).expect("proxy payload");
    let parent_state = parent_session_state();
    let parent_ctx = parent_context(&parent_run_id);
    let transition = children
        .proxy_subagent_input_request(&parent_ctx, &parent_state, &payload, None)
        .await
        .expect("proxy the child's batch onto the parent stream");
    let parent_state = transition
        .session_state
        .clone()
        .expect("the proxy step records its routes");

    let parent_events = events(&harness.engine, &parent_run_id).await;
    assert!(
        event_types(&parent_events).contains(&"input.requested"),
        "the parent stream never showed the proxied batch: {:?}",
        event_types(&parent_events)
    );
    let proxied = parent_events
        .iter()
        .find(|event| event.event_type() == "input.requested")
        .expect("input.requested");
    assert_eq!(
        serde_json::to_value(proxied).expect("event")["data"]["requests"][0]["requestId"],
        serde_json::json!(request_id),
        "the parent must re-emit the child's batch verbatim"
    );
    assert!(
        adam_subagents::runtime::session_proxy_routes(&parent_state).contains_key(&request_id),
        "the parent recorded no route for the proxied request"
    );

    // --- the human answers; the parent routes it down without opening a turn -------------------
    let routed = children
        .route_deliver_to_children(
            &parent_ctx,
            &parent_state,
            DeliverHookPayload {
                payloads: vec![DeliverPayload {
                    input_responses: Some(vec![InputResponse {
                        option_id: Some("approve".into()),
                        request_id: request_id.clone(),
                        text: None,
                    }]),
                    ..Default::default()
                }],
                ..Default::default()
            },
        )
        .await
        .expect("route the answer to the child");
    match &routed {
        RoutedDelivery::Remainder { remainder, .. } => assert!(
            remainder.is_none(),
            "the answer was fully routed to the child, so the parent keeps no remainder"
        ),
        other => panic!("unexpected routing: {other:?}"),
    }

    // --- the child settles and its answer reaches the parent's hook ---------------------------
    harness
        .engine
        .drive(&child_session_id)
        .await
        .expect("drive child after the answer");
    harness.engine.drive(&parent_run_id).await.ok();

    let result = parent_payloads()
        .into_iter()
        .find(|payload| {
            payload.get("kind").and_then(JsonValue::as_str) == Some("runtime-action-result")
        })
        .expect("the child's result never reached the parent");
    let settled = &result["results"][0];
    assert_eq!(settled["kind"], serde_json::json!("subagent-result"));
    assert_eq!(settled["callId"], serde_json::json!("call-1"));
    assert_eq!(settled["subagentName"], serde_json::json!("writer"));
    assert_eq!(settled["origin"], serde_json::json!("child"));
    assert_eq!(
        settled["output"],
        serde_json::json!("the email is sent"),
        "the parent receives the child's terminal answer"
    );
    assert_eq!(settled["outcome"]["kind"], serde_json::json!("parked"));
}

/// A `HookPayload` round-trips through the callback wire shape the parent resumes with.
#[test]
fn a_proxied_batch_round_trips_through_its_hook_payload() {
    let payload = serde_json::json!({
        "callId": "call-1",
        "childContinuationToken": "subagent:parent:call-1",
        "childSessionId": "child-1",
        "event": {
            "requests": [{
                "action": {"callId": "a", "input": {}, "kind": "tool-call", "toolName": "send_email"},
                "kind": "tool-approval",
                "prompt": "Allow?",
                "requestId": "req-1",
            }],
            "sequence": 1,
            "stepIndex": 0,
            "turnId": "turn-1",
        },
        "kind": "subagent-input-request",
        "subagentName": "writer",
    });
    let parsed: HookPayload = serde_json::from_value(payload.clone()).expect("hook payload");
    assert!(matches!(parsed, HookPayload::SubagentInputRequest(_)));
    assert_eq!(serde_json::to_value(&parsed).expect("wire"), payload);
}

/// The child run's input carries the parent lineage the adapter later forwards through.
#[test]
fn a_child_run_input_carries_its_parent_lineage() {
    let action = adam_protocol::RuntimeAgentDispatchRequest::SubagentCall {
        call_id: "call-1".into(),
        description: "writes".into(),
        input: serde_json::json!({"message": "go"})
            .as_object()
            .cloned()
            .expect("object"),
        name: "writer".into(),
        node_id: "node-1".into(),
        subagent_name: "writer".into(),
    };
    let session = adam_harness::types::HarnessSession {
        continuation_token: "http:parent".into(),
        session_id: "parent-session".into(),
        ..Default::default()
    };
    let parent = SubagentParentContext {
        continuation_token: Some("http:parent".into()),
        ..Default::default()
    };
    let source = SubagentInputSource::Local {
        description: "writes".into(),
        output_schema: None,
    };
    let built = adam_subagents::tool::build_subagent_run_input(BuildSubagentRunInput {
        action: &action,
        auth: None,
        capabilities: None,
        channel_metadata: None,
        inherited_conversation: None,
        allowance: host_grant(&session, &parent, &action),
        initiator_auth: None,
        graph: None,
        sandbox_session_id: None,
        self_agent: false,
        parent: &parent,
        activity_observer: None,
        session: &session,
        source: &source,
        task_id: None,
        adapter: ChannelAdapter::bare("subagent"),
    });
    assert_eq!(
        built.child_continuation_token,
        "subagent:parent-session:call-1"
    );
    let state = built.run_input.adapter.state.expect("adapter state");
    assert_eq!(state["callId"], serde_json::json!("call-1"));
    assert_eq!(
        state["parentContinuationToken"],
        serde_json::json!("http:parent")
    );
    assert_eq!(
        state["parentSessionId"],
        serde_json::json!("parent-session")
    );
    assert_eq!(state["subagentName"], serde_json::json!("writer"));
    assert_eq!(built.run_input.mode, RunMode::Conversation);
    match built.run_input.input.message.expect("message") {
        UserContent::Text(text) => {
            assert!(text.starts_with("You are the subagent \"writer\".\nDescription: writes"));
            assert!(text.ends_with("Caller message:\ngo"));
        }
        other => panic!("expected a text prompt, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------------------------
// The task-input route
// ---------------------------------------------------------------------------------------------

const TASK_CHILD_DIGEST: &str = "0123456789abcdef0123456789abcdef";
const TASK_CHILD_INBOX_WORKFLOW: &str = "workflow//tests//taskChildInbox";

static TASK_CHILD_PAYLOADS: Mutex<Vec<JsonValue>> = Mutex::new(Vec::new());

/// A remote task child's create-once session hook: the capability the parent narrows addresses
/// exactly this inbox.
async fn task_child_inbox(
    ctx: WorkflowCtx,
    _input: WorkflowJson,
) -> Result<WorkflowJson, WorkflowError> {
    let logical = format!("eve:eve:op:{TASK_CHILD_DIGEST}");
    let hook = ctx.create_hook(HookOptions {
        token: Some(adam_protocol::inbox::session_inbox_hook_token(&logical)),
        metadata: Some(serde_json::json!({ "sessionId": "task-child-1" })),
        ..Default::default()
    });
    let payload = hook.next().await?;
    TASK_CHILD_PAYLOADS
        .lock()
        .expect("not poisoned")
        .push(payload);
    hook.dispose();
    Ok(JsonValue::Null)
}

/// eve `runtime/task-input-response-route.test.ts`: "resumes only the addressed child input
/// batch" and "rejects generic workflow hook tokens".
#[tokio::test]
async fn an_answer_reaches_a_task_child_through_the_task_input_route() {
    use adam_channel::http::{ChannelRequest, ResponseBody};
    use adam_channel::routes::RouteHandlerArgs;

    TASK_CHILD_PAYLOADS.lock().expect("not poisoned").clear();
    let registry = WorkflowRegistry::new();
    registry.register_fn(TASK_CHILD_INBOX_WORKFLOW, |ctx, input| {
        Box::pin(task_child_inbox(ctx, input))
    });
    let engine = Engine::new(
        Arc::new(MemoryStore::new()),
        registry,
        EngineConfig {
            park_after: std::time::Duration::from_millis(50),
            poll_interval: std::time::Duration::from_millis(10),
            ..EngineConfig::for_deployment("build:test")
        },
    );
    let child = engine
        .start(
            TASK_CHILD_INBOX_WORKFLOW,
            JsonValue::Null,
            Default::default(),
        )
        .await
        .expect("task child run");
    let child_run_id = child.run_id().to_string();
    engine.drive(&child_run_id).await.expect("claim the inbox");

    // The parent narrows the child's create-once capability to input delivery only.
    let capability = adam_subagents::task_input_route::create_task_input_capability_token(
        &format!("eve:eve:op:{TASK_CHILD_DIGEST}"),
    )
    .expect("capability");

    let request = ChannelRequest {
        body: serde_json::to_vec(&serde_json::json!({
            "inputResponses": [{"requestId": "req-1", "optionId": "approve"}],
        }))
        .expect("body")
        .into(),
        ..ChannelRequest::new(
            http::Method::POST,
            url::Url::parse(&format!(
                "https://parent.example/eve/v1/task-input/{capability}"
            ))
            .expect("url"),
        )
    };
    let args = RouteHandlerArgs {
        params: std::collections::BTreeMap::from([("token".to_string(), capability.clone())]),
        ..route_args()
    };
    let response = adam_subagents::task_input_route::handle_task_input_response_request(
        &engine, &request, &args,
    )
    .await;
    assert_eq!(response.status, http::StatusCode::ACCEPTED);
    match &response.body {
        ResponseBody::Bytes(bytes) => assert_eq!(
            serde_json::from_slice::<JsonValue>(bytes).expect("json"),
            serde_json::json!({ "ok": true })
        ),
        other => panic!("unexpected body {other:?}"),
    }

    engine.drive(&child_run_id).await.ok();
    let delivered = TASK_CHILD_PAYLOADS
        .lock()
        .expect("not poisoned")
        .first()
        .cloned()
        .expect("the child inbox received no answer");
    assert_eq!(delivered["kind"], serde_json::json!("send"));
    assert_eq!(
        delivered["payload"]["inputResponses"][0]["requestId"],
        serde_json::json!("req-1")
    );
    assert_eq!(
        delivered["payload"]["inputResponses"][0]["optionId"],
        serde_json::json!("approve")
    );

    // A token that is not a task-input capability never reaches the inbox.
    let args = RouteHandlerArgs {
        params: std::collections::BTreeMap::from([(
            "token".to_string(),
            format!("eve:eve:op:{TASK_CHILD_DIGEST}"),
        )]),
        ..route_args()
    };
    let refused = adam_subagents::task_input_route::handle_task_input_response_request(
        &engine, &request, &args,
    )
    .await;
    assert_eq!(refused.status, http::StatusCode::FORBIDDEN);
}

/// eve `runtime/task-input-response-route.test.ts`: "rejects messages and empty response
/// batches"
#[tokio::test]
async fn rejects_messages_and_empty_response_batches() {
    use adam_channel::http::ChannelRequest;
    use adam_channel::routes::RouteHandlerArgs;

    let engine = Engine::new(
        Arc::new(MemoryStore::new()),
        WorkflowRegistry::new(),
        EngineConfig::for_deployment("build:test"),
    );
    let capability = adam_subagents::task_input_route::create_task_input_capability_token(
        &format!("eve:eve:op:{TASK_CHILD_DIGEST}"),
    )
    .expect("capability");
    let args = RouteHandlerArgs {
        params: std::collections::BTreeMap::from([("token".to_string(), capability.clone())]),
        ..route_args()
    };
    for body in [
        serde_json::json!({ "message": "not allowed" }),
        serde_json::json!({ "inputResponses": [] }),
    ] {
        let request = ChannelRequest {
            body: serde_json::to_vec(&body).expect("body").into(),
            ..ChannelRequest::new(
                http::Method::POST,
                url::Url::parse(&format!(
                    "https://parent.example/eve/v1/task-input/{capability}"
                ))
                .expect("url"),
            )
        };
        let response = adam_subagents::task_input_route::handle_task_input_response_request(
            &engine, &request, &args,
        )
        .await;
        assert_eq!(
            response.status,
            http::StatusCode::BAD_REQUEST,
            "body={body}"
        );
    }
}

/// A `RouteHandlerArgs` with every host-supplied hook stubbed out; only `params` matters here.
fn route_args() -> adam_channel::routes::RouteHandlerArgs {
    adam_channel::routes::RouteHandlerArgs {
        from: Arc::new(|_| unreachable!("the task-input route never resolves a channel address")),
        resolve_session: Arc::new(|_| {
            Box::pin(async { unreachable!("the task-input route never resolves a session") })
        }),
        attach_session: Arc::new(|_| unreachable!("the task-input route never attaches a session")),
        to: Arc::new(|_, _| unreachable!("the task-input route never targets another channel")),
        params: std::collections::BTreeMap::new(),
        wait_until: Arc::new(|_| {}),
        request_ip: None,
        extensions: Default::default(),
    }
}

#[tokio::test]
async fn resetting_a_parked_local_child_commits_a_terminal_closure_of_its_grant() {
    let _order = PARENT_PAYLOADS_ORDER.lock().await;
    install_bundle();
    PARENT_PAYLOADS.lock().expect("not poisoned").clear();
    let ParkedChild {
        harness,
        model,
        parent_run_id,
        child_session_id,
        grant,
        ..
    } = start_child_parked_on_approval().await;
    let calls_while_parked = model.calls().len();

    adam_session::session_inbox::resume::resume_session_inbox(
        &harness.engine,
        &adam_session::session_inbox::resume::SessionAddress::session(&child_session_id),
        serde_json::json!({ "kind": "reset" }),
    )
    .await
    .expect("reset the parked child");
    harness
        .engine
        .drive(&child_session_id)
        .await
        .expect("drive the reset child");
    harness.engine.drive(&parent_run_id).await.ok();

    // The existing terminal step commits the closure beside its unchanged unit result.
    let steps = harness
        .engine
        .store()
        .list_steps(&child_session_id)
        .await
        .unwrap();
    let terminate = steps
        .iter()
        .find(|step| step.step_name == "terminateChildSessions")
        .and_then(|step| step.output.clone())
        .expect("the reset child committed terminateChildSessions");
    assert_eq!(
        terminate["ok"],
        JsonValue::Null,
        "the step keeps its unit result"
    );
    let closure: DurableSessionState =
        serde_json::from_value(terminate["localAllowanceClosure"].clone()).unwrap();
    let closed = adam_harness::local_allowance::read_child_allowance(closure.session_state())
        .unwrap()
        .expect("the terminal closure carries the child's allowance");
    assert_eq!(
        closed.phase,
        adam_harness::local_allowance::ChildAllowancePhase::Closed
    );
    assert_eq!(
        closed.allowance.as_ref(),
        Some(&grant),
        "the closure is bound to the exact grant"
    );

    // The parent's terminal result carries that committed receipt, and no model call followed.
    let result = parent_payloads()
        .into_iter()
        .find(|payload| {
            payload.get("kind").and_then(JsonValue::as_str) == Some("runtime-action-result")
        })
        .expect("the reset child's terminal result never reached the parent");
    assert_eq!(
        result["results"][0]["localAllowanceCheckpoint"],
        serde_json::to_value(&closed.checkpoint).unwrap(),
    );
    assert_eq!(
        model.calls().len(),
        calls_while_parked,
        "Reset starts no model call"
    );
}
