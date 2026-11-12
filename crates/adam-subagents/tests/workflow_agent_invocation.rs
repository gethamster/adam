//! End-to-end `agent()` dispatch from a workflow tool run to its owning session
//! (`execution/tools/subagent/task-agent-requests.test.ts` / `invoke-step.test.ts`, the dispatch
//! half neither Rust test currently exercises; also ports the `background=false` half of
//! `execution/tools/subagent/invoke-origin.test.ts`'s "uses the task's creating turn after the
//! parent advances: task=%s" — see the comment inside
//! [`a_workflow_owned_agent_invocation_dispatches_a_real_child_and_settles_back`]).
//!
//! A workflow tool body's `agent()` call reaches its owning session as a
//! `WorkflowToolRunRequestMessage` carrying `agent-invoke` / `agent-settled`
//! (`WorkflowToolAgentRequest`), with the run's own reply hook as `reply_to`
//! (`invoke-agent.ts::run_invocation`). This drives
//! [`adam_session::child_session_runtime::ChildSessionRuntime::apply_workflow_agent_request`]
//! directly against a real engine: a "run" workflow owns the reply hook the way an authored
//! workflow tool run would, a real local child is dispatched and driven to completion, and the
//! settlement is applied back.
//!
//! The end of [`a_workflow_owned_agent_invocation_dispatches_a_real_child_and_settles_back`] also
//! ports the rest of `task-agent-requests.test.ts`: "retains existing context when replaying a
//! dispatch result without tracing state" (the dispatch step's merged context keeps the receiving
//! turn's auth identity untouched), "waits for notification hooks before acknowledgement and
//! retains their state (fails: true)" (a broken context fails `subagent.completed` emission before
//! the run is ever acknowledged), and "does not acknowledge a failed settlement" (a corrupted
//! checkpoint version fails before the handle is even released). "reuses the settlement step's
//! flushed trace context during workflow replay" has no async step of its own to memoize in adam
//! — `apply_task_agent_request` (`adam-subagents/src/tools/task_agent_requests.rs`) is a pure
//! function of its inputs, so replay safety is structural; see that module's
//! `applying_the_same_delivery_twice_replays_identically` test.

#![allow(clippy::result_large_err)]

use std::sync::{Arc, Mutex};

use adam_context::ContextReaderExt;

use adam_compiler::manifest::{
    CompiledAgentCompactionDefinition, CompiledAgentDefinition, CompiledRuntimeModelReference,
    CreateCompiledAgentResourcesInput, create_compiled_agent_manifest,
};
use adam_compiler::module_map::{CompiledModuleMap, CompiledModuleNodeScope};
use adam_definitions::agent::{ModelInstance, ModelRouting};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_model::mock::{MockModel, MockModelResponse};
use adam_model::resolve::ModelResolver;
use adam_protocol::{
    HookPayload, InternalAgentInput, JsonObject, JsonValue, RuntimeActionResult, StreamEvent,
    SubagentChildResult, SubagentResult, UserContent, WorkflowToolAgentRequest,
    WorkflowToolExecution, WorkflowToolRequest, WorkflowToolRunRef, WorkflowToolRunRequestMessage,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_session::BundledCompiledArtifacts;
use adam_session::durable_session_store::{DurableSessionState, create_durable_session_state};
use adam_session::node_step::install_default_model_resolver;
use adam_session::workflow_registry::register_session_workflows;
use adam_subagents::agent_handle_errors::AGENT_INVOCATION_NOT_ADMITTED;
use adam_subagents::child_runtime::SubagentTierConfig;
use adam_subagents::runtime::install_subagent_runtime;
use adam_tools::AGENT_TOOL_NAME;
use adam_workflow::{
    Engine, EngineConfig, HookOptions, JsonValue as WorkflowJson, MemoryStore, RunReadableOptions,
    WorkflowCtx, WorkflowError, WorkflowRegistry,
};
use futures::StreamExt;

const OWNER_SESSION_ID: &str = "owner-session";
const OWNER_CONTINUATION_TOKEN: &str = "http:owner";
const REPLY_HOOK_TOKEN: &str = "run:reply-1";
const RUN_REPLY_COLLECTOR_WORKFLOW: &str = "workflow//tests//runReplyCollector";
/// A durable run under the owner session's id, so owner admission reads its real (empty) journal.
const OWNER_SESSION_JOURNAL_WORKFLOW: &str = "workflow//tests//ownerSessionJournal";

/// Every payload the run's own reply hook received, in delivery order.
static REPLY_PAYLOADS: Mutex<Vec<JsonValue>> = Mutex::new(Vec::new());

/// Serializes the tests below `REPLY_PAYLOADS` and `OWNER_SESSION_ID` are shared by: the default
/// test harness runs `#[tokio::test]` fns in parallel, and each test clears then reads that global
/// state across the whole test body, not just around a single access. An async-aware mutex, since
/// the guard is held across `.await` points.
static TEST_ORDER: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn reply_payloads() -> Vec<JsonValue> {
    REPLY_PAYLOADS.lock().expect("not poisoned").clone()
}

// ---------------------------------------------------------------------------------------------
// Bundle: a single tool-less root agent. `agent()` self-delegation (target `"agent"`) dispatches
// another instance of this same bundle without needing a declared subagent registry entry.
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

struct RecordingModelResolver {
    inner: MockResolver,
    selected: Arc<Mutex<Vec<String>>>,
}
impl ModelResolver for RecordingModelResolver {
    fn resolve(
        &self,
        reference: &adam_context::keys::RuntimeModelReference,
        instance: Option<&ModelInstance>,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        self.selected
            .lock()
            .unwrap()
            .push(reference.id().to_string());
        self.inner.resolve(reference, instance)
    }
    fn resolve_id(
        &self,
        id: &str,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        self.selected.lock().unwrap().push(id.to_string());
        self.inner.resolve_id(id)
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

static LIFECYCLE_HOOK_CALLS: Mutex<Vec<(String, String)>> = Mutex::new(Vec::new());

fn lifecycle_hook(label: &'static str) -> adam_definitions::hook::HookHandler {
    Arc::new(move |event, hook_ctx| {
        Box::pin(async move {
            if hook_ctx.session.session().id == OWNER_SESSION_ID
                && matches!(event.event_type(), "subagent.called" | "subagent.completed")
            {
                let ctx = adam_context::load_context().expect("hook context");
                let guard = ctx.lock();
                let session = adam_context::ContextReaderExt::require(
                    &*guard,
                    &adam_context::keys::SESSION_KEY,
                )?;
                assert_eq!(
                    session.auth.current.as_ref().unwrap().principal_id,
                    "receiver"
                );
                assert_eq!(session.session_id, OWNER_SESSION_ID);
                assert_eq!(
                    session.auth.initiator.as_ref().unwrap().principal_id,
                    "initiator"
                );
                assert_eq!(session.parent.as_ref().unwrap().session_id, "ancestor");
                assert_eq!(session.turn.id, "receiving-turn");
                assert_eq!(session.turn.sequence, 7);
                LIFECYCLE_HOOK_CALLS
                    .lock()
                    .unwrap()
                    .push((label.into(), event.event_type().into()));
                let failure_target = guard
                    .get(&adam_context::keys::SESSION_TITLE_KEY)
                    .filter(|title| title.starts_with("fail-"))
                    .cloned();
                let fail = failure_target
                    .as_ref()
                    .is_some_and(|title| title == &format!("fail-{label}-{}", event.event_type()));
                drop(guard);
                if fail {
                    return Err("authored subagent audit failed".into());
                }
                if failure_target.is_none() {
                    ctx.lock().set(
                        &adam_context::keys::SESSION_TITLE_KEY,
                        format!("{label}:{}", event.event_type()),
                    );
                }
            }
            Ok(())
        })
    })
}

fn install_bundle() {
    install_bundle_with_lifecycle_hooks(lifecycle_hook("typed"), lifecycle_hook("wildcard"));
}

fn install_bundle_with_lifecycle_hooks(
    typed: adam_definitions::hook::HookHandler,
    wildcard: adam_definitions::hook::HookHandler,
) {
    let config = CompiledAgentDefinition {
        build: None,
        compaction: CompiledAgentCompactionDefinition::default(),
        default_tools: Some(false),
        description: Some("a helpful root agent".into()),
        experimental: None,
        name: "root-agent".into(),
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
    bindings.insert("lifecycle".to_string(), binding("lifecycle.rs", true));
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
            hooks: vec![adam_compiler::manifest::CompiledHookDefinition {
                event_names: vec![
                    "subagent.called".into(),
                    "subagent.completed".into(),
                    "*".into(),
                ],
                export_name: None,
                logical_path: "lifecycle.rs".into(),
                slug: "lifecycle".into(),
                source_id: "lifecycle".into(),
                source_kind: Default::default(),
            }],
            tools: Vec::new(),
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
    let events = std::collections::BTreeMap::from([
        (
            adam_definitions::hook::HookEventKey::Event("subagent.called"),
            typed.clone(),
        ),
        (
            adam_definitions::hook::HookEventKey::Event("subagent.completed"),
            typed,
        ),
        (adam_definitions::hook::HookEventKey::Wildcard, wildcard),
    ]);
    modules.insert(
        "lifecycle".into(),
        adam_compiler::namespace::ModuleNamespace::default_export(adam_definitions::Export::Hook(
            Arc::new(adam_definitions::hook::HookDefinition { events }),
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

/// Stands in for the workflow tool run's own reply hook (`invoke-agent.ts::run_invocation`'s
/// `replies` hook): it never terminates, just records every payload it is resumed with.
async fn run_reply_collector(
    ctx: WorkflowCtx,
    _input: WorkflowJson,
) -> Result<WorkflowJson, WorkflowError> {
    let hook = ctx.create_hook(HookOptions {
        token: Some(REPLY_HOOK_TOKEN.to_string()),
        ..Default::default()
    });
    loop {
        let payload = hook.next().await?;
        REPLY_PAYLOADS.lock().expect("not poisoned").push(payload);
    }
}

struct Harness {
    engine: Arc<Engine>,
}

fn register_owner_session_journal(registry: &WorkflowRegistry) {
    registry.register_fn(OWNER_SESSION_JOURNAL_WORKFLOW, |_ctx, _input| {
        Box::pin(async { Ok(JsonValue::Null) })
    });
}

async fn start_owner_session_journal(engine: &Arc<Engine>) {
    engine
        .start(
            OWNER_SESSION_JOURNAL_WORKFLOW,
            JsonValue::Null,
            adam_workflow::StartOptions {
                run_id: Some(OWNER_SESSION_ID.into()),
                ..Default::default()
            },
        )
        .await
        .expect("start the owner session journal");
    engine
        .drive(OWNER_SESSION_ID)
        .await
        .expect("drive the owner session journal");
}

fn harness(model: MockModel) -> Harness {
    install_default_model_resolver(Arc::new(MockResolver(model)));
    let registry = WorkflowRegistry::new();
    register_session_workflows(&registry);
    registry.register_fn(RUN_REPLY_COLLECTOR_WORKFLOW, |ctx, input| {
        Box::pin(run_reply_collector(ctx, input))
    });
    register_owner_session_journal(&registry);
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

fn owner_session_state() -> DurableSessionState {
    create_durable_session_state(&adam_harness::types::HarnessSession {
        continuation_token: OWNER_CONTINUATION_TOKEN.into(),
        session_id: OWNER_SESSION_ID.into(),
        state: serde_json::json!({ "eve.harness.emission": {
            "sessionStarted": true, "sequence": 7, "stepIndex": 2, "turnId": "receiving-turn"
        }})
        .as_object()
        .cloned(),
        ..Default::default()
    })
}

/// [`owner_session_state`] with `run_id` registered as a blocking workflow tool run, as the
/// owner registry records it before that run can send an admitted agent request.
fn registered_owner_state(run_id: &str) -> DurableSessionState {
    let state = owner_session_state();
    let mut durable = adam_session::durable_session_store::read_durable_session(&state).unwrap();
    durable.state = adam_tasks::workflow_tool_runs::register_workflow_tool_run(
        durable.state.as_ref(),
        adam_tasks::workflow_tool_runs::WorkflowToolRun::Blocking(
            adam_tasks::workflow_tool_runs::BlockingWorkflowToolRun {
                call_id: "call-1".into(),
                tool_name: "helper".into(),
                origin: adam_tasks::workflow_tool_runs::WorkflowToolRunOrigin {
                    turn_id: "turn-1".into(),
                    step_index: 0,
                    extra: JsonObject::new(),
                },
                address: adam_tasks::workflow_tool_runs::WorkflowToolRunAddress {
                    run_id: run_id.into(),
                    hook_token: format!("{run_id}:inbox"),
                    extra: JsonObject::new(),
                },
                extra: JsonObject::new(),
            },
        ),
    )
    .unwrap();
    adam_session::durable_session_store::replace_durable_session_snapshot(&state, &durable)
}

/// The owning session's serialized context. No `nodeId` on `eve.bundle`: the compiled bundle
/// resolves as the full root bundle (`node_id: None`), which is what lets `agent()` self-delegate
/// without a declared subagent registry entry. `eve.auth`/`eve.initiatorAuth` exist only so the
/// dispatch step below can prove they survive untouched (eve's "retains existing context when
/// replaying a dispatch result without tracing state").
fn owner_context() -> JsonObject {
    let receiver = serde_json::json!({
        "attributes": {},
        "authenticator": "test-idp",
        "principalId": "receiver",
        "principalType": "user",
    });
    serde_json::json!({
        "eve.bundle": { "source": { "kind": "bundled" } },
        "eve.sessionId": OWNER_SESSION_ID,
        "eve.continuationToken": OWNER_CONTINUATION_TOKEN,
        "eve.mode": "conversation",
        "eve.channel": { "kind": "http" },
        "eve.auth": receiver,
        "eve.initiatorAuth": {
            "attributes": {}, "authenticator": "test-idp", "principalId": "initiator", "principalType": "user"
        },
        "eve.parentSession": {
            "callId": "ancestor-call", "rootSessionId": "root", "sessionId": "ancestor",
            "turn": { "id": "ancestor-turn", "sequence": 3 }
        },
    })
    .as_object()
    .cloned()
    .expect("object")
}

fn agent_invoke_message(
    call_id: &str,
    run_id: &str,
    invocation_id: &str,
) -> WorkflowToolRunRequestMessage {
    WorkflowToolRunRequestMessage {
        from: WorkflowToolRunRef {
            call_id: call_id.to_string(),
            execution: WorkflowToolExecution::Blocking,
            input: JsonObject::new(),
            run_id: run_id.to_string(),
            sequence: 0,
            step_index: 0,
            tool_name: "helper".into(),
            turn_id: "turn-1".into(),
            task_id: None,
        },
        reply_to: REPLY_HOOK_TOKEN.to_string(),
        request: WorkflowToolRequest::Agent(WorkflowToolAgentRequest::AgentInvoke {
            input: InternalAgentInput {
                model: None,
                agent_id: None,
                message: UserContent::Text("draft the note".into()),
                output_schema: None,
                target: AGENT_TOOL_NAME.to_string(),
            },
            invocation_id: invocation_id.to_string(),
        }),
        request_coordinates: None,
    }
}

/// [`agent_invoke_message`] with a caller-chosen message and `agentId`, for continuing an
/// existing agent by id instead of always starting a fresh one.
fn agent_invoke_message_with(
    call_id: &str,
    run_id: &str,
    invocation_id: &str,
    agent_id: Option<String>,
    message: &str,
) -> WorkflowToolRunRequestMessage {
    WorkflowToolRunRequestMessage {
        from: WorkflowToolRunRef {
            call_id: call_id.to_string(),
            execution: WorkflowToolExecution::Blocking,
            input: JsonObject::new(),
            run_id: run_id.to_string(),
            sequence: 0,
            step_index: 0,
            tool_name: "helper".into(),
            turn_id: "turn-1".into(),
            task_id: None,
        },
        reply_to: REPLY_HOOK_TOKEN.to_string(),
        request: WorkflowToolRequest::Agent(WorkflowToolAgentRequest::AgentInvoke {
            input: InternalAgentInput {
                model: None,
                agent_id,
                message: UserContent::Text(message.to_string()),
                output_schema: None,
                target: AGENT_TOOL_NAME.to_string(),
            },
            invocation_id: invocation_id.to_string(),
        }),
        request_coordinates: None,
    }
}

fn agent_settled_message(
    call_id: &str,
    run_id: &str,
    result: SubagentChildResult,
) -> WorkflowToolRunRequestMessage {
    WorkflowToolRunRequestMessage {
        from: WorkflowToolRunRef {
            call_id: call_id.to_string(),
            execution: WorkflowToolExecution::Blocking,
            input: JsonObject::new(),
            run_id: run_id.to_string(),
            sequence: 0,
            step_index: 0,
            tool_name: "helper".into(),
            turn_id: "turn-1".into(),
            task_id: None,
        },
        reply_to: REPLY_HOOK_TOKEN.to_string(),
        request: WorkflowToolRequest::Agent(WorkflowToolAgentRequest::AgentSettled { result }),
        request_coordinates: None,
    }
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

#[tokio::test]
async fn a_workflow_owned_agent_invocation_dispatches_a_real_child_and_settles_back() {
    let _test_order = TEST_ORDER.lock().await;
    install_bundle();
    LIFECYCLE_HOOK_CALLS.lock().unwrap().clear();
    REPLY_PAYLOADS.lock().expect("not poisoned").clear();

    let model = MockModel::respond(|_request| MockModelResponse::from("the note is drafted"));
    let harness = harness(model.clone());
    start_owner_session_journal(&harness.engine).await;
    let selected_models = Arc::new(Mutex::new(Vec::new()));
    install_default_model_resolver(Arc::new(RecordingModelResolver {
        inner: MockResolver(model),
        selected: selected_models.clone(),
    }));

    // The run's own reply hook exists before anything is dispatched, exactly as
    // `invoke_agent::invoke_agent` creates it before sending its `agent-invoke` request.
    let run = harness
        .engine
        .start(
            RUN_REPLY_COLLECTOR_WORKFLOW,
            JsonValue::Null,
            Default::default(),
        )
        .await
        .expect("run collector");
    let run_id = run.run_id().to_string();
    harness.engine.drive(&run_id).await.expect("drive run");

    let children = adam_session::child_session_runtime::default_child_session_runtime()
        .expect("the subagent runtime is installed process-wide");

    // --- not-admitted: the run no longer owns the invocation it addresses -----------------------
    let not_admitted = agent_invoke_message("call-stale", &run_id, "call-stale");
    let transition = children
        .apply_workflow_agent_request(
            &owner_context(),
            &owner_session_state(),
            &harness.engine.writable(OWNER_SESSION_ID, None),
            &not_admitted,
            false,
        )
        .await
        .expect("apply the not-admitted request");
    assert!(
        transition.session_state.is_none(),
        "a not-admitted invocation never touches session state"
    );
    harness.engine.drive(&run_id).await.ok();
    let payloads = reply_payloads();
    assert_eq!(payloads.len(), 1, "the not-admitted reply landed");
    assert_eq!(
        payloads[0]["kind"],
        serde_json::json!("runtime-action-result")
    );
    assert_eq!(
        payloads[0]["results"][0]["output"]["code"],
        serde_json::json!(AGENT_INVOCATION_NOT_ADMITTED)
    );
    assert_eq!(
        payloads[0]["results"][0]["callId"],
        serde_json::json!("call-stale")
    );

    // --- dispatch: the owning session starts a real local child ---------------------------------
    let invocation_id = "call-1";
    let mut invoke = agent_invoke_message(invocation_id, &run_id, invocation_id);
    // Eve #5087: a copied root retains its compiled surface while selecting a session model.
    if let WorkflowToolRequest::Agent(WorkflowToolAgentRequest::AgentInvoke { input, .. }) =
        &mut invoke.request
    {
        input.model = Some(
            serde_json::json!({"model":"custom/workflow-model","modelContextWindowTokens":32768,"reasoning":"high"}),
        );
    }
    let mut owner_state = registered_owner_state(&run_id);
    let transition = children
        .apply_workflow_agent_request(
            &owner_context(),
            &owner_state,
            &harness.engine.writable(OWNER_SESSION_ID, None),
            &invoke,
            true,
        )
        .await
        .expect("dispatch the agent invocation");
    // eve: "retains existing context when replaying a dispatch result without tracing state" —
    // `apply_agent_invoke` hands back `emit_subagent_event`'s merged context unmodified, so the
    // receiving turn's untouched auth identity survives the dispatch step.
    let dispatched_context = transition
        .serialized_context
        .as_ref()
        .expect("the dispatch step returns a merged context");
    assert_eq!(
        dispatched_context.get("eve.auth"),
        owner_context().get("eve.auth"),
        "the dispatch step must not drop the receiving turn's auth context"
    );
    assert_eq!(
        dispatched_context.get("eve.initiatorAuth"),
        owner_context().get("eve.initiatorAuth"),
        "the dispatch step must not drop the receiving turn's initiator auth context"
    );
    assert!(!dispatched_context.contains_key("eve.session"));
    assert_eq!(
        *LIFECYCLE_HOOK_CALLS.lock().unwrap(),
        vec![
            ("typed".into(), "subagent.called".into()),
            ("wildcard".into(), "subagent.called".into()),
        ]
    );
    owner_state = transition
        .session_state
        .expect("dispatch records the claimed handle");

    let owner_events = events(&harness.engine, OWNER_SESSION_ID).await;
    assert!(
        event_types(&owner_events).contains(&"subagent.called"),
        "the owner stream never saw subagent.called: {:?}",
        event_types(&owner_events)
    );
    let called = owner_events
        .iter()
        .find(|event| event.event_type() == "subagent.called")
        .expect("subagent.called");
    let called_json = serde_json::to_value(called).expect("event json");
    assert_eq!(
        called_json["data"]["callId"],
        serde_json::json!(invocation_id)
    );
    let child_session_id = called_json["data"]["childSessionId"]
        .as_str()
        .expect("childSessionId")
        .to_string();

    let child_run = harness
        .engine
        .store()
        .get_run(&child_session_id)
        .await
        .unwrap();
    let override_key = &child_run.input["serializedContext"]["eve.agentSessionRuntimeOverrides"];
    assert_eq!(
        override_key["model"]["id"],
        serde_json::json!("custom/workflow-model")
    );
    assert_eq!(
        override_key["model"]["reasoning"],
        serde_json::json!("high")
    );

    // --- the child runs to completion and its terminal answer reaches the run's reply hook ------
    harness
        .engine
        .drive(&child_session_id)
        .await
        .expect("drive child");
    harness.engine.drive(&run_id).await.ok();

    assert!(!selected_models.lock().unwrap().is_empty());
    assert!(
        selected_models
            .lock()
            .unwrap()
            .iter()
            .all(|id| id == "custom/workflow-model")
    );

    let payloads = reply_payloads();
    let settlement = payloads
        .iter()
        .rev()
        .find(|payload| payload["kind"] == serde_json::json!("runtime-action-result"))
        .cloned()
        .expect("the child's settlement never reached the run's reply hook");
    let settled = &settlement["results"][0];
    assert_eq!(settled["kind"], serde_json::json!("subagent-result"));
    assert_eq!(settled["origin"], serde_json::json!("child"));
    assert_eq!(settled["callId"], serde_json::json!(invocation_id));
    assert_eq!(settled["output"], serde_json::json!("the note is drafted"));
    let child_result: SubagentChildResult =
        serde_json::from_value(settled.clone()).expect("subagent child result");

    // --- agent-settled: the owner emits subagent.completed and acknowledges the run -------------
    let settle = agent_settled_message(invocation_id, &run_id, child_result);
    let transition = children
        .apply_workflow_agent_request(
            &owner_context(),
            &owner_state,
            &harness.engine.writable(OWNER_SESSION_ID, None),
            &settle,
            true,
        )
        .await
        .expect("apply the settlement");
    assert!(
        !transition
            .serialized_context
            .as_ref()
            .unwrap()
            .contains_key("eve.session")
    );
    assert_eq!(
        *LIFECYCLE_HOOK_CALLS.lock().unwrap(),
        vec![
            ("typed".into(), "subagent.called".into()),
            ("wildcard".into(), "subagent.called".into()),
            ("typed".into(), "subagent.completed".into()),
            ("wildcard".into(), "subagent.completed".into()),
        ]
    );
    let owner_state = transition
        .session_state
        .expect("settlement releases the claimed handle");
    assert!(
        adam_harness::handles::query::read_agent_handles(owner_state.session_state())
            .iter()
            .all(|handle| !matches!(
                handle,
                adam_harness::handles::store::AgentHandle::Claimed { .. }
            )),
        "the settlement released the claimed handle"
    );

    let owner_events = events(&harness.engine, OWNER_SESSION_ID).await;
    let completed = owner_events
        .iter()
        .find(|event| event.event_type() == "subagent.completed")
        .expect("subagent.completed");
    let completed_json = serde_json::to_value(completed).expect("event json");
    assert_eq!(
        completed_json["data"]["output"],
        serde_json::json!("the note is drafted")
    );

    harness.engine.drive(&run_id).await.ok();
    let payloads = reply_payloads();
    let ack = payloads
        .last()
        .cloned()
        .expect("the agent-settled acknowledgement never reached the run");
    assert_eq!(ack["kind"], serde_json::json!("agent-settled"));
    assert_eq!(ack["callId"], serde_json::json!(invocation_id));

    // --- eve: "uses the task's creating turn after the parent advances: task=%s" (the
    // `background=false` half). A later blocking invocation dispatched after the owner has moved
    // on to turn 3 carries that *current* turn — unlike a task-owned dispatch, which always
    // forwards the task's fixed *creation* origin and cannot advance with the parent. That
    // `background=true` half is ported in `adam-session/tests/route_task_envelope.rs`'s
    // `dispatches_agent_invocations_against_the_parent_state_and_replies_with_immediate_errors`
    // (asserts `turn_id == "turn-1"`, the registered task's `origin.turnId`), unreachable from
    // this crate's tests because `adam-subagents` sits above `adam-session`.
    let advanced_invocation_id = "call-2";
    let advanced = agent_invoke_message_with_turn(
        advanced_invocation_id,
        &run_id,
        advanced_invocation_id,
        "turn-3",
        2,
    );
    children
        .apply_workflow_agent_request(
            &owner_context(),
            &owner_state,
            &harness.engine.writable(OWNER_SESSION_ID, None),
            &advanced,
            true,
        )
        .await
        .expect("dispatch the advanced-turn invocation");
    let owner_events = events(&harness.engine, OWNER_SESSION_ID).await;
    let called_again = owner_events
        .iter()
        .rfind(|event| event.event_type() == "subagent.called")
        .expect("a second subagent.called");
    let called_again_json = serde_json::to_value(called_again).expect("event json");
    assert_eq!(
        called_again_json["data"]["callId"],
        serde_json::json!(advanced_invocation_id)
    );
    assert_eq!(
        called_again_json["data"]["turnId"],
        serde_json::json!("turn-3")
    );
    assert_eq!(called_again_json["data"]["sequence"], serde_json::json!(2));

    // --- eve: "waits for notification hooks before acknowledgement and retains their state
    // (fails: true)" — a third invocation runs to completion, but its `agent-settled` request is
    // applied against a context missing the compiled bundle. `subagent.completed` emission fails
    // before the run's reply hook is ever resumed, so no acknowledgement follows.
    let failing_invocation_id = "call-3";
    let failing_invoke =
        agent_invoke_message(failing_invocation_id, &run_id, failing_invocation_id);
    let transition = children
        .apply_workflow_agent_request(
            &owner_context(),
            &owner_state,
            &harness.engine.writable(OWNER_SESSION_ID, None),
            &failing_invoke,
            true,
        )
        .await
        .expect("dispatch the third invocation");
    let owner_state = transition
        .session_state
        .expect("dispatch records the third claimed handle");
    let owner_events = events(&harness.engine, OWNER_SESSION_ID).await;
    let called_third = owner_events
        .iter()
        .rfind(|event| event.event_type() == "subagent.called")
        .expect("a third subagent.called");
    let child_session_id =
        serde_json::to_value(called_third).expect("event json")["data"]["childSessionId"]
            .as_str()
            .expect("childSessionId")
            .to_string();
    harness
        .engine
        .drive(&child_session_id)
        .await
        .expect("drive the third child");
    harness.engine.drive(&run_id).await.ok();
    let settlement = reply_payloads()
        .iter()
        .rev()
        .find(|payload| {
            payload["kind"] == serde_json::json!("runtime-action-result")
                && payload["results"][0]["callId"] == serde_json::json!(failing_invocation_id)
        })
        .cloned()
        .expect("the third child's settlement reached the run's reply hook");
    let child_result: SubagentChildResult =
        serde_json::from_value(settlement["results"][0].clone()).expect("subagent child result");

    let has_settled_ack = || {
        reply_payloads().iter().any(|payload| {
            payload["kind"] == serde_json::json!("agent-settled")
                && payload["callId"] == serde_json::json!(failing_invocation_id)
        })
    };

    let mut broken_context = owner_context();
    broken_context.remove("eve.bundle");
    let settle_failing =
        agent_settled_message(failing_invocation_id, &run_id, child_result.clone());
    let emit_error = children
        .apply_workflow_agent_request(
            &broken_context,
            &owner_state,
            &harness.engine.writable(OWNER_SESSION_ID, None),
            &settle_failing,
            true,
        )
        .await
        .expect_err("a missing compiled bundle fails the completion emit");
    assert!(
        emit_error.to_string().contains("bundle"),
        "unexpected error: {emit_error}"
    );
    harness.engine.drive(&run_id).await.ok();
    assert!(
        !has_settled_ack(),
        "a failed completion emit must never acknowledge the run"
    );

    // --- eve: "does not acknowledge a failed settlement" — a corrupted checkpoint version fails
    // before the handle is even released, let alone before the run is acknowledged.
    let mut corrupted_state = owner_state.clone();
    corrupted_state.version += 1;
    let settle_again = agent_settled_message(failing_invocation_id, &run_id, child_result);
    let checkpoint_error = children
        .apply_workflow_agent_request(
            &owner_context(),
            &corrupted_state,
            &harness.engine.writable(OWNER_SESSION_ID, None),
            &settle_again,
            true,
        )
        .await
        .expect_err("an unsupported checkpoint version fails before settlement");
    assert!(
        checkpoint_error.to_string().contains("checkpoint"),
        "unexpected error: {checkpoint_error}"
    );
    harness.engine.drive(&run_id).await.ok();
    assert!(
        !has_settled_ack(),
        "a failed settlement must never acknowledge the run"
    );
}

fn agent_invoke_message_with_turn(
    call_id: &str,
    run_id: &str,
    invocation_id: &str,
    turn_id: &str,
    sequence: u64,
) -> WorkflowToolRunRequestMessage {
    WorkflowToolRunRequestMessage {
        from: WorkflowToolRunRef {
            call_id: call_id.to_string(),
            execution: WorkflowToolExecution::Blocking,
            input: JsonObject::new(),
            run_id: run_id.to_string(),
            sequence,
            step_index: 0,
            tool_name: "helper".into(),
            turn_id: turn_id.to_string(),
            task_id: None,
        },
        reply_to: REPLY_HOOK_TOKEN.to_string(),
        request: WorkflowToolRequest::Agent(WorkflowToolAgentRequest::AgentInvoke {
            input: InternalAgentInput {
                model: None,
                agent_id: None,
                message: UserContent::Text("draft another note".into()),
                output_schema: None,
                target: AGENT_TOOL_NAME.to_string(),
            },
            invocation_id: invocation_id.to_string(),
        }),
        request_coordinates: None,
    }
}

/// Port of `execution/agent-messaging.scenario.test.ts`: "continues one parked child with its
/// retained conversation and terminates it with the parent".
///
/// eve spawns a real `eve dev` process and drives two full parent turns over HTTP, asserting on
/// the *child's own* event stream: two `turn.started`/`session.waiting` pairs, zero
/// `session.completed`, and a `message.completed` carrying a codeword the child was told in the
/// first exchange and asked to recall in the second. This drives the same
/// dispatch/settle/continue/settle cycle a workflow-owned `ctx.agent()` call performs, twice,
/// against a real child session — the layer
/// `a_workflow_owned_agent_invocation_dispatches_a_real_child_and_settles_back` already exercises
/// for one exchange — instead of eve's subprocess-and-HTTP harness. The second continuation uses
/// `agentId`, exactly as `#execution/tools/subagent/invoke-preparation.ts`'s
/// `OwnerAgentDispatchPlanEntry::Resume` (`plan_agent_dispatch`) resolves it.
///
/// eve's second case, "continues one parked remote agent with its retained conversation", is
/// ported as `e2e/fixtures/agent-subagents/evals/evals/remote-memory-continuation.eval.rs`, which
/// drives the same dispatch/continue cycle through a real `remote-loopback` HTTP hop instead of a
/// workflow-owned local child.
#[tokio::test]
async fn continues_one_parked_child_with_its_retained_conversation_and_terminates_it_with_the_parent()
 {
    let _test_order = TEST_ORDER.lock().await;
    install_bundle();
    REPLY_PAYLOADS.lock().expect("not poisoned").clear();

    const CODEWORD: &str = "LANTERN-COMET-7319";
    let model = MockModel::respond(|request| match request.user_message_count {
        1 => {
            let stored = request
                .last_user_message
                .as_deref()
                .is_some_and(|message| message.contains(CODEWORD));
            MockModelResponse::from(if stored {
                format!("STORED={CODEWORD}")
            } else {
                "FIRST_EXCHANGE_MISSING_CODEWORD".to_string()
            })
        }
        2 => {
            let retained_first_exchange = request
                .user_messages
                .first()
                .is_some_and(|message| message.contains(CODEWORD));
            let asks_for_codeword = request
                .last_user_message
                .as_deref()
                .is_some_and(|message| message.contains("What codeword"));
            MockModelResponse::from(if retained_first_exchange && asks_for_codeword {
                CODEWORD.to_string()
            } else {
                "CONTEXT_LOST".to_string()
            })
        }
        other => panic!("Child model received an unexpected conversation length: {other}"),
    });
    let harness = harness(model.clone());
    start_owner_session_journal(&harness.engine).await;
    let selected_models = Arc::new(Mutex::new(Vec::new()));
    install_default_model_resolver(Arc::new(RecordingModelResolver {
        inner: MockResolver(model),
        selected: selected_models.clone(),
    }));

    let run = harness
        .engine
        .start(
            RUN_REPLY_COLLECTOR_WORKFLOW,
            JsonValue::Null,
            Default::default(),
        )
        .await
        .expect("run collector");
    let run_id = run.run_id().to_string();
    harness.engine.drive(&run_id).await.expect("drive run");

    let children = adam_session::child_session_runtime::default_child_session_runtime()
        .expect("the subagent runtime is installed process-wide");

    // --- first exchange: a fresh dispatch --------------------------------------------------
    let first_invocation = "call-1";
    let mut invoke = agent_invoke_message_with(
        first_invocation,
        &run_id,
        first_invocation,
        None,
        &format!("Remember the codeword {CODEWORD}. Confirm that you stored it."),
    );
    if let WorkflowToolRequest::Agent(WorkflowToolAgentRequest::AgentInvoke { input, .. }) =
        &mut invoke.request
    {
        input.model = Some(
            serde_json::json!({"model":"custom/retained-model","modelContextWindowTokens":32768}),
        );
    }
    let mut owner_state = registered_owner_state(&run_id);
    let transition = children
        .apply_workflow_agent_request(
            &owner_context(),
            &owner_state,
            &harness.engine.writable(OWNER_SESSION_ID, None),
            &invoke,
            true,
        )
        .await
        .expect("dispatch the first agent invocation");
    owner_state = transition
        .session_state
        .expect("dispatch records the claimed handle");

    let owner_events = events(&harness.engine, OWNER_SESSION_ID).await;
    let called = owner_events
        .iter()
        .rev()
        .find(|event| event.event_type() == "subagent.called")
        .expect("subagent.called");
    let child_session_id =
        serde_json::to_value(called).expect("event json")["data"]["childSessionId"]
            .as_str()
            .expect("childSessionId")
            .to_string();

    harness
        .engine
        .drive(&child_session_id)
        .await
        .expect("drive child (first turn)");
    harness.engine.drive(&run_id).await.ok();

    let payloads = reply_payloads();
    let settlement = payloads
        .iter()
        .rev()
        .find(|payload| {
            payload["kind"] == serde_json::json!("runtime-action-result")
                && payload["results"][0]["callId"] == serde_json::json!(first_invocation)
        })
        .cloned()
        .expect("the first exchange's settlement never reached the run's reply hook");
    let settled = &settlement["results"][0];
    assert_eq!(
        settled["output"],
        serde_json::json!(format!("STORED={CODEWORD}")),
        "the child never confirmed storing the codeword"
    );
    let child_result: SubagentChildResult =
        serde_json::from_value(settled.clone()).expect("subagent child result");

    let settle = agent_settled_message(first_invocation, &run_id, child_result);
    let transition = children
        .apply_workflow_agent_request(
            &owner_context(),
            &owner_state,
            &harness.engine.writable(OWNER_SESSION_ID, None),
            &settle,
            true,
        )
        .await
        .expect("apply the first settlement");
    owner_state = transition
        .session_state
        .expect("settlement records the parked handle");
    harness.engine.drive(&run_id).await.ok();

    // The claimed handle is released, but its identity (the model-visible `agentId`) and address
    // are retained on a non-claimed (parked) handle, exactly what a continuation targets.
    let handles = adam_harness::handles::query::read_agent_handles(owner_state.session_state());
    let parked = handles
        .iter()
        .find(|handle| {
            !matches!(
                handle,
                adam_harness::handles::store::AgentHandle::Claimed { .. }
            )
        })
        .expect("the first exchange left a non-claimed handle behind");
    let agent_id = parked.identity().id.clone();

    // --- second exchange: continues the SAME child by its agentId ---------------------------
    let second_invocation = "call-2";
    let continue_invoke = agent_invoke_message_with(
        second_invocation,
        &run_id,
        second_invocation,
        Some(agent_id),
        "What codeword did I ask you to remember? Reply with the codeword.",
    );
    let transition = children
        .apply_workflow_agent_request(
            &owner_context(),
            &owner_state,
            &harness.engine.writable(OWNER_SESSION_ID, None),
            &continue_invoke,
            true,
        )
        .await
        .expect("dispatch the continuation");
    owner_state = transition
        .session_state
        .expect("the continuation records the reclaimed handle");

    let owner_events = events(&harness.engine, OWNER_SESSION_ID).await;
    let second_called = owner_events
        .iter()
        .rev()
        .find(|event| event.event_type() == "subagent.called")
        .expect("a second subagent.called");
    assert_eq!(
        serde_json::to_value(second_called).expect("event json")["data"]["childSessionId"],
        serde_json::json!(child_session_id),
        "the continuation must target the same child session, not a fresh one"
    );

    harness
        .engine
        .drive(&child_session_id)
        .await
        .expect("drive child (second turn)");
    harness.engine.drive(&run_id).await.ok();

    let payloads = reply_payloads();
    let second_settlement = payloads
        .iter()
        .rev()
        .find(|payload| {
            payload["kind"] == serde_json::json!("runtime-action-result")
                && payload["results"][0]["callId"] == serde_json::json!(second_invocation)
        })
        .cloned()
        .expect("the second exchange's settlement never reached the run's reply hook");
    let second_settled = &second_settlement["results"][0];
    assert_eq!(
        second_settled["output"],
        serde_json::json!(CODEWORD),
        "the child forgot the codeword between turns"
    );
    let second_child_result: SubagentChildResult =
        serde_json::from_value(second_settled.clone()).expect("subagent child result");

    let settle_second = agent_settled_message(second_invocation, &run_id, second_child_result);
    children
        .apply_workflow_agent_request(
            &owner_context(),
            &owner_state,
            &harness.engine.writable(OWNER_SESSION_ID, None),
            &settle_second,
            true,
        )
        .await
        .expect("apply the second settlement");

    // --- the child's own stream shows two turns, never a completion -------------------------
    let child_events = events(&harness.engine, &child_session_id).await;
    assert!(selected_models.lock().unwrap().len() >= 2);
    assert!(
        selected_models
            .lock()
            .unwrap()
            .iter()
            .all(|id| id == "custom/retained-model"),
        "the continued child lost its session-bound model"
    );
    let child_types = event_types(&child_events);
    assert_eq!(
        child_types
            .iter()
            .filter(|event_type| **event_type == "turn.started")
            .count(),
        2,
        "expected two turn.started events on the child's own stream: {child_types:?}"
    );
    assert_eq!(
        child_types
            .iter()
            .filter(|event_type| **event_type == "session.waiting")
            .count(),
        2,
        "expected two session.waiting events on the child's own stream: {child_types:?}"
    );
    assert_eq!(
        child_types
            .iter()
            .filter(|event_type| **event_type == "session.completed")
            .count(),
        0,
        "the child session must never complete across either turn: {child_types:?}"
    );
    let carries_codeword = child_events.iter().any(|event| {
        event.event_type() == "message.completed"
            && serde_json::to_value(event).expect("event json")["data"]["message"]
                == serde_json::json!(CODEWORD)
    });
    assert!(
        carries_codeword,
        "the child's stream never emitted the recalled codeword"
    );
}

/// The `HookPayload::RuntimeActionResult` wire shape a run's reply hook receives on a not-admitted
/// invocation round-trips (`AGENT_INVOCATION_NOT_ADMITTED`).
#[test]
fn a_dispatch_failure_round_trips_through_its_hook_payload() {
    let payload = serde_json::json!({
        "kind": "runtime-action-result",
        "results": [{
            "callId": "call-1",
            "isError": true,
            "kind": "subagent-result",
            "origin": "dispatch",
            "output": {"code": AGENT_INVOCATION_NOT_ADMITTED, "message": "gone"},
            "subagentName": "agent",
        }],
    });
    let parsed: HookPayload = serde_json::from_value(payload.clone()).expect("hook payload");
    assert!(matches!(parsed, HookPayload::RuntimeActionResult(_)));
    assert_eq!(serde_json::to_value(&parsed).expect("wire"), payload);
    if let HookPayload::RuntimeActionResult(payload) = parsed {
        assert!(matches!(
            payload.results.as_slice(),
            [RuntimeActionResult::SubagentResult(
                SubagentResult::Dispatch(_)
            )]
        ));
    }
}

#[path = "workflow_agent_invocation/upstream_subagent_hooks.rs"]
mod upstream_subagent_hooks;

#[path = "workflow_agent_invocation/collective_budget.rs"]
mod collective_budget;
