//! Task-owned subagent activity (`execution/tools/subagent/task-activity.integration.test.ts`).
//!
//! A generated subagent task records an `activityWorkIdentity` of its own
//! (`deriveBackgroundTaskActivityObserver`). Every agent the task dispatches — a fresh start or a
//! continuation of an existing agent — must report its activity under that task identity, bound
//! to the parent's observer sink (`dispatchTaskAgentInvocationStep` → `dispatchAgentInvocation`'s
//! `taskActivityObserver`), so the parent's activity tree keeps one task item for the task and
//! its child's work.
//!
//! Ported: the observer a local child receives on start (with and without a parent observer) and
//! the observer a continuation rebinds the child to. Not ported: the snapshot assertions
//! (`reduceActivityBatch` / `projectSessionActivity`), whose session-activity reducer and
//! projection have no adam counterpart yet; and the remote variants, which `start_remote`'s own
//! tests cover (`taskActivityObserver ?? derived`).

#![allow(clippy::result_large_err)]

use std::sync::{Arc, Mutex, Once};

use adam_channel::runtime::{
    EventStream, ResolvedContinuation, RunHandle, RunInput, Runtime, SharedRuntime,
};
use adam_compiler::manifest::{
    CompiledAgentCompactionDefinition, CompiledAgentDefinition, CompiledRuntimeModelReference,
    CreateCompiledAgentResourcesInput, create_compiled_agent_manifest,
};
use adam_compiler::module_map::{CompiledModuleMap, CompiledModuleNodeScope};
use adam_definitions::agent::ModelRouting;
use adam_definitions::source_ref::ModuleSourceRef;
use adam_harness::handles::store::{AgentAddress, AgentHandle, AgentHandleStore, AgentIdentity};
use adam_harness::types::HarnessSession;
use adam_protocol::activity::{ActivityWorkIdentityV1, ActivityWorkKind};
use adam_protocol::{
    ActivityObserverConfig, GetEventStreamOptions, InternalAgentInput, JsonObject, SessionCommand,
    SessionCommandResult, SessionSendCommandResult, StreamEvent, TaskAgentRequestDelivery,
    TaskMetadata, UserContent, WorkflowToolAgentRequest,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_session::BundledCompiledArtifacts;
use adam_session::durable_session_store::{DurableSessionState, create_durable_session_state};
use adam_session::workflow_registry::register_session_workflows;
use adam_subagents::child_runtime::SubagentTierConfig;
use adam_subagents::parent_notification::bind_turn_caller_context;
use adam_subagents::runtime::install_subagent_runtime;
use adam_subagents::tools::invoke_preparation::OwnerAgentDispatchPlanEntry;
use adam_subagents::tools::invoke_step::{
    AgentInvocationDispatchResult, DispatchAgentInvocation, dispatch_agent_invocation,
    task_activity_work_identity,
};
use adam_tasks::workflow_tool_runs::{
    BackgroundWorkflowToolRun, TaskAgentDispatchContext, WorkflowTaskPayload,
    WorkflowToolRunAddress, WorkflowToolRunOrigin, register_workflow_tool_run,
};
use adam_tools::AGENT_TOOL_NAME;
use adam_workflow::{Engine, EngineConfig, MemoryStore, RunReadableOptions, WorkflowRegistry};
use futures::StreamExt;
use pretty_assertions::assert_eq;
use serde_json::json;

const PARENT_SESSION_ID: &str = "parent";
const PARENT_TOKEN: &str = "parent-token";
const PARENT_TURN_ID: &str = "parent-turn";
const SINK_URL: &str = "https://parent.example/eve/v1/activity/abcdefghijklmnopqrstuvwxyz123456";

// ---------------------------------------------------------------------------------------------
// Observers (`deriveRootTurnWorkIdentity` / `deriveBackgroundTaskActivityObserver`)
// ---------------------------------------------------------------------------------------------

fn root_identity() -> ActivityWorkIdentityV1 {
    ActivityWorkIdentityV1 {
        extra: Default::default(),
        call_id: None,
        id: adam_subagents::activity_work::derive_root_turn_activity_work_id(
            PARENT_SESSION_ID,
            PARENT_TURN_ID,
        ),
        kind: ActivityWorkKind::RootTurn,
        label: None,
        name: None,
        parent_id: None,
        root_session_id: PARENT_SESSION_ID.into(),
        root_turn_id: PARENT_TURN_ID.into(),
        session_id: Some(PARENT_SESSION_ID.into()),
        turn_id: Some(PARENT_TURN_ID.into()),
    }
}

fn observer(work_identity: ActivityWorkIdentityV1) -> ActivityObserverConfig {
    serde_json::from_value(json!({
        "sink": { "url": SINK_URL, "version": 1 },
        "workIdentity": work_identity,
    }))
    .expect("observer")
}

fn parent_observer() -> ActivityObserverConfig {
    observer(root_identity())
}

/// `taskObserver(callId, label)`: the parent observer bound to the task's derived identity.
fn task_observer(call_id: &str, label: Option<&str>) -> ActivityObserverConfig {
    observer(ActivityWorkIdentityV1 {
        extra: Default::default(),
        call_id: Some(call_id.into()),
        id: format!(
            "work:{}",
            adam_harness::handles::operation_id::derive_agent_operation_id(
                call_id,
                PARENT_SESSION_ID,
                PARENT_TURN_ID,
            )
        ),
        kind: ActivityWorkKind::Task,
        label: label.map(str::to_string),
        name: Some("research".into()),
        parent_id: Some(root_identity().id),
        root_session_id: PARENT_SESSION_ID.into(),
        root_turn_id: PARENT_TURN_ID.into(),
        session_id: None,
        turn_id: None,
    })
}

// ---------------------------------------------------------------------------------------------
// Bundle: one tool-less root agent; `agent()` self-delegation starts another instance of it.
// ---------------------------------------------------------------------------------------------

fn install_bundle() {
    static INSTALLED: Once = Once::new();
    INSTALLED.call_once(|| {
        let config = CompiledAgentDefinition {
            build: None,
            compaction: CompiledAgentCompactionDefinition::default(),
            default_tools: Some(false),
            description: Some("a research agent".into()),
            experimental: None,
            name: "research".into(),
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
                context_window_tokens: Some(200_000),
                max_output_tokens: None,
                provider_options: None,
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
        let mut nodes = indexmap::IndexMap::new();
        nodes.insert(
            adam_compiler::manifest::ROOT_COMPILED_AGENT_NODE_ID.to_string(),
            CompiledModuleNodeScope { modules },
        );
        adam_runtime::runtime_session::install_bundled_compiled_artifacts(
            BundledCompiledArtifacts {
                manifest: Arc::new(manifest),
                metadata: None,
                module_map: Arc::new(CompiledModuleMap { nodes }),
            },
        );
    });
}

// ---------------------------------------------------------------------------------------------
// Parent session
// ---------------------------------------------------------------------------------------------

/// The parent's serialized context, observed when `observer` is set.
fn parent_context(observer: Option<&ActivityObserverConfig>) -> JsonObject {
    let mut context = json!({
        "eve.bundle": { "source": { "kind": "bundled" } },
        "eve.sessionId": PARENT_SESSION_ID,
        "eve.continuationToken": PARENT_TOKEN,
        "eve.mode": "conversation",
        "eve.channel": { "kind": "http" },
    })
    .as_object()
    .cloned()
    .expect("object");
    if let Some(observer) = observer {
        context.insert(
            "eve.activityObserver".into(),
            serde_json::to_value(observer).expect("observer"),
        );
    }
    context
}

/// The background `research` task entry that owns the invocation, carrying the task's recorded
/// work identity.
fn task_entry(
    task_id: &str,
    identity: Option<ActivityWorkIdentityV1>,
) -> BackgroundWorkflowToolRun {
    let mut task = WorkflowTaskPayload::new(
        task_id,
        TaskMetadata {
            kind: "subagent".into(),
            name: "research".into(),
            extra: JsonObject::new(),
        },
        TaskAgentDispatchContext::anonymous(),
    );
    task.activity_work_identity = identity;
    BackgroundWorkflowToolRun {
        call_id: task_id.into(),
        tool_name: "research".into(),
        origin: WorkflowToolRunOrigin {
            extra: Default::default(),
            turn_id: PARENT_TURN_ID.into(),
            step_index: 0,
        },
        address: WorkflowToolRunAddress {
            extra: Default::default(),
            hook_token: format!("{task_id}-inbox"),
            run_id: format!("{task_id}-run"),
        },
        task,
        extra: JsonObject::new(),
    }
}

fn parent_session(
    tasks: Vec<BackgroundWorkflowToolRun>,
    handles: Vec<AgentHandle>,
) -> HarnessSession {
    let mut session = HarnessSession {
        session_id: PARENT_SESSION_ID.into(),
        continuation_token: PARENT_TOKEN.into(),
        ..Default::default()
    };
    if !handles.is_empty() {
        session.state = Some(
            adam_harness::handles::store::set_agent_handle_store(
                session.state.as_ref(),
                &AgentHandleStore {
                    handles,
                    extra: JsonObject::new(),
                },
            )
            .expect("handle store"),
        );
    }
    for task in tasks {
        session.state = register_workflow_tool_run(
            session.state.as_ref(),
            adam_tasks::WorkflowToolRun::Background(task),
        )
        .expect("registers the task");
    }
    session
}

fn parent_state(session: &HarnessSession) -> DurableSessionState {
    create_durable_session_state(session)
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

/// Dispatches one task-owned `agent-invoke` through the installed subagent tier and returns the
/// `eve.activityObserver` the started local child's durable context carries.
async fn start_local(
    engine: &Arc<Engine>,
    task_id: &str,
    parent_observer: Option<&ActivityObserverConfig>,
    task: Option<&ActivityObserverConfig>,
) -> Option<ActivityObserverConfig> {
    let children = adam_session::child_session_runtime::default_child_session_runtime()
        .expect("the subagent runtime is installed process-wide");
    let session = parent_session(
        vec![task_entry(
            task_id,
            task.and_then(|task| task.work_identity.clone()),
        )],
        Vec::new(),
    );
    let before = events(engine, PARENT_SESSION_ID).await.len();
    let transition = children
        .apply_task_agent_request(
            &parent_context(parent_observer),
            &parent_state(&session),
            &engine.writable(PARENT_SESSION_ID, None),
            &TaskAgentRequestDelivery {
                reply_to: format!("{task_id}-reply"),
                request: WorkflowToolAgentRequest::AgentInvoke {
                    input: InternalAgentInput {
                        agent_id: None,
                        message: UserContent::Text("Find it".into()),
                        output_schema: None,
                        target: AGENT_TOOL_NAME.to_string(),
                    },
                    invocation_id: task_id.into(),
                },
                task_id: task_id.into(),
            },
            PARENT_TURN_ID,
            0,
        )
        .await
        .expect("dispatch the task-owned invocation");
    assert!(
        transition.session_state.is_some(),
        "the dispatch records the claimed handle"
    );
    let called = events(engine, PARENT_SESSION_ID)
        .await
        .into_iter()
        .skip(before)
        .find(|event| event.event_type() == "subagent.called")
        .expect("subagent.called");
    let called = serde_json::to_value(&called).expect("event json");
    let child_session_id = called["data"]["childSessionId"]
        .as_str()
        .expect("childSessionId");
    let child = engine
        .get_run(child_session_id)
        .get()
        .await
        .expect("child run");
    // `startSubagent({ taskId })` → `buildSubagentRunInput`: the child run belongs to the task
    // that started it.
    assert_eq!(
        child.input["taskId"],
        serde_json::json!(task_id),
        "the child run input carries its owning task: {}",
        child.input
    );
    assert_eq!(
        child.input["serializedContext"]["eve.channel"]["state"]["taskId"],
        serde_json::json!(task_id),
        "the child's subagent adapter state carries its owning task"
    );
    child.input["serializedContext"]
        .get("eve.activityObserver")
        .filter(|value| !value.is_null())
        .map(|value| serde_json::from_value(value.clone()).expect("observer"))
}

#[tokio::test]
async fn a_local_task_child_reports_under_the_task_observer_and_stays_disabled_without_one() {
    install_bundle();
    let registry = WorkflowRegistry::new();
    register_session_workflows(&registry);
    let engine = Engine::new(
        Arc::new(MemoryStore::new()),
        registry,
        EngineConfig::for_deployment("build:test"),
    );
    install_subagent_runtime(
        SubagentTierConfig::new(engine.clone(), RuntimeCompiledArtifactsSource::bundled())
            .with_callback_base_url("https://parent.example"),
    );

    // "keeps one task item through local child activity": the child is bound to the task's own
    // work identity, not a freshly derived child of the parent turn.
    let task = task_observer("task-a", Some("Investigator"));
    let captured = start_local(&engine, "task-a", Some(&parent_observer()), Some(&task))
        .await
        .expect("Expected child observer");
    assert_eq!(captured, task);
    let identity = captured.work_identity.expect("work identity");
    assert_eq!(identity.label.as_deref(), Some("Investigator"));
    assert_eq!(identity.name.as_deref(), Some("research"));
    assert_eq!(identity.parent_id, Some(root_identity().id));

    // "keeps local observation disabled without an observer".
    assert_eq!(start_local(&engine, "task-b", None, None).await, None);
}

// ---------------------------------------------------------------------------------------------
// Continuation: "rebinds local child progress after task A settled"
// ---------------------------------------------------------------------------------------------

/// A local runtime that records every command dispatched to a session and accepts it.
#[derive(Default)]
struct RecordingRuntime {
    dispatched: Mutex<Vec<SessionCommand>>,
}

#[async_trait::async_trait]
impl Runtime for RecordingRuntime {
    async fn create_session(
        &self,
        _input: RunInput,
    ) -> Result<RunHandle, adam_definitions::BoxError> {
        Err("not used".into())
    }
    async fn dispatch_continuation(
        &self,
        _continuation_token: &str,
        _command: SessionCommand,
    ) -> Result<SessionCommandResult, adam_definitions::BoxError> {
        Err("not used".into())
    }
    async fn dispatch_session(
        &self,
        _session_id: &str,
        command: SessionCommand,
    ) -> Result<SessionCommandResult, adam_definitions::BoxError> {
        self.dispatched.lock().unwrap().push(command);
        Ok(SessionCommandResult::Send(
            SessionSendCommandResult::Accepted {
                session_id: "child-session".into(),
                delivery_id: None,
            },
        ))
    }
    async fn resolve_continuation(
        &self,
        _continuation_token: &str,
    ) -> Result<Option<ResolvedContinuation>, adam_definitions::BoxError> {
        Ok(None)
    }
    async fn get_event_stream(
        &self,
        _session_id: &str,
        _options: GetEventStreamOptions,
    ) -> Result<EventStream, adam_definitions::BoxError> {
        Err("not used".into())
    }
    async fn get_stream_tail_index(
        &self,
        _session_id: &str,
    ) -> Result<i64, adam_definitions::BoxError> {
        Ok(-1)
    }
}

#[tokio::test]
async fn a_continuation_rebinds_local_child_progress_to_the_next_task() {
    install_bundle();
    let bundle = adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &RuntimeCompiledArtifactsSource::bundled(),
        None,
    )
    .await
    .expect("bundle");
    let original = task_observer("task-a", None);
    let b = task_observer("task-b", None);

    // Task B owns a claim on the agent task A started; its recorded identity is B's.
    let handle = AgentHandle::Claimed {
        identity: AgentIdentity {
            id: "agent-1".into(),
            name: "research".into(),
            node_id: "root".into(),
        },
        operation_id: "operation-b".into(),
        call_id: Some("task-b".into()),
        address: AgentAddress::Local {
            session_id: "child-session".into(),
            continuation_token: "child-token".into(),
        },
        owner_id: "task-b".into(),
    };
    let session = parent_session(
        vec![task_entry("task-b", b.work_identity.clone())],
        vec![handle],
    );
    let activity_work_identity = task_activity_work_identity(&session, Some("task-b"));
    assert_eq!(activity_work_identity, b.work_identity);

    let ctx = adam_context::deserialize_context(parent_context(Some(&parent_observer())))
        .await
        .expect("context");
    let action: adam_protocol::RuntimeAgentDispatchRequest = serde_json::from_value(json!({
        "kind": "subagent-call",
        "callId": "task-b",
        "description": "Research",
        "input": { "message": "Find it" },
        "name": "research",
        "nodeId": "root",
        "subagentName": "research",
    }))
    .expect("action");
    let runtime = Arc::new(RecordingRuntime::default());
    let http = adam_subagents::http::ReqwestRemoteHttp::new(reqwest::Client::new());
    let dispatched = dispatch_agent_invocation(DispatchAgentInvocation {
        activity_work_identity,
        bundle: &bundle,
        ctx: &ctx,
        callback_base_url: Some("https://parent.example"),
        entry: OwnerAgentDispatchPlanEntry::Resume {
            action,
            agent_id: "agent-1".into(),
            dynamic_remote_agent: None,
        },
        owner_id: "task-b",
        reply_to: "task-b-reply",
        session,
        session_id: PARENT_SESSION_ID,
        turn_id: PARENT_TURN_ID,
        sequence: 0,
        task_id: Some("task-b".into()),
        local_runtime: runtime.clone() as SharedRuntime,
        http: &http,
        dynamic_credentials: None,
        start: Box::new(|_, _, _| Box::pin(async { unreachable!("a resume never starts") })),
    })
    .await;
    assert!(
        matches!(dispatched, AgentInvocationDispatchResult::Dispatched { .. }),
        "{dispatched:?}"
    );

    let dispatched = runtime.dispatched.lock().unwrap().clone();
    let [SessionCommand::Send(send)] = dispatched.as_slice() else {
        panic!("expected one send, got {dispatched:?}");
    };
    let caller = send.caller.clone().expect("caller");
    assert_eq!(caller.activity_observer.as_ref(), Some(&b));

    // `bindTurnCallerContextStep`: the child's next turn reports under task B.
    let context = bind_turn_caller_context(
        &caller,
        json!({
            "eve.activityObserver": original,
            "eve.channel": {
                "kind": adam_subagents::adapter_state::SUBAGENT_ADAPTER_KIND,
                "state": {
                    "callId": "task-a",
                    "parentContinuationToken": PARENT_TOKEN,
                    "parentSessionId": PARENT_SESSION_ID,
                    "subagentName": "research",
                },
            },
        })
        .as_object()
        .cloned()
        .expect("object"),
    )
    .expect("bind");
    let rebound: ActivityObserverConfig =
        serde_json::from_value(context["eve.activityObserver"].clone()).expect("observer");
    assert_eq!(rebound, b);
}
