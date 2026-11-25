//! Task-owned subagent activity (`execution/tools/subagent/task-activity.integration.test.ts`).
//!
//! A generated subagent task records an `activityWorkIdentity` of its own
//! (`deriveBackgroundTaskActivityObserver`). Every agent the task dispatches — a fresh start or a
//! continuation of an existing agent — must report its activity under that task identity, bound
//! to the parent's observer sink (`dispatchTaskAgentInvocationStep` → `dispatchAgentInvocation`'s
//! `taskActivityObserver`), so the parent's activity tree keeps one task item for the task and
//! its child's work.
//!
//! Ported: the observer a local or remote child receives on start (with and without a parent
//! observer), the activity snapshot that start and settlement leave behind
//! (`reduceActivityBatch` / `projectSessionActivity`, now available from
//! `adam_session::session_activity` / `adam_session::session_activity_projection`), and the
//! observer + snapshot a continuation rebinds the child to, for both a completed and a cancelled
//! task A. Remote starts use the actual Engine task-owner dispatch and private attempt log;
//! the remote rebind path is driven directly through
//! [`dispatch_to_claimed_agent_address`], eve's own `dispatchToClaimedAgentAddress`.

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
use adam_protocol::activity::{
    ActivityBatchV1, ActivityEventV1, ActivityVersion1, ActivityWorkIdentityV1, ActivityWorkKind,
    ActivityWorkPhase,
};
use adam_protocol::{
    ActivityObserverConfig, GetEventStreamOptions, InternalAgentInput, JsonObject,
    RuntimeAgentDispatchRequest, SessionCommand, SessionCommandResult, SessionSendCommandResult,
    StreamEvent, TaskAgentRequestDelivery, TaskMetadata, TaskView, TurnCaller, TurnReplyTo,
    UserContent, WorkflowToolAgentRequest,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_session::BundledCompiledArtifacts;
use adam_runtime::subagent_registry::{RuntimeRegisteredSubagent, RuntimeSubagentRegistry};
use adam_runtime::types::{ResolvedRuntimeDelegationNode, ResolvedRuntimeRemoteAgentNode};
use adam_session::child_session_runtime::ChildSessionRuntime;
use adam_session::durable_session_store::{DurableSessionState, create_durable_session_state};
use adam_session::session_activity::{create_activity_snapshot, reduce_activity_batch};
use adam_session::session_activity_projection::{
    ProjectSessionActivityInput, project_session_activity,
};
use adam_session::tasks::child::notify::project_task_activity;
use adam_session::workflow_registry::register_session_workflows;
use adam_subagents::child_runtime::SubagentTierConfig;
use adam_subagents::handle_dispatch::{
    AgentReplyTarget, DispatchOutcome, DispatchToClaimedAgentAddress,
    dispatch_to_claimed_agent_address,
};
use adam_subagents::http::{HttpRequest, HttpResponse, HttpResult, RemoteHttp};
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

const AT: &str = "2026-01-01T00:00:00.000Z";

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
// Activity snapshot (`reduceActivityBatch` / `projectSessionActivity` / `projectTaskActivity`,
// eve's `apply` / `project` / `taskEvents` test helpers).
// ---------------------------------------------------------------------------------------------

fn stream_event(value: serde_json::Value) -> StreamEvent {
    serde_json::from_value(value).expect("a valid stream event")
}

/// eve's `turn(type, turnId)`.
fn turn_stream_event(kind: &str, turn_id: &str) -> StreamEvent {
    stream_event(json!({
        "type": kind,
        "data": { "sequence": 0, "turnId": turn_id },
        "meta": { "id": format!("{kind}:{turn_id}"), "at": AT },
    }))
}

/// eve's `tool(type, turnId)`.
fn tool_stream_event(kind: &str, turn_id: &str) -> StreamEvent {
    let data = match kind {
        "actions.requested" => json!({
            "turnId": turn_id,
            "sequence": 1,
            "stepIndex": 0,
            "actions": [{ "kind": "tool-call", "callId": "search-call", "toolName": "search", "input": {} }],
        }),
        "action.result" => json!({
            "turnId": turn_id,
            "sequence": 1,
            "stepIndex": 0,
            "status": "completed",
            "result": {
                "kind": "tool-result",
                "callId": "search-call",
                "toolName": "search",
                "output": "Found it",
            },
        }),
        other => unreachable!("unexpected tool event kind {other}"),
    };
    stream_event(
        json!({ "type": kind, "data": data, "meta": { "id": format!("{kind}:{turn_id}"), "at": AT } }),
    )
}

/// eve's `taskView(callId, status)`, the `view` argument of `taskEvents`.
fn task_view(call_id: &str, status: &str) -> TaskView {
    let value = match status {
        "working" => json!({
            "taskId": call_id,
            "metadata": { "kind": "subagent", "name": "research" },
            "status": "working",
        }),
        "completed" => json!({
            "taskId": call_id,
            "metadata": { "kind": "subagent", "name": "research" },
            "status": "completed",
            "lastOutput": { "type": "result", "data": "Done" },
        }),
        "cancelled" => json!({
            "taskId": call_id,
            "metadata": { "kind": "subagent", "name": "research" },
            "status": "cancelled",
        }),
        other => unreachable!("unexpected task status {other}"),
    };
    serde_json::from_value(value).expect("a valid task view")
}

/// eve's `apply(snapshot, events)`.
fn apply(
    snapshot: &adam_protocol::activity::ActivitySnapshotV1,
    events: Vec<ActivityEventV1>,
) -> adam_protocol::activity::ActivitySnapshotV1 {
    reduce_activity_batch(
        snapshot,
        &ActivityBatchV1 {
            events,
            version: ActivityVersion1,
        },
    )
}

/// eve's `project(event, observer, sessionId)`.
fn project(
    event: &StreamEvent,
    observer: &ActivityObserverConfig,
    session_id: &str,
) -> Vec<ActivityEventV1> {
    project_session_activity(ProjectSessionActivityInput {
        event,
        root_turn_id: None,
        session_id,
        suppress_root_settlement: false,
        work_identity: observer.work_identity.as_ref(),
    })
}

/// eve's `taskEvents(observer, status)`.
fn task_events(observer: &ActivityObserverConfig, status: &str) -> Vec<ActivityEventV1> {
    let call_id = observer
        .work_identity
        .as_ref()
        .and_then(|work| work.call_id.as_deref())
        .expect("a task observer carries its call id");
    project_task_activity(Some(observer), AT, &task_view(call_id, status))
}

/// eve's `initialSnapshot()`.
fn initial_snapshot() -> adam_protocol::activity::ActivitySnapshotV1 {
    apply(
        &create_activity_snapshot(),
        project(
            &turn_stream_event("turn.started", PARENT_TURN_ID),
            &parent_observer(),
            PARENT_SESSION_ID,
        ),
    )
}

/// Walks the snapshot through one task's child activity and settlement exactly as eve's "keeps
/// one task item through %s child activity and settlement" does: work starts, a tool call runs
/// under the child, the child turn completes without settling the task work, the task settles,
/// and the parent's own turn completes.
fn assert_keeps_one_task_item_through_child_activity_and_settlement(
    task: &ActivityObserverConfig,
    captured: &ActivityObserverConfig,
) {
    let task_work_id = task
        .work_identity
        .as_ref()
        .expect("task identity")
        .id
        .clone();
    let mut snapshot = apply(&initial_snapshot(), task_events(task, "working"));
    snapshot = apply(
        &snapshot,
        project(
            &turn_stream_event("turn.started", "child-turn"),
            captured,
            "child",
        ),
    );
    snapshot = apply(
        &snapshot,
        project(
            &tool_stream_event("actions.requested", "child-turn"),
            captured,
            "child",
        ),
    );
    assert_eq!(snapshot.work.len(), 2, "{:?}", snapshot.work);
    let work = snapshot.work.get(&task_work_id).expect("task work item");
    assert_eq!(work.identity.kind, ActivityWorkKind::Task);
    assert_eq!(
        work.identity.parent_id.as_deref(),
        Some(root_identity().id.as_str())
    );
    assert_eq!(work.phase, ActivityWorkPhase::Running);
    assert_eq!(snapshot.actions.len(), 1, "{:?}", snapshot.actions);
    let action = snapshot.actions.values().next().expect("one action");
    assert_eq!(action.identity.parent_work_id, task_work_id);
    assert_eq!(
        action.phase,
        adam_protocol::activity::ActivityActionPhase::Running
    );

    snapshot = apply(
        &snapshot,
        project(
            &tool_stream_event("action.result", "child-turn"),
            captured,
            "child",
        ),
    );
    snapshot = apply(
        &snapshot,
        project(
            &turn_stream_event("turn.completed", "child-turn"),
            captured,
            "child",
        ),
    );
    assert_eq!(
        snapshot
            .work
            .get(&task_work_id)
            .expect("task work item")
            .phase,
        ActivityWorkPhase::Running,
        "the child's own turn completing does not settle the task's work"
    );

    snapshot = apply(&snapshot, task_events(task, "completed"));
    snapshot = apply(
        &snapshot,
        project(
            &turn_stream_event("turn.completed", PARENT_TURN_ID),
            &parent_observer(),
            PARENT_SESSION_ID,
        ),
    );
    assert!(
        snapshot
            .work
            .values()
            .all(|work| work.phase == ActivityWorkPhase::Completed),
        "{:?}",
        snapshot.work
    );
    assert!(
        snapshot
            .actions
            .values()
            .all(|action| action.phase == adam_protocol::activity::ActivityActionPhase::Completed),
        "{:?}",
        snapshot.actions
    );
}

/// eve's snapshot assertions in "rebinds %s child progress after task A is %s": task A's own
/// action settles at its turn's outcome while task B's freshly rebound turn starts running, and
/// the two tasks land at their expected terminal/running phases.
///
/// adam's snapshot is a `BTreeMap`, not eve's insertion-ordered object, so the two actions are
/// matched by their `parentWorkId` rather than by position (the module doc on
/// `adam_session::session_activity` already notes this ordering difference).
fn assert_rebinds_child_progress_after_task_a_settles(
    a: &ActivityObserverConfig,
    b: &ActivityObserverConfig,
    rebound: &ActivityObserverConfig,
    status: &str,
) {
    let a_id = a
        .work_identity
        .as_ref()
        .expect("task a identity")
        .id
        .clone();
    let b_id = b
        .work_identity
        .as_ref()
        .expect("task b identity")
        .id
        .clone();
    let mut snapshot = apply(&initial_snapshot(), task_events(a, "working"));
    snapshot = apply(
        &snapshot,
        project(
            &tool_stream_event("actions.requested", "first-turn"),
            a,
            "child",
        ),
    );
    snapshot = apply(
        &snapshot,
        project(
            &tool_stream_event("action.result", "first-turn"),
            a,
            "child",
        ),
    );
    snapshot = apply(&snapshot, task_events(a, status));
    snapshot = apply(&snapshot, task_events(b, "working"));
    snapshot = apply(
        &snapshot,
        project(
            &turn_stream_event("turn.started", "second-turn"),
            rebound,
            "child",
        ),
    );
    snapshot = apply(
        &snapshot,
        project(
            &tool_stream_event("actions.requested", "second-turn"),
            rebound,
            "child",
        ),
    );

    let expected_status = match status {
        "completed" => ActivityWorkPhase::Completed,
        "cancelled" => ActivityWorkPhase::Cancelled,
        other => unreachable!("unexpected status {other}"),
    };
    assert_eq!(
        snapshot.work.get(&a_id).map(|work| work.phase),
        Some(expected_status),
        "status={status}: {:?}",
        snapshot.work
    );
    assert_eq!(
        snapshot.work.get(&b_id).map(|work| work.phase),
        Some(ActivityWorkPhase::Running),
        "status={status}: {:?}",
        snapshot.work
    );
    let actions: Vec<_> = snapshot.actions.values().collect();
    assert_eq!(actions.len(), 2, "status={status}: {:?}", snapshot.actions);
    let action_a = actions
        .iter()
        .find(|action| action.identity.parent_work_id == a_id)
        .unwrap_or_else(|| panic!("status={status}: no action for task a in {actions:?}"));
    assert_eq!(
        action_a.phase,
        adam_protocol::activity::ActivityActionPhase::Completed,
        "status={status}"
    );
    let action_b = actions
        .iter()
        .find(|action| action.identity.parent_work_id == b_id)
        .unwrap_or_else(|| panic!("status={status}: no action for task b in {actions:?}"));
    assert_eq!(
        action_b.phase,
        adam_protocol::activity::ActivityActionPhase::Running,
        "status={status}"
    );
}

// ---------------------------------------------------------------------------------------------
// Bundle: one tool-less root agent; `agent()` self-delegation starts another instance of it.
// ---------------------------------------------------------------------------------------------

fn install_bundle() {
    static INSTALLED: Once = Once::new();
    INSTALLED.call_once(|| {
        let config = CompiledAgentDefinition {
            has_approval: false,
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
        let manifest = create_compiled_agent_manifest(
            CreateCompiledAgentResourcesInput {
                agent_root: "/app/agent".into(),
                app_root: "/app".into(),
                bindings,
                remote_agents: vec![adam_compiler::manifest::CompiledRemoteAgentNode {
                    remote_protocol:
                        adam_definitions::subagent::RemoteAgentProtocol::NativeUnversioned,
                    backing: adam_compiler::manifest::ResourceBacking {
                        kind: adam_compiler::manifest::ResourceBackingKind,
                        source_path: "remote-agents/research.rs".into(),
                    },
                    binding: binding("remote-agents/research.rs", true),
                    description: "a research agent".into(),
                    entry_path: "remote-agents/research.rs".into(),
                    logical_path: "remote-agents/research.rs".into(),
                    name: "research".into(),
                    node_id: "remoteAgents/research".into(),
                    owner: adam_compiler::source_graph::AgentSourceOwner::Application,
                    parent_node_id: adam_compiler::manifest::ROOT_COMPILED_AGENT_NODE_ID.into(),
                    path: "/eve/v1/session".into(),
                    root_path: "/app/agent".into(),
                    source_id: "remote-research".into(),
                    source_kind: Default::default(),
                    export_name: None,
                    output_schema: None,
                    tool: None,
                    url: Some("https://remote.example/eve/v1".into()),
                }],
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
        modules.insert(
            "remote-research".into(),
            adam_compiler::namespace::ModuleNamespace::default_export(
                adam_definitions::Export::Subagent(
                    adam_definitions::subagent::SubagentExport::Remote(Arc::new(
                        adam_definitions::subagent::define_remote_agent(
                            adam_definitions::subagent::RemoteAgentInput {
                                description: "a research agent".into(),
                                url: Some("https://remote.example/eve/v1".into()),
                                ..Default::default()
                            },
                        ),
                    )),
                ),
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
        "eve.auth": null,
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
                        model: None,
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
    let identity = captured.work_identity.clone().expect("work identity");
    assert_eq!(identity.label.as_deref(), Some("Investigator"));
    assert_eq!(identity.name.as_deref(), Some("research"));
    assert_eq!(identity.parent_id, Some(root_identity().id));

    // "keeps one task item through local child activity and settlement".
    assert_keeps_one_task_item_through_child_activity_and_settlement(&task, &captured);

    // "keeps local observation disabled without an observer".
    assert_eq!(start_local(&engine, "task-b", None, None).await, None);
}

// ---------------------------------------------------------------------------------------------
// A recording `RemoteHttp` double, answering every request with a constant status/body and
// recording the request bodies sent, so the observer/callback fields a remote start or
// continuation request carries can be inspected the way eve inspects its mocked
// `startRemoteAgentSession`/`continueRemoteAgentSession` call arguments.
// ---------------------------------------------------------------------------------------------

struct RecordingHttp {
    requests: Mutex<Vec<HttpRequest>>,
    status: u16,
    body: String,
}

impl RecordingHttp {
    fn constant(status: u16, body: impl Into<String>) -> Self {
        RecordingHttp {
            requests: Mutex::new(Vec::new()),
            status,
            body: body.into(),
        }
    }
    fn last_body(&self) -> Option<serde_json::Value> {
        self.requests
            .lock()
            .expect("not poisoned")
            .last()?
            .body
            .as_deref()
            .and_then(|body| serde_json::from_str(body).ok())
    }
}

impl RemoteHttp for RecordingHttp {
    fn send<'a>(
        &'a self,
        request: HttpRequest,
    ) -> adam_definitions::BoxFuture<'a, HttpResult<HttpResponse>> {
        self.requests.lock().expect("not poisoned").push(request);
        let status = self.status;
        let body = self.body.clone();
        Box::pin(async move { Ok(HttpResponse { status, body }) })
    }
}

// ---------------------------------------------------------------------------------------------
// Remote start: same observer/snapshot assertions, through the actual Engine task owner and
// private dispatch attempt. A direct static start without that ownership must fail closed.
// ---------------------------------------------------------------------------------------------

fn remote_registry() -> RuntimeSubagentRegistry {
    let mut registry = RuntimeSubagentRegistry::default();
    registry.subagents_by_node_id.insert(
        "remoteAgents/research".into(),
        RuntimeRegisteredSubagent {
            definition: ResolvedRuntimeDelegationNode::Remote(ResolvedRuntimeRemoteAgentNode {
                remote_protocol: adam_definitions::subagent::RemoteAgentProtocol::NativeUnversioned,
                name: "research".into(),
                node_id: "remoteAgents/research".into(),
                description: "a research agent".into(),
                auth: None,
                forward_principal: false,
                headers: None,
                output_schema: None,
                path: "/eve/v1/session".into(),
                tool: None,
                url: "https://remote.example/eve/v1".into(),
                source: ModuleSourceRef::new("agent", "remote-agents/research"),
            }),
            prepared: None,
        },
    );
    registry
}

/// Dispatches one task-owned remote start and returns the `activityObserver` the request body
/// carries, mirroring [`start_local`] through the actual task-owner dispatch.
async fn start_remote(
    call_id: &str,
    task: Option<&ActivityObserverConfig>,
) -> Option<ActivityObserverConfig> {
    remote_start_body(call_id, task, None)
        .await
        .get("activityObserver")
        .filter(|value| !value.is_null())
        .map(|value| serde_json::from_value(value.clone()).expect("observer"))
}

async fn remote_start_body(
    call_id: &str,
    task: Option<&ActivityObserverConfig>,
    capabilities: Option<adam_protocol::SessionCapabilities>,
) -> serde_json::Value {
    install_bundle();
    let registry = WorkflowRegistry::new();
    registry.register_fn("remote-activity-parent", |_, _| {
        Box::pin(async { Ok(json!(null)) })
    });
    let engine = Engine::new(Arc::new(MemoryStore::new()), registry, Default::default());
    engine
        .start(
            "remote-activity-parent",
            json!(null),
            adam_workflow::StartOptions {
                run_id: Some(PARENT_SESSION_ID.into()),
                ..Default::default()
            },
        )
        .await
        .expect("parent run");
    let http = Arc::new(RecordingHttp::constant(
        200,
        json!({"ok":true,"sessionId":"remote-session","status":"accepted"}).to_string(),
    ));
    let mut config =
        SubagentTierConfig::new(engine.clone(), RuntimeCompiledArtifactsSource::bundled())
            .with_callback_base_url("https://parent.example");
    config.http = http.clone();
    let children = adam_subagents::runtime::SubagentChildRuntime::new(config);
    let parent_observer = task.map(|_| parent_observer());
    let session = parent_session(
        vec![task_entry(
            call_id,
            task.and_then(|task| task.work_identity.clone()),
        )],
        Vec::new(),
    );
    let mut context = parent_context(parent_observer.as_ref());
    if let Some(capabilities) = capabilities {
        context.insert(
            adam_context::keys::CAPABILITIES_KEY.name().into(),
            serde_json::to_value(capabilities).unwrap(),
        );
    }
    let transition = children
        .apply_task_agent_request(
            &context,
            &parent_state(&session),
            &engine.writable(PARENT_SESSION_ID, None),
            &TaskAgentRequestDelivery {
                reply_to: format!("{call_id}-reply"),
                request: WorkflowToolAgentRequest::AgentInvoke {
                    input: InternalAgentInput {
                        model: None,
                        agent_id: None,
                        message: UserContent::Text("Find it".into()),
                        output_schema: None,
                        target: "research".into(),
                    },
                    invocation_id: call_id.into(),
                },
                task_id: call_id.into(),
            },
            PARENT_TURN_ID,
            0,
        )
        .await
        .expect("real task-owner remote dispatch");
    assert!(
        transition.session_state.is_some(),
        "the owner retains the child handle"
    );
    assert_eq!(http.requests.lock().unwrap().len(), 1);
    http.last_body().expect("remote create body")
}

#[tokio::test]
async fn a_remote_task_child_reports_under_the_task_observer_and_stays_disabled_without_one() {
    // "keeps one task item through remote child activity and settlement": the child is bound to
    // the task's own work identity, exactly like the local case.
    let task = task_observer("task-a", Some("Investigator"));
    let captured = start_remote("task-a", Some(&task))
        .await
        .expect("Expected child observer");
    assert_eq!(captured, task);
    assert_keeps_one_task_item_through_child_activity_and_settlement(&task, &captured);

    // "keeps remote observation disabled without an observer".
    assert_eq!(start_remote("task-b", None).await, None);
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
                receipt: None,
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

/// eve's "rebinds %s child progress after task A is %s", the local half.
#[tokio::test]
async fn a_continuation_rebinds_local_child_progress_to_the_next_task() {
    for status in ["completed", "cancelled"] {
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
            child_bindings: None,
            allowance: None,
            start: Box::new(|_, _, _| Box::pin(async { unreachable!("a resume never starts") })),
        })
        .await;
        assert!(
            matches!(dispatched, AgentInvocationDispatchResult::Dispatched { .. }),
            "status={status}: {dispatched:?}"
        );

        let dispatched = runtime.dispatched.lock().unwrap().clone();
        let [SessionCommand::Send(send)] = dispatched.as_slice() else {
            panic!("status={status}: expected one send, got {dispatched:?}");
        };
        let caller = send.caller.clone().expect("caller");
        assert_eq!(
            caller.activity_observer.as_ref(),
            Some(&b),
            "status={status}"
        );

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
        assert_eq!(rebound, b, "status={status}");

        assert_rebinds_child_progress_after_task_a_settles(&original, &b, &rebound, status);
    }
}

/// eve's "rebinds %s child progress after task A is %s", the remote half — driven directly
/// through [`dispatch_to_claimed_agent_address`], eve's own `dispatchToClaimedAgentAddress`,
/// rather than the full owner-invocation dispatch the local half exercises (the local half
/// already covers that broader path; this one is specifically about the claimed-continuation
/// delivery both kinds share).
#[tokio::test]
async fn a_continuation_rebinds_remote_child_progress_to_the_next_task() {
    for status in ["completed", "cancelled"] {
        let original = task_observer("task-a", None);
        let b = task_observer("task-b", None);

        let handle = AgentHandle::Claimed {
            identity: AgentIdentity {
                id: "agent-1".into(),
                name: "research".into(),
                node_id: "remoteAgents/research".into(),
            },
            operation_id: "operation-b".into(),
            call_id: Some("task-b".into()),
            address: AgentAddress::Remote {
                session_id: "remote-session".into(),
                url: "https://remote.example/eve/v1".into(),
                callback_base_url: "https://parent.example".into(),
                credential_resolver: None,
            },
            owner_id: "task-b".into(),
        };
        let action = RuntimeAgentDispatchRequest::RemoteAgentCall {
            call_id: "task-b".into(),
            description: "Research".into(),
            input: {
                let mut input = JsonObject::new();
                input.insert("message".into(), json!("Find it"));
                input
            },
            name: "research".into(),
            node_id: "remoteAgents/research".into(),
            remote_agent_name: "research".into(),
        };
        let session = HarnessSession {
            session_id: PARENT_SESSION_ID.into(),
            continuation_token: PARENT_TOKEN.into(),
            ..Default::default()
        };
        let registry = remote_registry();
        let http = RecordingHttp::constant(200, json!({ "ok": true }).to_string());

        let outcome = dispatch_to_claimed_agent_address(DispatchToClaimedAgentAddress {
            activity_observer: Some(b.clone()),
            action: &action,
            auth: None,
            parent_position: None,
            registry: &registry,
            child_bindings: None,
            bundle: None,
            current_session: session.clone(),
            handle: &handle,
            reply: AgentReplyTarget::Reply {
                parent_token: "task-b-reply".into(),
                task_id: Some("task-b".into()),
            },
            local_runtime: Arc::new(RecordingRuntime::default()) as SharedRuntime,
            http: &http,
        })
        .await;
        assert!(
            matches!(outcome, DispatchOutcome::Called { .. }),
            "status={status}: {outcome:?}"
        );

        // eve: `parseActivityObserverField(request.activityObserver)` +
        // `validateActivityObserverBinding`; adam's request body carries the same observer
        // untransformed, so a direct deserialize-and-compare is equivalent.
        let body = http.last_body().expect("continue request body");
        let observer_value = body
            .get("activityObserver")
            .cloned()
            .filter(|value| !value.is_null())
            .expect("activityObserver");
        let parsed: ActivityObserverConfig =
            serde_json::from_value(observer_value).expect("observer");
        assert_eq!(parsed, b, "status={status}");

        // eve reconstructs `caller` from the callback fields the continue request carried; adam's
        // `RemoteAgentCallback` is the same shape.
        let callback = &body["callback"];
        let caller = TurnCaller {
            activity_observer: Some(parsed),
            call_id: callback["callId"].as_str().expect("callId").to_string(),
            subagent_name: callback["subagentName"]
                .as_str()
                .expect("subagentName")
                .to_string(),
            task_id: callback["taskId"].as_str().map(str::to_string),
            reply_to: TurnReplyTo::Callback {
                token: callback["token"].as_str().expect("token").to_string(),
                url: callback["url"].as_str().expect("url").to_string(),
            },
        };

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
        assert_eq!(rebound, b, "status={status}");

        assert_rebinds_child_progress_after_task_a_settles(&original, &b, &rebound, status);
    }
}

#[tokio::test]
async fn remote_create_preserves_native_parent_capabilities() {
    for request_input in [Some(true), Some(false), None] {
        let capabilities = adam_protocol::SessionCapabilities { request_input };
        let body = remote_start_body("capabilities", None, Some(capabilities)).await;
        assert_eq!(
            body["capabilities"],
            serde_json::to_value(capabilities).unwrap()
        );
    }
    assert_eq!(
        remote_start_body("absent", None, None).await["capabilities"],
        json!({})
    );
}
