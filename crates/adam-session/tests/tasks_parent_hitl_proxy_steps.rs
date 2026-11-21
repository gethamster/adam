//! Port of eve's `execution/tasks/parent/hitl-proxy-steps.test.ts`: `describe("recordTaskInputRequestStep")`
//! and `describe("recordTerminalTaskViewsStep")`.
//!
//! `record_task_input_request` (`crates/adam-session/src/tasks/parent/hitl_proxy_steps.rs`) is a
//! plain sync function over `DurableSessionState` — it needs no `WorkflowCtx`/engine at all, so
//! this file builds session-state fixtures directly with `register_workflow_tool_run` /
//! `create_durable_session_state` rather than eve's `vi.mock(#execution/durable-session-store.js)`
//! + `createTestSessionState` combination.
//!
//! `describe("recordTerminalTaskViewsStep")`'s cases run against a real `Engine`-backed
//! `SessionStateCursor` (the `support::run_ctx` harness). The first ("records an owned outcome and
//! releases its agent lease and input routes") uses a minimal fake `ChildSessionRuntime` that only
//! overrides `release_workflow_agent_owner`, reusing the production `ReleaseOwner` state transform
//! rather than eve's mocked machinery, since this crate cannot depend on `adam-subagents`.
//!
//! The second ("settles instrumentation from an accepted terminal task view") stands in for eve's
//! mocked `bindSessionInstrumentation` with a recording `SessionInstrumentationInstaller` — the
//! host-installed seam `adam-instrumentation-runtime` implements — and for eve's mocked
//! `getCompiledRuntimeAgentBundle` with a bundled compiled artifact whose turn agent is
//! `parent-agent`. eve returns `subagentCompletions` (empty for this `tool` task); adam writes
//! `subagent.completed` straight onto the session stream and only for a `subagent` task, so that
//! half has no return value to assert. eve's `serializedContext` identity check becomes: the
//! context the runtime wrote to while binding is re-serialized onto the cursor.

#[path = "support/mod.rs"]
mod support;

use adam_harness::handles::store::{
    AgentAddress, AgentHandle, AgentHandleStore, AgentIdentity, set_agent_handle_store,
};
use adam_harness::proxy_input_requests::{
    ProxyInputRequest, get_proxy_input_requests, upsert_proxy_input_request_state,
};
use adam_harness::types::HarnessSession;
use adam_protocol::{
    InputRequest, InputRequestKind, JsonObject, TaskInputRequestDelivery, TaskResultOutput,
    TaskView, TaskViewState, ToolCallActionRequest, ToolCallKind,
};
use adam_session::child_session_runtime::{
    ChildSessionRuntime, SessionStateTransition as ChildSessionStateTransition,
};
use adam_session::durable_session_store::create_durable_session_state;
use adam_session::session::state_cursor::SessionStateCursor;
use adam_session::session_inbox::SessionInbox;
use adam_session::tasks::parent::hitl_proxy_steps::{
    RecordedTaskInputRequest, record_task_input_request, record_terminal_task_views,
};
use adam_tasks::workflow_tool_runs::{
    BackgroundWorkflowToolRun, TaskAgentDispatchContext, WorkflowTaskPayload, WorkflowToolRun,
    WorkflowToolRunAddress, WorkflowToolRunOrigin, register_workflow_tool_run,
};

fn task_metadata() -> adam_protocol::TaskMetadata {
    adam_protocol::TaskMetadata {
        kind: "tool".to_string(),
        name: "export".to_string(),
        extra: Default::default(),
    }
}

fn session_with_task(outcome: Option<serde_json::Value>) -> HarnessSession {
    session_with_observed_task(outcome, None)
}

/// [`session_with_task`] whose task recorded an activity work identity at dispatch.
fn session_with_observed_task(
    outcome: Option<serde_json::Value>,
    activity_work_identity: Option<adam_protocol::activity::ActivityWorkIdentityV1>,
) -> HarnessSession {
    let session = HarnessSession {
        session_id: "parent-session".to_string(),
        continuation_token: "parent-token".to_string(),
        ..Default::default()
    };
    let mut task = WorkflowTaskPayload::new(
        "task-1",
        task_metadata(),
        TaskAgentDispatchContext::anonymous(),
    );
    task.outcome = outcome;
    task.activity_work_identity = activity_work_identity;
    let entry = WorkflowToolRun::Background(BackgroundWorkflowToolRun {
        call_id: "task-1".to_string(),
        tool_name: "export".to_string(),
        origin: WorkflowToolRunOrigin {
            extra: Default::default(),
            turn_id: "turn-1".to_string(),
            step_index: 0,
        },
        address: WorkflowToolRunAddress {
            extra: Default::default(),
            hook_token: "task-token".to_string(),
            run_id: "task-run".to_string(),
        },
        task,
        extra: adam_protocol::JsonObject::new(),
    });
    let state = register_workflow_tool_run(session.state.as_ref(), entry)
        .expect("registers the fixture task");
    HarnessSession { state, ..session }
}

fn request_delivery(request_id: &str) -> TaskInputRequestDelivery {
    let request = InputRequest {
        action: ToolCallActionRequest {
            parent_call_id: None,
            call_id: "call-1".to_string(),
            input: adam_protocol::JsonObject::new(),
            kind: ToolCallKind,
            tool_name: "export".to_string(),
        },
        allow_freeform: None,
        display: None,
        kind: InputRequestKind::Question,
        options: None,
        prompt: "Continue?".to_string(),
        request_id: request_id.to_string(),
    };
    TaskInputRequestDelivery {
        input_source: None,
        request_owner: None,
        reply_to: "reply-to".to_string(),
        sequence: 0,
        step_index: 2,
        task_id: "task-1".to_string(),
        turn_id: "turn-1".to_string(),
        request: Some(serde_json::to_value(request).expect("serializes")),
        requests: None,
    }
}

#[test]
fn records_a_generic_workflow_answer_route_for_a_parent_owned_task() {
    let session = session_with_task(None);
    let session_state = create_durable_session_state(&session);
    let delivery = request_delivery("req-1");

    let recorded = record_task_input_request(&delivery, &session_state).expect("record succeeds");
    let RecordedTaskInputRequest::Accepted {
        request,
        session_state,
        ..
    } = recorded
    else {
        panic!("expected the request to be accepted");
    };

    let parent_request_id = request
        .request
        .as_ref()
        .and_then(|value| value.get("requestId"))
        .and_then(|value| value.as_str())
        .expect("recorded request carries a parent-namespaced requestId");
    assert_eq!(parent_request_id, "task-1:req-1");

    let proxy =
        adam_harness::proxy_input_requests::get_proxy_input_requests(session_state.session_state());
    let entry = proxy
        .get("task-1:req-1")
        .expect("the parent-namespaced route is recorded");
    assert_eq!(entry.child_continuation_token, "reply-to");
    assert_eq!(entry.child_request_id.as_deref(), Some("req-1"));
    assert_eq!(entry.task_id.as_deref(), Some("task-1"));
}

#[test]
fn rejects_a_late_input_request_after_parent_settlement() {
    let session = session_with_task(Some(serde_json::json!({
        "status": "completed",
        "lastOutput": { "type": "result", "data": "done" },
    })));
    let session_state = create_durable_session_state(&session);
    let delivery = request_delivery("req-1");

    let recorded = record_task_input_request(&delivery, &session_state).expect("record succeeds");
    assert_eq!(recorded, RecordedTaskInputRequest::Rejected);
}

/// eve: "records a narrowed remote response route for a claimed remote child".
#[test]
fn records_a_narrowed_remote_response_route_for_a_claimed_remote_child() {
    let session = session_with_task(None);
    let handle_store = AgentHandleStore {
        handles: vec![AgentHandle::Claimed {
            identity: AgentIdentity {
                id: "agent-1".to_string(),
                name: "export".to_string(),
                node_id: "node-1".to_string(),
            },
            operation_id: "operation-1".to_string(),
            call_id: None,
            address: AgentAddress::Remote {
                session_id: "remote-session".to_string(),
                url: "https://remote.example".to_string(),
                callback_base_url: "https://parent.example".to_string(),
                credential_resolver: None,
            },
            owner_id: "task-1".to_string(),
        }],
        extra: JsonObject::new(),
    };
    let state = set_agent_handle_store(session.state.as_ref(), &handle_store)
        .expect("sets the fixture agent handle store");
    let session = HarnessSession {
        state: Some(state),
        ..session
    };
    let session_state = create_durable_session_state(&session);

    let mut delivery = request_delivery("remote-req");
    delivery.reply_to = "eve:eve:op:0123456789abcdef0123456789abcdef".to_string();

    let recorded = record_task_input_request(&delivery, &session_state).expect("record succeeds");
    let RecordedTaskInputRequest::Accepted { session_state, .. } = recorded else {
        panic!("expected the request to be accepted");
    };

    let proxy = get_proxy_input_requests(session_state.session_state());
    let entry = proxy
        .get("task-1:remote-req")
        .expect("the parent-namespaced route is recorded");
    assert_eq!(
        entry.child_response_url.as_deref(),
        Some(
            "https://remote.example/eve/v1/task-input/eve%3Atask-input%3A0123456789abcdef0123456789abcdef"
        )
    );
}

#[test]
fn task_prompt_source_selects_its_exact_remote_child_and_survives_storage() {
    let session = session_with_task(None);
    let handles = AgentHandleStore {
        handles: ["a", "b"]
            .into_iter()
            .map(|name| AgentHandle::Claimed {
                identity: AgentIdentity {
                    id: format!("agent-{name}"),
                    name: "research".into(),
                    node_id: "node".into(),
                },
                operation_id: format!("operation-{name}"),
                call_id: Some(format!("call-{name}")),
                address: AgentAddress::Remote {
                    session_id: format!("child-{name}"),
                    url: format!("https://{name}.example"),
                    callback_base_url: "https://parent.example".into(),
                    credential_resolver: None,
                },
                owner_id: "task-1".into(),
            })
            .collect(),
        extra: JsonObject::new(),
    };
    let state = set_agent_handle_store(session.state.as_ref(), &handles).unwrap();
    let state = create_durable_session_state(&HarnessSession {
        state: Some(state),
        ..session
    });
    let mut request = request_delivery("shared");
    request.reply_to = "eve:eve:op:0123456789abcdef0123456789abcdef".into();
    request.request_owner = Some(adam_protocol::SubagentInputRequestOwner {
        call_id: "call-b".into(),
        child_session_id: "child-b".into(),
        turn_id: request.turn_id.clone(),
    });
    let RecordedTaskInputRequest::Accepted { session_state, .. } =
        record_task_input_request(&request, &state).unwrap()
    else {
        panic!("owned child accepted")
    };
    let entries = get_proxy_input_requests(session_state.session_state());
    let route = &entries["task-1:shared"];
    assert_eq!(route.request_owner, request.request_owner);
    assert!(
        route
            .child_response_url
            .as_ref()
            .unwrap()
            .starts_with("https://b.example/"),
        "a sibling task child must not receive this answer"
    );
    request.request_owner.as_mut().unwrap().child_session_id = "child-a".into();
    assert!(
        matches!(
            record_task_input_request(&request, &state).unwrap(),
            RecordedTaskInputRequest::Rejected
        ),
        "the runtime invocation call must own the named child"
    );
}

#[test]
fn rejects_a_request_for_an_unknown_task() {
    // No fixture task is registered under "task-1", matching eve's
    // `findBackgroundWorkflowToolRun` miss path.
    let session = HarnessSession {
        session_id: "parent-session".to_string(),
        continuation_token: "parent-token".to_string(),
        ..Default::default()
    };
    let session_state = create_durable_session_state(&session);
    let delivery = request_delivery("req-1");

    let recorded = record_task_input_request(&delivery, &session_state).expect("record succeeds");
    assert_eq!(recorded, RecordedTaskInputRequest::Rejected);
}

mod terminal_task_views {
    use super::*;
    use adam_definitions::BoxFuture;
    use adam_harness::handles::store::AgentHandleStoreCommand;
    use adam_harness::handles::transitions::apply_task_agent_handle_command;
    use adam_session::durable_session_store::{
        read_durable_session, replace_durable_session_snapshot,
    };

    /// A `ChildSessionRuntime` that only overrides `release_workflow_agent_owner`, reusing the
    /// production `AgentHandleStoreCommand::ReleaseOwner` transform directly (no HTTP, no
    /// container deserialization, no live child turn to cancel — the fixture task below is
    /// task-owned, never turn-owned, matching eve's fixture).
    struct ReleasesAgentOwnerRuntime;

    impl ChildSessionRuntime for ReleasesAgentOwnerRuntime {
        fn release_workflow_agent_owner<'a>(
            &'a self,
            _serialized_context: &'a JsonObject,
            session_state: &'a adam_session::durable_session_store::DurableSessionState,
            owner_id: &'a str,
            _cancelled: bool,
        ) -> BoxFuture<'a, adam_session::error::SessionResult<ChildSessionStateTransition>>
        {
            Box::pin(async move {
                let durable = read_durable_session(session_state).map_err(|error| {
                    adam_session::error::SessionError::message(error.to_string())
                })?;
                let harness = HarnessSession {
                    session_id: durable.session_id.clone(),
                    continuation_token: durable.continuation_token.clone(),
                    state: durable.state.clone(),
                    ..Default::default()
                };
                let (_, released) = apply_task_agent_handle_command(
                    &harness,
                    &AgentHandleStoreCommand::ReleaseOwner {
                        owner_id: owner_id.to_string(),
                    },
                )
                .map_err(|error| adam_session::error::SessionError::message(error.to_string()))?;
                let next_durable = adam_session::durable_session_store::DurableSession {
                    state: released.state,
                    ..durable
                };
                let next_state = replace_durable_session_snapshot(session_state, &next_durable);
                Ok(ChildSessionStateTransition {
                    serialized_context: None,
                    session_state: Some(next_state),
                })
            })
        }
    }

    fn subagent_task_metadata() -> adam_protocol::TaskMetadata {
        adam_protocol::TaskMetadata {
            kind: "subagent".to_string(),
            name: "research".to_string(),
            extra: serde_json::json!({ "agentId": "agent-1", "mode": "local" })
                .as_object()
                .cloned()
                .unwrap_or_default(),
        }
    }

    fn session_with_claimed_subagent_task() -> HarnessSession {
        let session = HarnessSession {
            session_id: "parent-session".to_string(),
            continuation_token: "parent-token".to_string(),
            ..Default::default()
        };
        let mut task = WorkflowTaskPayload::new(
            "task-1",
            subagent_task_metadata(),
            TaskAgentDispatchContext::anonymous(),
        );
        task.outcome = None;
        let entry = WorkflowToolRun::Background(BackgroundWorkflowToolRun {
            call_id: "task-1".to_string(),
            tool_name: "research".to_string(),
            origin: WorkflowToolRunOrigin {
                extra: Default::default(),
                turn_id: "turn-1".to_string(),
                step_index: 0,
            },
            address: WorkflowToolRunAddress {
                extra: Default::default(),
                hook_token: "task-token".to_string(),
                run_id: "task-run".to_string(),
            },
            task,
            extra: JsonObject::new(),
        });
        let state = register_workflow_tool_run(session.state.as_ref(), entry)
            .expect("registers the fixture task");

        let handle_store = AgentHandleStore {
            handles: vec![AgentHandle::Claimed {
                identity: AgentIdentity {
                    id: "agent-1".to_string(),
                    name: "research".to_string(),
                    node_id: "node-1".to_string(),
                },
                operation_id: "operation-1".to_string(),
                call_id: None,
                address: AgentAddress::Local {
                    session_id: "child-1".to_string(),
                    continuation_token: "child-token".to_string(),
                },
                owner_id: "task-1".to_string(),
            }],
            extra: JsonObject::new(),
        };
        let state = set_agent_handle_store(state.as_ref(), &handle_store)
            .expect("sets the fixture agent handle store");

        let state = upsert_proxy_input_request_state(
            &[(
                "task-1:question".to_string(),
                ProxyInputRequest {
                    input_source: None,
                    remote_interaction: None,
                    request_owner: None,
                    answer_hook: None,
                    batch: None,
                    child_continuation_token: "question-hook".to_string(),
                    child_session_inbox: None,
                    child_request_id: None,
                    child_response_url: None,
                    kind: InputRequestKind::Question,
                    question: None,
                    task_id: Some("task-1".to_string()),
                },
            )],
            "question-hook",
            Some(&state),
        );

        HarnessSession { state, ..session }
    }

    /// eve: "records an owned outcome and releases its agent lease and input routes".
    #[tokio::test]
    async fn records_an_owned_outcome_and_releases_its_agent_lease_and_input_routes() {
        let session = session_with_claimed_subagent_task();
        let session_state = create_durable_session_state(&session);
        let view = TaskView {
            task_id: "task-1".to_string(),
            metadata: subagent_task_metadata(),
            usage: None,
            state: TaskViewState::Completed {
                last_output: TaskResultOutput {
                    output_type: Default::default(),
                    data: serde_json::json!("done"),
                },
            },
        };

        let (_engine, outcome) = support::run_ctx("terminal-task-view", move |ctx| {
            let session_state = session_state.clone();
            let view = view.clone();
            async move {
                let inbox = SessionInbox::new(ctx.clone(), "parent-session");
                let writable = ctx.writable(None);
                let mut cursor =
                    SessionStateCursor::new(inbox, writable, JsonObject::new(), session_state);
                let accepted = record_terminal_task_views(
                    &mut cursor,
                    &ReleasesAgentOwnerRuntime,
                    std::slice::from_ref(&view),
                )
                .await
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
                assert_eq!(accepted, vec![view]);

                let state = cursor.session_state().session_state();
                let entry = adam_tasks::workflow_tool_runs::find_background_workflow_tool_run(
                    state, "task-1",
                )
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?
                .expect("task entry still present");
                assert_eq!(
                    entry.task.outcome,
                    Some(serde_json::json!({
                        "status": "completed",
                        "lastOutput": { "type": "result", "data": "done" },
                    }))
                );
                assert_eq!(get_proxy_input_requests(state).len(), 0);
                let handles = adam_harness::handles::store::get_agent_handle_store(state)
                    .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?
                    .map(|store| store.handles)
                    .unwrap_or_default();
                assert_eq!(handles.len(), 1);
                assert_eq!(handles[0].phase(), "available");
                Ok(serde_json::Value::Null)
            }
        })
        .await;

        outcome.expect("record_terminal_task_views step completes");
    }

    /// What the recording installer saw for one settlement.
    #[derive(Clone, Debug, PartialEq)]
    struct SettlementCall {
        agent_name: String,
        root_session_id: String,
        session_id: String,
        accepted_at_ms: Option<f64>,
        views: Vec<TaskView>,
    }

    /// eve's mocked `bindSessionInstrumentation` + `publishBackgroundTaskSettlements` + `flush`.
    #[derive(Default)]
    struct RecordingInstaller {
        calls: parking_lot::Mutex<Vec<SettlementCall>>,
    }

    impl adam_session::session::instrumentation::SessionInstrumentationInstaller
        for RecordingInstaller
    {
        fn bind<'a>(
            &'a self,
            _input: adam_session::session::instrumentation::BindSessionInstrumentationInput<'a>,
        ) -> BoxFuture<'a, adam_session::session::instrumentation::BoundSessionInstrumentation>
        {
            Box::pin(async { Default::default() })
        }

        fn publish_background_task_settlements<'a>(
            &'a self,
            input: adam_session::session::instrumentation::PublishBackgroundTaskSettlementsInput<
                'a,
            >,
        ) -> BoxFuture<'a, bool> {
            Box::pin(async move {
                self.calls.lock().push(SettlementCall {
                    agent_name: input.agent_name.to_string(),
                    root_session_id: input.root_session_id.to_string(),
                    session_id: input.session_id.to_string(),
                    accepted_at_ms: input.accepted_at_ms,
                    views: input.views.to_vec(),
                });
                // Binding writes to the context (the real runtime seeds the conversation id).
                input.ctx.lock().set(
                    &adam_context::keys::CONVERSATION_ID_KEY,
                    "parent-session".to_string(),
                );
                true
            })
        }
    }

    /// Installs a single-agent compiled bundle whose turn agent is `parent-agent`
    /// (eve: `vi.mocked(getCompiledRuntimeAgentBundle).mockResolvedValue(bundle)`).
    async fn parent_agent_bundle() -> adam_runtime::runtime_context_keys::CompiledBundle {
        use adam_compiler::manifest::{
            CompiledAgentCompactionDefinition, CompiledAgentDefinition,
            CreateCompiledAgentResourcesInput, create_compiled_agent_manifest,
        };
        let config = CompiledAgentDefinition {
            has_approval: false,
            build: None,
            compaction: CompiledAgentCompactionDefinition::default(),
            default_tools: Some(false),
            description: None,
            experimental: None,
            name: "parent-agent".into(),
            output_schema: None,
            reasoning: None,
            limits: None,
            source: adam_definitions::source_ref::ModuleSourceRef::new("agent", "agent.rs"),
            tool: None,
            model: None,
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
                adam_definitions::Export::Sandbox(std::sync::Arc::new(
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
            adam_compiler::module_map::CompiledModuleNodeScope { modules },
        );
        adam_runtime::runtime_session::install_bundled_compiled_artifacts(
            adam_runtime::runtime_session::BundledCompiledArtifacts {
                manifest: std::sync::Arc::new(manifest),
                metadata: None,
                module_map: std::sync::Arc::new(adam_compiler::module_map::CompiledModuleMap {
                    nodes,
                }),
            },
        );
        adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
            &adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource::Bundled,
            None,
        )
        .await
        .expect("the bundled agent resolves")
    }

    fn completed_export_view() -> TaskView {
        TaskView {
            task_id: "task-1".to_string(),
            metadata: task_metadata(),
            usage: None,
            state: TaskViewState::Completed {
                last_output: TaskResultOutput {
                    output_type: Default::default(),
                    data: serde_json::json!("done"),
                },
            },
        }
    }

    /// eve: "settles instrumentation from an accepted terminal task view".
    #[tokio::test]
    async fn settles_instrumentation_from_an_accepted_terminal_task_view() {
        let bundle = parent_agent_bundle().await;
        let mut context = adam_context::ContextContainer::new();
        context.set(&adam_runtime::runtime_context_keys::BUNDLE_KEY, bundle);
        let serialized_context =
            adam_context::serialize_context(&context).expect("serializes the context");
        let installer = std::sync::Arc::new(RecordingInstaller::default());
        adam_session::install_session_instrumentation(installer.clone());

        let session_state = create_durable_session_state(&session_with_task(None));
        let view = completed_export_view();

        let original_context = serialized_context.clone();
        let (_engine, outcome) = support::run_ctx("terminal-task-view-settles", move |ctx| {
            let session_state = session_state.clone();
            let serialized_context = serialized_context.clone();
            let view = view.clone();
            async move {
                let inbox = SessionInbox::new(ctx.clone(), "parent-session");
                let writable = ctx.writable(None);
                let mut cursor =
                    SessionStateCursor::new(inbox, writable, serialized_context, session_state);
                let accepted = record_terminal_task_views(
                    &mut cursor,
                    &ReleasesAgentOwnerRuntime,
                    std::slice::from_ref(&view),
                )
                .await
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
                assert_eq!(accepted, vec![view]);
                Ok(serde_json::Value::Object(
                    cursor.serialized_context().clone(),
                ))
            }
        })
        .await;
        adam_session::reset_session_instrumentation();

        let next_context = outcome.expect("record_terminal_task_views step completes");
        let calls = installer.calls.lock().clone();
        assert_eq!(
            calls,
            vec![SettlementCall {
                agent_name: "parent-agent".to_string(),
                root_session_id: "parent-session".to_string(),
                session_id: "parent-session".to_string(),
                // eve: `acceptedAtMs: expect.any(Number)`; adam lets the runtime read its clock.
                accepted_at_ms: None,
                views: vec![completed_export_view()],
            }]
        );
        assert_ne!(
            next_context,
            serde_json::Value::Object(original_context),
            "the context the runtime wrote to is re-serialized onto the cursor"
        );
        assert_eq!(
            next_context.get("eve.conversationId"),
            Some(&serde_json::json!("parent-session"))
        );
    }

    /// Records every submitted batch against a fixed clock.
    #[derive(Default)]
    struct RecordingSubmitter {
        batches: parking_lot::Mutex<Vec<(String, Vec<adam_protocol::activity::ActivityEventV1>)>>,
    }

    impl adam_session::tasks::child::TaskActivitySubmitter for RecordingSubmitter {
        fn now(&self) -> chrono::DateTime<chrono::Utc> {
            use chrono::TimeZone;
            chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap()
        }

        fn submit<'a>(
            &'a self,
            sink: &'a adam_protocol::ActivitySinkV1,
            events: Vec<adam_protocol::activity::ActivityEventV1>,
        ) -> BoxFuture<'a, ()> {
            self.batches.lock().push((sink.url.clone(), events));
            Box::pin(async {})
        }
    }

    /// eve's `settleBackgroundTaskActions`: each accepted terminal view settles its task's
    /// recorded work on the parent's activity observer.
    #[tokio::test]
    async fn submits_the_settled_tasks_activity_to_the_parents_observer() {
        use adam_protocol::activity::{
            ActivityEventV1, ActivityVersion1, ActivityWorkIdentityV1, ActivityWorkKind,
            ActivityWorkPhase,
        };
        let sink_url = "https://parent.example/eve/v1/activity/abcdefghijklmnopqrstuvwxyz123456";
        let mut context = adam_context::ContextContainer::new();
        context.set(
            &adam_context::keys::ACTIVITY_OBSERVER_KEY,
            adam_protocol::ActivityObserverConfig {
                sink: adam_protocol::ActivitySinkV1 {
                    url: sink_url.into(),
                    version: ActivityVersion1,
                },
                work_identity: None,
            },
        );
        let serialized_context =
            adam_context::serialize_context(&context).expect("serializes the context");
        let submitter = std::sync::Arc::new(RecordingSubmitter::default());
        adam_session::tasks::child::install_task_activity_submitter(submitter.clone());

        let work = ActivityWorkIdentityV1 {
            extra: Default::default(),
            call_id: Some("task-1".into()),
            id: "work:task-1".into(),
            kind: ActivityWorkKind::Task,
            label: None,
            name: Some("export".into()),
            parent_id: Some("work:root".into()),
            root_session_id: "parent-session".into(),
            root_turn_id: "turn-1".into(),
            session_id: None,
            turn_id: None,
        };
        let session_state =
            create_durable_session_state(&session_with_observed_task(None, Some(work)));
        let view = completed_export_view();
        let (_engine, outcome) = support::run_ctx("terminal-task-view-activity", move |ctx| {
            let session_state = session_state.clone();
            let serialized_context = serialized_context.clone();
            let view = view.clone();
            async move {
                let inbox = SessionInbox::new(ctx.clone(), "parent-session");
                let writable = ctx.writable(None);
                let mut cursor =
                    SessionStateCursor::new(inbox, writable, serialized_context, session_state);
                record_terminal_task_views(
                    &mut cursor,
                    &ReleasesAgentOwnerRuntime,
                    std::slice::from_ref(&view),
                )
                .await
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
                Ok(serde_json::Value::Null)
            }
        })
        .await;
        adam_session::tasks::child::reset_task_activity_submitter();
        outcome.expect("record_terminal_task_views step completes");

        assert_eq!(
            submitter.batches.lock().clone(),
            vec![(
                sink_url.to_string(),
                vec![ActivityEventV1::WorkSettled {
                    event_id: "work:task-1:settled:completed".into(),
                    outcome: ActivityWorkPhase::Completed,
                    settled_at: "2026-01-01T00:00:00.000Z".into(),
                    work_id: "work:task-1".into(),
                }],
            )]
        );
    }
}

#[tokio::test]
async fn clear_withdraws_task_question_at_its_original_coordinates_after_state_reopen() {
    use std::sync::{Arc, Mutex};
    let session = session_with_task(None);
    let delivery = request_delivery("question-original");
    let RecordedTaskInputRequest::Accepted { session_state, .. } =
        record_task_input_request(&delivery, &create_durable_session_state(&session)).unwrap()
    else {
        panic!("native owner accepts request")
    };
    let reopened: adam_session::durable_session_store::DurableSessionState =
        serde_json::from_slice(&serde_json::to_vec(&session_state).unwrap()).unwrap();
    let durable = adam_session::durable_session_store::read_durable_session(&reopened).unwrap();
    let session = HarnessSession {
        state: durable.state,
        ..session
    };
    let events = Arc::new(Mutex::new(Vec::new()));
    let recorded = events.clone();
    let emit: adam_harness::types::HarnessEmitFn = Arc::new(move |event, _| {
        let recorded = recorded.clone();
        Box::pin(async move {
            recorded.lock().unwrap().push(event);
            Ok(())
        })
    });
    let withdrawn = adam_harness::clear_context::withdraw_interactions(&session, Some(&emit), 19)
        .await
        .unwrap();
    let events = events.lock().unwrap();
    let [adam_protocol::StreamEventBody::InputResolved(data)] = events.as_slice() else {
        panic!("exact native withdrawal")
    };
    assert_eq!(
        (data.sequence, data.step_index, &data.turn_id),
        (delivery.sequence, delivery.step_index, &delivery.turn_id)
    );
    assert_eq!(data.resolutions[0].request_id, "task-1:question-original");
    assert_eq!(
        data.resolutions[0].outcome,
        adam_protocol::InputResolutionOutcome::Ignored
    );
    assert!(data.resolutions[0].response.is_none());
    assert!(get_proxy_input_requests(withdrawn.state.as_ref()).is_empty());
    let state =
        adam_tasks::workflow_tool_runs::discard_task_results_for_clear(withdrawn.state.as_ref())
            .unwrap();
    let cleared = create_durable_session_state(&HarnessSession { state, ..withdrawn });
    assert_eq!(
        record_task_input_request(&delivery, &cleared).unwrap(),
        RecordedTaskInputRequest::Rejected
    );
}

fn sourced_delivery(source: &str, id: &str) -> TaskInputRequestDelivery {
    let mut request = request_delivery(id);
    request.input_source = Some(source.into());
    request
}

fn record_source(
    state: &adam_session::durable_session_store::DurableSessionState,
    source: &str,
    id: &str,
) -> (
    adam_session::durable_session_store::DurableSessionState,
    Vec<adam_harness::proxy_input_requests::ProxyInputRequestReplacement>,
) {
    let RecordedTaskInputRequest::Accepted {
        session_state,
        replaced_events,
        ..
    } = record_task_input_request(&sourced_delivery(source, id), state).unwrap()
    else {
        panic!("owned source")
    };
    (session_state, replaced_events)
}

#[test]
fn independent_task_sources_retain_siblings_and_original_closure_coordinates_after_restore() {
    let initial = create_durable_session_state(&session_with_task(None));
    let (alice, _) = record_source(&initial, "alice", "a");
    let (both, _) = record_source(&alice, "bob", "b");
    let cold = serde_json::from_value(serde_json::to_value(&both).unwrap()).unwrap();
    let (next, replaced) = record_source(&cold, "alice", "a2");
    let routes = get_proxy_input_requests(next.session_state());
    assert!(routes.contains_key("task-1:a2"));
    assert!(!routes.contains_key("task-1:a"));
    assert_eq!(
        routes["task-1:b"],
        get_proxy_input_requests(both.session_state())["task-1:b"]
    );
    assert_eq!(replaced.len(), 1);
    let event = serde_json::to_value(&replaced[0].event).unwrap();
    assert_eq!(event["type"], "input.resolved");
    assert_eq!(event["data"]["turnId"], "turn-1");
    assert_eq!(event["data"]["stepIndex"], 2);
    assert_eq!(event["data"]["resolutions"][0]["requestId"], "task-1:a");
    assert_eq!(event["data"]["resolutions"][0]["outcome"], "ignored");
    let (_, replayed) = record_source(&next, "alice", "a2");
    assert!(replayed.is_empty());
    assert!(record_task_input_request(&sourced_delivery("alice", "b"), &next).is_err());
}

struct RefusesReplacement;
impl ChildSessionRuntime for RefusesReplacement {
    fn prepare_task_input_request_replaced(
        &self,
        context: &JsonObject,
        state: &adam_session::durable_session_store::DurableSessionState,
        writable: &adam_workflow::RunWritable,
        event: adam_protocol::StreamEventBody,
        source: String,
    ) -> adam_session::child_session_runtime::BackgroundSubagentCompletion {
        assert_eq!(
            source,
            serde_json::json!(["relay", "reply-to", "alice"]).to_string()
        );
        self.prepare_background_subagent_completed(context, state, writable, event)
    }
    fn prepare_background_subagent_completed(
        &self,
        _context: &JsonObject,
        _state: &adam_session::durable_session_store::DurableSessionState,
        _writable: &adam_workflow::RunWritable,
        event: adam_protocol::StreamEventBody,
    ) -> adam_session::child_session_runtime::BackgroundSubagentCompletion {
        assert!(matches!(
            event,
            adam_protocol::StreamEventBody::InputResolved(_)
        ));
        std::sync::Arc::new(|| {
            Box::pin(async {
                Err(adam_session::error::SessionError::message(
                    "replacement callback refused",
                ))
            })
        })
    }
}

#[tokio::test]
async fn failed_task_replacement_publication_preserves_both_committed_source_routes() {
    let initial = create_durable_session_state(&session_with_task(None));
    let (alice, _) = record_source(&initial, "alice", "a");
    let (both, _) = record_source(&alice, "bob", "b");
    let (engine, result) = support::run_ctx("parent-session", move |ctx| {
        let before = both.clone();
        async move {
            let inbox = SessionInbox::new(ctx.clone(), "parent-session");
            let mut cursor = SessionStateCursor::new(inbox, ctx.writable(None), JsonObject::new(), before.clone());
            let delivery = serde_json::from_value(serde_json::json!({
                "kind":"deliver", "payloads":[{"task":{"inputRequests":[sourced_delivery("alice", "a2")]}}]
            })).unwrap();
            let error = adam_session::session_workflow_tool_run::route_task_envelope(&mut cursor, &RefusesReplacement, delivery)
                .await.expect_err("closure must publish before route adoption");
            assert!(error.to_string().contains("replacement callback refused"));
            assert_eq!(cursor.session_state(), &before);
            Ok(serde_json::json!(true))
        }
    }).await;
    assert_eq!(result.unwrap(), serde_json::json!(true));
    assert!(
        engine
            .store()
            .list_steps("parent-session")
            .await
            .unwrap()
            .iter()
            .any(|step| step.step_name == "emitTaskInputRequestReplaced")
    );
}

#[tokio::test]
async fn source_bearing_default_publication_refuses_before_any_stream_effect() {
    let store = std::sync::Arc::new(adam_workflow::MemoryStore::new());
    let writable = adam_workflow::RunWritable::new(store.clone(), "parent-session".into(), None);
    let initial = create_durable_session_state(&session_with_task(None));
    let (alice, _) = record_source(&initial, "alice", "a");
    let (_, replacements) = record_source(&alice, "alice", "a2");
    let replacement = replacements.into_iter().next().unwrap();
    let runtime = adam_session::child_session_runtime::RootOnlyChildSessionRuntime;
    let operation = runtime.prepare_task_input_request_replaced(
        &JsonObject::new(),
        &alice,
        &writable,
        replacement.event,
        replacement.input_source,
    );
    assert!(
        operation()
            .await
            .unwrap_err()
            .to_string()
            .contains("Source-aware")
    );
    assert_eq!(writable.tail_index().await.unwrap(), -1);
}
