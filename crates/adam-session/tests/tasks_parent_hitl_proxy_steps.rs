//! Port of eve's `execution/tasks/parent/hitl-proxy-steps.test.ts`, `describe("recordTaskInputRequestStep")`
//! and the first case of `describe("recordTerminalTaskViewsStep")`.
//!
//! `record_task_input_request` (`crates/adam-session/src/tasks/parent/hitl_proxy_steps.rs`) is a
//! plain sync function over `DurableSessionState` — it needs no `WorkflowCtx`/engine at all, so
//! this file builds session-state fixtures directly with `register_workflow_tool_run` /
//! `create_durable_session_state` rather than eve's `vi.mock(#execution/durable-session-store.js)`
//! + `createTestSessionState` combination.
//!
//! `describe("recordTerminalTaskViewsStep")`'s first case ("records an owned outcome and releases
//! its agent lease and input routes") is ported below against a real `Engine`-backed
//! `SessionStateCursor` (the `support::run_ctx` harness), with a minimal fake `ChildSessionRuntime`
//! that only overrides `release_workflow_agent_owner`, reusing the production
//! `release_agent_invocation_owner` state transform (`crates/adam-subagents/src/tools/
//! invoke_step.rs`) rather than eve's mocked `bindSessionInstrumentation` /
//! `cancel_agent_invocation_owner` machinery, since the fixture task here is never turn-owned and
//! this crate cannot depend on `adam-subagents` (the dependency runs the other way).
//!
//! eve's second case ("settles instrumentation from an accepted terminal task view") is NOT
//! ported: it asserts that `recordTerminalTaskViewsStep` binds session instrumentation
//! (`bindSessionInstrumentation({ agentName, ctx, rootSessionId, sessionId })`), publishes the
//! accepted views (`publishBackgroundTaskSettlements({ acceptedAtMs, views })`), flushes, and
//! returns `{ subagentCompletions, serializedContext }`. adam now has the pieces on the far side
//! — `adam-instrumentation-runtime` implements `bind_session_instrumentation` and
//! `ExecutionInstrumentation::publish_background_task_settlements` — but that crate depends on
//! this one, so this crate can only reach it through the host-installed
//! `session::instrumentation::SessionInstrumentationInstaller` seam, and that seam exposes one
//! operation: binding a durable *turn step* (`bind`). It has no settlement entry point, and
//! `record_terminal_task_views` returns a plain `Vec<TaskView>` with no `subagentCompletions` and
//! no rewritten `serialized_context`. Porting the case means extending that seam (in
//! `src/session/instrumentation.rs`) and its implementation in `adam-instrumentation-runtime`, then
//! calling it from `record_terminal_task_views` — a cross-crate production change, not something a
//! test port should invent; left as a follow-up.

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
    let entry = WorkflowToolRun::Background(BackgroundWorkflowToolRun {
        call_id: "task-1".to_string(),
        tool_name: "export".to_string(),
        origin: WorkflowToolRunOrigin {
            turn_id: "turn-1".to_string(),
            step_index: 0,
        },
        address: WorkflowToolRunAddress {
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
                turn_id: "turn-1".to_string(),
                step_index: 0,
            },
            address: WorkflowToolRunAddress {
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
                    answer_hook: None,
                    batch: None,
                    child_continuation_token: "question-hook".to_string(),
                    child_session_inbox: None,
                    child_request_id: None,
                    child_response_url: None,
                    kind: InputRequestKind::Question,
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
}
