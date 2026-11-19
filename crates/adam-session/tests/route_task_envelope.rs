//! `execution/route-child-delivery.test.ts`.
//!
//! eve's `routeDeliverToChildren` is the composition (`execution/route-child-delivery.ts`) of two
//! halves adam keeps on opposite sides of the session/subagent crate boundary
//! (`adam-session/src/child_session_runtime.rs`'s module doc explains why the boundary exists):
//! the task-envelope half (`session_workflow_tool_run::route_task_envelope`, this crate) and
//! descendant proxying (`adam_subagents::proxied_deliver::route_proxied_deliver`, one crate up).
//! `session::route_selected_delivery::route_selected_delivery` recomposes them exactly as eve's
//! function does. Every one of this file's 10 cases turns out to exercise only the task-envelope
//! half: each fixture's ordinary remainder is empty before proxying would matter, or (case
//! "reindexes ordinary metadata…") the assertion is about the envelope this half hands onward,
//! not about proxying itself. So every case here is a direct, real-function port against
//! `route_task_envelope` alone, using a recording fake [`ChildSessionRuntime`] for the three
//! calls it makes across the crate boundary (`emit_task_input_request`, `apply_task_agent_request`,
//! `apply_task_authorization_event`) — the same pattern `tasks_parent_hitl_proxy_steps.rs`'s
//! `ReleasesAgentOwnerRuntime` already uses, since a session-crate test cannot reach
//! `adam-subagents`'s real implementations (the subagent crate sits *above* this one).
//!
//! One judgment call: "acknowledges late settlement after restoring only the recorded task
//! outcome" drives eve's real `SessionInputQueue` across four sequential deliveries, and its third
//! sub-assertion (`queue.enqueueDelivery(delivery, state)` rejecting a plain "Still working" update
//! notification because the task it names already recorded a terminal outcome) exercises
//! `execution/session/input-queue.ts`'s own state-aware `isStaleNotification` filter, not
//! `route-child-delivery.ts`. adam's `SessionInputQueue::enqueue_delivery` takes no session state
//! and has no such filter (a gap that belongs to `execution/session/input-queue.test.ts`'s own
//! port, not this file); this port keeps the other three sub-steps, which do belong to this file.

#[path = "support/mod.rs"]
mod support;

use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_harness::proxy_input_requests::get_proxy_input_requests;
use adam_harness::types::HarnessSession;
use adam_protocol::{
    DeliverHookPayload, JsonObject, TaskAgentRequestDelivery, TaskAuthorizationEventDelivery,
    TaskInputRequestDelivery, UserContent, WorkflowToolAgentRequest,
};
use adam_session::child_session_runtime::{ChildSessionRuntime, SessionStateTransition};
use adam_session::durable_session_store::{DurableSessionState, create_durable_session_state};
use adam_session::error::SessionResult;
use adam_session::session::input_queue::SessionInputQueue;
use adam_session::session::state_cursor::SessionStateCursor;
use adam_session::session_inbox::SessionInbox;
use adam_session::session_workflow_tool_run::route_task_envelope;
use adam_tasks::workflow_tool_runs::{WorkflowToolRun, find_background_workflow_tool_run};
use adam_workflow::{RunWritable, WorkflowError};
use parking_lot::Mutex;
use serde_json::json;

/// Registers one background workflow tool run the way dispatch does
/// (`task_settlement.rs`'s `run`/`session_with_runs` pattern).
fn run(task_id: &str, kind: &str, name: &str) -> serde_json::Value {
    json!({
        "callId": task_id,
        "toolName": name,
        "lifetime": "session",
        "origin": { "turnId": "turn-1", "stepIndex": 0 },
        "address": { "runId": task_id, "hookToken": task_id },
        "task": {
            "taskId": task_id,
            "metadata": { "kind": kind, "name": name },
            "dispatchContext": { "auth": { "current": null, "initiator": null } },
        },
    })
}

fn session_with_runs(runs: Vec<serde_json::Value>) -> HarnessSession {
    let mut state: Option<JsonObject> = None;
    for run in runs {
        let entry: WorkflowToolRun = serde_json::from_value(run).expect("a workflow tool run");
        if let Some(next) =
            adam_tasks::workflow_tool_runs::register_workflow_tool_run(state.as_ref(), entry)
                .expect("registers")
        {
            state = Some(next);
        }
    }
    HarnessSession {
        session_id: "parent-session".into(),
        continuation_token: "parent-token".into(),
        state,
        ..Default::default()
    }
}

fn blank_session() -> HarnessSession {
    HarnessSession {
        session_id: "parent-session".into(),
        continuation_token: "parent-token".into(),
        ..Default::default()
    }
}

fn delivery(value: serde_json::Value) -> DeliverHookPayload {
    serde_json::from_value(value).expect("a deliver hook payload")
}

fn recorded_outcome(state: &DurableSessionState, task_id: &str) -> Option<serde_json::Value> {
    find_background_workflow_tool_run(state.session_state(), task_id)
        .expect("readable task state")
        .and_then(|entry| entry.task.outcome)
}

/// Every child-facing call `route_task_envelope` made, plus canned return transitions —
/// eve's `vi.mock` of `emitRecordedTaskInputRequestStep` / `applyTaskAgentRequest` /
/// (`acceptTaskAuthorizationEventStep` + `runProxySubagentEventStep`).
#[derive(Default)]
struct RecordingChildren {
    input_requests: Mutex<Vec<(TaskInputRequestDelivery, bool)>>,
    agent_requests: Mutex<Vec<(TaskAgentRequestDelivery, String, u64)>>,
    authorization_events: Mutex<Vec<TaskAuthorizationEventDelivery>>,
    agent_transition: Mutex<Option<SessionStateTransition>>,
}

impl ChildSessionRuntime for RecordingChildren {
    /// Records the request plus whether its proxy route was already committed onto
    /// `session_state` — the observable equivalent of eve's
    /// `recordTaskInputRequestStep`-before-`emitRecordedTaskInputRequestStep` call-order
    /// assertion, since here both are real function calls, not separately mockable steps.
    fn emit_task_input_request<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        request: &'a TaskInputRequestDelivery,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        let already_committed = !get_proxy_input_requests(session_state.session_state()).is_empty();
        self.input_requests
            .lock()
            .push((request.clone(), already_committed));
        Box::pin(async { Ok(SessionStateTransition::default()) })
    }

    fn apply_task_agent_request<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
        _session_writable: &'a RunWritable,
        delivery: &'a TaskAgentRequestDelivery,
        turn_id: &'a str,
        sequence: u64,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        self.agent_requests
            .lock()
            .push((delivery.clone(), turn_id.to_string(), sequence));
        let transition = self.agent_transition.lock().clone().unwrap_or_default();
        Box::pin(async move { Ok(transition) })
    }

    fn apply_task_authorization_event<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
        delivery: &'a TaskAuthorizationEventDelivery,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        self.authorization_events.lock().push(delivery.clone());
        Box::pin(async { Ok(SessionStateTransition::default()) })
    }
}

/// Every child operation is the pass-through default (no task-envelope routing needed).
struct Children;
impl ChildSessionRuntime for Children {}

/// Runs `route_task_envelope` once inside a real engine (it journals a step whenever a terminal
/// view settles), returning the resulting delivery and the cursor's final state.
async fn route(
    session_state: DurableSessionState,
    children: Arc<dyn ChildSessionRuntime>,
    input: DeliverHookPayload,
) -> (DeliverHookPayload, DurableSessionState, JsonObject) {
    let (_engine, outcome) = support::run_ctx("route-task-envelope", move |ctx| {
        let session_state = session_state.clone();
        let children = children.clone();
        let input = input.clone();
        async move {
            let inbox = SessionInbox::new(ctx.clone(), "parent-session");
            let writable = ctx.writable(None);
            let mut cursor =
                SessionStateCursor::new(inbox, writable, JsonObject::new(), session_state);
            let routed = route_task_envelope(&mut cursor, children.as_ref(), input)
                .await
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
            Ok(json!({
                "routed": serde_json::to_value(routed).unwrap_or_default(),
                "sessionState": serde_json::to_value(cursor.session_state()).unwrap_or_default(),
                "serializedContext": serde_json::to_value(cursor.serialized_context()).unwrap_or_default(),
            }))
        }
    })
    .await;
    let result = outcome.expect("route_task_envelope completes");
    let routed: DeliverHookPayload =
        serde_json::from_value(result["routed"].clone()).expect("a deliver hook payload");
    let session_state: DurableSessionState =
        serde_json::from_value(result["sessionState"].clone()).expect("session state");
    let serialized_context: JsonObject =
        serde_json::from_value(result["serializedContext"].clone()).expect("context");
    (routed, session_state, serialized_context)
}

fn completed_view(task_id: &str, kind: &str, name: &str, data: &str) -> serde_json::Value {
    json!({
        "taskId": task_id,
        "metadata": { "kind": kind, "name": name },
        "status": "completed",
        "lastOutput": { "type": "result", "data": data },
    })
}

/// eve: "acknowledges late settlement after restoring only the recorded task outcome".
#[tokio::test]
async fn acknowledges_late_settlement_after_restoring_only_the_recorded_task_outcome() {
    let session = session_with_runs(vec![run("task-1", "subagent", "worker")]);
    let state = create_durable_session_state(&session);
    // task-1 is already cancelled out of band, exactly as eve's fixture records a cancelled view
    // onto the session before any delivery reaches the queue.
    let cancelled_view: adam_protocol::TaskView = serde_json::from_value(json!({
        "taskId": "task-1",
        "metadata": { "kind": "subagent", "name": "worker" },
        "status": "cancelled",
    }))
    .expect("a task view");
    let cancelled_state = adam_tasks::workflow_tool_runs::record_workflow_task_view(
        state.session_state(),
        &cancelled_view,
    )
    .expect("records")
    .expect("state changed");
    let session_state = create_durable_session_state(&HarnessSession {
        state: Some(cancelled_state),
        ..session
    });

    let children = Arc::new(RecordingChildren::default());
    let mut queue = SessionInputQueue::new();

    // First: a late "completed" report for the task the parent already treats as terminal.
    let first = delivery(json!({
        "kind": "deliver",
        "taskDeliveryId": "task-1:ready:completed",
        "payloads": [{
            "message": "Late completion",
            "task": { "views": [completed_view("task-1", "subagent", "worker", "Late result")] },
        }],
    }));
    let admitted = queue.enqueue_delivery(first.clone()).expect("admitted");
    let (routed, session_state, _) = route(session_state, children.clone(), first).await;
    queue.replace_delivery(
        admitted.sequence,
        (!routed.payloads.is_empty()).then_some(routed),
    );
    assert!(
        queue.delivery(admitted.sequence).is_none(),
        "a late outcome for an already-terminal task carries no message onward"
    );
    // The recorded outcome still reflects the earlier cancellation, not the late "completed".
    assert_eq!(
        recorded_outcome(&session_state, "task-1"),
        Some(json!({ "status": "cancelled" }))
    );

    // Second: an `agent-settled` request for the same task, coalesced with nothing this time.
    let second = delivery(json!({
        "kind": "deliver",
        "taskDeliveryId": "task-1:agent:run-1:settled",
        "payloads": [{
            "task": {
                "agentRequests": [{
                    "taskId": "task-1",
                    "replyTo": "settlement-reply",
                    "request": {
                        "kind": "agent-settled",
                        "result": {
                            "callId": "child-call",
                            "kind": "subagent-result",
                            "origin": "child",
                            "subagentName": "worker",
                            "output": "",
                            "outcome": {
                                "kind": "parked",
                                "result": { "kind": "cancelled" },
                                "usageDelta": {
                                    "inputTokens": 0, "outputTokens": 0,
                                    "cacheReadTokens": 0, "cacheWriteTokens": 0,
                                },
                            },
                        },
                    },
                }],
            },
        }],
    }));
    let admitted = queue.enqueue_delivery(second.clone()).expect("admitted");
    let (routed, _session_state, _) = route(session_state, children.clone(), second).await;
    queue.replace_delivery(
        admitted.sequence,
        (!routed.payloads.is_empty()).then_some(routed),
    );
    assert!(
        queue.delivery(admitted.sequence).is_none(),
        "a bare agent-settled envelope carries no message onward"
    );
    let agent_requests = children.agent_requests.lock();
    assert_eq!(agent_requests.len(), 1);
    let (forwarded, turn_id, sequence) = &agent_requests[0];
    assert_eq!(forwarded.task_id, "task-1");
    assert_eq!(forwarded.reply_to, "settlement-reply");
    assert_eq!(turn_id, "turn-1");
    assert_eq!(*sequence, 0);
    match &forwarded.request {
        WorkflowToolAgentRequest::AgentSettled { result } => {
            assert_eq!(result.call_id, "child-call");
        }
        other => panic!("expected an agent-settled request, got {other:?}"),
    }
}

/// eve: "commits the task route before emitting and consumes the framework-only delivery".
#[tokio::test]
async fn commits_the_task_route_before_emitting_and_consumes_the_framework_only_delivery() {
    let session = session_with_runs(vec![run("task-1", "subagent", "worker")]);
    let session_state = create_durable_session_state(&session);
    let children = Arc::new(RecordingChildren::default());

    let input = delivery(json!({
        "kind": "deliver",
        "payloads": [{
            "task": {
                "inputRequests": [{
                    "replyTo": "eve:workflow-tool-run-answer:run-1:0",
                    "sequence": 1,
                    "stepIndex": 2,
                    "taskId": "task-1",
                    "turnId": "turn_child",
                    "request": {
                        "action": { "callId": "call-q", "input": {}, "kind": "tool-call", "toolName": "ask" },
                        "kind": "question",
                        "prompt": "Which?",
                        "requestId": "request-1",
                    },
                }],
            },
        }],
    }));

    let (routed, _state, _ctx) = route(session_state, children.clone(), input).await;

    assert!(
        routed.payloads.is_empty(),
        "a delivery carrying only a task envelope leaves nothing for the parent model"
    );
    let emitted = children.input_requests.lock();
    assert_eq!(emitted.len(), 1);
    let (request, route_already_committed) = &emitted[0];
    assert_eq!(request.task_id, "task-1");
    assert!(
        *route_already_committed,
        "the proxy route is committed to session state before the request is emitted"
    );
}

/// eve: "ignores stale requests coalesced with their task's terminal outcome".
#[tokio::test]
async fn ignores_stale_requests_coalesced_with_their_tasks_terminal_outcome() {
    let session = session_with_runs(vec![run("task-1", "tool", "export")]);
    let session_state = create_durable_session_state(&session);
    let children = Arc::new(RecordingChildren::default());

    let input = delivery(json!({
        "kind": "deliver",
        "payloads": [{
            "task": {
                "inputRequests": [{
                    "replyTo": "eve:workflow-tool-run-answer:run-1:0",
                    "sequence": 1,
                    "stepIndex": 2,
                    "taskId": "task-1",
                    "turnId": "turn_child",
                    "request": {
                        "action": { "callId": "call-q", "input": {}, "kind": "tool-call", "toolName": "ask" },
                        "kind": "question",
                        "prompt": "Which?",
                        "requestId": "request-1",
                    },
                }],
                "agentRequests": [{
                    "replyTo": "agent-reply",
                    "taskId": "task-1",
                    "request": {
                        "kind": "agent-invoke",
                        "invocationId": "late-spawn",
                        "input": { "target": "research", "message": "Find it" },
                    },
                }],
                "views": [{
                    "taskId": "task-1",
                    "metadata": { "kind": "tool", "name": "export" },
                    "status": "cancelled",
                }],
            },
        }],
    }));

    let (_routed, session_state, _ctx) = route(session_state, children.clone(), input).await;

    assert!(
        children.input_requests.lock().is_empty(),
        "an input request coalesced with its task's terminal outcome starts no new work"
    );
    assert!(
        children.agent_requests.lock().is_empty(),
        "an agent-invoke coalesced with its task's terminal outcome is never dispatched"
    );
    // The terminal view was still recorded: `record_terminal_task_views` ran once.
    assert_eq!(
        recorded_outcome(&session_state, "task-1"),
        Some(json!({ "status": "cancelled" }))
    );
}

/// eve: "consumes a late outcome without notifying the model again".
#[tokio::test]
async fn consumes_a_late_outcome_without_notifying_the_model_again() {
    let session = session_with_runs(vec![run("task-1", "tool", "export")]);
    let state = create_durable_session_state(&session);
    let cancelled_view: adam_protocol::TaskView = serde_json::from_value(json!({
        "taskId": "task-1",
        "metadata": { "kind": "tool", "name": "export" },
        "status": "cancelled",
    }))
    .expect("a task view");
    let cancelled_state = adam_tasks::workflow_tool_runs::record_workflow_task_view(
        state.session_state(),
        &cancelled_view,
    )
    .expect("records")
    .expect("state changed");
    let session_state = create_durable_session_state(&HarnessSession {
        state: Some(cancelled_state),
        ..session
    });
    let children = Arc::new(Children);

    let input = delivery(json!({
        "kind": "deliver",
        "taskDeliveryId": "task-1:ready:completed",
        "payloads": [{
            "message": "Success!",
            "task": { "views": [{
                "taskId": "task-1",
                "metadata": { "kind": "tool", "name": "export" },
                "status": "completed",
                "lastOutput": { "type": "result", "data": "late" },
            }] },
        }],
    }));

    let (routed, _state, _ctx) = route(session_state, children, input).await;

    assert!(
        routed.payloads.is_empty(),
        "a late duplicate outcome never reaches the model a second time"
    );
}

/// eve: "retains every task notification identity after consuming terminal views".
#[tokio::test]
async fn retains_every_task_notification_identity_after_consuming_terminal_views() {
    let session = session_with_runs(vec![
        run("task-1", "tool", "report"),
        run("task-2", "tool", "report"),
    ]);
    let session_state = create_durable_session_state(&session);
    let children = Arc::new(Children);

    let input = delivery(json!({
        "kind": "deliver",
        "taskDeliveryId": "task-1:ready:completed",
        "payloads": [
            { "message": "task-1", "task": { "views": [completed_view("task-1", "tool", "report", "task-1")] } },
            { "message": "task-2", "task": { "views": [completed_view("task-2", "tool", "report", "task-2")] } },
        ],
    }));

    let (routed, _state, _ctx) = route(session_state, children, input).await;

    assert_eq!(
        routed.task_delivery_id.as_deref(),
        Some("task-1:ready:completed")
    );
    assert_eq!(routed.payloads.len(), 2);
    assert_eq!(
        routed.payloads[0].message,
        Some(UserContent::text(
            "Background task task-1 (report) is completed.\n\nResult:\ntask-1"
        ))
    );
    assert_eq!(
        routed.payloads[1].message,
        Some(UserContent::text(
            "Background task task-2 (report) is completed.\n\nResult:\ntask-2"
        ))
    );
}

/// eve: "adopts instrumentation context returned with terminal task views".
#[tokio::test]
async fn adopts_instrumentation_context_returned_with_terminal_task_views() {
    let session = session_with_runs(vec![run("task-1", "tool", "publish")]);
    let session_state = create_durable_session_state(&session);
    let children = Arc::new(Children);

    let view = completed_view("task-1", "tool", "publish", "done");
    let input = delivery(json!({
        "kind": "deliver",
        "payloads": [{ "task": { "views": [view] } }],
    }));

    let (routed, session_state, _ctx) = route(session_state, children, input).await;

    assert!(routed.payloads.is_empty());
    // The state `record_terminal_task_views` produced was adopted onto the cursor for real,
    // not left as the pre-delivery state eve's mock would otherwise leave stale.
    assert_eq!(
        recorded_outcome(&session_state, "task-1"),
        Some(json!({ "status": "completed", "lastOutput": { "type": "result", "data": "done" } }))
    );
}

/// eve: "drops an unowned task envelope before it can reach the parent model".
#[tokio::test]
async fn drops_an_unowned_task_envelope_before_it_can_reach_the_parent_model() {
    // No task is registered at all: "foreign-task" is unknown to this parent.
    let session_state = create_durable_session_state(&blank_session());
    let children = Arc::new(RecordingChildren::default());

    let input = delivery(json!({
        "kind": "deliver",
        "payloads": [{
            "task": {
                "inputRequests": [{
                    "replyTo": "eve:workflow-tool-run-answer:run-1:0",
                    "sequence": 1,
                    "stepIndex": 2,
                    "taskId": "foreign-task",
                    "turnId": "turn_child",
                    "request": {
                        "action": { "callId": "call-q", "input": {}, "kind": "tool-call", "toolName": "ask" },
                        "kind": "question",
                        "prompt": "Which?",
                        "requestId": "request-1",
                    },
                }],
            },
        }],
    }));

    let (routed, _state, _ctx) = route(session_state, children.clone(), input).await;

    assert!(routed.payloads.is_empty());
    assert!(children.input_requests.lock().is_empty());
}

/// eve: "proxies a task-owned agent authorization event through the parent channel".
#[tokio::test]
async fn proxies_a_task_owned_agent_authorization_event_through_the_parent_channel() {
    let session_state = create_durable_session_state(&blank_session());
    let children = Arc::new(RecordingChildren::default());

    let input = delivery(json!({
        "kind": "deliver",
        "payloads": [{
            "task": {
                "authorizationEvents": [{
                    "taskId": "task-1",
                    "hookPayload": {
                        "callId": "call-1",
                        "childSessionId": "child-1",
                        "subagentName": "research",
                        "event": {
                            "type": "authorization.required",
                            "data": {
                                "description": "Authorize Linear",
                                "name": "linear",
                                "sequence": 1,
                                "stepIndex": 2,
                                "turnId": "turn-child",
                            },
                        },
                    },
                }],
            },
        }],
    }));

    let (routed, _state, _ctx) = route(session_state, children.clone(), input).await;

    assert!(routed.payloads.is_empty());
    let events = children.authorization_events.lock();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].task_id, "task-1");
    assert_eq!(events[0].hook_payload.call_id, "call-1");
}

/// eve: "dispatches agent invocations against the parent state and replies with immediate
/// errors". `dispatchTaskAgentInvocationStep`/`resumeHookStep`'s own reply-with-immediate-error
/// behavior lives inside `adam-subagents`'s real `apply_task_agent_request`, unreachable from this
/// crate (the subagent crate sits above the session crate); this asserts the orchestration
/// contract instead: `route_task_envelope` looks up the task's own origin to forward the request,
/// and adopts whatever transition the child tier returns.
#[tokio::test]
async fn dispatches_agent_invocations_against_the_parent_state_and_replies_with_immediate_errors() {
    let session = session_with_runs(vec![run("task-1", "subagent", "research")]);
    let session_state = create_durable_session_state(&session);
    let children = Arc::new(RecordingChildren::default());
    *children.agent_transition.lock() = Some(SessionStateTransition {
        serialized_context: Some(
            json!({ "source": "dispatch-failed" })
                .as_object()
                .cloned()
                .unwrap(),
        ),
        session_state: None,
    });

    let input = delivery(json!({
        "kind": "deliver",
        "payloads": [{
            "task": {
                "agentRequests": [{
                    "replyTo": "agent-reply",
                    "taskId": "task-1",
                    "request": {
                        "kind": "agent-invoke",
                        "invocationId": "call-1:research",
                        "input": { "target": "research", "message": "Find it" },
                    },
                }],
            },
        }],
    }));

    let (routed, _state, ctx) = route(session_state, children.clone(), input).await;

    assert!(routed.payloads.is_empty());
    assert!(children.authorization_events.lock().is_empty());
    let agent_requests = children.agent_requests.lock();
    assert_eq!(agent_requests.len(), 1);
    let (forwarded, turn_id, sequence) = &agent_requests[0];
    assert_eq!(forwarded.task_id, "task-1");
    assert_eq!(forwarded.reply_to, "agent-reply");
    assert_eq!(turn_id, "turn-1");
    assert_eq!(*sequence, 0);
    match &forwarded.request {
        WorkflowToolAgentRequest::AgentInvoke { invocation_id, .. } => {
            assert_eq!(invocation_id, "call-1:research");
        }
        other => panic!("expected an agent-invoke request, got {other:?}"),
    }
    assert_eq!(ctx.get("source"), Some(&json!("dispatch-failed")));
}

/// eve: "reindexes ordinary metadata after consuming task-only payloads".
#[tokio::test]
async fn reindexes_ordinary_metadata_after_consuming_task_only_payloads() {
    let session_state = create_durable_session_state(&blank_session());
    let children = Arc::new(Children);

    let input = delivery(json!({
        "kind": "deliver",
        "caller": {
            "callId": "call-parent",
            "subagentName": "research",
            "replyTo": { "kind": "hook", "token": "parent-turn" },
        },
        "deliveryMetadata": [
            { "channelKind": "test", "channelName": "main", "deliveryId": "task", "payloadIndex": 0 },
            { "channelKind": "test", "channelName": "main", "deliveryId": "ordinary", "payloadIndex": 1 },
        ],
        "payloads": [{ "task": { "views": [] } }, { "message": "parent message" }],
        "requestId": "request-1",
        "taskDeliveryId": "task-delivery-1",
        "turnPolicy": "queue",
    }));

    let (routed, _state, _ctx) = route(session_state, children, input).await;

    assert_eq!(routed.payloads.len(), 1);
    assert_eq!(
        routed.payloads[0].message,
        Some(UserContent::text("parent message"))
    );
    let metadata = routed.delivery_metadata.expect("reindexed metadata");
    assert_eq!(metadata.len(), 1);
    assert_eq!(metadata[0].metadata.delivery_id, "ordinary");
    assert_eq!(metadata[0].payload_index, 0);
    assert_eq!(routed.request_id.as_deref(), Some("request-1"));
    assert_eq!(routed.task_delivery_id.as_deref(), Some("task-delivery-1"));
    assert_eq!(
        routed.caller.as_ref().map(|caller| caller.call_id.as_str()),
        Some("call-parent")
    );
}

#[tokio::test]
async fn clear_discards_old_task_envelopes_but_preserves_truth_and_unrelated_user_input() {
    let mut old = run("task-1", "tool", "research");
    old["task"]["outcome"] = json!({"status":"cancelled"});
    let mut session = session_with_runs(vec![old]);
    session.state =
        adam_tasks::workflow_tool_runs::discard_task_results_for_clear(session.state.as_ref())
            .unwrap();
    let original = create_durable_session_state(&session);
    let reopened = serde_json::from_slice(&serde_json::to_vec(&original).unwrap()).unwrap();
    let children = Arc::new(RecordingChildren::default());
    let input = delivery(
        json!({"kind":"deliver","taskDeliveryId":"task-1:ready:completed", "payloads":[
            {"message":"old task output","task":{
                "inputRequests":[{"taskId":"task-1","replyTo":"old-reply","sequence":1,"stepIndex":0,"turnId":"turn-1",
                    "request":{"action":{"callId":"old-call","toolName":"ask","input":{},"kind":"tool-call"},
                    "kind":"question","prompt":"Old question","requestId":"old-question"}}],
                "agentRequests":[{"taskId":"task-1","replyTo":"old-agent","request":{"kind":"agent-invoke",
                    "invocationId":"old-invocation","input":{"target":"research","message":"Old work"}}}],
                "authorizationEvents":[{"taskId":"task-1","hookPayload":{"callId":"old-call","childSessionId":"old-child","subagentName":"research",
                    "event":{"type":"authorization.required","data":{"description":"Authorize Linear","name":"linear","sequence":1,"stepIndex":0,"turnId":"turn-1"}}}}],
                "views":[{"taskId":"task-1","metadata":{"kind":"tool","name":"research"},"status":"completed",
                    "lastOutput":{"type":"result","data":{"old":"result"}}}]
            }},
            {"message":"fresh unrelated human"}
        ]}),
    );
    let (routed, state, _) = route(reopened, children.clone(), input).await;
    assert_eq!(state, original);
    assert_eq!(
        recorded_outcome(&state, "task-1"),
        Some(json!({"status":"cancelled"}))
    );
    assert!(children.input_requests.lock().is_empty());
    assert!(children.agent_requests.lock().is_empty());
    assert!(children.authorization_events.lock().is_empty());
    assert_eq!(routed.payloads.len(), 1);
    assert_eq!(
        routed.payloads[0].message,
        Some(UserContent::text("fresh unrelated human"))
    );
    assert!(routed.payloads[0].task.is_none());
}
