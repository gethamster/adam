//! Port of eve's `execution/tasks/parent/hitl-proxy-steps.test.ts`, `describe("recordTaskInputRequestStep")`.
//!
//! `record_task_input_request` (`crates/adam-session/src/tasks/parent/hitl_proxy_steps.rs`) is a
//! plain sync function over `DurableSessionState` — it needs no `WorkflowCtx`/engine at all, so
//! this file builds session-state fixtures directly with `register_workflow_tool_run` /
//! `create_durable_session_state` rather than eve's `vi.mock(#execution/durable-session-store.js)`
//! + `createTestSessionState` combination.
//!
//! `describe("recordTerminalTaskViewsStep")` is NOT ported here: `record_terminal_task_views`
//! needs a live `SessionStateCursor` (hooks claimed against a real engine) *and* a
//! `ChildSessionRuntime` plus the instrumentation/agent-handle-store plumbing eve's test mocks
//! (`bindSessionInstrumentation`, `getCompiledRuntimeAgentBundle`) — porting it faithfully is out
//! of this pass's budget; see the crate's `HANDOFF.md` gap list, item 2.

use adam_harness::types::HarnessSession;
use adam_protocol::{
    InputRequest, InputRequestKind, TaskInputRequestDelivery, ToolCallActionRequest, ToolCallKind,
};
use adam_session::durable_session_store::create_durable_session_state;
use adam_session::tasks::parent::hitl_proxy_steps::{
    RecordedTaskInputRequest, record_task_input_request,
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
            kind: ToolCallKind::default(),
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
