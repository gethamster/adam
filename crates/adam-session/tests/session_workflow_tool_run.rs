//! `execution/session-workflow-tool-run.test.ts`, against
//! `adam_session::session_workflow_tool_run::handle_workflow_tool_run_message` (re-cited from its
//! prior mis-citation to `child_session_runtime.rs`, which holds only the [`ChildSessionRuntime`]
//! seam this file drives with a recording fake).

#[path = "support/mod.rs"]
mod support;

use std::sync::{Arc, Mutex};

use adam_definitions::BoxFuture;
use adam_harness::types::HarnessSession;
use adam_protocol::{
    JsonObject, RuntimeActionResult, ToolResultActionResult, WorkflowToolRunMessage,
    WorkflowToolRunRequestMessage,
};
use adam_session::child_session_runtime::{ChildSessionRuntime, SessionStateTransition};
use adam_session::durable_session_store::{DurableSessionState, create_durable_session_state};
use adam_session::error::SessionResult;
use adam_session::session::state_cursor::SessionStateCursor;
use adam_session::session_inbox::SessionInbox;
use adam_session::session_workflow_tool_run::{
    WorkflowMessageOutcome, handle_workflow_tool_run_message,
};
use adam_tasks::workflow_tool_runs::{WorkflowToolRun, register_workflow_tool_run};
use adam_workflow::{RunWritable, WorkflowError};
use serde_json::json;

fn blocking_run() -> HarnessSession {
    let entry: WorkflowToolRun = serde_json::from_value(json!({
        "lifetime": "turn",
        "callId": "call",
        "toolName": "agent",
        "origin": { "turnId": "turn", "stepIndex": 0 },
        "address": { "runId": "run", "hookToken": "control" },
    }))
    .expect("a workflow tool run");
    let state = register_workflow_tool_run(None, entry)
        .expect("registers")
        .expect("state changed");
    HarnessSession {
        session_id: "parent-session".into(),
        continuation_token: "parent-token".into(),
        state: Some(state),
        ..Default::default()
    }
}

/// Records every child-facing call `handle_workflow_tool_run_message` makes across the
/// session/subagent crate boundary — eve's `vi.mock` of `applyTaskAgentRequest` /
/// `cancelAgentInvocationOwnerStep` / `releaseAgentInvocationOwnerStep`.
#[derive(Default)]
struct RecordingChildren {
    agent_requests: Mutex<usize>,
    cancels: Mutex<usize>,
    releases: Mutex<usize>,
}

impl ChildSessionRuntime for RecordingChildren {
    fn apply_workflow_agent_request<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
        _session_writable: &'a RunWritable,
        _message: &'a WorkflowToolRunRequestMessage,
        _admitted: bool,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        *self.agent_requests.lock().unwrap() += 1;
        Box::pin(async { Ok(SessionStateTransition::default()) })
    }

    fn cancel_workflow_agent_owner<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
        _owner_id: &'a str,
    ) -> BoxFuture<'a, SessionResult<()>> {
        *self.cancels.lock().unwrap() += 1;
        Box::pin(async { Ok(()) })
    }

    fn release_workflow_agent_owner<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
        _owner_id: &'a str,
        _cancelled: bool,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        *self.releases.lock().unwrap() += 1;
        Box::pin(async { Ok(SessionStateTransition::default()) })
    }
}

/// eve: "settles the agent request once and treats workflow completion as an ordinary tool
/// result". Drives the same `request` (agent-settled) then `outcome` (workflow completion)
/// sequence through one cursor, exactly as eve's test does.
#[tokio::test]
async fn settles_the_agent_request_once_and_treats_workflow_completion_as_an_ordinary_tool_result()
{
    let session_state = create_durable_session_state(&blocking_run());
    let children = Arc::new(RecordingChildren::default());
    let outcome_slot: Arc<Mutex<Option<WorkflowMessageOutcome>>> = Arc::new(Mutex::new(None));

    let request = WorkflowToolRunMessage::Request(
        serde_json::from_value(json!({
            "from": {
                "callId": "call", "toolName": "agent", "execution": "blocking",
                "input": {}, "runId": "run", "sequence": 0, "stepIndex": 0, "turnId": "turn",
            },
            "replyTo": "reply",
            "request": {
                "kind": "agent-settled",
                "result": {
                    "callId": "call",
                    "kind": "subagent-result",
                    "origin": "child",
                    "subagentName": "agent",
                    "output": "done",
                    "outcome": {
                        "kind": "parked",
                        "result": { "kind": "succeeded", "output": "done" },
                        "usageDelta": {
                            "inputTokens": 2, "outputTokens": 3,
                            "cacheReadTokens": 0, "cacheWriteTokens": 0,
                        },
                    },
                },
            },
        }))
        .expect("a workflow-tool-run request message"),
    );
    let outcome_message = WorkflowToolRunMessage::Outcome(
        serde_json::from_value(json!({
            "from": {
                "callId": "call", "toolName": "agent", "execution": "blocking",
                "input": {}, "runId": "run", "sequence": 0, "stepIndex": 0, "turnId": "turn",
            },
            "result": { "status": "completed", "output": "done" },
        }))
        .expect("a workflow-tool-run outcome message"),
    );

    let children_for_body = children.clone();
    let outcome_slot_for_body = outcome_slot.clone();
    let (_engine, result) = support::run_ctx("session-workflow-tool-run", move |ctx| {
        let session_state = session_state.clone();
        let children = children_for_body.clone();
        let outcome_slot = outcome_slot_for_body.clone();
        let request = request.clone();
        let outcome_message = outcome_message.clone();
        async move {
            let inbox = SessionInbox::new(ctx.clone(), "parent-session");
            let writable = ctx.writable(None);
            let mut cursor =
                SessionStateCursor::new(inbox, writable, JsonObject::new(), session_state);
            handle_workflow_tool_run_message(&ctx, &mut cursor, children.as_ref(), &request)
                .await
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
            let outcome = handle_workflow_tool_run_message(
                &ctx,
                &mut cursor,
                children.as_ref(),
                &outcome_message,
            )
            .await
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
            *outcome_slot.lock().unwrap() = Some(outcome);
            Ok(json!(null))
        }
    })
    .await;
    result.expect("handles both messages");

    let outcome = outcome_slot.lock().unwrap().take().expect("an outcome");
    assert_eq!(
        outcome,
        WorkflowMessageOutcome::ToolResult(RuntimeActionResult::ToolResult(
            ToolResultActionResult {
                parent_call_id: None,
                call_id: "call".to_string(),
                is_error: None,
                kind: Default::default(),
                output: json!("done"),
                tool_name: "agent".to_string(),
            }
        ))
    );
    assert_eq!(*children.agent_requests.lock().unwrap(), 1);
    assert_eq!(*children.cancels.lock().unwrap(), 1);
    assert_eq!(*children.releases.lock().unwrap(), 1);
}
