//! Port of eve's `execution/tasks/parent/dispatch.test.ts`.
//!
//! `isTaskControlAction`/`is_task_control_action` is a pure predicate and ports directly.
//! `cancelOwnedTask`/`cancel_owned_task`'s eve counterpart drives cooperative cancellation
//! through mocked timers (`vi.useFakeTimers`, `WORKFLOW_CANCELLATION_SETTLE_MS`) and a mocked
//! `cancelRun`/`resumeSessionInbox`; the adam port (`crates/adam-session/src/tasks/parent/
//! dispatch.rs`) has none of that timer/retry machinery — it sends one cancel command, calls the
//! injected `TaskExecutorCancel`, and settles cooperatively via `settle_workflow_tool_run_cancellation`
//! (`crates/adam-session/src/tools/workflow/cancel.rs`), which itself has no watchdog/hard-cancel
//! path. So eve's timer-driven cases (hard-cancel after N seconds, retry-after-inbox-closed
//! races, `invocationCallOrder` assertions) have no adam behaviour to port against; see the test
//! module doc comment at the bottom for the one architecturally-portable case (the early-return
//! when completion already won the race) that this file exercises against a real engine.

#[path = "support/mod.rs"]
mod support;

use adam_protocol::{JsonObject, SessionAuth, TaskMetadata, ToolCallActionRequest, ToolCallKind};
use adam_session::session::state_cursor::SessionStateCursor;
use adam_session::session_inbox::SessionInbox;
use adam_session::tasks::parent::dispatch::{cancel_owned_task, is_task_control_action};
use adam_tasks::workflow_tool_runs::{
    BackgroundWorkflowToolRun, TaskAgentDispatchContext, WorkflowTaskPayload,
    WorkflowToolRunAddress, WorkflowToolRunOrigin,
};

fn entry_with_outcome(outcome: Option<serde_json::Value>) -> BackgroundWorkflowToolRun {
    let mut task = WorkflowTaskPayload::new(
        "task-1",
        TaskMetadata {
            kind: "tool".to_string(),
            name: "export".to_string(),
            extra: Default::default(),
        },
        TaskAgentDispatchContext::anonymous(),
    );
    task.outcome = outcome;
    BackgroundWorkflowToolRun {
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
        extra: JsonObject::new(),
    }
}

mod task_control_actions {
    use super::*;

    #[test]
    fn recognizes_task_cancel_as_a_task_control() {
        let action = ToolCallActionRequest {
            call_id: "call-1".to_string(),
            input: JsonObject::new(),
            kind: ToolCallKind::default(),
            tool_name: "task_cancel".to_string(),
        };
        assert!(is_task_control_action(&action));
    }

    #[test]
    fn does_not_recognize_task_update_as_a_task_control() {
        let action = ToolCallActionRequest {
            call_id: "call-1".to_string(),
            input: JsonObject::new(),
            kind: ToolCallKind::default(),
            tool_name: "task_update".to_string(),
        };
        assert!(!is_task_control_action(&action));
    }
}

/// eve: "leaves child work untouched when completion won the cancellation race". The Rust
/// `cancel_owned_task` checks `read_workflow_task_view(&entry.task)`'s status before doing
/// anything: a non-cancelled terminal outcome short-circuits with the recorded view and never
/// calls `send_task_command`, the injected `TaskExecutorCancel`, or `notify_task_parent_view` —
/// so this needs no hook, no seeded run, and (unlike eve's version) no `cancel_owned_work` mock
/// to assert was never invoked, since the Rust signature only takes an `Option<&dyn
/// TaskExecutorCancel>` and passing `None` makes "never called" true by construction rather than
/// an assertion.
#[tokio::test]
async fn leaves_child_work_untouched_when_completion_won_the_cancellation_race() {
    let entry = entry_with_outcome(Some(serde_json::json!({
        "status": "completed",
        "lastOutput": { "type": "result", "data": "Finished" },
    })));

    let (_engine, result) = support::run_ctx("dispatch-completed-race", move |ctx| {
        let entry = entry.clone();
        async move {
            let inbox = SessionInbox::new(ctx.clone(), "parent-session");
            let writable = ctx.writable(None);
            let session_state = adam_session::durable_session_store::create_durable_session_state(
                &adam_harness::types::HarnessSession {
                    session_id: "parent-session".to_string(),
                    continuation_token: "parent".to_string(),
                    ..Default::default()
                },
            );
            let mut cursor =
                SessionStateCursor::new(inbox, writable, JsonObject::new(), session_state);
            let view = cancel_owned_task(&ctx, &mut cursor, None, &entry)
                .await
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
            Ok(serde_json::to_value(view).expect("view serializes"))
        }
    })
    .await;

    let view = result.expect("cancel_owned_task returns the already-settled view");
    assert_eq!(view["status"], serde_json::json!("completed"));
}

#[test]
fn auth_helper_is_anonymous_by_default() {
    // Sanity check on the fixture helper above: TaskAgentDispatchContext::anonymous() carries a
    // default SessionAuth, matching eve's `{ auth: { current: null, initiator: null } }`.
    assert_eq!(
        TaskAgentDispatchContext::anonymous().auth,
        SessionAuth::default()
    );
}
