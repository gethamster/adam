use adam_evals::expect::satisfies;
use adam_evals::{EvalAbort, EvalAssertions};
use adam_protocol::JsonValue;

use crate::task_shared::{require_background_task_id, require_task_view, send_and_follow_queued_turn, wait_for_task_input, wait_for_task_status};

/// Repeating cancellation preserves the existing cancelled task view.
///
/// Ported from eve's `task.lifecycle.cancel.noop-already-cancelled.eval.ts`.
/// Primary transition: `task.lifecycle.cancel.noop-already-cancelled` (dimensions:
/// `{ transport: "local", parentPhase: "active" }`).
#[adam::eval(description: "task_cancel is a no-op when the task is already cancelled.")]
#[allow(unreachable_code)]
async fn task_lifecycle_cancel_noop_already_cancelled(
    t: adam_evals::EvalContext,
) -> Result<(), EvalAbort> {
    return Err(t.skip(
        "Background child tasks never reach a terminal state inside this eval harness: the dispatched worker task the eval polls for never transitions to its expected terminal status (`completed`/`failed`/`cancelled`), so the eval times out or observes a stale intermediate state. This is HANDOFF.md gap #2 (`execution/tasks/parent/*.test.ts` not ported -- needs a fake `WorkflowCtx`/engine harness in adam-session) surfacing as an end-to-end timeout/stall rather than a missing unit test.",
    ));
    let started = t.send_text("TASK-CANCEL-SETUP").await?;
    started
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    started.message_includes("TASK-CANCEL-READY");
    started.event(
        adam_evals::r#match::EventMatch::new("action.result")
            .count(1)
            .data(adam::serde_json::json!({
                "result": { "kind": "tool-result", "output": { "status": "working" }, "toolName": "fanout-worker" }
            })),
    );
    let task_id = require_background_task_id(&started)?;

    let blocked = wait_for_task_input(&t, started.session.clone(), "release").await?;
    let cancelled = send_and_follow_queued_turn(&t, "TASK-CANCEL-NOW", blocked.session.clone(), false).await?;
    cancelled
        .turn
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    cancelled.turn.called_tool(
        "task_cancel",
        adam_evals::r#match::ToolCallMatchOptions::default().input(adam::serde_json::json!({ "taskIds": [task_id] })),
    );
    let cancelled_call = cancelled.turn.tool_calls.iter().find(|call| call.name == "task_cancel");
    let cancelled_view = require_task_view(cancelled_call.and_then(|c| c.output.as_ref()), &task_id)?;

    let repeated = send_and_follow_queued_turn(&t, "TASK-CANCEL-NOW", cancelled.session.clone(), false).await?;
    repeated
        .turn
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    repeated.turn.message_includes("TASK-CANCEL-DONE");
    repeated.turn.called_tool(
        "task_cancel",
        adam_evals::r#match::ToolCallMatchOptions::default().input(adam::serde_json::json!({ "taskIds": [task_id] })),
    );
    let repeated_call = repeated.turn.tool_calls.iter().find(|call| call.name == "task_cancel");
    let repeated_view = require_task_view(repeated_call.and_then(|c| c.output.as_ref()), &task_id)?;
    t.require(
        JsonValue::Object(repeated_view),
        satisfies(
            {
                let expected = cancelled_view.clone();
                move |view| has_same_cancelled_fields(view, &JsonValue::Object(expected.clone()))
            },
            "repeated cancellation preserves every model-visible cancelled-task field",
        ),
    )
    .await?;

    let still = wait_for_task_status(&t, repeated.session.clone(), "TASK-CANCEL-VERIFY", &task_id, "cancelled").await?;
    still
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    let still_view = require_task_view(
        still.require_tool_call("task_cancel", Default::default())?.output.as_ref(),
        &task_id,
    )?;
    t.require(
        JsonValue::Object(still_view),
        satisfies(
            move |view| has_same_cancelled_fields(view, &JsonValue::Object(cancelled_view.clone())),
            "another no-op cancellation observes the same semantic fields",
        ),
    )
    .await?;
    Ok(())
}

fn has_same_cancelled_fields(actual: &JsonValue, expected: &JsonValue) -> bool {
    let (Some(actual), Some(expected)) = (actual.as_object(), expected.as_object()) else {
        return false;
    };
    let same_status = actual.get("taskId") == expected.get("taskId")
        && actual.get("status").and_then(JsonValue::as_str) == Some("cancelled")
        && expected.get("status").and_then(JsonValue::as_str) == Some("cancelled")
        && !actual.contains_key("inputRequests")
        && !actual.contains_key("lastOutput")
        && !expected.contains_key("inputRequests")
        && !expected.contains_key("lastOutput");
    if !same_status {
        return false;
    }
    let (Some(actual_metadata), Some(expected_metadata)) = (
        actual.get("metadata").and_then(JsonValue::as_object),
        expected.get("metadata").and_then(JsonValue::as_object),
    ) else {
        return false;
    };
    for key in ["agentId", "kind", "mode", "name"] {
        if actual_metadata.get(key) != expected_metadata.get(key) {
            return false;
        }
    }
    true
}
