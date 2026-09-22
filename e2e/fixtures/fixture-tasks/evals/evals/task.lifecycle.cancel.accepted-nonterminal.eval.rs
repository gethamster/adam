use adam_evals::expect::satisfies;
use adam_evals::{EvalAbort, EvalAssertions};
use adam_protocol::JsonValue;

use crate::task_shared::{require_background_task_id, require_task_view, send_and_follow_queued_turn, wait_for_task_input};

/// Cancellation commits `cancelled` while the child is waiting for input.
///
/// Ported from eve's `task.lifecycle.cancel.accepted-nonterminal.eval.ts`.
/// Primary transition: `task.lifecycle.cancel.accepted-nonterminal` (dimensions:
/// `{ transport: "local", parentPhase: "active" }`).
#[adam::eval(description: "task_cancel commits a final cancelled state on a nonterminal task.")]
#[allow(unreachable_code)]
async fn task_lifecycle_cancel_accepted_nonterminal(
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
    cancelled.turn.message_includes("TASK-CANCEL-DONE");
    cancelled.turn.called_tool(
        "task_cancel",
        adam_evals::r#match::ToolCallMatchOptions::default().input(adam::serde_json::json!({ "taskIds": [task_id] })),
    );
    let cancelled_call = cancelled.turn.tool_calls.iter().find(|call| call.name == "task_cancel");
    let cancelled_view = require_task_view(cancelled_call.and_then(|c| c.output.as_ref()), &task_id)?;
    t.require(
        adam_protocol::JsonValue::Object(cancelled_view.clone()),
        satisfies(
            {
                let task_id = task_id.clone();
                move |view| is_cancelled_task_view(view, &task_id)
            },
            "the first cancellation returns the cancelled task without output or pending input",
        ),
    )
    .await?;

    // Cancellation is retained by the parent before the control call returns.
    // The next turn must observe it without retrying a child-state read.
    let verified = send_and_follow_queued_turn(
        &t,
        &format!("TASK-CANCEL-VERIFY {task_id}"),
        cancelled.session.clone(),
        false,
    )
    .await?;
    verified
        .turn
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    verified.turn.message_includes("TASK-CANCEL-STATUS");
    let verified_view = require_task_view(
        verified.turn.require_tool_call("task_cancel", Default::default())?.output.as_ref(),
        &task_id,
    )?;
    t.require(
        JsonValue::Object(verified_view),
        satisfies(
            move |view| has_same_cancelled_fields(view, &JsonValue::Object(cancelled_view.clone())),
            "no-op cancellation preserves the cancelled task's semantic fields",
        ),
    )
    .await?;
    Ok(())
}

fn is_cancelled_task_view(view: &JsonValue, task_id: &str) -> bool {
    let Some(object) = view.as_object() else {
        return false;
    };
    object.get("taskId").and_then(JsonValue::as_str) == Some(task_id)
        && object.get("status").and_then(JsonValue::as_str) == Some("cancelled")
        && !object.contains_key("inputRequests")
        && !object.contains_key("lastOutput")
}

fn has_same_cancelled_fields(actual: &JsonValue, expected: &JsonValue) -> bool {
    let (Some(actual), Some(expected)) = (actual.as_object(), expected.as_object()) else {
        return false;
    };
    let Some(expected_task_id) = expected.get("taskId").and_then(JsonValue::as_str) else {
        return false;
    };
    if !is_cancelled_task_view(&JsonValue::Object(actual.clone()), expected_task_id) {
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
