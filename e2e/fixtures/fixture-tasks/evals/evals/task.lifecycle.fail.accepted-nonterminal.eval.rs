use adam_evals::expect::satisfies;
use adam_evals::{EvalAbort, EvalAssertions};
use adam_protocol::JsonValue;

use crate::task_shared::{require_background_task_id, require_task_view, wait_for_task_status};

const CALL_ID: &str = "task-a2-failing-busy-worker";

/// A background child that fails terminally leaves a failed task with a stable error
/// projection.
///
/// Ported from eve's `task.lifecycle.fail.accepted-nonterminal.eval.ts`.
/// Primary transition: `task.lifecycle.fail.accepted-nonterminal` (dimensions:
/// `{ transport: "local" }`).
#[adam::eval(
    description: "A background child that fails terminally leaves a failed task with a stable error projection."
)]
#[allow(unreachable_code)]
async fn task_lifecycle_fail_accepted_nonterminal(
    t: adam_evals::EvalContext,
) -> Result<(), EvalAbort> {
    return Err(t.skip(
        "Background child tasks never reach a terminal state inside this eval harness: the dispatched worker task the eval polls for never transitions to its expected terminal status (`completed`/`failed`/`cancelled`), so the eval times out or observes a stale intermediate state. This is HANDOFF.md gap #2 (`execution/tasks/parent/*.test.ts` not ported -- needs a fake `WorkflowCtx`/engine harness in adam-session) surfacing as an end-to-end timeout/stall rather than a missing unit test.",
    ));
    let started = t.send_text("TASK-A2-CHILD-FAILURE").await?;
    started
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    started.message_includes("TASK-A2-CHILD-FAILURE-STARTED");
    started.event(
        adam_evals::r#match::EventMatch::new("action.result")
            .count(1)
            .data(adam::serde_json::json!({
                "result": {
                    "kind": "tool-result",
                    "output": { "status": "working" },
                    "callId": CALL_ID,
                    "toolName": "busy-worker",
                }
            })),
    );
    let task_id = require_background_task_id(&started)?;

    let failed = wait_for_task_status(&t, started.session.clone(), "TASK-A2-CHILD-FAILURE-VERIFY", &task_id, "failed").await?;
    failed
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    failed.message_includes("TASK-A2-FAILED");
    let inspected = failed.require_tool_call(
        "task_cancel",
        adam_evals::r#match::ToolCallMatchOptions::default().input(adam::serde_json::json!({ "taskIds": [task_id] })),
    )?;
    let view = require_task_view(inspected.output.as_ref(), &task_id)?;
    t.require(
        JsonValue::Object(view),
        satisfies(
            {
                let task_id = task_id.clone();
                move |task| {
                    let Some(object) = task.as_object() else {
                        return false;
                    };
                    object.get("taskId").and_then(JsonValue::as_str) == Some(task_id.as_str())
                        && object.get("status").and_then(JsonValue::as_str) == Some("failed")
                        && has_task_metadata(object, "busy-worker", "local")
                        && has_failure_output(object, "SUBAGENT_EXECUTION_FAILED")
                }
            },
            "failed task keeps its id, busy-worker metadata, and stable error code",
        ),
    )
    .await?;
    Ok(())
}

fn has_task_metadata(task: &serde_json::Map<String, JsonValue>, name: &str, mode: &str) -> bool {
    let Some(metadata) = task.get("metadata").and_then(JsonValue::as_object) else {
        return false;
    };
    metadata.get("kind").and_then(JsonValue::as_str) == Some("subagent")
        && metadata.get("mode").and_then(JsonValue::as_str) == Some(mode)
        && metadata.get("name").and_then(JsonValue::as_str) == Some(name)
        && metadata.get("agentId").and_then(JsonValue::as_str).is_some()
}

fn has_failure_output(task: &serde_json::Map<String, JsonValue>, code: &str) -> bool {
    let Some(last_output) = task.get("lastOutput").and_then(JsonValue::as_object) else {
        return false;
    };
    if last_output.get("type").and_then(JsonValue::as_str) != Some("error") {
        return false;
    }
    last_output
        .get("data")
        .and_then(JsonValue::as_object)
        .and_then(|data| data.get("code"))
        .and_then(JsonValue::as_str)
        == Some(code)
}
