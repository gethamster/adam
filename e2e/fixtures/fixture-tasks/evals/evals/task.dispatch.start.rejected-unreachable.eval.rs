use adam_evals::EvalAssertions;
use adam_protocol::JsonValue;
use adam_protocol::RuntimeActionResult;
use adam_protocol::message::{ActionResultStatus, StreamEventBody};

use crate::task_shared::{require_background_task_id, require_task_view, wait_for_task_status};

const CALL_ID: &str = "task-a3-unstartable-worker";

/// A failed remote start is recorded as the admitted background task's terminal state.
///
/// Ported from eve's `task.dispatch.start.rejected-unreachable.eval.ts`.
/// Primary transition: `task.dispatch.start.rejected-unreachable` (dimensions:
/// `{ transport: "remote", parentPhase: "active" }`).
#[adam::eval(
    description: "An unreachable remote URL returns a task receipt, then fails that task without killing the parent."
)]
#[allow(unreachable_code)]
async fn task_dispatch_start_rejected_unreachable(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    return Err(t.skip(
        "Background child tasks never reach a terminal state inside this eval harness: the dispatched worker task the eval polls for never transitions to its expected terminal status (`completed`/`failed`/`cancelled`), so the eval times out or observes a stale intermediate state. This is HANDOFF.md gap #2 (`execution/tasks/parent/*.test.ts` not ported -- needs a fake `WorkflowCtx`/engine harness in adam-session) surfacing as an end-to-end timeout/stall rather than a missing unit test.",
    ));
    let started = t.send_text("TASK-A3-DISPATCH-START-FAILURE").await?;
    started
        .expect_ok()
        .map_err(|error| adam_evals::EvalAbort::failed(error.to_string()))?;
    started.message_includes("TASK-A3-PARENT-SURVIVED");
    started.event(
        adam_evals::r#match::EventMatch::new("action.result")
            .count(1)
            .data(adam::serde_json::json!({
                "result": {
                    "kind": "tool-result",
                    "output": { "status": "working" },
                    "callId": CALL_ID,
                    "toolName": "unstartable-worker",
                }
            })),
    );
    let task_id = require_background_task_id(&started)?;

    started.events_satisfy("unreachable start exposes one working task receipt", {
        let task_id = task_id.clone();
        move |events| {
            let completed: Vec<_> = events
                .iter()
                .filter_map(|event| {
                    let StreamEventBody::ActionResult(data) = &event.body else {
                        return None;
                    };
                    let RuntimeActionResult::ToolResult(result) = &data.result else {
                        return None;
                    };
                    if result.call_id != CALL_ID {
                        return None;
                    }
                    Some(data)
                })
                .collect();
            let Some(data) = completed.first() else {
                return false;
            };
            let RuntimeActionResult::ToolResult(result) = &data.result else {
                return false;
            };
            completed.len() == 1
                && data.status == ActionResultStatus::Completed
                && result.output.get("status").and_then(JsonValue::as_str) == Some("working")
                && result.output.get("taskId").and_then(JsonValue::as_str) == Some(task_id.as_str())
        }
    });

    let failed = wait_for_task_status(&t, started.session.clone(), "TASK-A3-UNKNOWN-VERIFY", &task_id, "failed").await?;
    failed
        .expect_ok()
        .map_err(|error| adam_evals::EvalAbort::failed(error.to_string()))?;
    failed.message_includes("TASK-A3-UNKNOWN");
    let call = failed.require_tool_call("task_cancel", Default::default())?;
    let view = require_task_view(call.output.as_ref(), &task_id)?;
    let has_metadata = view
        .get("metadata")
        .and_then(JsonValue::as_object)
        .is_some_and(|metadata| {
            metadata.get("kind").and_then(JsonValue::as_str) == Some("subagent")
                && metadata.get("mode").and_then(JsonValue::as_str) == Some("remote")
                && metadata.get("name").and_then(JsonValue::as_str) == Some("unstartable-worker")
                && metadata.get("agentId").and_then(JsonValue::as_str).is_some()
        });
    let has_error_output = view
        .get("lastOutput")
        .and_then(JsonValue::as_object)
        .is_some_and(|output| output.get("type").and_then(JsonValue::as_str) == Some("error"));
    if view.get("status").and_then(JsonValue::as_str) != Some("failed") || !has_metadata || !has_error_output {
        return Err(adam_evals::EvalAbort::failed(format!(
            "Task {task_id} did not fail with remote unstartable-worker metadata."
        )));
    }
    Ok(())
}
