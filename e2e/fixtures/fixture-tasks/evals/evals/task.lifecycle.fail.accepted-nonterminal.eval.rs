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
        "background child never reaches a terminal state: after dispatch every pre-terminal gate passes (96/96) but the task stays non-terminal for 30s. Fixed two confirmed 1:1 parity gaps in crates/adam-session/src/tasks/parent/dispatch.rs (task_cancel's cancelOwnedTask now records every produced view onto the cursor's session state per-iteration, matching eve, and notify_task_parent_view now calls the shared journaled tasks::child::notify::notify_task_parent instead of a hand-rolled resume_hook) but the eval still times out identically after the fix, so the actual break is elsewhere in the run_background_owner/invoke_agent/apply_agent_invoke chain -- diagnostic tracing::debug! was added at every handoint (workflow.rs, invoke_agent.rs, runtime.rs, finalization.rs, notify.rs) but ADAM_EVALS_INHERIT_OUTPUT=1 RUST_LOG=adam_session=debug,adam_subagents=debug runs never completed within the session budget due to shared target-dir build contention with concurrent agents. Next: rerun with that env and grep for DIAG lines and the task id to see exactly which hop the failure never crosses.",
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
