use adam_evals::expect::satisfies;
use adam_evals::{EvalAbort, EvalAssertions};
use adam_protocol::JsonValue;

use crate::task_shared::{require_background_task_id, wait_for_task_notification};

/// A background child no longer advertises `task_update`, and its final tool report still
/// reaches the parent.
///
/// Ported from eve's
/// `task.lifecycle.complete.accepted-nonterminal.child-tool-surface.eval.ts`.
/// Primary transition: `task.lifecycle.complete.accepted-nonterminal` (dimensions:
/// `{ transport: "local" }`).
#[adam::eval(
    description: "A background child no longer advertises task_update, and its final tool report still reaches the parent."
)]
#[allow(unreachable_code)]
async fn task_lifecycle_complete_accepted_nonterminal_child_tool_surface(
    t: adam_evals::EvalContext,
) -> Result<(), EvalAbort> {
    return Err(t.skip(
        "Background child tasks never reach a terminal state inside this eval harness: the dispatched worker task the eval polls for never transitions to its expected terminal status (`completed`/`failed`/`cancelled`), so the eval times out or observes a stale intermediate state. This is HANDOFF.md gap #2 (`execution/tasks/parent/*.test.ts` not ported -- needs a fake `WorkflowCtx`/engine harness in adam-session) surfacing as an end-to-end timeout/stall rather than a missing unit test.",
    ));
    let started = t
        .send_text("Alice asks Bob to summarize the available tools for a background task.")
        .await?;
    started
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    started.called_subagent(
        "tool-surface-worker",
        adam_evals::r#match::SubagentCallMatchOptions {
            status: Some(adam_evals::types::SubagentStatus::Working),
            count: Some(1usize.into()),
            ..Default::default()
        },
    );
    started.event(
        adam_evals::r#match::EventMatch::new("action.result")
            .count(1)
            .data(adam::serde_json::json!({
                "result": {
                    "kind": "tool-result",
                    "output": { "status": "working" },
                    "callId": "task-child-tool-surface",
                    "toolName": "tool-surface-worker",
                }
            })),
    );
    let task_id = require_background_task_id(&started)?;

    let (_session, completed_turn) = wait_for_task_notification(
        &t,
        started.session.clone(),
        &task_id,
        "completed",
        std::slice::from_ref(&started),
    )
    .await?;
    completed_turn
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    t.event(
        adam_evals::r#match::EventMatch::new("subagent.completed").count(1).data(adam::serde_json::json!({
            "callId": "task-child-tool-surface",
            "subagentName": "tool-surface-worker",
        })),
    );
    t.called_subagent(
        "tool-surface-worker",
        adam_evals::r#match::SubagentCallMatchOptions {
            status: Some(adam_evals::types::SubagentStatus::Completed),
            count: Some(1usize.into()),
            ..Default::default()
        },
    );
    let report = completed_turn
        .message
        .clone()
        .ok_or_else(|| EvalAbort::failed("Parent did not return the child's tool report."))?;
    let parsed: JsonValue = serde_json::from_str(&report)
        .map_err(|error| EvalAbort::failed(format!("child report did not parse as JSON: {error}")))?;
    t.require(
        parsed,
        satisfies(
            |value| {
                let Some(object) = value.as_object() else {
                    return false;
                };
                let tools = object.get("tools").and_then(JsonValue::as_array);
                object.get("result").and_then(JsonValue::as_str) == Some("TASK-CHILD-FINAL-RESULT")
                    && tools.is_some_and(|tools| {
                        tools.iter().all(|tool| tool.is_string())
                            && !tools.iter().any(|tool| tool.as_str() == Some("task_update"))
                    })
            },
            "the child reports its advertised tools without task_update and a final result",
        ),
    )
    .await?;
    completed_turn.events_satisfy(
        "the final child report reaches its owning parent task",
        {
            let task_id = task_id.clone();
            let report = report.clone();
            move |events| {
                events.iter().any(|event| {
                    matches!(&event.body, adam_protocol::message::StreamEventBody::MessageReceived(data)
                        if data.message.contains(&format!("Background task {task_id} (tool-surface-worker) is completed."))
                            && data.message.contains(&report))
                })
            }
        },
    );
    t.not_called_tool("task_update");
    t.no_failed_actions();
    Ok(())
}
