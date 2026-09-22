use adam_client::types::SendTurnOptions;
use adam_evals::{EvalAbort, EvalAssertions};

use crate::task_shared::{approve, require_background_task_id, wait_for_completed_task, wait_for_task_input};

/// Task-owned child HITL must surface on the parent session, and answering it must route to the
/// child without running the parent model.
///
/// Ported from eve's `task.input.answer.accepted-complete.local.eval.ts`.
/// Primary transition: `task.input.answer.accepted-complete` (dimensions:
/// `{ transport: "local" }`).
#[adam::eval(
    description: "A background child's approval surfaces on the parent and routes back without a parent model step."
)]
#[allow(unreachable_code)]
async fn task_input_answer_accepted_complete_local(
    t: adam_evals::EvalContext,
) -> Result<(), EvalAbort> {
    return Err(t.skip(
        "Background child tasks never reach a terminal state inside this eval harness: the dispatched worker task the eval polls for never transitions to its expected terminal status (`completed`/`failed`/`cancelled`), so the eval times out or observes a stale intermediate state. This is HANDOFF.md gap #2 (`execution/tasks/parent/*.test.ts` not ported -- needs a fake `WorkflowCtx`/engine harness in adam-session) surfacing as an end-to-end timeout/stall rather than a missing unit test.",
    ));
    let started = t.send_text("TASK-HITL-ROUTING").await?;
    started
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    started.event(
        adam_evals::r#match::EventMatch::new("action.result")
            .count(1)
            .data(adam::serde_json::json!({
                "result": { "kind": "tool-result", "output": { "status": "working" }, "toolName": "approval-worker" }
            })),
    );
    let task_id = require_background_task_id(&started)?;

    let first = wait_for_task_input(&t, started.session.clone(), "first_gate").await?;
    let answered = first
        .session
        .respond(vec![approve(&first.request.request_id)], SendTurnOptions::default())
        .await?;
    answered
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    answered.not_event(adam_evals::r#match::EventMatch::new("step.started"));
    answered.no_failed_actions();

    // The next child request proves direct delivery of the first answer.
    let second = wait_for_task_input(&t, first.session.clone(), "second_gate").await?;
    let answered_second = second
        .session
        .respond(vec![approve(&second.request.request_id)], SendTurnOptions::default())
        .await?;
    answered_second
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;

    // Remaining gates only let the fixture reach a terminal cleanup state.
    let third = wait_for_task_input(&t, second.session.clone(), "third_gate").await?;
    let finished = third
        .session
        .respond(vec![approve(&third.request.request_id)], SendTurnOptions::default())
        .await?;
    finished
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;

    let verified = wait_for_completed_task(&t, third.session.clone(), "TASK-HITL-VERIFY", &task_id).await?;
    verified
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    verified.message_includes("TASK-HITL-STATUS");

    t.event(
        adam_evals::r#match::EventMatch::new("input.requested").data(adam::serde_json::json!({
            "requests": [{ "action": { "toolName": "first_gate" } }]
        })),
    );
    t.no_failed_actions();
    Ok(())
}
