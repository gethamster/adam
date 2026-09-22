use adam_client::types::SendTurnOptions;
use adam_evals::{EvalAbort, EvalAssertions};

use crate::task_shared::{approve, require_background_task_id, send_and_follow_queued_turn, wait_for_completed_task, wait_for_task_input};

/// Once Q1's proxy route is retired, replaying its answer becomes new parent input and cannot
/// reach the child or clear Q2 from the task snapshot.
///
/// Ported from eve's `task.input.route.observed-stale-unrouted.eval.ts`.
/// Primary transition: `task.input.route.observed-stale-unrouted` (dimensions:
/// `{ transport: "local" }`).
#[adam::eval(
    description: "An answer for a retired proxy route becomes parent input without unblocking or erasing the child's newer request."
)]
#[allow(unreachable_code)]
async fn task_input_route_observed_stale_unrouted(
    t: adam_evals::EvalContext,
) -> Result<(), EvalAbort> {
    return Err(t.skip(
        "Background child tasks never reach a terminal state inside this eval harness: the dispatched worker task the eval polls for never transitions to its expected terminal status (`completed`/`failed`/`cancelled`), so the eval times out or observes a stale intermediate state. This is HANDOFF.md gap #2 (`execution/tasks/parent/*.test.ts` not ported -- needs a fake `WorkflowCtx`/engine harness in adam-session) surfacing as an end-to-end timeout/stall rather than a missing unit test.",
    ));
    let started = t.send_text("TASK-INPUT-BATCH-ORDERING").await?;
    started
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    let task_id = require_background_task_id(&started)?;

    let first = wait_for_task_input(&t, started.session.clone(), "first_gate").await?;
    let first_answer = first
        .session
        .respond(vec![approve(&first.request.request_id)], SendTurnOptions::default())
        .await?;
    first_answer
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;

    let second = wait_for_task_input(&t, first.session.clone(), "second_gate").await?;
    // Stale: replays Q1's request id against the session that now has Q2 pending.
    let stale = second
        .session
        .respond(vec![approve(&first.request.request_id)], SendTurnOptions::default())
        .await?;
    stale
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    stale.event(adam_evals::r#match::EventMatch::new("step.started").count(1));
    stale.no_failed_actions();

    let after_stale = send_and_follow_queued_turn(
        &t,
        &format!("TASK-INPUT-BATCH-VERIFY {task_id}"),
        second.session.clone(),
        false,
    )
    .await?;
    after_stale.turn.not_called_tool("task_cancel");

    // This exact Q2 response can only resume the child if the stale Q1 answer left Q2
    // outstanding. Completion below is the externally observable proof.
    let second_answer = after_stale
        .session
        .respond(vec![approve(&second.request.request_id)], SendTurnOptions::default())
        .await?;
    second_answer
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;

    let verified = wait_for_completed_task(&t, after_stale.session.clone(), "TASK-INPUT-BATCH-VERIFY", &task_id).await?;
    verified
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    verified.message_includes("TASK-INPUT-BATCH-STATUS");
    t.no_failed_actions();
    Ok(())
}
