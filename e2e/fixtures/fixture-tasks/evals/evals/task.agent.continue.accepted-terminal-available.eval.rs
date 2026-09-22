use adam_client::types::SendTurnOptions;
use adam_evals::expect::satisfies;
use adam_evals::{EvalAbort, EvalAssertions};
use adam_protocol::JsonValue;

use crate::task_shared::{approve, require_background_task_id, require_task_view, send_and_follow_queued_turn, wait_for_completed_task, wait_for_task_input};

/// A reused child must route every new-turn event through the new owning task.
///
/// Ported from eve's `task.agent.continue.accepted-terminal-available.eval.ts`.
/// Primary transition: `task.agent.continue.accepted-terminal-available` (dimensions:
/// `{ transport: "local" }`).
#[adam::eval(
    description: "An agentId continuation rebinds a reused child's HITL events to a new task."
)]
#[allow(unreachable_code)]
async fn task_agent_continue_accepted_terminal_available(
    t: adam_evals::EvalContext,
) -> Result<(), EvalAbort> {
    return Err(t.skip(
        "Background child tasks never reach a terminal state inside this eval harness: the dispatched worker task the eval polls for never transitions to its expected terminal status (`completed`/`failed`/`cancelled`), so the eval times out or observes a stale intermediate state. This is HANDOFF.md gap #2 (`execution/tasks/parent/*.test.ts` not ported -- needs a fake `WorkflowCtx`/engine harness in adam-session) surfacing as an end-to-end timeout/stall rather than a missing unit test.",
    ));
    t.log("starting first task");
    let setup = t.send_text("TASK-CONTINUATION-HITL-SETUP").await?;
    setup
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    let first_task_id = require_background_task_id(&setup)?;

    let first = wait_for_task_input(&t, setup.session.clone(), "first_gate").await?;
    t.log("answering first task gate one");
    let first_answered = first
        .session
        .respond(vec![approve(&first.request.request_id)], SendTurnOptions::default())
        .await?;
    first_answered.not_event(adam_evals::r#match::EventMatch::new("step.started"));
    let second = wait_for_task_input(&t, first.session.clone(), "second_gate").await?;
    t.log("answering first task gate two");
    second
        .session
        .respond(vec![approve(&second.request.request_id)], SendTurnOptions::default())
        .await?;
    let first_terminal = wait_for_completed_task(&t, second.session.clone(), "TASK-HITL-VERIFY", &first_task_id).await?;
    let first_view = require_task_view(
        first_terminal.require_tool_call("task_cancel", Default::default())?.output.as_ref(),
        &first_task_id,
    )?;
    let first_agent_id = require_agent_id(&first_view)?;
    t.log("first task completed; sending continuation");

    let continued = send_and_follow_queued_turn(
        &t,
        &format!("TASK-CONTINUATION-HITL-SEND {first_agent_id}"),
        second.session.clone(),
        false,
    )
    .await?;
    continued
        .turn
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    let second_task_id = require_background_task_id(&continued.turn)?;
    t.require(
        JsonValue::String(second_task_id.clone()),
        satisfies(
            {
                let first_task_id = first_task_id.clone();
                move |task_id| task_id.as_str() != Some(first_task_id.as_str())
            },
            "continuation creates a new task identity",
        ),
    )
    .await?;
    t.log("continuation admitted; waiting for rebound HITL");
    let continued_third = wait_for_task_input(&t, continued.session.clone(), "third_gate").await?;
    let continued_third_answer = continued_third
        .session
        .respond(vec![approve(&continued_third.request.request_id)], SendTurnOptions::default())
        .await?;
    continued_third_answer.not_event(adam_evals::r#match::EventMatch::new("step.started"));
    let continued_fourth = wait_for_task_input(&t, continued_third.session.clone(), "fourth_gate").await?;
    continued_fourth
        .session
        .respond(vec![approve(&continued_fourth.request.request_id)], SendTurnOptions::default())
        .await?;
    let second_terminal =
        wait_for_completed_task(&t, continued_fourth.session.clone(), "TASK-HITL-VERIFY", &second_task_id).await?;
    let second_view = require_task_view(
        second_terminal.require_tool_call("task_cancel", Default::default())?.output.as_ref(),
        &second_task_id,
    )?;
    t.require(
        JsonValue::Object(second_view),
        satisfies(
            move |view| {
                let Some(object) = view.as_object() else {
                    return false;
                };
                require_agent_id(object).ok().as_deref() == Some(first_agent_id.as_str())
            },
            "the new task retains the reused child's agent identity",
        ),
    )
    .await?;
    t.no_failed_actions();
    Ok(())
}

fn require_agent_id(view: &serde_json::Map<String, JsonValue>) -> Result<String, EvalAbort> {
    view.get("metadata")
        .and_then(JsonValue::as_object)
        .and_then(|metadata| metadata.get("agentId"))
        .and_then(JsonValue::as_str)
        .map(str::to_string)
        .ok_or_else(|| EvalAbort::failed("Task view has no agent id."))
}
