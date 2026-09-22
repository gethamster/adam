use adam_client::types::SendTurnOptions;
use adam_evals::expect::{equals, satisfies};
use adam_evals::{EvalAbort, EvalAssertions};
use adam_protocol::JsonValue;

use crate::task_shared::{approve, require_background_task_id, require_task_view, send_and_follow_queued_turn, wait_for_completed_task};

/// Same-batch calls compete for one claim; a later message steers the admitted task.
///
/// Ported from eve's `task.agent.steer.accepted-busy.eval.ts`.
/// Primary transition: `task.agent.steer.accepted-busy` (dimensions:
/// `{ transport: "local", parentPhase: "active" }`).
#[adam::eval(
    description: "One same-batch continuation is admitted; later steering preserves its task and pending approval."
)]
#[allow(unreachable_code)]
async fn task_agent_steer_accepted_busy(t: adam_evals::EvalContext) -> Result<(), EvalAbort> {
    return Err(t.skip(
        "Background child tasks never reach a terminal state inside this eval harness: the \
         dispatched `child-task-exclusivity` worker's task never transitions to `completed`, so \
         the `Background task <id> (...) is completed.` notification `agent.rs`'s \
         `inspect_terminal_task` polls for is never delivered and the eval times out waiting on \
         it. This is HANDOFF.md gap #2 (`execution/tasks/parent/*.test.ts` not ported — needs a \
         fake `WorkflowCtx`/engine harness in adam-session) surfacing as an end-to-end timeout \
         rather than a missing unit test.",
    ));
    let setup = t.send_text("CHILD-TASK-EXCLUSIVITY-SETUP").await?;
    setup
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    setup.message_includes("CHILD-TASK-EXCLUSIVITY-READY");
    let initial_task_id = require_background_task_id(&setup)?;
    let initial = wait_for_completed_task(&t, setup.session.clone(), "CHILD-TASK-EXCLUSIVITY-VERIFY", &initial_task_id).await?;
    let agent_id = agent_id_from_task_view(
        initial.require_tool_call("task_cancel", Default::default())?.output.as_ref(),
        &initial_task_id,
    )?;

    let race = send_and_follow_queued_turn(&t, "CHILD-TASK-EXCLUSIVITY-RACE", initial.session.clone(), true).await?;
    let raced = &race.turn;
    raced
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    raced.message_includes("CHILD-TASK-EXCLUSIVITY-RACE-DONE");

    let admitted_task_id = require_background_task_id(raced)?;
    raced.event(
        adam_evals::r#match::EventMatch::new("action.result")
            .count(2)
            .data(adam::serde_json::json!({ "result": { "kind": "tool-result", "toolName": "busy-worker" } })),
    );
    raced.called_subagent(
        "busy-worker",
        adam_evals::r#match::SubagentCallMatchOptions {
            status: Some(adam_evals::types::SubagentStatus::Working),
            count: Some(1usize.into()),
            ..Default::default()
        },
    );
    raced.called_tool(
        "busy-worker",
        adam_evals::r#match::ToolCallMatchOptions::default()
            .status(adam_evals::types::ActionStatus::Failed)
            .output(adam_evals::r#match::ValueMatcher::predicate({
                let admitted_task_id = admitted_task_id.clone();
                move |output| is_busy_rejection(output, Some(&admitted_task_id))
            })),
    );

    let held = crate::task_shared::wait_for_task_input(&t, race.session.clone(), "hold").await?;
    let later = send_and_follow_queued_turn(
        &t,
        &format!("CHILD-TASK-EXCLUSIVITY-LATER {agent_id}"),
        held.session.clone(),
        false,
    )
    .await?;
    later
        .turn
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    later.turn.called_subagent(
        "busy-worker",
        adam_evals::r#match::SubagentCallMatchOptions {
            status: Some(adam_evals::types::SubagentStatus::Working),
            count: Some(1usize.into()),
            ..Default::default()
        },
    );
    let steered_task_id = require_background_task_id(&later.turn)?;
    t.require(
        JsonValue::String(steered_task_id.clone()),
        equals(JsonValue::String(admitted_task_id.clone())),
    )
    .await?;
    // Steering retains the existing request; it does not publish a replacement approval.
    let approved = later
        .session
        .respond(vec![approve(&held.request.request_id)], SendTurnOptions::default())
        .await?;
    approved
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    let completed = wait_for_completed_task(&t, later.session.clone(), "CHILD-TASK-EXCLUSIVITY-VERIFY", &steered_task_id).await?;
    let output = completed.require_tool_call("task_cancel", Default::default())?.output;
    t.require(
        JsonValue::String(agent_id_from_task_view(output.as_ref(), &steered_task_id)?),
        satisfies(
            {
                let agent_id = agent_id.clone();
                move |id| id.as_str() == Some(agent_id.as_str())
            },
            "steering retains the same agent identity",
        ),
    )
    .await?;
    let view = require_task_view(output.as_ref(), &steered_task_id)?;
    t.require(
        view.get("lastOutput").cloned().unwrap_or(JsonValue::Null),
        satisfies(
            |value| {
                value.as_object().and_then(|o| o.get("data")).and_then(JsonValue::as_str)
                    == Some("BUSY-WORKER:Return BUSY-WORKER-LATER.")
            },
            "the original task completes with the steering message's result",
        ),
    )
    .await?;
    Ok(())
}

fn agent_id_from_task_view(output: Option<&JsonValue>, task_id: &str) -> Result<String, EvalAbort> {
    let view = crate::task_shared::require_task_view(output, task_id)?;
    view.get("metadata")
        .and_then(JsonValue::as_object)
        .and_then(|metadata| metadata.get("agentId"))
        .and_then(JsonValue::as_str)
        .map(str::to_string)
        .ok_or_else(|| EvalAbort::failed("Task view has no agent id."))
}

fn is_busy_rejection(output: Option<&JsonValue>, active_task_id: Option<&str>) -> bool {
    let Some(output) = output else {
        return false;
    };
    let parsed = crate::task_shared::parse_tool_error_output(output);
    let Some(object) = parsed.as_object() else {
        return false;
    };
    let message = object.get("message").and_then(JsonValue::as_str);
    object.get("code").and_then(JsonValue::as_str) == Some("AGENT_BUSY")
        && message.is_some()
        && !object.contains_key("taskId")
        && active_task_id.is_none_or(|task_id| message.is_some_and(|m| m.contains(task_id)))
}
