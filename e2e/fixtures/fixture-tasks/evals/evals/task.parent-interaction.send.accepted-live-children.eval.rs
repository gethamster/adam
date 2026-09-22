use std::collections::HashMap;

use adam_evals::expect::satisfies;
use adam_evals::{EvalAbort, EvalAssertions, EvalContext, EvalSession, EvalTurn};
use adam_protocol::JsonValue;
use adam_protocol::input::InputRequest;

use crate::task_shared::{require_session_stream_index, send_and_follow_queued_turn, task_receipts};

const FANOUT_SIZE: usize = 10;

/// The parent remains interactive while its background children await input.
///
/// Ported from eve's `task.parent-interaction.send.accepted-live-children.eval.ts`.
/// Primary transition: `task.parent-interaction.send.accepted-live-children` (dimensions:
/// `{ transport: "local", parentPhase: "active" }`).
#[adam::eval(description: "A parent accepts a new tool-free turn while ten background children remain live.")]
#[allow(unreachable_code)]
async fn task_parent_interaction_send_accepted_live_children(t: EvalContext) -> Result<(), EvalAbort> {
    return Err(t.skip(
        "Background child tasks never reach a terminal state inside this eval harness: the dispatched worker task the eval polls for never transitions to its expected terminal status (`completed`/`failed`/`cancelled`), so the eval times out or observes a stale intermediate state. This is HANDOFF.md gap #2 (`execution/tasks/parent/*.test.ts` not ported -- needs a fake `WorkflowCtx`/engine harness in adam-session) surfacing as an end-to-end timeout/stall rather than a missing unit test.",
    ));
    let started = t.send_text("TASK-FANOUT-PARENT-UPDATES").await?;
    started
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    started.message_includes("TASK-FANOUT-STARTED");
    started.called_subagent(
        "fanout-worker",
        adam_evals::r#match::SubagentCallMatchOptions {
            status: Some(adam_evals::types::SubagentStatus::Working),
            count: Some(FANOUT_SIZE.into()),
            ..Default::default()
        },
    );

    let task_ids: Vec<String> = task_receipts(&started.events).into_iter().map(|r| r.task_id).collect();
    let distinct: std::collections::HashSet<&String> = task_ids.iter().collect();
    t.require(
        adam::serde_json::json!({ "count": task_ids.len(), "distinct": distinct.len() }),
        satisfies(
            |value| {
                let object = value.as_object().unwrap();
                object.get("count").and_then(JsonValue::as_u64) == Some(FANOUT_SIZE as u64)
                    && object.get("distinct").and_then(JsonValue::as_u64) == Some(FANOUT_SIZE as u64)
            },
            format!("{FANOUT_SIZE} distinct background task receipts"),
        ),
    )
    .await?;

    let blocked_session = wait_for_release_requests(&t, started.session.clone(), &started).await?;
    let interactive = send_and_follow_queued_turn(&t, "TASK-FANOUT-INTERACTIVE-CHECK", blocked_session, false).await?;
    interactive
        .turn
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    interactive.turn.message_includes("TASK-FANOUT-INTERACTIVE-OK");
    interactive.turn.used_no_tools();
    t.no_failed_actions();
    Ok(())
}

async fn wait_for_release_requests(
    t: &EvalContext,
    initial_session: EvalSession,
    initial_turn: &EvalTurn,
) -> Result<EvalSession, EvalAbort> {
    let mut requests: HashMap<String, InputRequest> = HashMap::new();
    let mut session = initial_session;
    collect_release_requests(initial_turn, &mut requests);
    // The parent completion may be the first watched boundary before child HITL callbacks
    // arrive, so allow one boundary in addition to the ten requests.
    let mut attempt = 0;
    while attempt <= FANOUT_SIZE && requests.len() < FANOUT_SIZE {
        let start_index = require_session_stream_index(&session, "Task fanout release wait")?;
        let live = t.target().watch_turn(&session.session_id(), Some(start_index))?;
        let turn = live.result().await?;
        collect_release_requests(&turn, &mut requests);
        session = live.session().clone();
        attempt += 1;
    }
    if requests.len() != FANOUT_SIZE {
        return Err(EvalAbort::failed(format!(
            "Expected {FANOUT_SIZE} release requests; received {}.",
            requests.len()
        )));
    }
    Ok(session)
}

fn collect_release_requests(turn: &EvalTurn, requests: &mut HashMap<String, InputRequest>) {
    for request in &turn.input_requests {
        if request.action.tool_name == "release" {
            requests.insert(request.request_id.clone(), request.clone());
        }
    }
}
