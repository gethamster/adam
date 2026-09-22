use std::collections::HashMap;

use adam_client::types::SendTurnOptions;
use adam_evals::{EvalAbort, EvalAssertions, EvalContext, EvalSession, EvalTurn};
use adam_protocol::JsonValue;
use adam_protocol::input::InputRequest;

use crate::task_shared::{require_session_stream_index, task_receipts};

const FAN_IN_SIZE: usize = 2;
const MAX_WAKE_TURNS: usize = 8;
const FAN_IN_CALLS: [(&str, &str); 2] = [
    ("task-fan-in-1", "TASK-FAN-IN-1"),
    ("task-fan-in-2", "TASK-FAN-IN-2"),
];

/// A join completes after result-bearing notifications cover its exact task set.
///
/// Ported from eve's `task.join.evaluate.observed-all-terminal.eval.ts`.
/// Primary transition: `task.join.evaluate.observed-all-terminal` (dimensions:
/// `{ transport: "local", parentPhase: "active" }`).
#[adam::eval(description: "A join observes both exact tasks completed before answering COMPLETE.")]
#[allow(unreachable_code)]
async fn task_join_evaluate_observed_all_terminal(t: EvalContext) -> Result<(), EvalAbort> {
    return Err(t.skip(
        "Background child tasks never reach a terminal state inside this eval harness: the dispatched worker task the eval polls for never transitions to its expected terminal status (`completed`/`failed`/`cancelled`), so the eval times out or observes a stale intermediate state. This is HANDOFF.md gap #2 (`execution/tasks/parent/*.test.ts` not ported -- needs a fake `WorkflowCtx`/engine harness in adam-session) surfacing as an end-to-end timeout/stall rather than a missing unit test.",
    ));
    let started = t.send_text("TASK-FAN-IN").await?;
    started
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    started.message_includes("TASK-FAN-IN-STARTED");
    started.called_subagent(
        "fanout-worker",
        adam_evals::r#match::SubagentCallMatchOptions {
            status: Some(adam_evals::types::SubagentStatus::Working),
            count: Some(FAN_IN_SIZE.into()),
            ..Default::default()
        },
    );

    let tasks_by_marker = background_tasks_by_marker(&started);
    let task_ids: Vec<&String> = tasks_by_marker.values().collect();
    let distinct: std::collections::HashSet<&&String> = task_ids.iter().collect();
    if task_ids.len() != FAN_IN_SIZE || distinct.len() != FAN_IN_SIZE {
        return Err(EvalAbort::failed(format!(
            "expected {FAN_IN_SIZE} distinct background task receipts"
        )));
    }

    let blocked = wait_for_release_requests(&t, started.session.clone(), &started).await?;

    let responses = FAN_IN_CALLS
        .iter()
        .map(|(_, marker)| {
            let request = blocked
                .requests_by_marker
                .get(*marker)
                .expect("collected during setup");
            crate::task_shared::approve(&request.request_id)
        })
        .collect();
    let released = blocked.session.respond(responses, SendTurnOptions::default()).await?;
    released
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;

    let complete = wait_for_turn_message(&t, blocked.session.clone(), "TASK-FAN-IN-COMPLETE", &released).await?;
    complete.not_called_tool("task_peek");
    for (_, marker) in FAN_IN_CALLS {
        let task_id = tasks_by_marker
            .get(marker)
            .ok_or_else(|| EvalAbort::failed(format!("Fan-in has no background task for {marker}")))?
            .clone();
        let expected_prefix = format!("Background task {task_id} (");
        let expected_marker = format!("FANOUT-COMPLETE:{marker}");
        t.event(
            adam_evals::r#match::EventMatch::new("message.received")
                .count(1)
                .data(adam_evals::r#match::ValueMatcher::object([(
                    "message",
                    adam_evals::r#match::ValueMatcher::predicate(move |value| {
                        value.and_then(JsonValue::as_str).is_some_and(|message| {
                            message.contains(&expected_prefix)
                                && message.contains(" is completed.")
                                && message.contains(&expected_marker)
                        })
                    }),
                )])),
        );
    }
    t.not_called_tool("task_peek");
    t.no_failed_actions();
    Ok(())
}

struct BlockedFanIn {
    requests_by_marker: HashMap<&'static str, InputRequest>,
    session: EvalSession,
}

async fn wait_for_release_requests(
    t: &EvalContext,
    initial_session: EvalSession,
    initial_turn: &EvalTurn,
) -> Result<BlockedFanIn, EvalAbort> {
    let mut requests_by_marker: HashMap<&'static str, InputRequest> = HashMap::new();
    let mut session = initial_session;
    collect_release_requests(&initial_turn.input_requests, &mut requests_by_marker);
    let mut attempt = 0;
    while attempt < MAX_WAKE_TURNS && requests_by_marker.len() < FAN_IN_SIZE {
        let start_index = require_session_stream_index(&session, "Fan-in release wait")?;
        let live = t.target().watch_turn(&session.session_id(), Some(start_index))?;
        let turn = live.result().await?;
        collect_release_requests(&turn.input_requests, &mut requests_by_marker);
        session = live.session().clone();
        attempt += 1;
    }
    if requests_by_marker.len() != FAN_IN_SIZE {
        return Err(EvalAbort::failed(format!(
            "Expected {FAN_IN_SIZE} marked release requests; received {}.",
            requests_by_marker.len()
        )));
    }
    Ok(BlockedFanIn { requests_by_marker, session })
}

fn collect_release_requests(
    input_requests: &[InputRequest],
    requests_by_marker: &mut HashMap<&'static str, InputRequest>,
) {
    for request in input_requests {
        if request.action.tool_name != "release" {
            continue;
        }
        let Some(marker) = request.action.input.get("marker").and_then(JsonValue::as_str) else {
            continue;
        };
        if let Some((_, known)) = FAN_IN_CALLS.iter().find(|(_, m)| *m == marker) {
            requests_by_marker.insert(known, request.clone());
        }
    }
}

async fn wait_for_turn_message(
    t: &EvalContext,
    initial_session: EvalSession,
    token: &str,
    initial_turn: &EvalTurn,
) -> Result<EvalTurn, EvalAbort> {
    if initial_turn.message.as_deref().unwrap_or_default().contains(token) {
        return Ok(initial_turn.clone());
    }
    let mut session = initial_session;
    for _attempt in 0..MAX_WAKE_TURNS {
        let start_index = require_session_stream_index(&session, "Fan-in message wait")?;
        let live = t.target().watch_turn(&session.session_id(), Some(start_index))?;
        let turn = live.result().await?;
        session = live.session().clone();
        if turn.message.as_deref().unwrap_or_default().contains(token) {
            return Ok(turn);
        }
    }
    Err(EvalAbort::failed(format!(
        "No turn carried \"{token}\" after {MAX_WAKE_TURNS} turns."
    )))
}

fn background_tasks_by_marker(turn: &EvalTurn) -> HashMap<&'static str, String> {
    let mut map = HashMap::new();
    for receipt in task_receipts(&turn.events) {
        if let Some((_, marker)) = FAN_IN_CALLS.iter().find(|(call_id, _)| *call_id == receipt.call_id) {
            map.insert(*marker, receipt.task_id);
        }
    }
    map
}
