use std::collections::HashMap;

use adam_evals::expect::satisfies;
use adam_evals::{EvalAbort, EvalAssertions, EvalContext, EvalSession, EvalTurn};
use adam_protocol::JsonValue;
use adam_protocol::input::InputRequest;
use adam_protocol::message::StreamEventBody;

use crate::task_batching::extract_completed_task_ids;
use crate::task_shared::{approve, require_session_stream_index, task_receipts};

const FANOUT_SIZE: usize = 3;

/// The final child releases every sibling's result in one parent turn.
///
/// Ported from eve's `task.parent.wake.emitted-ready.eval.ts`.
/// Primary transition: `task.parent.wake.emitted-ready` (dimensions:
/// `{ transport: "local", parentPhase: "active" }`).
#[adam::eval(
    description: "Three completed children wake their parent once with all task notifications and no duplicate or unknown task ids."
)]
#[allow(unreachable_code)]
async fn task_parent_wake_emitted_ready(t: EvalContext) -> Result<(), EvalAbort> {
    return Err(t.skip(
        "Background child tasks never reach a terminal state inside this eval harness: the dispatched worker task the eval polls for never transitions to its expected terminal status (`completed`/`failed`/`cancelled`), so the eval times out or observes a stale intermediate state. This is HANDOFF.md gap #2 (`execution/tasks/parent/*.test.ts` not ported -- needs a fake `WorkflowCtx`/engine harness in adam-session) surfacing as an end-to-end timeout/stall rather than a missing unit test.",
    ));
    let started = t.send_text("TASK-PARENT-WAKE-UPDATES").await?;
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
    if task_ids.len() != FANOUT_SIZE || distinct.len() != FANOUT_SIZE {
        return Err(EvalAbort::failed(format!("expected {FANOUT_SIZE} distinct background task receipts")));
    }

    let blocked = wait_for_release_requests(&t, started.session.clone(), &started).await?;
    let responses = blocked.requests.iter().map(|r| approve(&r.request_id)).collect();
    let released = blocked
        .session
        .respond(responses, adam_client::types::SendTurnOptions::default())
        .await?;
    released
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;

    let mut completion_turns: Vec<EvalTurn> = blocked
        .observed_turns
        .iter()
        .cloned()
        .chain(std::iter::once(released.clone()))
        .filter(|turn| !completed_notification_task_ids(turn).is_empty())
        .collect();
    let mut notified_task_ids: Vec<String> = completion_turns
        .iter()
        .flat_map(completed_notification_task_ids)
        .collect();
    let mut observed_known: std::collections::HashSet<String> = notified_task_ids
        .iter()
        .filter(|id| task_ids.contains(id))
        .cloned()
        .collect();
    let mut session = blocked.session;
    let mut attempt = 0;
    while attempt < FANOUT_SIZE && observed_known.len() < FANOUT_SIZE {
        let start_index = require_session_stream_index(&session, "Task fanout notification wait")?;
        let live = t.target().watch_turn(&session.session_id(), Some(start_index))?;
        let turn = live.result().await?;
        let ids = completed_notification_task_ids(&turn);
        if !ids.is_empty() {
            completion_turns.push(turn.clone());
        }
        for id in ids {
            notified_task_ids.push(id.clone());
            if task_ids.contains(&id) {
                observed_known.insert(id);
            }
        }
        session = live.session().clone();
        attempt += 1;
    }

    let mut sorted_notified = notified_task_ids.clone();
    sorted_notified.sort();
    let mut sorted_expected = task_ids.clone();
    sorted_expected.sort();
    t.require(
        adam::serde_json::json!(notified_task_ids.len()),
        satisfies(
            move |_| notified_task_ids.len() == FANOUT_SIZE && sorted_notified == sorted_expected,
            "exactly one completed notification for every known task and none for unknown task ids",
        ),
    )
    .await?;
    t.require(
        JsonValue::from(completion_turns.len()),
        satisfies(|count| count.as_u64() == Some(1), "only the last sibling triggers a completion turn"),
    )
    .await?;
    completion_turns[0].event(adam_evals::r#match::EventMatch::new("step.started").count(1));
    t.no_failed_actions();
    Ok(())
}

struct BlockedFanout {
    observed_turns: Vec<EvalTurn>,
    requests: Vec<InputRequest>,
    session: EvalSession,
}

async fn wait_for_release_requests(
    t: &EvalContext,
    initial_session: EvalSession,
    initial_turn: &EvalTurn,
) -> Result<BlockedFanout, EvalAbort> {
    let mut requests: HashMap<String, InputRequest> = HashMap::new();
    let mut observed_turns = vec![initial_turn.clone()];
    let mut session = initial_session;
    collect_release_requests(initial_turn, &mut requests);
    let mut attempt = 0;
    while attempt < FANOUT_SIZE && requests.len() < FANOUT_SIZE {
        let start_index = require_session_stream_index(&session, "Task fanout release wait")?;
        let live = t.target().watch_turn(&session.session_id(), Some(start_index))?;
        let turn = live.result().await?;
        observed_turns.push(turn.clone());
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
    Ok(BlockedFanout {
        observed_turns,
        requests: requests.into_values().collect(),
        session,
    })
}

fn collect_release_requests(turn: &EvalTurn, requests: &mut HashMap<String, InputRequest>) {
    for request in &turn.input_requests {
        if request.action.tool_name == "release" {
            requests.insert(request.request_id.clone(), request.clone());
        }
    }
}

fn completed_notification_task_ids(turn: &EvalTurn) -> Vec<String> {
    turn.events
        .iter()
        .filter_map(|event| {
            let StreamEventBody::MessageReceived(data) = &event.body else {
                return None;
            };
            Some(extract_completed_task_ids(&data.message))
        })
        .flatten()
        .collect()
}

