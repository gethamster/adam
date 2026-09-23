use std::collections::HashMap;

use adam_evals::expect::equals;
use adam_evals::{EvalAbort, EvalAssertions, EvalContext, EvalSession, EvalTurn};
use adam_protocol::JsonValue;
use adam_protocol::input::InputRequest;
use adam_protocol::message::StreamEventBody;
use bytes::Bytes;

use crate::task_batching::{completed_task_ids, completion_metrics};
use crate::task_shared::{require_session_stream_index, task_receipts};

const STATUS_REQUEST: &str = "TASK-FAN-IN-STATUS";
const MARKERS: [&str; 2] = ["TASK-FAN-IN-1", "TASK-FAN-IN-2"];

/// An independent user turn observes an incomplete join after one child completes while its
/// sibling still awaits input; only the settled cohort triggers a completion turn.
///
/// Ported from eve's `task.join.evaluate.observed-partial.eval.ts`.
/// Primary transition: `task.join.evaluate.observed-partial` (dimensions:
/// `{ transport: "local", parentPhase: "parked" }`).
#[adam::eval(
    description: "An independent user turn observes an incomplete join after one child completes while its sibling still awaits input; only the settled cohort triggers a completion turn."
)]
async fn task_join_evaluate_observed_partial(t: EvalContext) -> Result<(), EvalAbort> {
    let started = crate::task_shared::send_cohort(&t, "TASK-FAN-IN")
        .await?
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?
        .clone();
    started.message_includes("TASK-FAN-IN-STARTED");
    started.called_subagent(
        "fanout-worker",
        adam_evals::r#match::SubagentCallMatchOptions {
            status: Some(adam_evals::types::SubagentStatus::Working),
            count: Some(MARKERS.len().into()),
            ..Default::default()
        },
    );
    let session_id = started.session_id.clone();
    let mut session = started.session.clone();
    let mut requests: HashMap<String, InputRequest> = HashMap::new();
    let mut setup_events: Vec<adam_protocol::message::StreamEvent> = Vec::new();
    collect_requests(&started, &mut setup_events, &mut requests);
    let mut attempt = 0;
    while requests.len() < 2 && attempt < 8 {
        let turn = next_turn(&t, &session_id, &session).await?;
        session = turn.session.clone();
        collect_requests(&turn, &mut setup_events, &mut requests);
        attempt += 1;
    }
    let mut markers: Vec<&String> = requests.keys().collect();
    markers.sort();
    let expected_markers: Vec<&str> = MARKERS.to_vec();
    t.require(
        adam::serde_json::json!(markers),
        equals(adam::serde_json::json!(expected_markers)),
    )
    .await?;
    let distinct: std::collections::HashSet<&String> =
        requests.values().map(|r| &r.request_id).collect();
    t.require(JsonValue::from(distinct.len()), equals(JsonValue::from(2))).await?;

    let children: Vec<(String, String, String, String)> = MARKERS
        .iter()
        .map(|marker| {
            let call_id = marker.to_lowercase();
            let called = setup_events.iter().find_map(|event| {
                let StreamEventBody::SubagentCalled(data) = &event.body else {
                    return None;
                };
                (data.call_id == call_id).then_some(data)
            });
            let receipt = task_receipts(&started.events).into_iter().find(|r| r.call_id == call_id);
            match (called, receipt) {
                (Some(called), Some(receipt)) => Ok((
                    marker.to_string(),
                    called.child_session_id.clone(),
                    receipt.task_id,
                    called.turn_id.clone(),
                )),
                _ => Err(EvalAbort::failed(format!(
                    "No child session and task receipt for {marker}."
                ))),
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    let task_ids: Vec<String> = children.iter().map(|c| c.2.clone()).collect();
    let distinct_tasks: std::collections::HashSet<&String> = task_ids.iter().collect();
    let distinct_sessions: std::collections::HashSet<&String> = children.iter().map(|c| &c.1).collect();
    let distinct_turns: std::collections::HashSet<&String> = children.iter().map(|c| &c.3).collect();
    t.require(
        adam::serde_json::json!({ "tasks": distinct_tasks.len(), "sessions": distinct_sessions.len(), "creatingTurns": distinct_turns.len() }),
        equals(adam::serde_json::json!({ "tasks": 2, "sessions": 2, "creatingTurns": 1 })),
    )
    .await?;

    post(&t, &session_id, release_body(&requests, "TASK-FAN-IN-2")?).await?;
    crate::task_shared::wait_for_child_result(&t, &children[1].1, "FANOUT-COMPLETE:TASK-FAN-IN-2").await?;
    post(&t, &session_id, adam::serde_json::json!({ "message": STATUS_REQUEST, "turnPolicy": "queue" })).await?;

    let mut partial: Vec<EvalTurn> = Vec::new();
    let mut answered = false;
    for _attempt in 0..8 {
        let turn = next_turn(&t, &session_id, &session).await?;
        session = turn.session.clone();
        partial.push(turn.clone());
        t.require(
            adam::serde_json::json!(completed_task_ids(&turn)),
            equals(adam::serde_json::json!(Vec::<String>::new())),
        )
        .await?;
        let matched = turn.events.iter().any(|event| {
            matches!(&event.body, StreamEventBody::MessageReceived(data) if data.message == STATUS_REQUEST)
        });
        if matched {
            t.require(
                turn.message.clone().map(JsonValue::String).unwrap_or(JsonValue::Null),
                equals(JsonValue::String("TASK-FAN-IN-WAITING".to_string())),
            )
            .await?;
            turn.used_no_tools();
            answered = true;
            break;
        }
        turn.not_event(adam_evals::r#match::EventMatch::new("step.started"));
    }
    t.require(JsonValue::from(answered), equals(JsonValue::from(true))).await?;
    t.require(
        completion_metrics(&partial).get("modelSteps").cloned().unwrap_or(JsonValue::Null),
        equals(JsonValue::from(1)),
    )
    .await?;
    let pending_request_id = requests
        .get("TASK-FAN-IN-1")
        .ok_or_else(|| EvalAbort::failed("missing pending TASK-FAN-IN-1 request"))?
        .request_id
        .clone();
    let resolved = partial.iter().flat_map(|turn| turn.events.iter()).any(|event| {
        matches!(&event.body, StreamEventBody::InputResolved(data)
            if data.resolutions.iter().any(|r| r.request_id == pending_request_id))
    });
    t.check(JsonValue::from(resolved), equals(JsonValue::from(false)))
        .label("the other sibling still awaits its own approval during the user answer");

    post(&t, &session_id, release_body(&requests, "TASK-FAN-IN-1")?).await?;
    crate::task_shared::wait_for_child_result(&t, &children[0].1, "FANOUT-COMPLETE:TASK-FAN-IN-1").await?;
    let mut reported = false;
    for _attempt in 0..8 {
        let turn = next_turn(&t, &session_id, &session).await?;
        session = turn.session.clone();
        let ids = completed_task_ids(&turn);
        if !ids.is_empty() {
            let mut sorted = ids;
            sorted.sort();
            let mut expected = task_ids.clone();
            expected.sort();
            t.require(adam::serde_json::json!(sorted), equals(adam::serde_json::json!(expected))).await?;
            t.require(
                turn.message.clone().map(JsonValue::String).unwrap_or(JsonValue::Null),
                equals(JsonValue::String("TASK-FAN-IN-COMPLETE".to_string())),
            )
            .await?;
            turn.event(adam_evals::r#match::EventMatch::new("step.started").count(1));
            reported = true;
            break;
        }
        turn.not_event(adam_evals::r#match::EventMatch::new("step.started"));
    }
    t.require(JsonValue::from(reported), equals(JsonValue::from(true))).await?;
    t.called_subagent(
        "fanout-worker",
        adam_evals::r#match::SubagentCallMatchOptions {
            status: Some(adam_evals::types::SubagentStatus::Completed),
            count: Some(2usize.into()),
            ..Default::default()
        },
    );
    t.not_called_tool("task_peek");
    t.no_failed_actions();
    Ok(())
}

fn collect_requests(
    turn: &EvalTurn,
    setup_events: &mut Vec<adam_protocol::message::StreamEvent>,
    requests: &mut HashMap<String, InputRequest>,
) {
    setup_events.extend(turn.events.iter().cloned());
    for request in &turn.input_requests {
        if request.action.tool_name != "release" {
            continue;
        }
        if let Some(marker) = request.action.input.get("marker").and_then(JsonValue::as_str) {
            requests.insert(marker.to_string(), request.clone());
        }
    }
}

fn release_body(requests: &HashMap<String, InputRequest>, marker: &str) -> Result<JsonValue, EvalAbort> {
    let request = requests
        .get(marker)
        .ok_or_else(|| EvalAbort::failed(format!("missing release request for {marker}")))?;
    Ok(adam::serde_json::json!({
        "inputResponses": [{ "optionId": "approve", "requestId": request.request_id }]
    }))
}

async fn post(t: &EvalContext, session_id: &str, body: JsonValue) -> Result<(), EvalAbort> {
    let bytes = Bytes::from(adam::serde_json::to_vec(&body).expect("serializable body"));
    let response = t
        .target()
        .fetch(
            &format!("/eve/v1/session/{session_id}"),
            adam_client::transport::Method::Post,
            Some(bytes),
        )
        .await?;
    t.require(JsonValue::from(response.status), equals(JsonValue::from(202))).await?;
    Ok(())
}

async fn next_turn(t: &EvalContext, session_id: &str, session: &EvalSession) -> Result<EvalTurn, EvalAbort> {
    let start_index = require_session_stream_index(session, "Partial join")?;
    let live = t.target().watch_turn(session_id, Some(start_index))?;
    let turn = live.result().await?;
    Ok(turn
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?
        .clone())
}
