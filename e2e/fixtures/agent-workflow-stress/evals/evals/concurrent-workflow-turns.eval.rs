//! Mirrors eve's `evals/concurrent-workflow-turns.eval.ts`.
use std::time::Instant;

use adam_evals::expect::equals;
use adam_evals::{EvalAssertions, EvalTurn, EventMatch};

const SESSION_COUNT: usize = 50;
const TURNS_PER_SESSION: usize = 2;
const TURN_COUNT: usize = SESSION_COUNT * TURNS_PER_SESSION;

#[adam::eval(
    description: "Workflow stress: 50 durable sessions complete 100 total turns.",
    tags: ["stress", "workflow", "concurrent"]
)]
async fn concurrent_workflow_turns(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let first_batch_started = Instant::now();
    let mut first_handles = Vec::with_capacity(SESSION_COUNT);
    for index in 0..SESSION_COUNT {
        let t = t.clone();
        first_handles.push(tokio::spawn(async move {
            let started = Instant::now();
            let result = t.send_text(&marker_for(index, 1)).await;
            (started.elapsed(), result)
        }));
    }
    let mut first_turns: Vec<(std::time::Duration, EvalTurn)> = Vec::with_capacity(SESSION_COUNT);
    for handle in first_handles {
        let (duration, result) = handle.await.expect("spawned turn task did not panic");
        first_turns.push((duration, result?));
    }
    let first_batch_duration = first_batch_started.elapsed();

    let second_batch_started = Instant::now();
    let mut second_handles = Vec::with_capacity(SESSION_COUNT);
    for (index, (_, turn)) in first_turns.iter().enumerate() {
        let session = turn.session.clone();
        second_handles.push(tokio::spawn(async move {
            let started = Instant::now();
            let result = session.send_text(&marker_for(index, 2)).await;
            (started.elapsed(), result)
        }));
    }
    let mut second_turns: Vec<(std::time::Duration, EvalTurn)> = Vec::with_capacity(SESSION_COUNT);
    for handle in second_handles {
        let (duration, result) = handle.await.expect("spawned turn task did not panic");
        second_turns.push((duration, result?));
    }
    let second_batch_duration = second_batch_started.elapsed();

    let mut session_ids = std::collections::HashSet::new();
    for index in 0..SESSION_COUNT {
        let (_, first) = &first_turns[index];
        let (_, second) = &second_turns[index];
        first.expect_ok()?;
        second.expect_ok()?;

        t.require(
            adam::JsonValue::String(first.message.clone().unwrap_or_default()),
            equals(adam::JsonValue::String(format!(
                "stress-ack:1:{}",
                marker_for(index, 1)
            ))),
        )
        .await?;
        t.require(
            adam::JsonValue::String(second.message.clone().unwrap_or_default()),
            equals(adam::JsonValue::String(format!(
                "stress-ack:2:{}",
                marker_for(index, 2)
            ))),
        )
        .await?;
        t.require(
            adam::JsonValue::String(second.session_id.clone()),
            equals(adam::JsonValue::String(first.session_id.clone())),
        )
        .await?;
        session_ids.insert(first.session_id.clone());
    }
    t.require(
        adam::JsonValue::from(session_ids.len() as u64),
        equals(adam::JsonValue::from(SESSION_COUNT as u64)),
    )
    .await?;

    t.log(format!(
        "EVE_WORKFLOW_STRESS_METRIC={}",
        adam::serde_json::json!({
            "fixture": "agent-workflow-stress",
            "scenario": "concurrent",
            "schemaVersion": 1,
            "unit": "milliseconds",
            "batches": [
                {
                    "turnNumber": 1,
                    "batchDurationMs": first_batch_duration.as_secs_f64() * 1000.0,
                    "samples": first_turns
                        .iter()
                        .enumerate()
                        .map(|(index, (duration, _))| adam::serde_json::json!({
                            "sessionNumber": index + 1,
                            "durationMs": duration.as_secs_f64() * 1000.0,
                        }))
                        .collect::<Vec<_>>(),
                },
                {
                    "turnNumber": 2,
                    "batchDurationMs": second_batch_duration.as_secs_f64() * 1000.0,
                    "samples": second_turns
                        .iter()
                        .enumerate()
                        .map(|(index, (duration, _))| adam::serde_json::json!({
                            "sessionNumber": index + 1,
                            "durationMs": duration.as_secs_f64() * 1000.0,
                        }))
                        .collect::<Vec<_>>(),
                },
            ],
        })
    ));

    t.succeeded();
    t.event(EventMatch::new("session.started").count(SESSION_COUNT));
    t.event(EventMatch::new("turn.started").count(TURN_COUNT));
    t.event(EventMatch::new("turn.completed").count(TURN_COUNT));
    t.not_event(EventMatch::new("turn.failed"));

    Ok(())
}

fn marker_for(session_index: usize, turn_number: usize) -> String {
    format!("stress-session-{:02}-turn-{turn_number}", session_index + 1)
}
