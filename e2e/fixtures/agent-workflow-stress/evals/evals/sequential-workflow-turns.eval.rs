//! Mirrors eve's `evals/sequential-workflow-turns.eval.ts`.
use std::time::Instant;

use adam_evals::expect::equals;
use adam_evals::{EvalAssertions, EvalSession, EventMatch};

const TURN_COUNT: usize = 100;

#[adam::eval(
    description: "Workflow stress: one durable session completes 100 sequential turns.",
    tags: ["stress", "workflow", "sequential"]
)]
async fn sequential_workflow_turns(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let mut session: Option<EvalSession> = None;
    let mut samples: Vec<adam::JsonValue> = Vec::with_capacity(TURN_COUNT);
    let mut last_events = Vec::new();

    for turn_number in 1..=TURN_COUNT {
        let marker = format!("sequential-turn-{turn_number:03}");
        let started = Instant::now();
        let turn = match &session {
            None => t.send_text(&marker).await?,
            Some(session) => session.send_text(&marker).await?,
        };
        let duration = started.elapsed();
        samples.push(adam::serde_json::json!({
            "turnNumber": turn_number,
            "durationMs": duration.as_secs_f64() * 1000.0,
        }));

        t.log(format!(
            "turn {turn_number:03}/{TURN_COUNT} completed in {:.3}s",
            duration.as_secs_f64()
        ));

        let active_session = session.get_or_insert_with(|| turn.session.clone());

        turn.expect_ok()?;
        t.require(
            adam::JsonValue::String(turn.session_id.clone()),
            equals(adam::JsonValue::String(active_session.session_id())),
        )
        .await?;
        t.require(
            adam::JsonValue::String(turn.message.clone().unwrap_or_default()),
            equals(adam::JsonValue::String(format!("stress-ack:{turn_number}:{marker}"))),
        )
        .await?;
        last_events = turn.events.clone();
    }

    let session_id = session.as_ref().map(EvalSession::session_id).unwrap_or_default();
    t.log(format!(
        "EVE_WORKFLOW_STRESS_METRIC={}",
        adam::serde_json::json!({
            "fixture": "agent-workflow-stress",
            "scenario": "sequential",
            "schemaVersion": 1,
            "sessionId": session_id,
            "samples": samples,
            "unit": "milliseconds",
        })
    ));

    t.succeeded();
    t.event(EventMatch::new("session.started").count(1));
    t.event(EventMatch::new("turn.started").count(TURN_COUNT));
    t.event(EventMatch::new("turn.completed").count(TURN_COUNT));
    t.not_event(EventMatch::new("turn.failed"));

    crate::golden::assert_conforms("agent-workflow-stress", "sequential-workflow-turns", &last_events);
    Ok(())
}
