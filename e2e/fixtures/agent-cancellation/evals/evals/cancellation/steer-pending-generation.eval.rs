use adam_evals::EvalAssertions;
use adam_evals::EventMatch;
use adam_protocol::JsonValue;

/// A correction during pending generation produces one corrected answer in the same turn — eve's
/// `steer-pending-generation.eval.ts`.
///
/// The fixture's scripted mock holds the first reply open (`mock.json` gives the "2026 report"
/// entry a `delayMs`, as eve's `agent/agent.ts` awaits a 30s `setTimeout` before answering), so
/// the steering message lands while that generation is still pending. The superseded generation
/// must never publish its "Original" answer; the turn answers once, with the correction.
///
/// eve self-skips unless `EVE_E2E_MODEL === "mock"`; this fixture's agent always runs the
/// scripted mock (`adam::models::mock`), so there is no real-model mode to skip.
///
/// Also covers `eve/test/scenarios/steering.scenario.test.ts`'s "interrupts a pending request
/// through the public session API and keeps one turn": that scenario drives the same
/// steer-during-pending-generation shape (a `turnPolicy: steer` message lands mid-generation)
/// through eve's dev-server `Client` instead of its e2e eval harness, and asserts the identical
/// invariants this eval already checks below (`turn.started`/`turn.completed` each fire once,
/// `message.received` fires twice, no `turn.cancelled`/`turn.failed`, and only the corrected
/// text is published).
#[adam::eval(
    description: "A correction during pending generation produces one corrected answer in the same turn.",
    timeout_ms: 120_000
)]
async fn steer_pending_generation(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    let conversation = t.session(Default::default()).await?;
    let live = conversation
        .start(
            "Alice is preparing the 2026 report.",
            adam_client::types::SendTurnOptions::default(),
        )
        .await?;
    let started = live.wait_for_event("step.started", None).await?;
    let observed_at = std::time::Instant::now();
    t.log(format!(
        "Pending generation observed after step.started at {}.",
        started
            .meta
            .as_ref()
            .map_or("an unknown time", |meta| meta.at.as_str())
    ));
    let correction = live
        .session()
        .start(
            "Alice corrected the report year to 2025.",
            adam_client::types::SendTurnOptions {
                turn_policy: Some(adam_client::types::TurnPolicy::Steer),
                ..Default::default()
            },
        )
        .await?;
    t.log(format!(
        "Steering accepted {} ms after observing pending generation.",
        observed_at.elapsed().as_millis()
    ));
    let result = live.result().await?;
    correction.result().await?;
    result.event(EventMatch::new("turn.started").count(1));
    result.event(EventMatch::new("turn.completed").count(1));
    result.event(EventMatch::new("message.received").count(2));
    result.not_event(EventMatch::new("turn.cancelled"));
    result.not_event(EventMatch::new("turn.failed"));
    result.not_event(EventMatch::new("step.failed"));
    result.message_includes("Corrected 2025 report");
    t.require(
        serde_json::to_value(&result.events)?,
        adam_evals::expect::satisfies(
            |events| {
                let JsonValue::Array(events) = events else {
                    return false;
                };
                !events.iter().any(|event| {
                    event["type"] == "message.appended"
                        && event["data"]["messageDelta"]
                            .as_str()
                            .is_some_and(|delta| delta.contains("Original"))
                })
            },
            "the superseded generation never publishes its answer",
        ),
    )
    .await?;
    t.succeeded();
    Ok(())
}
