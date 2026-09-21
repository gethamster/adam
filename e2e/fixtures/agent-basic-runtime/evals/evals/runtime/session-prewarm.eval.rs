use adam_evals::EvalAssertions;
use adam_client::types::{CreateSessionOptions, SendTurnOptions};
use adam_evals::EventMatch;
use adam_evals::expect::equals;
use adam_protocol::JsonValue;

#[adam::eval(description: "A prewarmed session initializes only when its first message arrives.")]
async fn session_prewarm(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let session = t.session(CreateSessionOptions::default()).await?;
    let session_id = session.session_id();
    // eve uses `crypto.randomUUID()` for a throwaway reference token; a fixed literal serves the
    // same purpose here since no assertion depends on it being unique or random, only that
    // `message.received`'s projected `message` field echoes back verbatim what was sent.
    let message =
        "Alice opened this chat while the session warmed up. Greet her briefly and include reference session-prewarm-ref.".to_string();
    let live = session.start(&message, SendTurnOptions::default()).await?;
    let observed = t.target().watch_turn(live.session_id(), Some(0))?;
    let (result, streamed) = tokio::join!(live.result(), observed.result());
    let result = result?;
    let streamed = streamed?;

    result.expect_ok()?;
    t.require(
        JsonValue::String(result.session_id.clone()),
        equals(JsonValue::String(session_id.clone())),
    )
    .await?;
    result.event(EventMatch::new("session.started").count(1));
    result.event(
        EventMatch::new("turn.started")
            .data(adam::serde_json::json!({ "turnId": "turn_0" }))
            .count(1),
    );
    result.event(
        EventMatch::new("message.received")
            .data(adam::serde_json::json!({ "message": message, "turnId": "turn_0" }))
            .count(1),
    );
    result.event(
        EventMatch::new("step.started")
            .data(adam::serde_json::json!({ "turnId": "turn_0" }))
            .count(1),
    );
    let streamed_ids: Vec<JsonValue> = streamed
        .events
        .iter()
        .map(|event| match event.id() {
            Some(id) => JsonValue::String(id.to_string()),
            None => JsonValue::Null,
        })
        .collect();
    let result_ids: Vec<JsonValue> = result
        .events
        .iter()
        .map(|event| match event.id() {
            Some(id) => JsonValue::String(id.to_string()),
            None => JsonValue::Null,
        })
        .collect();
    t.require(
        JsonValue::Array(streamed_ids),
        equals(JsonValue::Array(result_ids)),
    )
    .await?;
    Ok(())
}
