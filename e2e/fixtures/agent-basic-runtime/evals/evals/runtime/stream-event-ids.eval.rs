use adam_evals::EvalAssertions;
use adam_evals::expect::equals;
use adam_protocol::JsonValue;
use regex::Regex;

/// `evt_` followed by a 26-character Crockford base32 ULID.
fn event_id_pattern() -> Regex {
    Regex::new(r"^evt_[0-9ABCDEFGHJKMNPQRSTVWXYZ]{26}$").expect("valid regex")
}

#[adam::eval(description: "Session runtime smoke: stream event ids are stamped and stable across a rewind.")]
async fn stream_event_ids(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text("Reply with exactly the text \"id smoke\" and nothing else.")
        .await?;
    t.succeeded();

    let pattern = event_id_pattern();
    let ids: Vec<JsonValue> = turn
        .events
        .iter()
        .map(|event| match event.id() {
            Some(id) => JsonValue::String(id.to_string()),
            None => JsonValue::Null,
        })
        .collect();

    let expected = ids.clone();
    t.require(
        JsonValue::Array(ids.clone()),
        adam_evals::expect::satisfies(
            move |value| {
                let JsonValue::Array(items) = value else {
                    return false;
                };
                !items.is_empty()
                    && items.iter().all(|item| match item {
                        JsonValue::String(id) => pattern.is_match(id),
                        _ => false,
                    })
            },
            "every event carries a well-formed evt_ id",
        ),
    )
    .await?;

    // Re-reading the durable stream is not a new emission.
    let replay = t
        .target()
        .watch_turn(&turn.session_id, Some(0))?
        .result()
        .await?;
    let replay_ids: Vec<JsonValue> = replay
        .events
        .iter()
        .map(|event| match event.id() {
            Some(id) => JsonValue::String(id.to_string()),
            None => JsonValue::Null,
        })
        .collect();
    t.require(
        JsonValue::Array(replay_ids),
        equals(JsonValue::Array(expected)),
    )
    .await?;
    Ok(())
}
