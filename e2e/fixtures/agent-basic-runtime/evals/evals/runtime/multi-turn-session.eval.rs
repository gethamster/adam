use adam_evals::EvalAssertions;
use adam_evals::{CancelSessionResult, EventMatch};
use adam_evals::expect::{equals, includes, satisfies};
use adam_protocol::JsonValue;

#[adam::eval(description: "Session runtime smoke: multi-turn.")]
async fn multi_turn_session(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let first = t
        .send_text("My favorite word is marigold. Remember it.")
        .await?;
    let first_session_id = first.session_id.clone();
    let session = first.session.clone();

    let independent = t
        .send_text("Bob opened a separate chat. Greet him briefly.")
        .await?;
    t.require(
        JsonValue::Bool(independent.session_id == first_session_id),
        equals(JsonValue::Bool(false)),
    )
    .await?;
    independent.event(EventMatch::new("session.started").count(1));
    independent.event(
        EventMatch::new("turn.started")
            .data(adam::serde_json::json!({ "turnId": "turn_0" }))
            .count(1),
    );

    let second = session
        .send_text("What is my favorite word? Reply with just the word.")
        .await?;
    t.require(
        JsonValue::String(second.session_id.clone()),
        equals(JsonValue::String(first_session_id.clone())),
    )
    .await?;
    second.message_includes("marigold");

    let cancel = session.cancel().await?;
    let expected_session_id = first_session_id.clone();
    t.require(
        adam::serde_json::json!({
            "isAccepted": matches!(cancel, CancelSessionResult::Accepted { .. }),
            "sessionId": match &cancel {
                CancelSessionResult::Accepted { session_id } => session_id.clone(),
                CancelSessionResult::NoActiveTurn => String::new(),
            },
        }),
        satisfies(
            move |value| {
                value.get("isAccepted") == Some(&JsonValue::Bool(true))
                    && value.get("sessionId") == Some(&JsonValue::String(expected_session_id.clone()))
            },
            "the parked session accepts cancellation through its stable address",
        ),
    )
    .await?;

    let third = session
        .send_text(
            "Alice is checking the saved conversation. What favorite word did I ask you to remember? Reply with just that word.",
        )
        .await?;
    t.require(
        JsonValue::String(third.session_id.clone()),
        equals(JsonValue::String(first_session_id.clone())),
    )
    .await?;
    third.not_event(EventMatch::new("session.started"));
    third.not_event(EventMatch::new("turn.cancelled"));
    third.not_event(EventMatch::new("session.failed"));
    third.message_includes("marigold");

    t.succeeded();
    t.message_includes("marigold");
    t.check(
        JsonValue::String(session.transcript()),
        includes("User:\nMy favorite word is marigold. Remember it."),
    );
    t.check(
        JsonValue::String(session.transcript()),
        includes("Assistant:\n"),
    );
    Ok(())
}
