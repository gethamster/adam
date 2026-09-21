use adam_evals::EvalAssertions;
use adam_evals::expect::equals;
use adam_protocol::JsonValue;

#[adam::eval(description: "A fresh session streams its first answer without an onboarding interview.")]
async fn first_chat(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text(
            "Alice is starting her first chat. Reply with \"Ready to chat, Alice.\" without calling tools.",
        )
        .await?;
    t.succeeded();
    t.used_no_tools();
    turn.message_includes("Ready to chat, Alice.");
    t.require(
        JsonValue::Bool(
            turn.events
                .iter()
                .any(|event| event.event_type() == "message.appended"),
        ),
        equals(JsonValue::Bool(true)),
    )
    .await?;
    t.require(
        JsonValue::Bool(
            turn.events
                .iter()
                .any(|event| event.event_type() == "message.completed"),
        ),
        equals(JsonValue::Bool(true)),
    )
    .await?;
    t.require(
        JsonValue::Bool(turn.events.iter().any(|event| {
            matches!(
                event.event_type(),
                "authorization.required" | "input.requested"
            )
        })),
        equals(JsonValue::Bool(false)),
    )
    .await?;
    Ok(())
}
