use adam_evals::EvalAssertions;
use adam_client::cancel::CancelSignal;
use adam_evals::EventMatch;
use adam_evals::expect::equals;
use adam_protocol::JsonValue;

#[adam::eval(description: "Cancelled inspection does not prevent an agent's first chat.")]
async fn inspection_cancellation(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let client = t.target().client();
    let signal = CancelSignal::new();
    signal.cancel();
    let cancelled = client.info(Some(signal)).await.is_err();
    t.require(JsonValue::Bool(cancelled), equals(JsonValue::Bool(true)))
        .await?;

    // `info.agent.name` is statically a `String` in Rust, so eve's `typeof === "string"` check
    // degenerates to "the field exists and is non-empty".
    let info = client.info(None).await?;
    t.require(
        JsonValue::Bool(!info.agent.name.is_empty()),
        equals(JsonValue::Bool(true)),
    )
    .await?;

    let turn = t
        .send_text("Alice has finished checking the agent details. Greet her briefly without calling tools.")
        .await?;
    turn.expect_ok()?;
    t.used_no_tools();
    turn.event(EventMatch::new("message.completed").count(1));
    Ok(())
}
