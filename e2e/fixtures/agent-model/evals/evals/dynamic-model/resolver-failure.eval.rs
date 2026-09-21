use adam_evals::EvalAssertions;

// Dynamic model smoke: a throwing resolver fails the turn.
#[adam::eval(description: "Dynamic model smoke: a throwing resolver fails the turn.")]
async fn resolver_failure(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text("[model: boom] This turn must fail before a model call.")
        .await?;

    turn.events_satisfy("the turn reports the resolver exception", |events| {
        events.iter().any(|event| {
            matches!(
                &event.body,
                adam_protocol::StreamEventBody::TurnFailed(data)
                    if data.message.contains("intentional resolver failure")
            )
        })
    });
    turn.used_no_tools();
    Ok(())
}
