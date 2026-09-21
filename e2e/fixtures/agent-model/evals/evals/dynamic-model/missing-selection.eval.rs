use adam_evals::EvalAssertions;

// Dynamic model smoke: a missing selection fails the turn.
//
// eve's `step.started` resolver returns `null as never` for this branch to mean "no model
// selected"; a Rust resolver's return type has no null case, so `agent/agent.rs` authors the
// equivalent failure as an `Err` carrying this same message text (see the comment there).
#[adam::eval(description: "Dynamic model smoke: a missing selection fails the turn.")]
async fn missing_selection(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text("[model: missing] This turn must fail before a model call.")
        .await?;

    turn.events_satisfy(
        "the turn reports a missing dynamic model selection",
        |events| {
            events.iter().any(|event| {
                matches!(
                    &event.body,
                    adam_protocol::StreamEventBody::TurnFailed(data)
                        if data.message.contains("Dynamic model resolver returned no model")
                )
            })
        },
    );
    turn.used_no_tools();
    Ok(())
}
