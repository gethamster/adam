use adam::serde_json::json;
use adam_client::types::SendTurnOptions;
use adam_evals::{
    EvalAbort, EvalAssertions, EvalContext, EventMatch, InputRequestMatchOptions, InputResponse,
    ValueMatcher,
};

/// A freeform answer can resolve an ask_question request before the user clicks one of its
/// rendered controls. A later click must become a new user turn, even if another question is
/// pending, so the model can decide whether that old selection is still relevant.
#[adam::eval(
    description: "HITL smoke: a stale ask-question selection becomes a new user turn while another question is pending."
)]
async fn stale_ask_question_selection(t: EvalContext) -> Result<(), EvalAbort> {
    let parked = t
        .send_text(
            [
                "Use the `ask_question` tool exactly once to ask me which context to use.",
                "Set prompt to: 'Which context should I use?'",
                "Set allowFreeform to true.",
                "Provide exactly two options:",
                "- id \"current\", label \"Use current context\"",
                "- id \"candidate\", label \"Use STALE-CANDIDATE-7Q4M\"",
                "Do not answer the question yourself, wait for my response.",
            ]
            .join("\n")
            .as_str(),
        )
        .await?;
    let session = parked.session.clone();
    let request = session.require_input_request(InputRequestMatchOptions {
        option_ids: Some(ValueMatcher::from(json!(["current", "candidate"]))),
        tool_name: Some("ask_question".to_string()),
        ..Default::default()
    })?;

    let intervening = session
        .send_text("Use current context instead and reply with exactly INTERVENING-HITL-OK.")
        .await?;
    intervening.expect_ok()?;
    intervening.not_event(EventMatch::new("input.requested"));
    intervening.message_includes("INTERVENING-HITL-OK");

    let next_question_turn = session
        .send_text(
            [
                "Use the `ask_question` tool exactly once to ask which new context to use.",
                "Set prompt to: 'Which new context should I use?'",
                "Set allowFreeform to false.",
                "Provide exactly two options:",
                "- id \"alpha\", label \"Use alpha\"",
                "- id \"beta\", label \"Use beta\"",
                "Do not answer the question yourself, wait for my response.",
            ]
            .join("\n")
            .as_str(),
        )
        .await?;
    next_question_turn.expect_ok()?;
    next_question_turn.event(EventMatch::new("input.requested").count(1));
    let next_request = session.require_input_request(InputRequestMatchOptions {
        option_ids: Some(ValueMatcher::from(json!(["alpha", "beta"]))),
        tool_name: Some("ask_question".to_string()),
        ..Default::default()
    })?;
    if next_request.request_id == request.request_id {
        return Err(EvalAbort::failed(
            "The second ask_question call reused the stale request ID.",
        ));
    }

    let stale_selection = session
        .respond(
            vec![InputResponse {
                option_id: Some("candidate".to_string()),
                request_id: request.request_id,
                text: None,
            }],
            SendTurnOptions::default(),
        )
        .await?;
    stale_selection.expect_ok()?;
    stale_selection.event(
        EventMatch::new("message.received")
            .data(json!({ "message": "Use STALE-CANDIDATE-7Q4M" }))
            .count(1),
    );
    // eve judges whether the reply engages with the stale answer via `t.judge(...)`; this
    // fixture's mock model has no judge model behind it, so this checks a deterministic stand-in
    // instead (see `stale-ask-question-selection-idle.eval.rs` and `agent/agent.rs`).
    stale_selection.message_includes("STALE-CANDIDATE-7Q4M");

    t.succeeded();
    Ok(())
}
