use adam::serde_json::json;
use adam_client::types::SendTurnOptions;
use adam_evals::{
    EvalAbort, EvalAssertions, EvalContext, EventMatch, InputRequestMatchOptions, InputResponse,
    ValueMatcher,
};

/// The plain stale path: a follow-up message resolves the ask_question request and the turn
/// completes with nothing pending. A later click on the old control must start a new user turn
/// instead of erroring or reviving the request.
#[adam::eval(
    description: "HITL smoke: a stale ask-question selection becomes a new user turn when nothing is pending."
)]
async fn stale_ask_question_selection_idle(t: EvalContext) -> Result<(), EvalAbort> {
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
    stale_selection.not_event(EventMatch::new("input.requested"));
    stale_selection.event(
        EventMatch::new("message.received")
            .data(json!({ "message": "Use STALE-CANDIDATE-7Q4M" }))
            .count(1),
    );
    // eve judges whether the reply engages with the stale answer via `t.judge(...)`; this
    // fixture's mock model has no judge model behind it, so this checks a deterministic stand-in:
    // the mock's generic fallback reply echoes the message it received verbatim (see
    // `agent/agent.rs`), so the stale answer's label surfacing in the reply is the closest
    // signal available that the model "saw" it.
    stale_selection.message_includes("STALE-CANDIDATE-7Q4M");

    t.succeeded();
    Ok(())
}
