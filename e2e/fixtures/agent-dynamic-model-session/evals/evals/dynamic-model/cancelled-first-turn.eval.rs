use adam_evals::EvalAssertions;
use adam_evals::EventMatch;
use adam_protocol::message::StreamEventBody;

const TOOL_NAME: &str = "wait-for-cancellation";
/// `{provider}/{model_id}` the mock registry resolves to for this fixture's dynamic model
/// selection (see `agent/agent.rs`).
const SELECTED_MODEL: &str = "eve-mock/agent-dynamic-model-session";

/// A session-scoped dynamic model remains selected when the first turn is cancelled.
#[adam::eval(
    description: "A session-scoped dynamic model remains selected when the first turn is cancelled.",
    timeout_ms: 240_000
)]
async fn cancelled_first_turn(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let session = t.session(Default::default()).await?;
    let live = session
        .start(
            "Call the wait-for-cancellation tool and wait until this turn is cancelled.",
            adam_client::types::SendTurnOptions::default(),
        )
        .await?;
    live.wait_for_event(
        "actions.requested",
        Some(crate::helpers::actions_requested_matcher(TOOL_NAME)),
    )
    .await?;

    let cancelled = live.cancel().await?;
    let cancelled_json = serde_json::to_value(&cancelled)?;
    if cancelled_json["status"] != "accepted" || cancelled_json["sessionId"] != live.session_id() {
        return Err(adam_evals::EvalAbort::failed(
            "the first-turn cancellation is accepted",
        ));
    }

    let cancelled_turn = live.result().await?;
    cancelled_turn.event(EventMatch::new("turn.cancelled").count(1));
    cancelled_turn.event_order([
        EventMatch::new("turn.cancelled"),
        EventMatch::new("session.waiting"),
    ]);
    cancelled_turn.not_event(EventMatch::new("turn.failed"));
    cancelled_turn.not_event(EventMatch::new("session.failed"));

    let resumed = session
        .send_text("Reply with exactly the text \"session model after cancellation\" and nothing else.")
        .await?;
    resumed.expect_ok()?;
    resumed.message_includes("session model after cancellation");

    let reused_selection = resumed.events.iter().any(|event| {
        matches!(&event.body, StreamEventBody::StepStarted(data) if data.model_id == SELECTED_MODEL)
    });
    let restarted_session = resumed
        .events
        .iter()
        .any(|event| event.event_type() == "session.started");
    if !reused_selection || restarted_session {
        return Err(adam_evals::EvalAbort::failed(
            "the resumed turn reuses the session selection without restarting the session",
        ));
    }

    t.succeeded();
    Ok(())
}
