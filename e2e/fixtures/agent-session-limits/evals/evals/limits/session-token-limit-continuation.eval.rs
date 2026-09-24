use adam_evals::EvalAssertions;
use adam_evals::{EventMatch, InputRequestMatchOptions};

/// Ports eve `execution/session-limit-cancellation.integration.test.ts`'s "cancels the turn and
/// keeps the session resumable when the user declines". Session token limits over HTTP: a
/// conversation session that crosses its input budget parks on the deterministic
/// `session_limit_continuation` prompt instead of failing. Approving grants a fresh budget window
/// and processes the queued message; declining cancels the in-flight turn (`turn.cancelled` ->
/// `session.waiting`) and keeps the session resumable -- a user decision, not an error and not a
/// session end. After a decline, the session stays over budget, so the *next* message re-raises
/// the prompt (fail-closed) instead of running a model call.
#[adam::eval(
    description: "Session token limit parks on a continuation prompt; approve resumes, stop cancels."
)]
async fn session_token_limit_continuation(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    // The 1-token budget lets this first call finish (limits are checked before the next call)
    // but leaves the session over its input limit.
    let first = t
        .send_text("Reply with exactly the text \"first ping\" and nothing else.")
        .await?;
    let session = first.session.clone();
    first.expect_ok()?;

    // The next turn must park on the harness-authored prompt before any model call happens.
    session
        .send_text("Reply with exactly the text \"limit pong\" and nothing else.")
        .await?;
    let request = session.require_input_request(InputRequestMatchOptions {
        display: Some("confirmation".into()),
        option_ids: Some(serde_json::json!(["continue", "stop"]).into()),
        tool_name: Some("session_limit_continuation".to_string()),
        ..Default::default()
    })?;

    let resumed = session
        .respond(
            vec![adam_protocol::InputResponse {
                option_id: Some("continue".to_string()),
                request_id: request.request_id.clone(),
                text: None,
            }],
            adam_client::types::SendTurnOptions::default(),
        )
        .await?;
    resumed.expect_ok()?;
    t.succeeded();
    t.message_includes("limit pong");

    let stop_session = t.session(Default::default()).await?;
    let stop_first = stop_session
        .send_text("Reply with exactly the text \"stop ping\" and nothing else.")
        .await?;
    stop_first.expect_ok()?;

    stop_session
        .send_text("Reply with exactly the text \"stop pong\" and nothing else.")
        .await?;
    let stop_request = stop_session.require_input_request(InputRequestMatchOptions {
        display: Some("confirmation".into()),
        option_ids: Some(serde_json::json!(["continue", "stop"]).into()),
        tool_name: Some("session_limit_continuation".to_string()),
        ..Default::default()
    })?;

    let stopped = stop_session
        .respond(
            vec![adam_protocol::InputResponse {
                option_id: Some("stop".to_string()),
                request_id: stop_request.request_id.clone(),
                text: None,
            }],
            adam_client::types::SendTurnOptions::default(),
        )
        .await?;
    stopped.expect_ok()?;
    stop_session.not_event(EventMatch::new("turn.failed"));
    stop_session.not_event(EventMatch::new("session.failed"));
    stop_session.not_event(EventMatch::new("session.completed"));
    stop_session.event(EventMatch::new("turn.cancelled"));
    if stopped.status != adam_evals::EvalOutcome::Waiting {
        return Err(adam_evals::EvalAbort::failed(
            "declining leaves the session parked, not ended",
        ));
    }

    // The session stays over budget after a decline, so the next message re-raises the prompt
    // (fail-closed) instead of running a model call: one fresh `input.requested`, no additional
    // `turn.cancelled`.
    stop_session
        .send_text("Reply with exactly the text \"try again\" and nothing else.")
        .await?;
    let reprompt_request = stop_session.require_input_request(InputRequestMatchOptions {
        display: Some("confirmation".into()),
        option_ids: Some(serde_json::json!(["continue", "stop"]).into()),
        tool_name: Some("session_limit_continuation".to_string()),
        ..Default::default()
    })?;
    stop_session.event(EventMatch::new("input.requested").count(2));
    stop_session.event(EventMatch::new("turn.cancelled").count(1));
    stop_session.not_event(EventMatch::new("turn.failed"));
    stop_session.not_event(EventMatch::new("session.failed"));

    // Settle the reprompt so the run doesn't end parked on unanswered input, which would trip
    // the earlier `t.succeeded()` (a "final" assertion evaluated against the whole run).
    let reprompt_declined = stop_session
        .respond(
            vec![adam_protocol::InputResponse {
                option_id: Some("stop".to_string()),
                request_id: reprompt_request.request_id.clone(),
                text: None,
            }],
            adam_client::types::SendTurnOptions::default(),
        )
        .await?;
    reprompt_declined.expect_ok()?;

    Ok(())
}
