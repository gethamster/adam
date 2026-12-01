use adam_evals::EvalAssertions;
use adam_evals::EventMatch;

/// Ports eve `execution/session-limit-cancellation.integration.test.ts`'s "cancels the turn and
/// keeps the session resumable when the user declines", under adam's current `session_usage`
/// policy contract (`docs/agent-config.md`, "Session usage limits").
///
/// A conversation that crosses its policy parks the next turn on the deterministic
/// `session_limit_continuation` prompt before any model call. The turn stays open while the
/// prompt waits (parking emits no turn epilogue), so the prompt is read from the live
/// `input.requested` event. Approving starts a fresh window and resumes that same turn; declining
/// cancels it (`turn.cancelled` -> `session.waiting`) and keeps the session resumable. A declined
/// session stays over its policy, so the next message re-raises a fresh prompt (fail-closed).
#[adam::eval(
    description: "Session usage limit holds the turn on a continuation prompt; approve resumes it, stop cancels it.",
    timeout_ms: 120_000
)]
async fn session_token_limit_continuation(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    // The policy is checked before a model call, so this first call runs and leaves the session
    // over its one-token window.
    let first = t
        .send_text("Reply with exactly the text \"first ping\" and nothing else.")
        .await?;
    let session = first.session.clone();
    first.expect_ok()?;

    let held = session
        .start(
            "Reply with exactly the text \"limit pong\" and nothing else.",
            Default::default(),
        )
        .await?;
    let request = crate::helpers::held_limit_prompt(&held).await?;
    let held_events = held.events();
    for unexpected in ["turn.completed", "session.waiting", "message.completed"] {
        if held_events
            .iter()
            .any(|event| event.event_type() == unexpected)
        {
            return Err(adam_evals::EvalAbort::failed(format!(
                "the held turn emitted {unexpected} before its prompt was answered"
            )));
        }
    }

    let resumed = session
        .respond(
            crate::helpers::limit_answer(&request, "continue"),
            Default::default(),
        )
        .await?;
    resumed.expect_ok()?;
    resumed.not_event(EventMatch::new("turn.started"));
    resumed.not_event(EventMatch::new("input.requested"));
    resumed.message_includes("limit pong");

    let stop_session = t.session(Default::default()).await?;
    stop_session
        .send_text("Reply with exactly the text \"stop ping\" and nothing else.")
        .await?
        .expect_ok()?;
    let held_stop = stop_session
        .start(
            "Reply with exactly the text \"stop pong\" and nothing else.",
            Default::default(),
        )
        .await?;
    let stop_request = crate::helpers::held_limit_prompt(&held_stop).await?;

    let stopped = stop_session
        .respond(
            crate::helpers::limit_answer(&stop_request, "stop"),
            Default::default(),
        )
        .await?;
    stopped.expect_ok()?;
    stopped.event(EventMatch::new("turn.cancelled").count(1));
    stopped.event_order([
        EventMatch::new("turn.cancelled"),
        EventMatch::new("session.waiting"),
    ]);
    stopped.not_event(EventMatch::new("turn.failed"));
    stopped.not_event(EventMatch::new("session.failed"));
    stopped.not_event(EventMatch::new("session.completed"));
    if stopped.status != adam_evals::EvalOutcome::Waiting {
        return Err(adam_evals::EvalAbort::failed(
            "declining leaves the session waiting, not ended",
        ));
    }

    // Still over its policy after a decline: the next message holds on a fresh prompt instead of
    // running a model call.
    let retried = stop_session
        .start(
            "Reply with exactly the text \"try again\" and nothing else.",
            Default::default(),
        )
        .await?;
    let reprompt = crate::helpers::held_limit_prompt(&retried).await?;
    if reprompt.request_id == stop_request.request_id {
        return Err(adam_evals::EvalAbort::failed(
            "the re-raised prompt is a distinct continuation request",
        ));
    }
    let declined_again = stop_session
        .respond(
            crate::helpers::limit_answer(&reprompt, "stop"),
            Default::default(),
        )
        .await?;
    declined_again.expect_ok()?;
    declined_again.event(EventMatch::new("turn.cancelled").count(1));
    declined_again.not_event(EventMatch::new("step.started"));
    stop_session.not_event(EventMatch::new("turn.failed"));
    stop_session.not_event(EventMatch::new("session.failed"));

    Ok(())
}
