use adam_evals::EvalAssertions;
use adam_evals::{EventMatch, expect};

/// Reset a parked continuation-addressed conversation from a custom channel.
///
/// The reset route does not call `send`: after its fixed acknowledgement the token has no owner.
/// The next ordinary message claims the same thread token for a different workflow session.
#[adam::eval(
    description: "Reset a custom-channel session without creating a model turn for /new.",
    timeout_ms: 240_000
)]
async fn reset_channel_session(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let target = t.target().clone();
    let thread_id = crate::helpers::new_id();

    let (_, initial) = crate::helpers::post_json(
        &target,
        &format!("/threads/{thread_id}/messages"),
        serde_json::json!({ "message": "Reply with exactly RESET-INITIAL-OK." }),
    )
    .await?;
    let previous_session_id = initial["sessionId"]
        .as_str()
        .ok_or_else(|| adam_evals::EvalAbort::failed("the initial message starts a session"))?
        .to_string();

    let initial_turn = target
        .watch_turn(&previous_session_id, None)?
        .result()
        .await?;
    initial_turn.not_event(EventMatch::new("turn.failed"));
    initial_turn.not_event(EventMatch::new("session.failed"));
    initial_turn.message_includes("RESET-INITIAL-OK");

    let (_, reset) = crate::helpers::post_json(
        &target,
        &format!("/threads/{thread_id}/new"),
        serde_json::json!({}),
    )
    .await?;
    t.require(reset["status"].clone(), expect::equals("reset".into()))
        .await?;
    t.require(
        reset["previousSessionId"].clone(),
        expect::equals(previous_session_id.clone().into()),
    )
    .await?;
    t.require(
        reset["acknowledgement"].clone(),
        expect::equals("Started a new conversation.".into()),
    )
    .await?;

    let (_, after_reset) = crate::helpers::post_json(
        &target,
        &format!("/threads/{thread_id}/owner"),
        serde_json::json!({}),
    )
    .await?;
    t.require(
        after_reset["sessionId"].clone(),
        expect::equals(serde_json::Value::Null),
    )
    .await?;

    let (_, replacement) = crate::helpers::post_json(
        &target,
        &format!("/threads/{thread_id}/messages"),
        serde_json::json!({ "message": "Reply with exactly RESET-REPLACEMENT-OK." }),
    )
    .await?;
    let replacement_session_id = replacement["sessionId"]
        .as_str()
        .ok_or_else(|| adam_evals::EvalAbort::failed("a fresh session id is returned"))?
        .to_string();
    t.require(
        replacement["ok"].clone(),
        expect::equals(true.into()),
    )
    .await?;
    if replacement_session_id == previous_session_id {
        return Err(adam_evals::EvalAbort::failed(
            "the same thread token starts a fresh session after reset",
        ));
    }

    let replacement_turn = target
        .watch_turn(&replacement_session_id, None)?
        .result()
        .await?;
    replacement_turn.not_event(EventMatch::new("turn.failed"));
    replacement_turn.not_event(EventMatch::new("session.failed"));
    replacement_turn.message_includes("RESET-REPLACEMENT-OK");

    t.succeeded();
    Ok(())
}
