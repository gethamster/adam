use adam_evals::EvalAssertions;
use adam_evals::EventMatch;

const TOOL_NAME: &str = "complete-work";

/// Applies an accepted message at a safe boundary within the active turn.
#[adam::eval(
    description: "An accepted channel message steers the active turn without cancelling its work.",
    timeout_ms: 240_000
)]
async fn steer_channel_message(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let target = t.target().clone();
    let thread_id = crate::helpers::new_id();

    let (_, started) = crate::helpers::post_json(
        &target,
        &format!("/threads/{thread_id}/messages"),
        serde_json::json!({ "message": "Please complete work before answering." }),
    )
    .await?;
    let session_id = started["sessionId"]
        .as_str()
        .ok_or_else(|| adam_evals::EvalAbort::failed("the initial channel message starts a session"))?
        .to_string();
    let active_turn = target.watch_turn(&session_id, None)?;

    active_turn
        .wait_for_event(
            "actions.requested",
            Some(crate::helpers::actions_requested_matcher(TOOL_NAME)),
        )
        .await?;

    let (_, replacement) = crate::helpers::post_json(
        &target,
        &format!("/threads/{thread_id}/messages"),
        serde_json::json!({
            "message": "Reply with exactly CHANNEL-STEERING-REPLACEMENT-OK.",
            "turnPolicy": "steer",
        }),
    )
    .await?;
    if replacement["sessionId"].as_str() != Some(session_id.as_str()) {
        return Err(adam_evals::EvalAbort::failed(
            "the replacement remains in the same durable session",
        ));
    }

    let replacement_turn = active_turn.result().await?;
    replacement_turn.event(EventMatch::new("turn.started").count(1));
    replacement_turn.event(EventMatch::new("message.received").count(2));
    replacement_turn.not_event(EventMatch::new("turn.cancelled"));
    replacement_turn.not_event(EventMatch::new("turn.failed"));
    replacement_turn.not_event(EventMatch::new("session.failed"));
    replacement_turn.message_includes("CHANNEL-STEERING-REPLACEMENT-OK");

    t.succeeded();
    Ok(())
}
