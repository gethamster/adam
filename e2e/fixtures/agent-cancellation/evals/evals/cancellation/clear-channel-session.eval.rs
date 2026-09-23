use adam_evals::EvalAssertions;
use adam_evals::{EventMatch, expect};

/// Clears a parked conversation through a custom channel route.
#[adam::eval(
    description: "Clear custom-channel context without replacing the durable session.",
    timeout_ms: 240_000
)]
async fn clear_channel_session(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let target = t.target().clone();

    let (_, unknown) = crate::helpers::post_json(
        &target,
        &format!("/threads/{}/clear", crate::helpers::new_id()),
        serde_json::json!({}),
    )
    .await?;
    t.require(
        unknown["status"].clone(),
        expect::equals("no_active_session".into()),
    )
    .await?;

    let thread_id = crate::helpers::new_id();
    let (_, started) = crate::helpers::post_json(
        &target,
        &format!("/threads/{thread_id}/messages"),
        serde_json::json!({ "message": "Reply with exactly CLEAR-INITIAL-OK." }),
    )
    .await?;
    let session_id = started["sessionId"]
        .as_str()
        .ok_or_else(|| adam_evals::EvalAbort::failed("the initial message starts a session"))?
        .to_string();

    let initial = target.watch_turn(&session_id, None)?.result().await?;
    initial.not_event(EventMatch::new("turn.failed"));
    initial.not_event(EventMatch::new("session.failed"));

    let live_clear = target.watch_turn(&session_id, Some(initial.events.len() as i64))?;
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    let (_, cleared_response) = crate::helpers::post_json(
        &target,
        &format!("/threads/{thread_id}/clear"),
        serde_json::json!({}),
    )
    .await?;
    t.require(
        cleared_response["status"].clone(),
        expect::equals("accepted".into()),
    )
    .await?;
    t.require(
        cleared_response["sessionId"].clone(),
        expect::equals(session_id.clone().into()),
    )
    .await?;

    let cleared = live_clear.result().await?;
    cleared.event(EventMatch::new("context.cleared").count(1));
    cleared.event_order([
        EventMatch::new("context.cleared"),
        EventMatch::new("session.waiting"),
    ]);
    cleared.not_event(EventMatch::new("turn.started"));
    cleared.not_event(EventMatch::new("turn.failed"));
    cleared.not_event(EventMatch::new("session.failed"));

    let start_index = (initial.events.len() + cleared.events.len()) as i64;
    let follow_up_turn = target.watch_turn(&session_id, Some(start_index))?;
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    let (_, resumed) = crate::helpers::post_json(
        &target,
        &format!("/threads/{thread_id}/messages"),
        serde_json::json!({ "message": "Reply with exactly CLEAR-FOLLOW-UP-OK." }),
    )
    .await?;
    t.require(
        resumed["sessionId"].clone(),
        expect::equals(session_id.into()),
    )
    .await?;

    let follow_up = follow_up_turn.result().await?;
    follow_up.not_event(EventMatch::new("turn.failed"));
    follow_up.not_event(EventMatch::new("session.failed"));
    follow_up.message_includes("CLEAR-FOLLOW-UP-OK");

    t.succeeded();
    Ok(())
}
