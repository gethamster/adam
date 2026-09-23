use adam_evals::EvalAssertions;
use adam_evals::{EventMatch, expect};

/// Cancel an in-flight turn from a custom channel stop route.
///
/// Flow: start a thread that hangs mid-tool, stop it through the channel's
/// continuation-addressed `cancel` helper, and assert the turn settles as
/// `turn.cancelled` followed by `session.waiting` with zero failure events. Then prove the same
/// thread resumes the same session normally and that an unknown thread reports the benign
/// `no_active_turn` outcome.
#[adam::eval(
    description: "Cancel an in-flight turn from a custom channel stop route.",
    timeout_ms: 240_000
)]
async fn cancel_channel_route(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let target = t.target().clone();
    let thread_id = crate::helpers::new_id();

    let (_, unknown) = crate::helpers::post_json(
        &target,
        &format!("/threads/{}/stop", crate::helpers::new_id()),
        serde_json::json!({}),
    )
    .await?;
    t.require(
        unknown["status"].clone(),
        expect::equals("no_active_turn".into()),
    )
    .await?;

    let (_, started) = crate::helpers::post_json(
        &target,
        &format!("/threads/{thread_id}/messages"),
        serde_json::json!({ "message": "Please wait for cancellation." }),
    )
    .await?;
    let session_id = started["sessionId"]
        .as_str()
        .ok_or_else(|| adam_evals::EvalAbort::failed("the message route returns a session id"))?
        .to_string();

    let live = target.watch_turn(&session_id, None)?;
    live.wait_for_event(
        "actions.requested",
        Some(crate::helpers::actions_requested_matcher(
            "wait-for-cancellation",
        )),
    )
    .await?;
    t.log(format!(
        "Tool call observed mid-turn; stopping thread {thread_id}."
    ));

    let (_, stopped) = crate::helpers::post_json(
        &target,
        &format!("/threads/{thread_id}/stop"),
        serde_json::json!({}),
    )
    .await?;
    t.require(
        stopped["status"].clone(),
        expect::equals("accepted".into()),
    )
    .await?;

    let cancelled_turn = live.result().await?;
    cancelled_turn.event(EventMatch::new("turn.cancelled").count(1));
    cancelled_turn.event_order([
        EventMatch::new("turn.cancelled"),
        EventMatch::new("session.waiting"),
    ]);
    cancelled_turn.not_event(EventMatch::new("turn.failed"));
    cancelled_turn.not_event(EventMatch::new("step.failed"));
    cancelled_turn.not_event(EventMatch::new("session.failed"));

    let (_, resumed) = crate::helpers::post_json(
        &target,
        &format!("/threads/{thread_id}/messages"),
        serde_json::json!({ "message": "Reply with exactly CHANNEL-CANCEL-FOLLOW-UP-OK." }),
    )
    .await?;
    t.require(
        resumed["sessionId"].clone(),
        expect::equals(session_id.clone().into()),
    )
    .await?;

    let follow_up = target
        .watch_turn(&session_id, Some(cancelled_turn.events.len() as i64))?
        .result()
        .await?;
    follow_up.not_event(EventMatch::new("turn.cancelled"));
    follow_up.not_event(EventMatch::new("turn.failed"));
    follow_up.not_event(EventMatch::new("session.failed"));
    follow_up.message_includes("CHANNEL-CANCEL-FOLLOW-UP-OK");

    t.succeeded();
    Ok(())
}
