use adam_evals::EvalAssertions;
use adam_evals::{EventMatch, expect};

/// Compact a parked conversation through a custom channel route.
///
/// The compact request uses only the channel-local continuation token. It emits the compaction
/// lifecycle without a synthetic model turn, preserves the session owner, and allows the next
/// ordinary message to resume normally.
#[adam::eval(
    description: "Compact a custom-channel session without creating a synthetic turn.",
    timeout_ms: 240_000
)]
async fn compact_channel_session(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    let target = t.target().clone();

    let (_, unknown) = crate::helpers::post_json(
        &target,
        &format!("/threads/{}/compact", crate::helpers::new_id()),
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
        serde_json::json!({ "message": "Reply with exactly COMPACT-INITIAL-OK." }),
    )
    .await?;
    let session_id = started["sessionId"]
        .as_str()
        .ok_or_else(|| adam_evals::EvalAbort::failed("the initial message starts a session"))?
        .to_string();

    let initial = target.watch_turn(&session_id, None)?.result().await?;
    initial.not_event(EventMatch::new("turn.failed"));
    initial.not_event(EventMatch::new("session.failed"));

    let live_compaction = target.watch_turn(&session_id, Some(initial.events.len() as i64))?;
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    let (_, compacted_response) = crate::helpers::post_json(
        &target,
        &format!("/threads/{thread_id}/compact"),
        serde_json::json!({}),
    )
    .await?;
    t.require(
        compacted_response["status"].clone(),
        expect::equals("accepted".into()),
    )
    .await?;
    t.require(
        compacted_response["sessionId"].clone(),
        expect::equals(session_id.clone().into()),
    )
    .await?;

    let compacted = live_compaction.result().await?;
    compacted.event(EventMatch::new("compaction.requested").count(1));
    compacted.event(EventMatch::new("compaction.completed").count(1));
    compacted.event_order([
        EventMatch::new("compaction.requested"),
        EventMatch::new("compaction.completed"),
        EventMatch::new("session.waiting"),
    ]);
    compacted.not_event(EventMatch::new("turn.started"));
    compacted.not_event(EventMatch::new("turn.failed"));
    compacted.not_event(EventMatch::new("session.failed"));

    let start_index = (initial.events.len() + compacted.events.len()) as i64;
    let follow_up_turn = target.watch_turn(&session_id, Some(start_index))?;
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    let (_, resumed) = crate::helpers::post_json(
        &target,
        &format!("/threads/{thread_id}/messages"),
        serde_json::json!({ "message": "Reply with exactly COMPACT-FOLLOW-UP-OK." }),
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
    follow_up.message_includes("COMPACT-FOLLOW-UP-OK");

    t.succeeded();
    Ok(())
}
