use adam_evals::EvalAssertions;
use adam_evals::EventMatch;

const TOOL_NAME: &str = "wait-for-cancellation";

/// Exercises every ID-only eve HTTP session operation as one lifecycle.
#[adam::eval(
    description: "Keep HTTP session operations pinned to one immutable session ID.",
    timeout_ms: 240_000
)]
async fn unified_http_session_operations(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    let target = t.target().clone();

    let (status, created) = crate::helpers::post_json(
        &target,
        "/eve/v1/session",
        serde_json::json!({ "message": "Reply with exactly HTTP-SESSION-INITIAL-OK." }),
    )
    .await?;
    if status != 202 || created["ok"] != true || created["status"] != "accepted" {
        return Err(adam_evals::EvalAbort::failed(format!(
            "the HTTP session route creates a session without a continuation token: {status} {created}"
        )));
    }
    let session_id = created["sessionId"]
        .as_str()
        .ok_or_else(|| adam_evals::EvalAbort::failed("missing sessionId"))?
        .to_string();

    let initial = target.watch_turn(&session_id, None)?.result().await?;
    initial.not_event(EventMatch::new("turn.failed"));
    initial.not_event(EventMatch::new("session.failed"));
    initial.message_includes("HTTP-SESSION-INITIAL-OK");

    let live_cancellation = target.watch_turn(&session_id, Some(initial.events.len() as i64))?;
    let (status, sent) = crate::helpers::post_json(
        &target,
        &format!("/eve/v1/session/{session_id}"),
        serde_json::json!({ "message": "Please wait for cancellation." }),
    )
    .await?;
    if status != 202 || sent["sessionId"].as_str() != Some(session_id.as_str()) {
        return Err(adam_evals::EvalAbort::failed(
            "the message route sends to the exact session ID",
        ));
    }

    live_cancellation
        .wait_for_event(
            "actions.requested",
            Some(crate::helpers::actions_requested_matcher(TOOL_NAME)),
        )
        .await?;
    let (status, cancelled) = crate::helpers::post_json(
        &target,
        &format!("/eve/v1/session/{session_id}/cancel"),
        serde_json::json!({}),
    )
    .await?;
    if status != 202 || cancelled["sessionId"].as_str() != Some(session_id.as_str()) {
        return Err(adam_evals::EvalAbort::failed(
            "cancel targets the exact session ID",
        ));
    }

    let cancelled_turn = live_cancellation.result().await?;
    cancelled_turn.event(EventMatch::new("turn.cancelled").count(1));
    cancelled_turn.event_order([
        EventMatch::new("turn.cancelled"),
        EventMatch::new("session.waiting"),
    ]);
    cancelled_turn.not_event(EventMatch::new("turn.failed"));
    cancelled_turn.not_event(EventMatch::new("session.failed"));

    let mut event_index = (initial.events.len() + cancelled_turn.events.len()) as i64;
    let live_compaction = target.watch_turn(&session_id, Some(event_index))?;
    let (status, compacted) = crate::helpers::post_json(
        &target,
        &format!("/eve/v1/session/{session_id}/compact"),
        serde_json::json!({}),
    )
    .await?;
    if status != 202 || compacted["sessionId"].as_str() != Some(session_id.as_str()) {
        return Err(adam_evals::EvalAbort::failed(
            "compact targets the exact session ID",
        ));
    }
    let compacted_events = live_compaction.result().await?;
    compacted_events.event_order([
        EventMatch::new("compaction.requested"),
        EventMatch::new("compaction.completed"),
        EventMatch::new("session.waiting"),
    ]);
    compacted_events.not_event(EventMatch::new("turn.started"));
    event_index += compacted_events.events.len() as i64;

    let live_clear = target.watch_turn(&session_id, Some(event_index))?;
    let (status, cleared) = crate::helpers::post_json(
        &target,
        &format!("/eve/v1/session/{session_id}/clear"),
        serde_json::json!({}),
    )
    .await?;
    if status != 202 || cleared["sessionId"].as_str() != Some(session_id.as_str()) {
        return Err(adam_evals::EvalAbort::failed(
            "clear targets the exact session ID",
        ));
    }
    let cleared_events = live_clear.result().await?;
    cleared_events.event(EventMatch::new("context.cleared").count(1));
    cleared_events.event_order([
        EventMatch::new("context.cleared"),
        EventMatch::new("session.waiting"),
    ]);
    cleared_events.not_event(EventMatch::new("turn.started"));
    event_index += cleared_events.events.len() as i64;

    let live_follow_up = target.watch_turn(&session_id, Some(event_index))?;
    let (status, follow_up_response) = crate::helpers::post_json(
        &target,
        &format!("/eve/v1/session/{session_id}"),
        serde_json::json!({ "message": "Reply with exactly HTTP-SESSION-FOLLOW-UP-OK." }),
    )
    .await?;
    if status != 202 || follow_up_response["sessionId"].as_str() != Some(session_id.as_str()) {
        return Err(adam_evals::EvalAbort::failed(
            "the same session accepts a message after compact and clear",
        ));
    }
    let follow_up = live_follow_up.result().await?;
    follow_up.not_event(EventMatch::new("turn.failed"));
    follow_up.not_event(EventMatch::new("session.failed"));
    follow_up.message_includes("HTTP-SESSION-FOLLOW-UP-OK");

    let (status, reset) = crate::helpers::post_json(
        &target,
        &format!("/eve/v1/session/{session_id}/reset"),
        serde_json::json!({ "reason": "Verify immutable HTTP session identity" }),
    )
    .await?;
    if status != 200
        || reset["status"] != "reset"
        || reset["previousSessionId"].as_str() != Some(session_id.as_str())
    {
        return Err(adam_evals::EvalAbort::failed(
            "reset terminally retires the exact session ID",
        ));
    }

    let (status, rejected) = crate::helpers::post_json(
        &target,
        &format!("/eve/v1/session/{session_id}"),
        serde_json::json!({ "message": "This must not create or follow a replacement." }),
    )
    .await?;
    if status != 409 || rejected["ok"] != false || rejected["code"] != "session_not_active" {
        return Err(adam_evals::EvalAbort::failed(format!(
            "a reset session ID cannot send or create a replacement: {status} {rejected}"
        )));
    }

    let (status, replacement) = crate::helpers::post_json(
        &target,
        "/eve/v1/session",
        serde_json::json!({ "message": "Reply with exactly HTTP-SESSION-REPLACEMENT-OK." }),
    )
    .await?;
    let replacement_session_id = replacement["sessionId"]
        .as_str()
        .ok_or_else(|| adam_evals::EvalAbort::failed("a replacement session requires explicit creation"))?
        .to_string();
    if status != 202 || replacement_session_id == session_id {
        return Err(adam_evals::EvalAbort::failed(
            "a replacement session requires explicit creation",
        ));
    }

    let replacement_turn = target
        .watch_turn(&replacement_session_id, None)?
        .result()
        .await?;
    replacement_turn.not_event(EventMatch::new("turn.failed"));
    replacement_turn.not_event(EventMatch::new("session.failed"));
    replacement_turn.message_includes("HTTP-SESSION-REPLACEMENT-OK");

    t.succeeded();
    Ok(())
}
