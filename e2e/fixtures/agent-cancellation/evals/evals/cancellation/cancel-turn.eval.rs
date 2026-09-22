use adam_evals::EvalAssertions;
use adam_evals::{EventMatch, expect};

/// Cancel an in-flight turn over the eve HTTP channel.
///
/// Flow: start a turn that hangs mid-tool, request cooperative cancellation, and assert the turn
/// settles as `turn.cancelled` followed by `session.waiting` with zero failure events. Then prove
/// the session accepts a follow-up normally and a late duplicate cancel is accepted as a benign
/// no-op.
#[adam::eval(
    description: "Cancel an in-flight turn over the eve HTTP cancel route.",
    timeout_ms: 240_000
)]
async fn cancel_turn(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let session = t.session(Default::default()).await?;
    let live = session
        .start(
            "Please wait for cancellation.",
            adam_client::types::SendTurnOptions::default(),
        )
        .await?;
    live.wait_for_event(
        "actions.requested",
        Some(crate::helpers::actions_requested_matcher(
            "wait-for-cancellation",
        )),
    )
    .await?;
    t.log(format!(
        "Tool call observed mid-turn; cancelling session {}.",
        live.session_id()
    ));

    let cancelled = live.cancel().await?;
    let cancelled_json = serde_json::to_value(&cancelled)?;
    t.require(
        cancelled_json["status"].clone(),
        expect::equals("accepted".into()),
    )
    .await?;
    t.require(
        cancelled_json["sessionId"].clone(),
        expect::equals(live.session_id().into()),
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

    let follow_up = session
        .send_text("Reply with exactly CANCELLATION-FOLLOW-UP-OK.")
        .await?;
    follow_up.expect_ok()?;
    follow_up.not_event(EventMatch::new("turn.cancelled"));
    follow_up.not_event(EventMatch::new("turn.failed"));
    follow_up.not_event(EventMatch::new("session.failed"));
    follow_up.message_includes("CANCELLATION-FOLLOW-UP-OK");

    let late = session.cancel().await?;
    let late_json = serde_json::to_value(&late)?;
    t.require(
        late_json["status"].clone(),
        expect::equals("accepted".into()),
    )
    .await?;
    t.require(
        late_json["sessionId"].clone(),
        expect::equals(live.session_id().into()),
    )
    .await?;

    let after_late_cancel = session
        .send_text("Reply with exactly CANCELLATION-LATE-NOOP-OK.")
        .await?;
    after_late_cancel.expect_ok()?;
    after_late_cancel.not_event(EventMatch::new("turn.cancelled"));
    after_late_cancel.not_event(EventMatch::new("turn.failed"));
    after_late_cancel.not_event(EventMatch::new("session.failed"));
    after_late_cancel.message_includes("CANCELLATION-LATE-NOOP-OK");

    t.event(EventMatch::new("turn.cancelled").count(1));
    Ok(())
}
