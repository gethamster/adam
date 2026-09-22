use adam_evals::{EvalAssertions, EventMatch, ValueMatcher, expect};
use adam_protocol::JsonValue;

/// Cancelling the turn cancels the workflow tool run holding it open
/// (`agent/tools/hold_deploy.rs`, parked on a 600s durable sleep). The turn settles as cancelled
/// followed by `session.waiting`, with no failure events, and the session keeps taking messages.
#[adam::eval(
    description: "Cancelling a turn cancels the workflow tool run it is parked on.",
    timeout_ms: 60_000,
)]
async fn hold_deploy_cancel(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let session = t.session(Default::default()).await?;
    let live = session
        .start(
            "WORKFLOW-HOLD-START",
            adam_client::types::SendTurnOptions::default(),
        )
        .await?;
    live.wait_for_event(
        "actions.requested",
        Some(ValueMatcher::object([(
            "actions",
            ValueMatcher::predicate(|value| {
                value.and_then(JsonValue::as_array).is_some_and(|actions| {
                    actions.iter().any(|action| {
                        action.get("toolName").and_then(JsonValue::as_str) == Some("hold_deploy")
                    })
                })
            }),
        )])),
    )
    .await?;

    let cancelled = live.cancel().await?;
    let cancelled_json = serde_json::to_value(&cancelled)?;
    t.require(
        cancelled_json["status"].clone(),
        expect::equals("accepted".into()),
    )
    .await?;

    let turn = live.result().await?;
    turn.event(EventMatch::new("turn.cancelled").count(1));
    turn.event_order([
        EventMatch::new("turn.cancelled"),
        EventMatch::new("session.waiting"),
    ]);
    turn.not_event(EventMatch::new("turn.failed"));
    turn.not_event(EventMatch::new("session.failed"));

    let next = session.send_text("WORKFLOW-IDLE-PING").await?;
    next.expect_ok()?;
    next.message_includes("WORKFLOW-IDLE");
    Ok(())
}
