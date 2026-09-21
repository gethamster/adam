//! Custom-channel eval for cross-channel `ctx.to(...).send(...)` handoff and same-address
//! continuation (`evals/custom-channels/cross-channel-receive.eval.ts`).
//!
//! The `/webhook` route does not start a session itself; it hands the message to the `target`
//! channel via `ctx.to(...).send(...)`. Reusing the channel address must resume the same
//! durable session. Not tagged `real-model` in eve: this eval drives the scripted mock model's
//! two-entry `mock.json` queue deterministically.

use adam_evals::{EvalAssertions, EventMatch};

use crate::shared::post_channel;

#[adam::eval(
    description: "Custom channel smoke: cross-channel receive and continuation."
)]
async fn cross_channel_receive(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    let session_ref = uuid::Uuid::new_v4().to_string();

    let first = post_channel(
        t.target(),
        "/webhook",
        serde_json::json!({
            "message": "Reply with exactly: first-turn",
            "sessionRef": session_ref,
        }),
    )
    .await?;
    let first_ok = first.get("ok").and_then(serde_json::Value::as_bool) == Some(true);
    let first_session_id = first
        .get("sessionId")
        .and_then(serde_json::Value::as_str)
        .map(str::to_string);
    if !first_ok || first_session_id.is_none() {
        return Err(adam_evals::EvalAbort::failed(format!(
            "initial channel delivery must create a session, got {first:?}"
        )));
    }
    let first_session_id = first_session_id.expect("checked above");

    let initial_turn = t
        .target()
        .watch_turn(&first_session_id, None)?
        .result()
        .await?;
    initial_turn.succeeded();
    initial_turn.event(EventMatch::new("message.completed"));
    initial_turn.message_includes("first-turn");

    let follow_up_turn = t
        .target()
        .watch_turn(&first_session_id, Some(initial_turn.events.len() as i64))?;

    let second = post_channel(
        t.target(),
        "/webhook",
        serde_json::json!({
            "message": "Reply with exactly: second-turn",
            "sessionRef": session_ref,
        }),
    )
    .await?;
    let second_session_id = second.get("sessionId").and_then(serde_json::Value::as_str);
    if second_session_id != Some(first_session_id.as_str()) {
        return Err(adam_evals::EvalAbort::failed(format!(
            "expected the second delivery to resume session {first_session_id:?}, got {second:?}"
        )));
    }

    let follow_up = follow_up_turn.result().await?;
    follow_up.succeeded();
    follow_up.event(EventMatch::new("message.completed"));
    follow_up.message_includes("second-turn");

    Ok(())
}
