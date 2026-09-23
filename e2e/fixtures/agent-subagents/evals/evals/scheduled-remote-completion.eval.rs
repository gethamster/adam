//! Port of eve's `scheduled-remote-completion.eval.ts`.
//!
//! The schedule creates a root session, so no TurnCaller exists. This E2E observes that boundary
//! through the channel stream; TurnCaller absence itself has no event.

use adam_evals::r#match::{EventMatch, ToolCallMatchOptions, ValueMatcher};
use adam_evals::{EvalAbort, EvalAssertions, EvalContext};
use adam_protocol::StreamEvent;
use adam_protocol::message::StreamEventBody;

const FINAL: &str = "SCHEDULED-REMOTE-FINAL SCHEDULED-REMOTE-CHILD-RESULT";
const PREMATURE: &str = "Weekly report could not be completed before delivery because the analytics query did not return a result.";

fn failed(error: impl std::fmt::Display) -> EvalAbort {
    EvalAbort::failed(error.to_string())
}

fn final_reply(value: Option<&adam::JsonValue>) -> bool {
    value.is_some_and(|value| {
        value.get("finishReason").and_then(|v| v.as_str()) != Some("tool-calls")
            && !value.get("message").is_none_or(|message| message.is_null())
    })
}

fn is_final_delivery(event: &StreamEvent) -> bool {
    let value = adam::serde_json::to_value(event).unwrap_or_default();
    value.get("type").and_then(|v| v.as_str()) == Some("message.completed")
        && value
            .get("data")
            .and_then(|data| data.get("message"))
            .is_some_and(|message| !message.is_null() && message.to_string().contains(FINAL))
}

fn is_non_null_reply(event: &StreamEvent) -> bool {
    let value = adam::serde_json::to_value(event).unwrap_or_default();
    value.get("type").and_then(|v| v.as_str()) == Some("message.completed")
        && final_reply(value.get("data"))
}

fn mentions_premature(events: &[StreamEvent]) -> bool {
    adam::serde_json::to_string(events)
        .unwrap_or_default()
        .contains(PREMATURE)
}

#[adam::eval(
    description: "A scheduled root suppresses its nonempty remote-agent launch fallback and delivers the late result exactly once."
)]
async fn scheduled_remote_completion(t: EvalContext) -> Result<(), EvalAbort> {
    if !t.target().capabilities().dev_routes {
        return Err(t.skip("Target has no dev routes; schedule dispatch is dev-only."));
    }

    // Scheduled root dispatch: the schedule, not an inbound turn, creates the session.
    let dispatch = t.target().dispatch_schedule("scheduled-remote").await?;
    if dispatch.schedule_id != "scheduled-remote" {
        return Err(EvalAbort::failed(format!(
            "expected scheduleId \"scheduled-remote\", got {:?}",
            dispatch.schedule_id
        )));
    }
    let Some(session_id) = dispatch.session_ids.first().cloned() else {
        return Err(EvalAbort::failed("schedule started a root session"));
    };

    // Initiating turn: withhold the deliberate nonempty premature fallback from both the event
    // stream and the channel.
    let launch = t.target().attach_session(&session_id, None).await?;
    launch.succeeded();
    launch.called_tool(
        "remote-loopback",
        ToolCallMatchOptions::default()
            .output(adam::serde_json::json!({ "status": "working" }))
            .count(1),
    );
    launch.not_event(EventMatch::new("subagent.completed"));
    launch.event(
        EventMatch::new("message.completed")
            .data(ValueMatcher::predicate(|value| {
                value.is_some_and(|value| {
                    value.get("finishReason").and_then(|v| v.as_str()) != Some("tool-calls")
                        && value.get("message").is_some_and(|m| m.is_null())
                })
            }))
            .count(1),
    );
    launch.not_event(EventMatch::new("message.completed").data(ValueMatcher::predicate(final_reply)));
    let launch_events = launch.events();
    if mentions_premature(&launch_events) {
        return Err(EvalAbort::failed(
            "the adapter and channel suppress the premature fallback",
        ));
    }

    // Agent receives background task result after turn ended.
    let completed_live = t
        .target()
        .watch_turn(&session_id, Some(launch.client_state().stream_index))?;
    let completed = completed_live.result().await?;
    completed.expect_ok().map_err(failed)?;
    completed.message_includes(FINAL);
    completed.event(
        EventMatch::new("subagent.completed")
            .data(adam::serde_json::json!({ "subagentName": "remote-loopback" }))
            .count(1),
    );
    let follows_late_result = completed.events.iter().any(|event| {
        matches!(&event.body, StreamEventBody::MessageReceived(data)
            if data.message.contains("is completed")
                && data.message.contains("SCHEDULED-REMOTE-CHILD-RESULT"))
    });
    if !follows_late_result {
        return Err(EvalAbort::failed(
            "the final reply follows the late remote-agent result",
        ));
    }
    completed.event(
        EventMatch::new("message.completed")
            .data(ValueMatcher::predicate(|value| {
                final_reply(value)
                    && value.is_some_and(|value| {
                        value
                            .get("message")
                            .is_some_and(|message| message.to_string().contains(FINAL))
                    })
            }))
            .count(1),
    );

    // Replay both durable turns. The fallback never becomes assistant output, while the late
    // remote result does exactly once.
    let replayed_launch = t.target().attach_session(&session_id, None).await?;
    let replayed_completion = t
        .target()
        .watch_turn(
            &session_id,
            Some(replayed_launch.client_state().stream_index),
        )?
        .result()
        .await?;
    let replayed_events: Vec<StreamEvent> = replayed_launch
        .events()
        .into_iter()
        .chain(replayed_completion.events.iter().cloned())
        .collect();
    if mentions_premature(&replayed_events)
        || replayed_events
            .iter()
            .filter(|event| is_final_delivery(event))
            .count()
            != 1
    {
        return Err(EvalAbort::failed(
            "replay retains one final remote result and no premature fallback",
        ));
    }

    // Across both turns, exactly one final non-null delivery crosses the channel boundary.
    let deliveries = launch_events
        .iter()
        .chain(completed.events.iter())
        .filter(|event| is_non_null_reply(event))
        .count();
    if deliveries != 1 {
        return Err(EvalAbort::failed(format!(
            "exactly one final non-null reply crosses the channel boundary (saw {deliveries})"
        )));
    }
    t.no_failed_actions();
    t.succeeded();
    Ok(())
}
