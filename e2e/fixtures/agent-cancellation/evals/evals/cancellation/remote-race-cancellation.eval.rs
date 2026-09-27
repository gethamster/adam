use adam_client::types::SendTurnOptions;
use adam_evals::EvalAssertions;
use adam_evals::expect;
use adam_evals::r#match::{EventMatch, ValueMatcher, event_data};
use adam_protocol::JsonValue;

const PARENT_MESSAGE: &str = "Use the workflow tool exactly once to call the sleeper subagent \
and the remote-sleeper subagent in parallel, each with message 'Call the wait-for-cancellation \
tool exactly once and wait until this delegated turn is cancelled.' Return the race result.";

/// eve's `turn-cancellation.scenario.test.ts`, "cancels racing local and authenticated remote
/// children then continues the parent".
///
/// Ported as a loopback rather than two genuinely separate deployments: adam has no harness that
/// spins up two real server processes for a scenario test, and every existing "remote agent" eval
/// in this repo (`agent-subagents`, `fixture-tasks`) already uses exactly this loopback pattern
/// for "remote" coverage. `remote-sleeper` (`../../subagents/remote-sleeper.rs`) still crosses a
/// real HTTP boundary with real bearer auth (`../../channels/eve.rs`), which is what this case
/// actually exercises: a `subagent.called` event whose `remote` field is set, cancellation
/// cascading through it exactly as through the local `sleeper` child, and the parent continuing
/// afterward without repeating the delegation.
#[adam::eval(
    description: "Cancel a parent turn racing a local and an authenticated remote child, then continue the parent.",
    timeout_ms: 240_000
)]
async fn cancels_racing_local_and_authenticated_remote_children_then_continues_the_parent(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    let session = t.session(Default::default()).await?;
    let parent = session
        .start(PARENT_MESSAGE, SendTurnOptions::default())
        .await?;

    let is_remote_call = ValueMatcher::predicate(|value| {
        value
            .and_then(|v| v.get("remote"))
            .is_some_and(|remote| !remote.is_null())
    });
    let is_local_call = ValueMatcher::predicate(|value| {
        value
            .and_then(|v| v.get("remote"))
            .is_none_or(|remote| remote.is_null())
    });
    let (local_called, remote_called) = tokio::try_join!(
        parent.wait_for_event("subagent.called", Some(is_local_call)),
        parent.wait_for_event("subagent.called", Some(is_remote_call)),
    )?;

    let child_session_id = |event: &adam_protocol::message::StreamEvent| -> Result<String, adam_evals::EvalAbort> {
        event_data(event)
            .unwrap_or(JsonValue::Null)
            .get("childSessionId")
            .and_then(JsonValue::as_str)
            .map(str::to_string)
            .ok_or_else(|| adam_evals::EvalAbort::failed("subagent.called has no child session id."))
    };
    let local_child_session_id = child_session_id(&local_called)?;
    let remote_child_session_id = child_session_id(&remote_called)?;

    let remote_data = event_data(&remote_called).unwrap_or(JsonValue::Null);
    let remote_url = remote_data
        .get("remote")
        .and_then(|remote| remote.get("url"))
        .and_then(JsonValue::as_str)
        .unwrap_or_default();
    let expected_url = t.target().url().trim_end_matches('/');
    if remote_url.trim_end_matches('/') != expected_url {
        return Err(adam_evals::EvalAbort::failed(format!(
            "remote-sleeper subagent.called reports a different deployment url: expected {expected_url:?}, got {remote_url:?}"
        )));
    }

    let local_child = t.target().watch_turn(&local_child_session_id, None)?;
    let remote_child = t.target().watch_turn(&remote_child_session_id, None)?;
    tokio::try_join!(
        local_child.wait_for_event(
            "actions.requested",
            Some(crate::helpers::actions_requested_matcher("wait-for-cancellation")),
        ),
        remote_child.wait_for_event(
            "actions.requested",
            Some(crate::helpers::actions_requested_matcher("wait-for-cancellation")),
        ),
    )?;

    let cancelled = parent.cancel().await?;
    let cancelled_json = serde_json::to_value(&cancelled)?;
    t.require(
        cancelled_json["status"].clone(),
        expect::equals("accepted".into()),
    )
    .await?;

    let (parent_turn, local_turn, remote_turn) =
        tokio::join!(parent.result(), local_child.result(), remote_child.result());
    let parent_turn = parent_turn?;
    let local_turn = local_turn?;
    let remote_turn = remote_turn?;

    for turn in [&local_turn, &remote_turn] {
        turn.event(EventMatch::new("turn.cancelled").count(1));
        turn.event_order([
            EventMatch::new("turn.cancelled"),
            EventMatch::new("session.waiting"),
        ]);
        turn.not_event(EventMatch::new("turn.failed"));
        turn.not_event(EventMatch::new("session.failed"));
    }

    parent_turn.event(EventMatch::new("turn.cancelled").count(1));
    parent_turn.event_order([
        EventMatch::new("turn.cancelled"),
        EventMatch::new("session.waiting"),
    ]);
    parent_turn.not_event(EventMatch::new("subagent.completed"));
    parent_turn.not_event(EventMatch::new("turn.failed"));
    parent_turn.not_event(EventMatch::new("session.failed"));

    let follow_up = session
        .send_text("Reply with exactly CANCELLATION-RACE-FOLLOW-UP-OK.")
        .await?;
    follow_up.expect_ok()?;
    follow_up.not_event(EventMatch::new("turn.cancelled"));
    follow_up.not_event(EventMatch::new("subagent.called"));
    follow_up.message_includes("CANCELLATION-RACE-FOLLOW-UP-OK");

    t.event(EventMatch::new("turn.cancelled").count(3));
    t.event(EventMatch::new("subagent.called").count(2));
    Ok(())
}
