use adam_evals::EvalAssertions;
use adam_evals::EventMatch;

/// Session TTL lets an active turn settle, then the same channel thread starts a new session.
#[adam::eval(
    description: "Session TTL lets an active turn settle, then the same channel thread starts a new session."
)]
async fn session_timeout_channel_rollover(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    let target = t.target().clone();
    let thread_id = crate::helpers::new_id();

    let (_, initial) = crate::helpers::post_json(
        &target,
        &format!("/threads/{thread_id}/messages"),
        serde_json::json!({ "message": "SLOW-TURN" }),
    )
    .await?;
    let expired_session_id = initial["sessionId"]
        .as_str()
        .ok_or_else(|| adam_evals::EvalAbort::failed("the channel starts the initial session"))?
        .to_string();

    let active_turn = target
        .watch_turn(&expired_session_id, None)?
        .result()
        .await?;
    active_turn.expect_ok()?;
    active_turn.not_event(EventMatch::new("turn.failed"));
    if active_turn.message.as_deref() != Some("timeout-ack:SLOW-TURN") {
        return Err(adam_evals::EvalAbort::failed(format!(
            "expected \"timeout-ack:SLOW-TURN\", got {:?}",
            active_turn.message
        )));
    }

    let terminal = target
        .watch_turn(
            &expired_session_id,
            Some(active_turn.events.len() as i64),
        )?
        .result()
        .await?;
    if terminal.status != adam_evals::EvalOutcome::Completed {
        return Err(adam_evals::EvalAbort::failed(format!(
            "expected the session to complete, got {:?}",
            terminal.status
        )));
    }
    terminal.event(EventMatch::new("session.completed"));
    terminal.not_event(EventMatch::new("turn.failed"));
    terminal.not_event(EventMatch::new("session.failed"));

    let mut owner: Option<String> = Some(expired_session_id.clone());
    for _ in 0..50 {
        if owner.is_none() {
            break;
        }
        let (_, response) = crate::helpers::post_json(
            &target,
            &format!("/threads/{thread_id}/owner"),
            serde_json::json!({}),
        )
        .await?;
        owner = response["sessionId"].as_str().map(str::to_string);
        if owner.is_some() {
            t.sleep(Some(100)).await?;
        }
    }
    if owner.is_some() {
        return Err(adam_evals::EvalAbort::failed(
            "the expired channel thread never released its session",
        ));
    }

    let (_, replacement) = crate::helpers::post_json(
        &target,
        &format!("/threads/{thread_id}/messages"),
        serde_json::json!({ "message": "REPLACEMENT-TURN" }),
    )
    .await?;
    let replacement_session_id = replacement["sessionId"]
        .as_str()
        .filter(|id| *id != expired_session_id)
        .ok_or_else(|| {
            adam_evals::EvalAbort::failed("the expired channel thread starts a fresh session")
        })?
        .to_string();

    let replacement_turn = target
        .watch_turn(&replacement_session_id, None)?
        .result()
        .await?;
    replacement_turn.expect_ok()?;
    replacement_turn.not_event(EventMatch::new("turn.failed"));
    replacement_turn.not_event(EventMatch::new("session.failed"));
    if replacement_turn.message.as_deref() != Some("timeout-ack:REPLACEMENT-TURN") {
        return Err(adam_evals::EvalAbort::failed(format!(
            "expected \"timeout-ack:REPLACEMENT-TURN\", got {:?}",
            replacement_turn.message
        )));
    }

    Ok(())
}
