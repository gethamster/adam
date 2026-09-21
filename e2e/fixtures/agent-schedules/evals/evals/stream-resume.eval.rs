use adam_evals::EvalAssertions;

/// Proof that `GET /eve/v1/session/:id/stream?startIndex=N` replays missed events from durable
/// storage when a reader reconnects mid-conversation: drives a multi-step turn to completion,
/// reattaches at a non-zero `startIndex`, and asserts the replayed tail matches the full event log
/// sliced at that index. Both reads go through the eval target's authenticated client, so the eval
/// works against local and deployed targets alike.
#[adam::eval(description: "Session stream resume: ?startIndex replays missed events after a reconnect.")]
async fn stream_resume(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    // Drive a multi-step turn so the event log is long enough to split.
    let turn = t
        .send_text(
            "Follow these steps exactly:\n\
             1. Call the `lookup-step-a` tool with topic 'demo'.\n\
             2. Take the `step_key` it returns and call the `lookup-step-b` tool with that exact step_key.\n\
             3. Reply with the final `value` from `lookup-step-b` verbatim, with no extra commentary.",
        )
        .await?;

    let session_id = turn.session_id.clone();

    let full_log = turn.events.clone();
    // Split at the first actions.requested so the replay tail spans tool execution and the final
    // assistant message.
    let cutoff = full_log
        .iter()
        .position(|event| event.event_type() == "actions.requested");
    let Some(cutoff) = cutoff else {
        return Err(adam_evals::EvalAbort::failed(
            "actions.requested never appeared in the turn's event log",
        ));
    };
    if cutoff == 0 {
        return Err(adam_evals::EvalAbort::failed(
            "actions.requested appears at index 0; expected it after index 0",
        ));
    }
    t.log(format!(
        "full turn produced {} events; replaying from index {cutoff}",
        full_log.len()
    ));

    // Reconnect at startIndex=cutoff through the authenticated client and assert the replayed
    // tail matches the full log from that index on.
    let resumed = t
        .target()
        .attach_session(&session_id, Some(cutoff as i64))
        .await?;
    let replayed = resumed.events();
    let expected: Vec<&'static str> = full_log[cutoff..]
        .iter()
        .map(|event| event.event_type())
        .collect();
    let observed: Vec<&'static str> = replayed.iter().map(|event| event.event_type()).collect();

    if observed != expected {
        return Err(adam_evals::EvalAbort::failed(format!(
            "replayed event types {observed:?} did not match the expected tail {expected:?}"
        )));
    }
    t.log(format!(
        "replayed {} events from index {cutoff}; matches the durable log",
        replayed.len()
    ));
    t.succeeded();
    Ok(())
}
