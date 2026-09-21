use adam_evals::EvalAssertions;

/// Proves an every-minute polling schedule can leave its target channel silent.
///
/// The scripted reply for the "nothing to report" branch is adam's framework-level
/// conditional-delivery sentinel (`"<eve-empty-delivery/>"`,
/// `crates/adam-tasks/src/empty_delivery.rs::EMPTY_DELIVERY_SENTINEL`) — the exact text a model is
/// taught to emit when it should end a turn without a user-visible message. The harness turns that
/// sentinel into a `message.completed` event whose `message` is `null`, which is what this eval
/// asserts against (see `crates/adam-harness/src/emission.rs`, the `has_empty_delivery_sentinel`
/// branch).
#[adam::eval(description: "Conditional channel delivery: an empty scheduled alert check sends no message.")]
async fn quiet_delivery(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    if !t.target().capabilities().dev_routes {
        return Err(t.skip("Target has no dev routes; schedule dispatch is dev-only."));
    }

    let dispatch = t.target().dispatch_schedule("quiet-alerts").await?;
    if dispatch.schedule_id != "quiet-alerts" {
        return Err(adam_evals::EvalAbort::failed(format!(
            "expected scheduleId \"quiet-alerts\", got {:?}",
            dispatch.schedule_id
        )));
    }
    let Some(session_id) = dispatch.session_ids.first().cloned() else {
        return Err(adam_evals::EvalAbort::failed(
            "schedule dispatch started no session",
        ));
    };

    let session = t.target().attach_session(&session_id, None).await?;
    session.succeeded();
    session.called_tool("check-alerts", Default::default());
    session.event(adam_evals::EventMatch::new("session.waiting"));
    session.events_satisfy(
        "exactly one silent message.completed, and no message.completed leaks content",
        |events| {
            let completions: Vec<_> = events
                .iter()
                .filter_map(|event| match &event.body {
                    adam_protocol::StreamEventBody::MessageCompleted(data) => Some(data),
                    _ => None,
                })
                .collect();
            let silent = completions
                .iter()
                .filter(|data| {
                    data.finish_reason != adam_protocol::AssistantStepFinishReason::ToolCalls
                        && data.message.is_none()
                })
                .count();
            let leaked = completions.iter().any(|data| {
                data.finish_reason != adam_protocol::AssistantStepFinishReason::ToolCalls
                    && data.message.is_some()
            });
            silent == 1 && !leaked
        },
    );

    t.succeeded();
    Ok(())
}
