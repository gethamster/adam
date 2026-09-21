use adam_evals::EvalAssertions;

// Token returned by agent/tools/record-heartbeat.rs; mirrored here because the agent tree
// compiles independently of the eval tree.
const HEARTBEAT_TOKEN: &str = "schedule-heartbeat-ok-P2N";

/// Exercises the schedule dispatch path end-to-end: fire the `heartbeat` markdown schedule
/// through the dev dispatch route, then attach to the session it started and prove the cron
/// handler ran the agent — the agent called `record-heartbeat`, the result carried the token, and
/// nothing failed.
///
/// The dispatch route is dev-only, so this is a no-op on deployed targets where `devRoutes` is
/// false.
#[adam::eval(description: "Schedule dispatch: firing a markdown schedule runs the agent and its tool.")]
async fn schedule_dispatch(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    if !t.target().capabilities().dev_routes {
        return Err(t.skip("Target has no dev routes; schedule dispatch is dev-only."));
    }

    let dispatch = t.target().dispatch_schedule("heartbeat").await?;
    if dispatch.schedule_id != "heartbeat" {
        return Err(adam_evals::EvalAbort::failed(format!(
            "expected scheduleId \"heartbeat\", got {:?}",
            dispatch.schedule_id
        )));
    }
    let Some(session_id) = dispatch.session_ids.first().cloned() else {
        return Err(adam_evals::EvalAbort::failed(
            "schedule dispatch started no session",
        ));
    };
    t.log(format!("heartbeat dispatched session {session_id}"));

    // Replay the dispatched session's stream from durable storage and drive it to a turn
    // boundary.
    let session = t.target().attach_session(&session_id, None).await?;

    session.succeeded();
    session.called_tool(
        "record-heartbeat",
        adam_evals::ToolCallMatchOptions {
            output: Some(adam_evals::ValueMatcher::Regex(
                regex::Regex::new(HEARTBEAT_TOKEN).expect("valid regex"),
            )),
            ..Default::default()
        },
    );

    t.succeeded();
    Ok(())
}
