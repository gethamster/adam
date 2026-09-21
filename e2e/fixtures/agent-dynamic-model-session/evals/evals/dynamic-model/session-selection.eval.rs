use adam_evals::EvalAssertions;
use adam_protocol::message::StreamEventBody;

/// `{provider}/{model_id}` the mock registry resolves to for this fixture's dynamic model
/// selection (see `agent/agent.rs`).
const SELECTED_MODEL: &str = "eve-mock/agent-dynamic-model-session";

fn selected_step_started(events: &[adam_protocol::message::StreamEvent]) -> bool {
    events.iter().any(|event| {
        matches!(&event.body, StreamEventBody::StepStarted(data) if data.model_id == SELECTED_MODEL)
    })
}

/// A session-scoped dynamic model resolves once and remains selected across turns.
#[adam::eval(
    description: "A session-scoped dynamic model resolves once and remains selected across turns."
)]
async fn session_selection(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let first = t
        .send_text("Reply with exactly the text \"session model turn one\" and nothing else.")
        .await?;
    let session = first.session.clone();
    first.expect_ok()?;
    first.message_includes("session model turn one");
    if !selected_step_started(&first.events) {
        return Err(adam_evals::EvalAbort::failed(
            "the session resolver selects the configured model",
        ));
    }

    let second = session
        .send_text("Reply with exactly the text \"session model turn two\" and nothing else.")
        .await?;
    second.expect_ok()?;
    second.message_includes("session model turn two");
    let restarted_session = second
        .events
        .iter()
        .any(|event| event.event_type() == "session.started");
    if !selected_step_started(&second.events) || restarted_session {
        return Err(adam_evals::EvalAbort::failed(
            "the second turn reuses the session selection",
        ));
    }

    t.succeeded();
    t.used_no_tools();
    Ok(())
}
