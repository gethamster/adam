use adam_evals::EvalAssertions;
use adam_evals::EventMatch;

const DELEGATE_MESSAGE: &str = "Use the workflow tool exactly once to delegate to policy-child \
with message \"POLICY-CHILD-MESSAGE\".";

/// A delegated child runs under the root's `session_usage` policy, not a share of the root's
/// budget (`docs/agent-config.md`, "Session usage limits"). Replaces eve's "declines the root
/// continuation after a generated child inherits zero input quota": adam retired per-child
/// numeric quotas, so nothing is inherited but the policy itself.
///
/// The root's delegating model call crosses its one-token window. `policy-child` authors no
/// policy, so it uses the root's, evaluated against its own (still empty) window: it runs and
/// replies. The root's next model call then meets its own policy and holds the turn on the
/// `session_limit_continuation` prompt; declining cancels that turn and leaves the session
/// waiting.
#[adam::eval(
    description: "A delegated child runs under the root's inherited usage policy; the root then holds on its own limit and declining cancels the turn.",
    timeout_ms: 120_000
)]
async fn delegated_child_runs_under_the_root_policy_and_the_root_holds_on_its_own_limit(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    let session = t.session(Default::default()).await?;
    let held = session.start(DELEGATE_MESSAGE, Default::default()).await?;
    let request = crate::helpers::held_limit_prompt(&held).await?;
    let expected_prefix = format!("{}:", held.session_id());
    if !request.request_id.starts_with(&expected_prefix) {
        return Err(adam_evals::EvalAbort::failed(format!(
            "the held prompt {:?} belongs to the root session {expected_prefix:?}, not the child",
            request.request_id
        )));
    }

    // The child ran its own model call to completion before the root's limit applied.
    let held_events = held.events();
    let completed_child = held_events.iter().any(|event| {
        event.event_type() == "subagent.completed"
            && adam_evals::r#match::event_data(event).is_some_and(|data| {
                data["subagentName"] == "policy-child"
                    && data["output"]
                        .as_str()
                        .is_some_and(|output| output.contains("POLICY-CHILD-RAN"))
            })
    });
    if !completed_child {
        return Err(adam_evals::EvalAbort::failed(
            "policy-child completed with its own reply before the root held",
        ));
    }
    for unexpected in [
        "turn.completed",
        "session.waiting",
        "step.failed",
        "session.failed",
    ] {
        if held_events
            .iter()
            .any(|event| event.event_type() == unexpected)
        {
            return Err(adam_evals::EvalAbort::failed(format!(
                "the held root turn emitted {unexpected} before its prompt was answered"
            )));
        }
    }

    let declined = session
        .respond(
            crate::helpers::limit_answer(&request, "stop"),
            Default::default(),
        )
        .await?;
    declined.expect_ok()?;
    if declined.status != adam_evals::EvalOutcome::Waiting {
        return Err(adam_evals::EvalAbort::failed(
            "declining leaves the session waiting, not ended",
        ));
    }
    declined.event(EventMatch::new("turn.cancelled").count(1));
    declined.not_event(EventMatch::new("subagent.called"));
    declined.not_event(EventMatch::new("turn.failed"));
    declined.not_event(EventMatch::new("session.failed"));
    session.event(
        EventMatch::new("subagent.called")
            .count(1)
            .data(serde_json::json!({ "name": "policy-child" })),
    );

    Ok(())
}
