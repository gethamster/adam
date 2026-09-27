use adam_evals::EvalAssertions;
use adam_evals::{EventMatch, InputRequestMatchOptions};

const CHILD_QUOTA_MESSAGE: &str = "Use the workflow tool exactly once to delegate to quota-child \
with message \"QUOTA-CHILD-NEVER-RUNS\".";

/// eve's `turn-cancellation.scenario.test.ts`, "declines the root continuation after a generated
/// child inherits zero input quota".
///
/// The root's own 1-token session budget is already exhausted by the single model call that
/// delegates, so the generated `quota-child` inherits a zero-window quota and fails before its own
/// first model call (`crates/adam-harness/src/session_limit_enforcement.rs::
/// enforce_session_usage_limit`, "A zero limit is an exhausted quota inherited by a delegated
/// task: fail the child and let its parent reach the resumable limit gate"). That failure surfaces
/// on the root's own next model-call attempt as the same `session_limit_continuation` prompt
/// `session-token-limit-continuation.eval.rs` exercises directly for a non-delegated session, and
/// declining it cancels the root's turn.
#[adam::eval(
    description: "A delegated child's zero-window inherited session quota parks the root on the session-limit prompt; declining cancels the turn."
)]
async fn declines_the_root_continuation_after_a_generated_child_inherits_zero_input_quota(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    let first = t.send_text(CHILD_QUOTA_MESSAGE).await?;
    let session = first.session.clone();
    first.expect_ok()?;
    first.event(
        EventMatch::new("subagent.called")
            .count(1)
            .data(serde_json::json!({ "name": "quota-child" })),
    );

    let request = session.require_input_request(InputRequestMatchOptions {
        display: Some("confirmation".into()),
        option_ids: Some(serde_json::json!(["continue", "stop"]).into()),
        tool_name: Some("session_limit_continuation".to_string()),
        ..Default::default()
    })?;
    let expected_prefix = format!("{}:limit:", first.session_id);
    if !request.request_id.starts_with(&expected_prefix) {
        return Err(adam_evals::EvalAbort::failed(format!(
            "session-limit continuation request id {:?} does not start with {expected_prefix:?}",
            request.request_id
        )));
    }

    let declined = session
        .respond(
            vec![adam_protocol::InputResponse {
                option_id: Some("stop".to_string()),
                request_id: request.request_id.clone(),
                text: None,
            }],
            adam_client::types::SendTurnOptions::default(),
        )
        .await?;
    declined.expect_ok()?;
    if declined.status != adam_evals::EvalOutcome::Waiting {
        return Err(adam_evals::EvalAbort::failed(
            "declining leaves the session parked, not ended",
        ));
    }
    declined.not_event(EventMatch::new("step.failed"));
    declined.not_event(EventMatch::new("turn.failed"));
    declined.not_event(EventMatch::new("session.failed"));
    declined.not_event(EventMatch::new("subagent.called"));
    declined.event(EventMatch::new("turn.cancelled"));

    Ok(())
}
