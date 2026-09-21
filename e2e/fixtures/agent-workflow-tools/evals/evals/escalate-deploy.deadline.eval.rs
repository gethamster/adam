use adam_client::types::SendTurnOptions;
use adam_evals::r#match::InputRequestMatchOptions;
use adam_evals::{EvalAssertions, InputResponse, ToolCallMatchOptions, ValueMatcher};

/// `ctx.ask` inside a `#[adam::workflow_tool]` body (`agent/tools/escalate_deploy.rs`) races the
/// question against a deadline; the human answers first, so the race resolves to their choice and
/// the call settles with it (eve's `escalate-deploy.deadline.eval.ts`).
#[adam::eval(
    description: "A workflow tool races ask against a deadline; the answer wins and settles the call."
)]
async fn escalate_deploy_deadline(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let parked = t.send_text("WORKFLOW-ESCALATE-START").await?;
    let session = parked.session.clone();
    session.require_input_request(InputRequestMatchOptions {
        display: Some(ValueMatcher::from("confirmation")),
        option_ids: Some(ValueMatcher::Array(vec![
            ValueMatcher::from("approve"),
            ValueMatcher::from("cancel"),
        ])),
        tool_name: Some("escalate_deploy".to_string()),
        ..Default::default()
    })?;
    parked.called_tool(
        "escalate_deploy",
        ToolCallMatchOptions::default()
            .status(adam_evals::types::ActionStatus::Pending)
            .count(1),
    );

    let request = session.require_input_request(InputRequestMatchOptions {
        tool_name: Some("escalate_deploy".to_string()),
        ..Default::default()
    })?;
    let mut answered = session
        .respond(
            vec![InputResponse {
                option_id: Some("approve".to_string()),
                request_id: request.request_id.clone(),
                text: None,
            }],
            SendTurnOptions::default(),
        )
        .await?;
    answered.expect_ok()?;
    // The `escalate_deploy` run settles off the run its `ctx.ask()` hook resumed, which lands on
    // the session as a further, separate delivery once the background worker drives that run
    // forward; poll a few more turns until its outcome shows up.
    for _ in 0..5 {
        let has_result = answered
            .events
            .iter()
            .any(|event| event.body.event_type() == "action.result");
        if has_result {
            break;
        }
        let index = session.client_state().stream_index;
        answered = session.watch_turn(Some(index))?.result().await?;
    }
    answered.called_tool(
        "escalate_deploy",
        ToolCallMatchOptions::default().output(ValueMatcher::object([(
            "decided",
            ValueMatcher::from("approved"),
        )])),
    );
    answered.message_includes("WORKFLOW-ESCALATE-RESULT");
    t.no_failed_actions();
    Ok(())
}
