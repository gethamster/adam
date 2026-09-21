use adam_client::types::SendTurnOptions;
use adam_evals::r#match::{EventMatch, InputRequestMatchOptions};
use adam_evals::{EvalAssertions, InputResponse, ToolCallMatchOptions, ValueMatcher};

/// `confirm_deploy` (`agent/tools/confirm_deploy.rs`, a `#[adam::workflow_tool(streaming)]` body)
/// reports progress, calls `ctx.ask` mid-stream, then settles the call once the human answers
/// (eve's `confirm-deploy.hitl.eval.ts`).
#[adam::eval(
    description: "A workflow tool reports progress around a human question, then settles the call in order."
)]
async fn confirm_deploy_hitl(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let parked = t.send_text("WORKFLOW-CONFIRM-START").await?;
    let session = parked.session.clone();
    session.require_input_request(InputRequestMatchOptions {
        display: Some(ValueMatcher::from("confirmation")),
        option_ids: Some(ValueMatcher::Array(vec![
            ValueMatcher::from("approve"),
            ValueMatcher::from("cancel"),
        ])),
        tool_name: Some("confirm_deploy".to_string()),
        ..Default::default()
    })?;
    parked.event(
        EventMatch::new("action.partial")
            .count(adam_evals::r#match::CountMatcher::predicate(|count| count >= 1))
            .data(ValueMatcher::object([(
                "result",
                ValueMatcher::object([
                    ("toolName", ValueMatcher::from("confirm_deploy")),
                    ("output", ValueMatcher::from("awaiting approval")),
                ]),
            )])),
    );
    parked.called_tool(
        "confirm_deploy",
        ToolCallMatchOptions::default()
            .status(adam_evals::types::ActionStatus::Pending)
            .count(1),
    );

    let request = session.require_input_request(InputRequestMatchOptions {
        tool_name: Some("confirm_deploy".to_string()),
        ..Default::default()
    })?;
    let mut approved = session
        .respond(
            vec![InputResponse {
                option_id: Some("approve".to_string()),
                request_id: request.request_id.clone(),
                text: None,
            }],
            SendTurnOptions::default(),
        )
        .await?;
    approved.expect_ok()?;
    // `confirm_deploy` settles off the run its `ctx.ask()` hook resumed, which lands on the
    // session as a further, separate delivery once the background worker drives that run
    // forward; poll a few more turns until its `action.result` shows up.
    for _ in 0..5 {
        let has_result = approved
            .events
            .iter()
            .any(|event| event.body.event_type() == "action.result");
        if has_result {
            break;
        }
        let index = session.client_state().stream_index;
        approved = session.watch_turn(Some(index))?.result().await?;
    }
    approved.event(
        EventMatch::new("action.result")
            .count(1)
            .data(ValueMatcher::object([(
                "result",
                ValueMatcher::object([
                    ("kind", ValueMatcher::from("tool-result")),
                    ("toolName", ValueMatcher::from("confirm_deploy")),
                    (
                        "output",
                        ValueMatcher::object([(
                            "approved",
                            ValueMatcher::from(adam_protocol::JsonValue::Bool(true)),
                        )]),
                    ),
                ]),
            )])),
    );
    approved.events_satisfy(
        "progress arrives before the final workflow result",
        |events| {
            let progress = events.iter().position(|event| {
                matches!(
                    &event.body,
                    adam_protocol::message::StreamEventBody::ActionPartial(data)
                        if data.result.output == adam_protocol::JsonValue::String("approval received".into())
                )
            });
            let result = events.iter().position(|event| {
                matches!(
                    &event.body,
                    adam_protocol::message::StreamEventBody::ActionResult(data)
                        if matches!(&data.result, adam_protocol::RuntimeActionResult::ToolResult(result) if result.tool_name == "confirm_deploy")
                )
            });
            matches!((progress, result), (Some(progress), Some(result)) if result > progress)
        },
    );
    approved.message_includes("WORKFLOW-CONFIRM-RESULT");
    t.no_failed_actions();
    Ok(())
}
