use adam::serde_json::json;
use adam_client::types::SendTurnOptions;
use adam_evals::{
    ActionStatus, EvalAbort, EvalAssertions, EvalContext, EventMatch, InputRequestMatchOptions,
    InputResponse, ToolCallMatchOptions, ValueMatcher,
};

const GUARDED_ECHO_TOKEN: &str = "guarded-echo-ok-T4Q9";

/// HITL flow: unrelated text sent while an approval is pending must not deny the approval and
/// must not wait behind it. The message runs as an ordinary turn, the approval stays answerable,
/// and a later structured approval still runs the original tool call exactly once.
#[adam::eval(description: "HITL smoke: unrelated message during approval runs immediately.")]
async fn unrelated_message_runs(t: EvalContext) -> Result<(), EvalAbort> {
    let parked = t
        .send_text("Call the guarded-echo tool with note \"open-approval\".")
        .await?;
    let session = parked.session.clone();
    parked.called_tool(
        "guarded-echo",
        ToolCallMatchOptions::default()
            .status(ActionStatus::Pending)
            .count(1),
    );
    let request = session.require_input_request(InputRequestMatchOptions {
        display: Some(ValueMatcher::from(json!("confirmation"))),
        tool_name: Some("guarded-echo".to_string()),
        ..Default::default()
    })?;

    // The message runs now; the approval is untouched.
    let message = session
        .send_text("Leave the pending approval alone. Do not call any tools. Reply with exactly OPEN-APPROVAL-MSG-OK.")
        .await?;
    message.expect_ok()?;
    message.event(EventMatch::new("message.received").count(1));
    message.event(EventMatch::new("message.completed").count(1));
    message.message_includes("OPEN-APPROVAL-MSG-OK");
    // The parked call must not execute — and the intervening turn must not run any tool of its
    // own either.
    message.not_event(EventMatch::new("action.result").data(json!({
        "result": { "toolName": "guarded-echo" },
    })));
    message.used_no_tools();
    message.event(EventMatch::new("session.waiting").count(1));

    // The approval still resolves afterwards and runs the tool once.
    let approved = session
        .respond(
            vec![InputResponse {
                option_id: Some("approve".to_string()),
                request_id: request.request_id,
                text: None,
            }],
            SendTurnOptions::default(),
        )
        .await?;
    approved.expect_ok()?;
    approved.event(
        EventMatch::new("action.result")
            .data(json!({
                "result": {
                    "kind": "tool-result",
                    "toolName": "guarded-echo",
                    "output": { "token": GUARDED_ECHO_TOKEN },
                },
                "status": "completed",
            }))
            .count(1),
    );
    approved.event(EventMatch::new("session.waiting").count(1));

    t.succeeded();
    t.called_tool(
        "guarded-echo",
        ToolCallMatchOptions::default()
            .status(ActionStatus::Completed)
            .count(1),
    );
    Ok(())
}
