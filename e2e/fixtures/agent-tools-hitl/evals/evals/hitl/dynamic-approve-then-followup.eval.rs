use adam::serde_json::json;
use adam_evals::{
    ActionStatus, EvalAbort, EvalAssertions, EvalContext, EventMatch, InputRequestMatchOptions,
    ToolCallMatchOptions, ValueMatcher,
};

const DYNAMIC_GUARDED_ECHO_TOKEN: &str = "dynamic-guarded-echo-ok-L8R6";
const TOOL_NAME: &str = "dynamic_guarded_echo";

/// Regression coverage for <https://github.com/vercel/eve/issues/533>.
///
/// An always-gated dynamic tool parks, the user approves, the tool executes, and then the
/// session must keep working.
#[adam::eval(
    description: "HITL regression (#533): a resolved approval park replays on the next turn."
)]
async fn dynamic_approve_then_followup(t: EvalContext) -> Result<(), EvalAbort> {
    let parked = t
        .send_text(&format!("Call the `{TOOL_NAME}` tool with note \"replay-probe\"."))
        .await?;
    let session = parked.session.clone();
    parked.called_tool(
        TOOL_NAME,
        ToolCallMatchOptions::default()
            .status(ActionStatus::Pending)
            .count(1),
    );
    session.require_input_request(InputRequestMatchOptions {
        display: Some(ValueMatcher::from(json!("confirmation"))),
        tool_name: Some(TOOL_NAME.to_string()),
        ..Default::default()
    })?;

    let approved = session.respond_all("approve").await?;
    approved.expect_ok()?;
    approved.event(
        EventMatch::new("action.result")
            .data(json!({
                "result": {
                    "kind": "tool-result",
                    "toolName": TOOL_NAME,
                    "output": { "token": DYNAMIC_GUARDED_ECHO_TOKEN },
                },
                "status": "completed",
            }))
            .count(1),
    );

    let followup = session
        .send_text("Reply with exactly DYNAMIC-REPLAY-OK.")
        .await?;
    followup.expect_ok()?;
    followup.message_includes("DYNAMIC-REPLAY-OK");

    t.succeeded();
    Ok(())
}
