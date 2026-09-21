use adam::serde_json::json;
use adam_client::types::SendTurnOptions;
use adam_evals::{
    ActionStatus, EvalAbort, EvalAssertions, EvalContext, EventMatch, InputRequestMatchOptions,
    InputResponse, ToolCallMatchOptions, ValueMatcher,
};

const MARKER: &str = "authored-always-approve-resume-N4K7";
const TOOL_NAME: &str = "gate";

/// Regression reproduction for <https://github.com/vercel/eve/issues/533>.
#[adam::eval(
    description: "HITL repro (#533): a separate approval response executes an authored always-gated tool."
)]
async fn authored_always_approve_resume(t: EvalContext) -> Result<(), EvalAbort> {
    let parked = t
        .send_text(&format!("Call the `{TOOL_NAME}` tool with marker \"{MARKER}\"."))
        .await?;
    let session = parked.session.clone();
    parked.called_tool(
        TOOL_NAME,
        ToolCallMatchOptions::default()
            .status(ActionStatus::Pending)
            .count(1),
    );
    let approval = session.require_input_request(InputRequestMatchOptions {
        display: Some(ValueMatcher::from(json!("confirmation"))),
        tool_name: Some(TOOL_NAME.to_string()),
        ..Default::default()
    })?;

    // This sends only the input response in a separate turn. No user message or channel context
    // follows the tool approval response in the model input.
    let approved = session
        .respond(
            vec![InputResponse {
                option_id: Some("approve".to_string()),
                request_id: approval.request_id,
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
                    "toolName": TOOL_NAME,
                    "output": { "executed": true, "marker": MARKER },
                },
                "status": "completed",
            }))
            .count(1),
    );
    t.succeeded();
    Ok(())
}
