use adam::serde_json::json;
use adam_client::types::SendTurnOptions;
use adam_evals::{
    ActionStatus, EvalAbort, EvalAssertions, EvalContext, EventMatch, InputRequestMatchOptions,
    InputResponse, ToolCallMatchOptions, ValueMatcher,
};

const MARKER: &str = "authorized-response-e2e-Q7M4";
const TOOL_NAME: &str = "authorized-gate";

/// Authenticated response policy emits candidate and settlement before execution.
#[adam::eval(
    description: "Authenticated response policy emits candidate and settlement before execution."
)]
async fn authorized_response(t: EvalContext) -> Result<(), EvalAbort> {
    let parked = t
        .send_text(&format!("Call the `{TOOL_NAME}` tool with marker \"{MARKER}\"."))
        .await?;
    let session = parked.session.clone();
    let approval = session.require_input_request(InputRequestMatchOptions {
        display: Some(ValueMatcher::from(json!("confirmation"))),
        tool_name: Some(TOOL_NAME.to_string()),
        ..Default::default()
    })?;
    parked.called_tool(
        TOOL_NAME,
        ToolCallMatchOptions::default()
            .status(ActionStatus::Pending)
            .count(1),
    );

    let approved = session
        .respond(
            vec![InputResponse {
                option_id: Some("approve".to_string()),
                request_id: approval.request_id.clone(),
                text: None,
            }],
            SendTurnOptions::default(),
        )
        .await?;

    approved.expect_ok()?;
    approved.event(
        EventMatch::new("approval.candidate")
            .data(json!({ "outcome": "pending", "requestId": approval.request_id }))
            .count(1),
    );
    approved.event(
        EventMatch::new("approval.settled")
            .data(json!({ "outcome": "approved", "requestId": approval.request_id }))
            .count(1),
    );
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
