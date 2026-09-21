use adam::serde_json::json;
use adam_client::types::SendTurnOptions;
use adam_evals::{
    ActionStatus, EvalAbort, EvalAssertions, EvalContext, EventMatch, InputRequestMatchOptions,
    InputResponse, ToolCallMatchOptions, ValueMatcher,
};

const MARKER: &str = "authorized-response-retry-e2e-N4J8";
const TOOL_NAME: &str = "responder-gate";

/// A rejected responder leaves the approval open for an authorized retry.
#[adam::eval(description: "A rejected responder leaves the approval open for an authorized retry.")]
async fn text_approve(t: EvalContext) -> Result<(), EvalAbort> {
    let parked = t
        .send_text(&format!("Call the `{TOOL_NAME}` tool with marker \"{MARKER}\"."))
        .await?;
    let conversation = parked.session.clone();
    let approval = conversation.require_input_request(InputRequestMatchOptions {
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

    let rejected_turn = conversation
        .start_respond(
            vec![InputResponse {
                option_id: Some("approve".to_string()),
                request_id: approval.request_id.clone(),
                text: None,
            }],
            SendTurnOptions {
                headers: Some(vec![(
                    "x-eve-fixture-user".to_string(),
                    "unauthorized-responder".to_string(),
                )]),
                ..Default::default()
            },
        )
        .await?;
    rejected_turn
        .wait_for_event(
            "approval.candidate",
            Some(ValueMatcher::from(json!({
                "outcome": "rejected",
                "requestId": approval.request_id,
            }))),
        )
        .await?;

    let approved = rejected_turn
        .session()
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
