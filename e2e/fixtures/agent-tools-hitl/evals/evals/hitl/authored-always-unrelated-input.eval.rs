use adam::serde_json::json;
use adam_client::types::SendTurnOptions;
use adam_evals::{
    ActionStatus, EvalAbort, EvalAssertions, EvalContext, EventMatch, InputRequestMatchOptions,
    InputResponse, ToolCallMatchOptions, ValueMatcher,
};

const MARKER: &str = "authored-always-unrelated-input-P7M2";
const TOOL_NAME: &str = "gate";

/// Regression reproduction for <https://github.com/vercel/eve/issues/533>.
#[adam::eval(
    description: "HITL repro (#533): unrelated input does not replay an unresolved authored tool call."
)]
async fn authored_always_unrelated_input(t: EvalContext) -> Result<(), EvalAbort> {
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

    let unrelated = session
        .send_text("Note this unrelated marker and do not call any tools: ORBITAL-PINE-6C3R.")
        .await?;

    // The unrelated message runs as an ordinary turn; the point of #533 is that it must not
    // replay or resolve the unresolved authored tool call.
    unrelated.expect_ok()?;
    unrelated.not_event(EventMatch::new("action.result").data(json!({
        "result": { "toolName": TOOL_NAME },
    })));
    unrelated.event(EventMatch::new("session.waiting").count(1));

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
