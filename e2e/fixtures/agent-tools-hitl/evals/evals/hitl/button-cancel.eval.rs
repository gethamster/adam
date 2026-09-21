use adam::serde_json::json;
use adam_client::types::SendTurnOptions;
use adam_evals::{
    ActionStatus, EvalAbort, EvalAssertions, EvalContext, InputRequestMatchOptions, InputResponse,
    ToolCallMatchOptions, ValueMatcher,
};

/// HITL smoke: approvals use structured controls, not text replies.
#[adam::eval(description: "HITL smoke: approvals use structured controls, not text replies.")]
async fn button_cancel(t: EvalContext) -> Result<(), EvalAbort> {
    let parked = t
        .send_text("Call the guarded-echo tool with note \"text-approve\".")
        .await?;
    let session = parked.session.clone();
    parked.called_tool(
        "guarded-echo",
        ToolCallMatchOptions::default()
            .status(ActionStatus::Pending)
            .count(1),
    );
    let approval = session.require_input_request(InputRequestMatchOptions {
        display: Some(ValueMatcher::from(json!("confirmation"))),
        tool_name: Some("guarded-echo".to_string()),
        ..Default::default()
    })?;
    let cancelled = session
        .respond(
            vec![InputResponse {
                option_id: Some("cancel".to_string()),
                request_id: approval.request_id,
                text: None,
            }],
            SendTurnOptions::default(),
        )
        .await?;
    cancelled.expect_ok()?;
    t.succeeded();
    Ok(())
}
