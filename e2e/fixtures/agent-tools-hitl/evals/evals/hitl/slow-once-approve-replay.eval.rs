use adam::serde_json::json;
use adam_client::types::SendTurnOptions;
use adam_evals::{
    ActionStatus, EvalAbort, EvalAssertions, EvalContext, InputRequestMatchOptions, InputResponse,
    ToolCallMatchOptions, ValueMatcher,
};

const GUARDED_SLOW_ECHO_TOKEN: &str = "guarded-slow-echo-ok-V7K2";
const TOOL_NAME: &str = "guarded-slow-echo";

/// Regression coverage for <https://github.com/vercel/eve/issues/460>.
///
/// A `once()`-gated tool with a slow async `execute` is called twice in one user turn. The
/// first call is human-approved, and the second auto-approves via the session's `once()` grant.
#[adam::eval(description: "HITL regression (#460): approved slow tool result survives replay.")]
async fn slow_once_approve_replay(t: EvalContext) -> Result<(), EvalAbort> {
    let parked = t
        .send_text(&format!(
            "Call the {TOOL_NAME} tool with note \"alpha\". After its result arrives, call it \
             again with note \"beta\". Use strictly one call at a time, never in parallel. When \
             both results are in, reply with exactly SLOW-DONE."
        ))
        .await?;
    let session = parked.session.clone();
    parked.called_tool(
        TOOL_NAME,
        ToolCallMatchOptions::default()
            .status(ActionStatus::Pending)
            .count(1),
    );
    let request = session.require_input_request(InputRequestMatchOptions {
        display: Some(ValueMatcher::from(json!("confirmation"))),
        tool_name: Some(TOOL_NAME.to_string()),
        ..Default::default()
    })?;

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

    t.called_tool(
        TOOL_NAME,
        ToolCallMatchOptions::default()
            .output(json!({ "token": GUARDED_SLOW_ECHO_TOKEN }))
            .status(ActionStatus::Completed)
            .count(2),
    );

    let followup = session
        .send_text("Reply with exactly SLOW-REPLAY-OK.")
        .await?;
    followup.expect_ok()?;
    followup.message_includes("SLOW-REPLAY-OK");

    t.succeeded();
    Ok(())
}
