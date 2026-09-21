use adam::serde_json::json;
use adam_evals::{
    ActionStatus, EvalAbort, EvalAssertions, EvalContext, EventMatch, InputRequestMatchOptions,
    ToolCallMatchOptions, ValueMatcher,
};

const DYNAMIC_GUARDED_ECHO_TOKEN: &str = "dynamic-guarded-echo-ok-L8R6";
const TOOL_NAME: &str = "dynamic_guarded_echo";

/// HITL flow: a session-scoped dynamic tool's approval gate survives durable replay. If replay
/// drops `approval`, the tool executes immediately and this eval fails before approval.
#[adam::eval(description: "HITL smoke: replayed dynamic tools preserve approval.")]
async fn dynamic_guarded_replay(t: EvalContext) -> Result<(), EvalAbort> {
    let parked = t
        .send_text(&format!("Call the `{TOOL_NAME}` tool with note \"before-approval\"."))
        .await?;
    let session = parked.session.clone();
    session.require_input_request(InputRequestMatchOptions {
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

    t.succeeded();
    t.called_tool(
        TOOL_NAME,
        ToolCallMatchOptions::default()
            .output(json!({ "token": DYNAMIC_GUARDED_ECHO_TOKEN }))
            .count(1),
    );
    Ok(())
}
