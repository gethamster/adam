use adam::serde_json::json;
use adam_evals::{
    ActionStatus, EvalAbort, EvalAssertions, EvalContext, EventMatch, InputRequestMatchOptions,
    ToolCallMatchOptions,
};

/// HITL flow: `once()` approval semantics — a denial does not grant, so the follow-up guarded
/// call re-parks. Parking is server-side, so every park/resume here is deterministic.
#[adam::eval(
    description: "HITL smoke: a denied once() call does not execute and re-gates the next call."
)]
async fn deny_then_regate(t: EvalContext) -> Result<(), EvalAbort> {
    let parked = t
        .send_text("Call the guarded-echo tool with note \"denied-call\".")
        .await?;
    let session = parked.session.clone();
    let request = session.require_input_request(InputRequestMatchOptions {
        tool_name: Some("guarded-echo".to_string()),
        ..Default::default()
    })?;

    let denied = session.respond_all("cancel").await?;
    denied.expect_ok()?;
    denied.event(
        EventMatch::new("action.result")
            .data(json!({
                "result": {
                    "toolName": "guarded-echo",
                    "output": {
                        "approval": { "requestId": request.request_id, "status": "denied" },
                        "code": "TOOL_EXECUTION_DENIED",
                        "tool": { "result": "not_run" },
                    },
                },
                "status": "rejected",
            }))
            .count(1),
    );
    // eve judges the model's paraphrase of the denial with `t.judge(...)`; this fixture's mock
    // model has no judge model behind it, so it deterministically acknowledges the denial
    // instead (see `agent/agent.rs`'s `mock_respond`), and this checks that text directly.
    denied.message_includes("denied");

    session
        .send_text("Call the guarded-echo tool once more with note \"retry-call\".")
        .await?;
    // Denial does not grant: the follow-up call must re-park.
    session.require_input_request(InputRequestMatchOptions {
        tool_name: Some("guarded-echo".to_string()),
        ..Default::default()
    })?;

    t.parked();
    t.called_tool(
        "guarded-echo",
        ToolCallMatchOptions::default()
            .status(ActionStatus::Rejected)
            .count(1),
    );
    t.called_tool(
        "guarded-echo",
        ToolCallMatchOptions::default()
            .status(ActionStatus::Pending)
            .count(1),
    );
    Ok(())
}
