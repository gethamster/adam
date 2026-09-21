use adam::serde_json::json;
use adam_evals::{EvalAbort, EvalAssertions, EvalContext, EventMatch, InputRequestMatchOptions};

const GUARDED_ECHO_TOKEN: &str = "guarded-echo-ok-T4Q9";

/// HITL flow: `once()` approval semantics — a grant persists for the session, so a second
/// guarded call does not re-park. Parking is server-side, so every park/resume here is
/// deterministic.
#[adam::eval(description: "HITL smoke: an approved once() grant persists for the session.")]
async fn approve_then_no_regate(t: EvalContext) -> Result<(), EvalAbort> {
    let parked = t
        .send_text("Call the guarded-echo tool with note \"first-call\".")
        .await?;
    let session = parked.session.clone();
    session.require_input_request(InputRequestMatchOptions {
        tool_name: Some("guarded-echo".to_string()),
        ..Default::default()
    })?;
    parked.called_tool(
        "guarded-echo",
        adam_evals::ToolCallMatchOptions::default()
            .status(adam_evals::ActionStatus::Pending)
            .count(1),
    );

    let approved = session.respond_all("approve").await?;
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

    // A successful turn in an open session ends "waiting"; a re-park would surface as pending
    // input requests.
    let second = session
        .send_text("Call the guarded-echo tool again with note \"second-call\".")
        .await?;
    second.succeeded();

    t.succeeded();
    t.called_tool(
        "guarded-echo",
        adam_evals::ToolCallMatchOptions::default()
            .output(json!({ "token": GUARDED_ECHO_TOKEN }))
            .count(2),
    );
    Ok(())
}
