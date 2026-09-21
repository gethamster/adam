use adam::serde_json::json;
use adam_client::types::SendTurnOptions;
use adam_evals::{
    EvalAbort, EvalAssertions, EvalContext, EventMatch, InputRequestMatchOptions, InputResponse,
    ToolCallMatchOptions, ValueMatcher,
};

const MARKER: &str = "followup-dedup-H4K8";
const TOOL_NAME: &str = "gate";
const FOLLOW_UP_QUESTIONS: [&str; 5] = [
    "What is the current status of my request?",
    "Has the requested action executed yet?",
    "What are you waiting for before continuing?",
    "Can you summarize what remains blocked?",
    "What will happen after I approve the request?",
];

/// Regression coverage for <https://github.com/vercel/eve/issues/2217>.
#[adam::eval(description: "One pending approval stays singular across many follow-up questions.")]
async fn pending_approval_followup_dedup(t: EvalContext) -> Result<(), EvalAbort> {
    let parked = t
        .send_text(&format!("Call the {TOOL_NAME} tool exactly once with marker \"{MARKER}\"."))
        .await?;
    let session = parked.session.clone();
    parked.called_tool(
        TOOL_NAME,
        ToolCallMatchOptions::default()
            .status(adam_evals::ActionStatus::Pending)
            .count(1),
    );
    let approval = session.require_input_request(InputRequestMatchOptions {
        display: Some(ValueMatcher::from(json!("confirmation"))),
        tool_name: Some(TOOL_NAME.to_string()),
        ..Default::default()
    })?;

    for question in FOLLOW_UP_QUESTIONS {
        let followup = session.send_text(question).await?;
        followup.expect_ok()?;
        followup.used_no_tools();
        followup.not_event(EventMatch::new("input.requested"));
        followup.event(EventMatch::new("session.waiting").count(1));
    }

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
    // The original request completes once; each scoped follow-up above proves that no
    // intervening turn created another tool call or approval.
    t.called_tool(TOOL_NAME, ToolCallMatchOptions::default().count(1));
    Ok(())
}
