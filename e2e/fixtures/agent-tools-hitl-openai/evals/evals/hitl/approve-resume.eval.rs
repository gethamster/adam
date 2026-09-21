use adam::serde_json::json;
use adam_evals::{
    ActionStatus, EvalAbort, EvalAssertions, EvalContext, EventMatch, InputRequestMatchOptions,
    ToolCallMatchOptions, ValueMatcher,
};

const GUARDED_ECHO_OPENAI_TOKEN: &str = "guarded-echo-openai-ok-R2D7";

/// Regression coverage for <https://github.com/vercel/eve/issues/236>.
///
/// An `always()`-gated executable tool on the OpenAI Responses provider: a text approval must
/// execute the tool and the transcript must replay on a follow-up turn.
#[adam::eval(
    description: "HITL regression (#236): text approval executes and replays on OpenAI Responses."
)]
async fn approve_resume(t: EvalContext) -> Result<(), EvalAbort> {
    let parked = t
        .send_text("Call the guarded-echo tool with note \"openai-approve\".")
        .await?;
    let session = parked.session.clone();
    parked.called_tool(
        "guarded-echo",
        ToolCallMatchOptions::default()
            .status(ActionStatus::Pending)
            .count(1),
    );
    parked.not_event(EventMatch::new("compaction.completed"));
    session.require_input_request(InputRequestMatchOptions {
        display: Some(ValueMatcher::from(json!("confirmation"))),
        tool_name: Some("guarded-echo".to_string()),
        ..Default::default()
    })?;

    // No compaction and no structured `respond()`: this is the payload shape produced when a
    // Telegram reply falls back to an ordinary text message.
    let approved = session.send_text("approve").await?;
    approved.expect_ok()?;
    approved.not_event(EventMatch::new("compaction.completed"));
    approved.event(
        EventMatch::new("action.result")
            .data(json!({
                "result": {
                    "kind": "tool-result",
                    "toolName": "guarded-echo",
                    "output": { "token": GUARDED_ECHO_OPENAI_TOKEN },
                },
                "status": "completed",
            }))
            .count(1),
    );

    let followup = session
        .send_text("Reply with exactly OPENAI-REPLAY-OK.")
        .await?;
    followup.expect_ok()?;
    followup.not_event(EventMatch::new("compaction.completed"));
    followup.message_includes("OPENAI-REPLAY-OK");

    t.succeeded();
    Ok(())
}
