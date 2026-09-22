use adam_evals::{EvalAssertions, ToolCallMatchOptions, ValueMatcher};

/// A bundled workflow webhook accepts a public callback and preserves its response
/// (`agent/tools/webhook_deploy.rs`, posting through `src/support/webhook.rs`).
#[adam::eval(description: "A bundled workflow webhook accepts a public callback and preserves its response.")]
async fn webhook_deploy(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t.send_text("WORKFLOW-WEBHOOK-START").await?;
    turn.expect_ok()?;
    turn.called_tool(
        "webhook_deploy",
        ToolCallMatchOptions::default().output(ValueMatcher::Regex(
            regex::Regex::new(r#""callback":\{"service":"api"\}"#).expect("valid pattern"),
        )),
    );
    turn.message_includes("WORKFLOW-WEBHOOK-RESULT");
    t.no_failed_actions();
    Ok(())
}
