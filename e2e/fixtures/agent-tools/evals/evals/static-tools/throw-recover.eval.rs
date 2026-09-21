use adam_evals::EvalAssertions;
// An authored tool throw surfaces as a failed action result (no turn.failed), and the session
// stays responsive for a follow-up.
use adam_evals::{ActionStatus, ToolCallMatchOptions};

#[adam::eval(description: "Static tools smoke: tool throw surfaces as failed and the session recovers.")]
async fn throw_recover(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let first = t
        .send_text(
            "Call the `always-throws` tool exactly once with reason \"smoke\". After it fails, \
             reply with a one-line acknowledgement that the tool failed.",
        )
        .await?;
    let session = first.session.clone();
    first.expect_ok()?;
    first.called_tool(
        "always-throws",
        ToolCallMatchOptions::default().status(ActionStatus::Failed).count(1usize),
    );

    let second = session
        .send_text("Are you still responsive? Reply with exactly the single word: yes.")
        .await?;
    second.message_matches(regex::Regex::new(r"(?i)\byes\b").expect("valid regex"));

    t.succeeded();
    t.called_tool(
        "always-throws",
        ToolCallMatchOptions::default().status(ActionStatus::Failed).count(1usize),
    );
    t.message_matches(regex::Regex::new(r"(?i)\byes\b").expect("valid regex"));
    Ok(())
}
