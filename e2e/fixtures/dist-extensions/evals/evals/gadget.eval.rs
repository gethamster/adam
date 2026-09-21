//! `evals/gadget.eval.ts`: an agent-shaped dist extension with a registry-style store layout
//! loads and its tool runs.

use adam_evals::{EvalAssertions, ToolCallMatchOptions};

#[adam::eval(
    description: "An agent-shaped dist extension with a registry-style store layout loads and its tool runs."
)]
async fn gadget(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text("Call `gadget__gadget_echo` with message 'eve'. Report the output.")
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    t.called_tool(
        "gadget__gadget_echo",
        ToolCallMatchOptions::default().output(serde_json::json!({
            "message": "eve",
            "reply": "gadget-reply:eve",
        })),
    );
    Ok(())
}
