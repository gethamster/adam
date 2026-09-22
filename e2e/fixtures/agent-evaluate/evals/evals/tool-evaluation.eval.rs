//! Port of `tool-evaluation.eval.ts`. Routes to `openai-small` (no "difficult" in the prompt),
//! answered by the programmatic
//! responder in `agent/agent.rs`.

use adam_evals::assertions::EvalAssertions;

#[adam::eval(
    description: "A tool evaluates structured state and returns typed answers and usage."
)]
async fn tool_evaluation(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text("Alice uses evaluate-request to choose a model for her routine summary.")
        .await?;
    turn.expect_ok()?;
    turn.called_tool("evaluate-request", Default::default());
    turn.message_includes("\"isError\":false");
    turn.message_includes("\"choice\":\"openai/small\"");
    turn.message_includes("\"totalTokens\":45");
    t.succeeded();
    Ok(())
}
