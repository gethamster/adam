//! Port of `tool-evaluation-failure.eval.ts`. Routes to `openai-small` (no "difficult" in the
//! prompt), answered by the
//! programmatic responder in `agent/agent.rs`.

use adam_evals::assertions::EvalAssertions;
use adam_evals::r#match::ToolCallMatchOptions;
use adam_evals::types::ActionStatus;

#[adam::eval(description: "An invalid evaluation response is reported as a tool error.")]
async fn tool_evaluation_failure(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text("Bob uses evaluate-request to review a missing answer from the evaluation service.")
        .await?;
    turn.expect_ok()?;
    turn.called_tool(
        "evaluate-request",
        ToolCallMatchOptions::default()
            .status(ActionStatus::Failed)
            .count(1),
    );
    turn.message_includes("\"isError\":true");
    t.succeeded();
    Ok(())
}
