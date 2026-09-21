use adam_evals::EvalAssertions;
// Deterministic two-step tool loop: lookup-step-a's stepKey feeds lookup-step-b in order, and
// the final value flows back into the user-visible reply.
use adam_evals::ToolCallMatchOptions;

const MULTI_STEP_FINAL_VALUE: &str = "phoenix-rising-9F2X";

#[adam::eval(description: "Static tools smoke: batched deterministic two-step tool loop.")]
async fn multi_step_loop(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text(
            "Follow these steps exactly:\n\
             1. Call the `lookup-step-a` tool with topic 'demo'.\n\
             2. Take the `stepKey` it returns and call the `lookup-step-b` tool with that exact stepKey.\n\
             3. Reply with the final `value` from `lookup-step-b` verbatim, with no extra commentary.",
        )
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    t.tool_order(["lookup-step-a", "lookup-step-b"]);
    t.called_tool(
        "lookup-step-a",
        ToolCallMatchOptions::default()
            .input(serde_json::json!({ "topic": "demo" }))
            .count(1usize),
    );
    t.called_tool(
        "lookup-step-b",
        ToolCallMatchOptions::default()
            .input(serde_json::json!({ "stepKey": "K-9F2X" }))
            .count(1usize),
    );
    t.no_failed_actions();
    t.message_includes(MULTI_STEP_FINAL_VALUE);
    Ok(())
}
