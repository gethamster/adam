use adam_evals::EvalAssertions;
// Tools generated inside a for loop keep their per-iteration closures.
use adam_evals::ToolCallMatchOptions;

#[adam::eval(description: "Dynamic tools smoke: loop-generated tools keep per-iteration closures.")]
async fn loop_generated(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text("Call the `alpha` tool and tell me the name and index it returned.")
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    t.called_tool(
        "alpha",
        ToolCallMatchOptions::default().output(serde_json::json!({ "name": "alpha", "index": 0 })),
    );
    Ok(())
}
