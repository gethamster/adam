use adam_evals::EvalAssertions;
// The action.result stream event carries the RAW execute output (including the secret field),
// not the toModelOutput projection.
use adam_evals::ToolCallMatchOptions;

#[adam::eval(description: "Dynamic tools smoke: action.result carries the raw execute output.")]
async fn model_output(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text("Use the `check_model_output` tool with value 'hello' and tell me what the result contains.")
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    t.called_tool(
        "check_model_output",
        ToolCallMatchOptions::default().output(serde_json::json!({
            "raw": true,
            "secret": "internal-only-data",
            "value": "hello",
        })),
    );
    Ok(())
}
