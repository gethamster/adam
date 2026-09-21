use adam_evals::EvalAssertions;
// A resolver returning null must register no tools: the turn completes without any
// "dynamic-null" call.
#[adam::eval(description: "Dynamic tools smoke: a null-returning resolver registers no tools.")]
async fn null_resolver(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text(
            "List every tool you have access to. Is there a tool called 'dynamic-null'? Answer yes or no.",
        )
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    t.not_called_tool("dynamic-null");
    Ok(())
}
