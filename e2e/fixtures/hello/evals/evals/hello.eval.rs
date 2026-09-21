use adam_evals::EvalAssertions;
#[adam::eval(description: "hello-agent greets and stays on the scripted mock path.")]
async fn hello(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t.send_text("hi").await?;
    turn.expect_ok()?;
    turn.message_includes("Hello from the hello fixture.");
    t.succeeded();
    t.no_failed_actions();
    Ok(())
}
