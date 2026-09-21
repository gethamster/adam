use adam_evals::EvalAssertions;
#[adam::eval(description: "Text-reply smoke for the adam eval CLI.")]
async fn text_reply(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text("Reply with exactly the text \"smoke ping\" and nothing else.")
        .await?;
    turn.expect_ok()?;
    turn.message_includes("smoke ping");
    t.succeeded();
    t.used_no_tools();
    crate::golden::assert_conforms("agent-basic-runtime", "text-reply", &turn.events);
    Ok(())
}
