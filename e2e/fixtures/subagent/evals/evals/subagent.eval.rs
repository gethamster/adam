use adam_evals::EvalAssertions;

// A static subagent's tool is a background delegation: the model receives a task receipt in the
// turn that calls it, and the child's answer arrives in the follow-up turn the task notification
// opens (`subagent.called` / `subagent.completed` on the parent stream). This eval asserts the
// receipt turn; the end-to-end completion is asserted by `tests/http_session.rs`.
#[adam::eval(description: "subagent-agent delegates to its local `helper` subagent.")]
async fn local_subagent(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t.send_text("hi").await?;
    turn.expect_ok()?;
    turn.called_tool("helper", Default::default());
    turn.message_includes("helper");
    t.succeeded();
    t.no_failed_actions();
    Ok(())
}
