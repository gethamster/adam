use adam_evals::EvalAssertions;
use adam_evals::SubagentCallMatchOptions;

#[adam::eval(description: "A same-named disable_tool file removes the root built-in agent tool.")]
async fn disabled_agent_tool(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t.send_text("E2E_DISABLED_ROOT_AGENT_TOOL").await?;

    turn.expect_ok()?;
    turn.message_includes("DISABLED-ROOT-AGENT-TOOL-HIDDEN");
    turn.called_subagent(
        "agent",
        SubagentCallMatchOptions {
            count: Some(0usize.into()),
            ..Default::default()
        },
    );
    t.succeeded();
    t.no_failed_actions();
    Ok(())
}
