use adam_evals::EvalAssertions;
use adam_evals::r#match::{SubagentCallMatchOptions, ToolCallMatchOptions};
use adam_evals::types::SubagentStatus;

#[adam::eval(
    description: "The root can hide its built-in agent tool while an authored workflow still invokes it."
)]
async fn root_tool_false(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t.send_text("Verify the root agent tool surface.").await?;
    turn.expect_ok()?;
    turn.message_includes("INTERNAL-ROOT-COPY-OK");
    turn.called_tool("invoke-self", ToolCallMatchOptions::default().count(1));
    turn.called_subagent(
        "agent",
        SubagentCallMatchOptions {
            count: Some(1.into()),
            status: Some(SubagentStatus::Completed),
        ..Default::default()
        },
    );
    t.succeeded();
    t.no_failed_actions();
    crate::golden::assert_conforms("agent-agent-tool-controls", "root-tool-false", &turn.events);
    Ok(())
}
