use adam_evals::EvalAssertions;
use adam_evals::r#match::{SubagentCallMatchOptions, ToolCallMatchOptions};
use adam_evals::types::SubagentStatus;

#[adam::eval(
    description: "A subagent with tool false stays hidden from the model and callable through a workflow tool."
)]
async fn hidden_subagents(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t.send_text("E2E_TOOL_FALSE_SUBAGENT").await?;

    turn.expect_ok()?;
    turn.message_includes("TOOL-FALSE-SUBAGENT-OK");
    turn.message_includes("Internal specialist hidden by its agent definition.");
    turn.called_tool("invoke-hidden", ToolCallMatchOptions::default().count(1usize));
    turn.called_subagent(
        "tool-hidden",
        SubagentCallMatchOptions {
            count: Some(1usize.into()),
            status: Some(SubagentStatus::Completed),
            ..Default::default()
        },
    );
    turn.called_subagent(
        "disabled-hidden",
        SubagentCallMatchOptions {
            count: Some(0usize.into()),
            ..Default::default()
        },
    );
    t.succeeded();
    t.no_failed_actions();
    Ok(())
}
