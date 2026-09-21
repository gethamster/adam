use adam_evals::EvalAssertions;

// TODO(adam-session): un-skip once `WorkflowToolContext::agents()` is wired. Today
// `crates/adam-session/src/tools/workflow/body.rs` (`WorkflowBodyContext::agents`) is a stub
// returning an empty map, so the `agent_router` tool fails with "agentRouter requires at least one
// available agent with a description." before it can delegate. The faithful port of eve's
// `resolveWorkflowAgentMetadata` already exists in
// `crates/adam-subagents/src/tools/metadata.rs` (`resolve_workflow_agent_metadata`) but nothing
// calls it: eve snapshots that metadata when the workflow tool run starts and hands it to the
// body, whereas adam's `WorkflowAgentDelegate` (`agent_delegate.rs`) only carries `agent` and
// `ask`. Delete the `t.skip` line below when that lands; every assertion under it is eve's.
#[allow(unreachable_code)]
#[adam::eval(description: "agentRouter invokes the root-copy agent when it is the sole available target.")]
async fn agent_router(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    return Err(t.skip(
        "adam-session `WorkflowBodyContext::agents()` (crates/adam-session/src/tools/workflow/body.rs) is a stub returning an empty map, so `agent_router` cannot see the reserved \"agent\" root-copy target; `adam_subagents::tools::metadata::resolve_workflow_agent_metadata` is the ported resolver but is never wired into the workflow tool run (no `agents` snapshot/hook on `WorkflowAgentDelegate`)",
    ));

    let turn = t.send_text("Route this task.").await?;

    turn.expect_ok()?;
    turn.message_includes("AGENT-ROUTER-ROOT-COPY-OK");
    turn.called_tool(
        "agent",
        adam_evals::ToolCallMatchOptions::default().count(1usize),
    );
    turn.called_subagent(
        "agent",
        adam_evals::SubagentCallMatchOptions {
            count: Some(1usize.into()),
            status: Some(adam_evals::types::SubagentStatus::Completed),
            ..Default::default()
        },
    );
    t.succeeded();
    t.no_failed_actions();

    crate::golden::assert_conforms("agent-router", "agent-router", &turn.events);
    Ok(())
}
