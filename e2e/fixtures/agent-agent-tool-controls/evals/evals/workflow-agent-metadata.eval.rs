#[adam::eval(description: "ctx.agents exposes the root copy and hidden declared specialists.")]
async fn workflow_agent_metadata(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "`WorkflowToolContext::agents()` is now wired (crates/adam-session/src/tools/workflow/\
         agent_metadata.rs snapshots the bundle's declared agents at dispatch and the body reads \
         it back), and the sibling `agent-router` / `agent-subagents` evals that cited the old \
         stub now pass. This eval additionally needs the *model* to echo the workflow tool's own \
         JSON output back as its final message: eve's fixture does that from a programmatic \
         `mockModel({ respond })` that reads `request.toolResults`, whereas this fixture's model \
         is adam's JSON mock catalog (`mock.json`), whose replies are positional and cannot \
         reproduce a tool result. Re-authoring the fixture against a programmatic mock (an \
         authored `StaticModel` seam adam does not expose yet) is the remaining work.",
    ))
}
