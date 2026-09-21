#[adam::eval(description: "ctx.agents exposes the root copy and hidden declared specialists.")]
async fn workflow_agent_metadata(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "WorkflowToolContext::agents() (crates/adam-session/src/tools/workflow/body.rs, \
         WorkflowBodyContext::agents()) is hardcoded to return an empty BTreeMap and never \
         surfaces the compiled bundle's declared subagents/root-copy metadata, so a workflow \
         tool's ctx.agents() (eve's defineWorkflowTool ctx.agents, and adam-tools's agent_router \
         tool which depends on it) cannot be exercised end to end yet.",
    ))
}
