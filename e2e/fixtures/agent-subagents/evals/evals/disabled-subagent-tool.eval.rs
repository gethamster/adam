#[adam::eval(
    description: "A same-named disableTool hides a subagent from the model without blocking workflow invocation."
)]
async fn disabled_subagent_tool(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "WorkflowToolContext::agents() (crates/adam-session/src/tools/workflow/body.rs, WorkflowBodyContext::agents()) is hardcoded to return an empty BTreeMap and never surfaces the compiled bundle's declared subagents/root-copy metadata. agent/tools/invoke-hidden.rs (this fixture's port of eve's invoke-hidden.ts) depends on ctx.agents().get(target) to find the hidden subagent's description and errors when it is missing, so this eval cannot reach its asserted reply with the current stub. The same gap blocks e2e/fixtures/agent-agent-tool-controls/evals/evals/workflow-agent-metadata.eval.rs.",
    ))
}
