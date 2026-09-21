/// Cancel a parent turn, cascade cancellation to its local sleeper subagent, then resume that
/// child — eve's `cancel-subagent.eval.ts`.
///
/// Requires the `workflow` tool to actually invoke `ctx.agent("sleeper", ...)`. In this build of
/// adam the `workflow` program tool is a compile-complete stub: its schema and limits are real,
/// but `crates/adam-tools/src/tools/workflow.rs`'s `execute` always returns
/// `Err(ToolError::message("The workflow program runtime is not available in this build of
/// adam."))` ("The program interpreter is part of the dynamic-workflow tier; until it lands,
/// invoking the tool fails with a clear error"). So `agent/agent.rs`'s parent turn can never reach
/// a `subagent.called` event at all.
#[adam::eval(
    description: "Cancel a parent turn, cascade cancellation to its local sleeper subagent, then resume that child."
)]
async fn cancel_subagent(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "requires the `workflow` tool to call ctx.agent(\"sleeper\", ...); \
         crates/adam-tools/src/tools/workflow.rs's execute is a stub that always errors \
         (\"The workflow program runtime is not available in this build of adam.\"), so no \
         subagent.called event is ever produced.",
    ))
}
