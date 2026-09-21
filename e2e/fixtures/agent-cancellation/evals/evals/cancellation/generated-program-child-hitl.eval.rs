/// A generated workflow program proxies a child question through the existing owner — eve's
/// `generated-program-child-hitl.eval.ts`.
///
/// Same gap as `cancel-subagent.eval.rs`: this eval depends on the `workflow` tool actually
/// running (`Use the workflow tool exactly once to call the sleeper subagent ...`), and
/// `crates/adam-tools/src/tools/workflow.rs`'s `execute` is a stub that always errors instead of
/// interpreting the program and dispatching `ctx.agent("sleeper", ...)`.
#[adam::eval(
    description: "A generated workflow program proxies a child question through the existing owner."
)]
async fn generated_program_child_hitl(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "requires the `workflow` tool to run a generated program calling ctx.agent(\"sleeper\", \
         ...); crates/adam-tools/src/tools/workflow.rs's execute is a stub that always errors \
         (\"The workflow program runtime is not available in this build of adam.\").",
    ))
}
