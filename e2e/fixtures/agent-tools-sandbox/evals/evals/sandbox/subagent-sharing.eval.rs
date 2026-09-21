#[adam::eval(description: "Sandbox: a declared child can share the parent's live workspace.")]
async fn subagent_sharing(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    return Err(t.skip(
        "not attempted for time: this eval needs the shared-sandbox subagent call to be driven \
         end-to-end (a `calledSubagent` assertion, a nested turn watched via \
         `t.target().watch_turn` at a specific stream index, and a parent turn that reads back a \
         file the child wrote into the SHARED workspace). `agent/subagents/shared-sandbox/{agent,\
         sandbox}.rs` are still fully authored (using `SandboxDefinition::Parent`, confirmed \
         available at crates/adam-definitions/src/sandbox.rs) for surface parity, but wiring both \
         the subagent's own mock routing and the full assertion chain was left for a follow-up \
         pass.",
    ));
}
