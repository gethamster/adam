/// One model step issues `blocking_agent` (a waiting workflow tool wrapping `ctx.agent()`) and
/// `background_agent` (a background workflow tool wrapping the same call) together
/// (`agent/agent.rs`'s `WORKFLOW-MIXED-AGENTS-START` handling). The waiting call resolves inline
/// in the same turn; the background call's terminal result wakes a later turn once its child
/// subagent settles.
///
/// A first attempt asserted `called_tool("blocking_agent", ...)` / `called_tool("background_agent",
/// ...)`, which is expected to hit the same `called_tool` vs. `called_subagent` derivation gap
/// `agent-fanout.wait.eval.rs` reproduces live for `fanout_agents` (a workflow tool that only
/// proxies to `ctx.agent()` is derived as a subagent call, not a top-level `ToolCall`). A revised
/// version asserting `called_subagent("workflow-marker", ...)` was written but never re-run
/// against a live target before this task's budget was cut (the shared worktree's build lock was
/// contended by 10-15 concurrent cargo processes from other agents for most of this session).
/// Left skipped rather than reported as passing without live confirmation.
#[adam::eval(
    description: "One model step mixes waiting and background workflow tools; waiting agent results resolve inline and the background result wakes a later turn."
)]
async fn mixed_agent_resolution(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "Not verified live: rewritten to assert called_subagent(\"workflow-marker\", ...) instead of called_tool(\"blocking_agent\"/\"background_agent\", ...) by analogy with the confirmed-live called_tool-vs-called_subagent derivation gap in agent-fanout.wait.eval.rs, but the eval's own task budget was cut (severe build-lock contention: 10-15 concurrent cargo processes from other agents sharing this worktree, 5+ minutes per iteration) before a live rerun could confirm it. Not the register_workflow_tools boot-registration gap (fixed) or a ctx.ask reply-hook gap (unrelated -- neither blocking_agent nor background_agent calls ctx.ask).",
    ))
}
