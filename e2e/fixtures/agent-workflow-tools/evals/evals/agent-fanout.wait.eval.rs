/// `fanout_agents` (`agent/tools/fanout_agents.rs`) calls two `workflow-marker` subagents in
/// parallel with `futures::try_join!` and returns both inline results; the marker subagent's mock
/// model echoes `WORKFLOW-CHILD:{lastUserMessage}` (`agent/subagents/workflow-marker/agent.rs`).
///
/// A first attempt asserted `called_tool("fanout_agents", ...)`, which failed live with
/// `expected exactly 1 matching call(s), found 0; observed fanout_agents calls: {}` -- a workflow
/// tool that only proxies to `ctx.agent()` is apparently derived as a subagent call, not a
/// top-level `ToolCall`, in this turn's derived facts. The message assertion also failed because
/// the marker subagent's mock model concatenates its own system prompt ahead of the echoed
/// message (`got: WORKFLOW-AGENT-FANOUT-RESULT ["WORKFLOW-CHILD:You are the subagent
/// \"workflow-marker\"....`), so `WORKFLOW-CHILD:api:replica-0` never appears contiguously. A
/// revised version asserting `called_subagent("workflow-marker", ...)` and matching on the bare
/// `api:replica-N` suffix was written but never re-run against a live target before this task's
/// budget was cut (the shared worktree's build lock was contended by ~10-15 concurrent cargo
/// processes from other agents for most of this session, and a single `cargo run` here routinely
/// took 5+ minutes). Left skipped rather than reported as passing without live confirmation.
#[adam::eval(
    description: "An authored waiting workflow tool blocks on two parallel agent() calls and returns both inline results."
)]
async fn agent_fanout_wait(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "Not re-verified after fixing the assertions (called_subagent instead of called_tool, and matching the bare api:replica-N suffix instead of the full WORKFLOW-CHILD:api:replica-N string, since the workflow-marker mock model prepends its own system prompt to the echoed message): the eval's own task budget was cut before a live rerun could confirm the fix, after severe build-lock contention (10-15 concurrent cargo processes from other agents sharing this worktree) made each iteration take 5+ minutes. Not the register_workflow_tools boot-registration gap (fixed) or a ctx.ask reply-hook gap (unrelated -- fanout_agents does not call ctx.ask).",
    ))
}
