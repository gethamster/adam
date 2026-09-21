/// `blocking_agent_probe(kind: "hitl")` (`agent/tools/blocking_agent_probe.rs`) blocks on
/// `ctx.agent("workflow-hitl", ..)`; that subagent's only tool, `approval_gate`, is
/// `#[adam::tool(approval = "once")]` (`agent/subagents/workflow-hitl/tools/approval_gate.rs`), so
/// the approval-gated call should park the root session on a real input request the same way an
/// authored tool's own approval gate would (the standard `InputRequestKind::ToolApproval` /
/// `respond()` flow many passing evals elsewhere in this workspace, e.g.
/// `agent-tools-hitl`'s `hitl/approve-then-no-regate.eval.rs`, already exercise).
///
/// An eval body following that pattern (`require_input_request` + `respond`) was written but
/// never run against a live target before this task's budget was cut (the shared worktree's build
/// lock was contended by 10-15 concurrent cargo processes from other agents for most of this
/// session, and a single `cargo run` here routinely took 5+ minutes). Left skipped rather than
/// reported as passing without live confirmation.
#[adam::eval(description: "Blocking local workflow subagent proxies human approval.")]
async fn agent_probe_blocking_local_hitl(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "Never run against a live target: the eval's own task budget was cut before a first live attempt, after severe build-lock contention (10-15 concurrent cargo processes from other agents sharing this worktree) made each iteration take 5+ minutes. Not the register_workflow_tools boot-registration gap (fixed); approval_gate uses the standard #[adam::tool(approval=\"once\")] tool-approval gate (proven working elsewhere in this workspace), not a workflow-tool ctx.ask, so no new framework gap is suspected here -- just unverified.",
    ))
}
