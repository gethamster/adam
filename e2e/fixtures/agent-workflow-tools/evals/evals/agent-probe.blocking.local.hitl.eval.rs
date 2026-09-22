/// `blocking_agent_probe(kind: "hitl")` (`agent/tools/blocking_agent_probe.rs`) blocks on
/// `ctx.agent("workflow-hitl", ..)`, whose approval-gated `approval_gate` tool parks on human
/// approval; the request surfaces on the root session and the answer reaches the child.
#[adam::eval(
    description: "Blocking local workflow subagent proxies human approval.",
    timeout_ms: 90_000,
)]
async fn agent_probe_blocking_local_hitl(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    crate::shared::run_probe(&t, crate::shared::ProbeKind::Hitl).await
}
