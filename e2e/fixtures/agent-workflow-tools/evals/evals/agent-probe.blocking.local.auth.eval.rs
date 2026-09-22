/// `blocking_agent_probe(kind: "auth")` (`agent/tools/blocking_agent_probe.rs`) blocks on
/// `ctx.agent("workflow-auth", ..)`, whose `auth_gate` tool resolves `ctx.get_token` through
/// interactive authorization; the challenge surfaces on the root session.
#[adam::eval(
    description: "Blocking local workflow subagent proxies interactive authorization.",
    timeout_ms: 90_000,
)]
async fn agent_probe_blocking_local_auth(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    crate::shared::run_probe(&t, crate::shared::ProbeKind::Auth).await
}
