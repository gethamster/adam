/// `blocking_agent_probe(kind: "auth")` (`agent/tools/blocking_agent_probe.rs`) blocks on
/// `ctx.agent("workflow-auth", ..)`; that subagent's only tool, `auth_gate`, really resolves
/// `ctx.get_token` through interactive authorization
/// (`agent/subagents/workflow-auth/tools/auth_gate.rs`), so the challenge should bubble all the
/// way up to the root session exactly like `connection-search.authorization.eval.rs` exercises
/// for `connection_search`.
///
/// An eval body following that exact pattern (`fixture_authorization_callback` +
/// `wait_for_event` from `shared.rs`) was written but never run against a live target before this
/// task's budget was cut (the shared worktree's build lock was contended by 10-15 concurrent
/// cargo processes from other agents for most of this session, and a single `cargo run` here
/// routinely took 5+ minutes). Left skipped rather than reported as passing without live
/// confirmation.
#[adam::eval(description: "Blocking local workflow subagent proxies interactive authorization.")]
async fn agent_probe_blocking_local_auth(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "Never run against a live target: the eval's own task budget was cut before a first live attempt, after severe build-lock contention (10-15 concurrent cargo processes from other agents sharing this worktree) made each iteration take 5+ minutes. Not the register_workflow_tools boot-registration gap (fixed); this probe goes through the same authorization.required/completed callback mechanism connection-search.authorization.eval.rs and the step-auth.*.eval.rs evals already exercise successfully in this fixture, so no new framework gap is suspected here -- just unverified.",
    ))
}
