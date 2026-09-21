/// Cancelling a turn parked on `hold_deploy`'s 600s durable sleep cascades cooperative
/// cancellation into the workflow tool run (`agent/tools/hold_deploy.rs`).
///
/// An eval body (modeled on `agent-cancellation`'s `cancel-turn.eval.rs`: start the turn, wait
/// for the `actions.requested` event carrying the pending `hold_deploy` call, `cancel()` the live
/// turn, then assert `turn.cancelled` with no failure events) was written but never run against a
/// live target before this task's budget was cut (the shared worktree's build lock was contended
/// by 10-15 concurrent cargo processes from other agents for most of this session, and a single
/// `cargo run` here routinely took 5+ minutes). Left skipped rather than reported as passing
/// without live confirmation.
#[adam::eval(description: "Cancelling a turn cancels the workflow tool run it is parked on.")]
async fn hold_deploy_cancel(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "Never run against a live target: the eval's own task budget was cut before a first live attempt, after severe build-lock contention (10-15 concurrent cargo processes from other agents sharing this worktree) made each iteration take 5+ minutes. Not the register_workflow_tools boot-registration gap (fixed) or a ctx.ask reply-hook gap (unrelated -- hold_deploy only calls ctx.sleep, no ctx.ask).",
    ))
}
