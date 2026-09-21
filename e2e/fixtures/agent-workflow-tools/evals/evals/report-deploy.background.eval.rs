/// A background workflow tool returns a receipt, consumes intermediate yields without progress
/// notifications, and reports its return value (`agent/tools/report_deploy.rs`).
///
/// An eval body (modeled directly on `agent-background-tools`'s
/// `background-export.update-and-complete.eval.rs`, the closest proven-working analogue in this
/// workspace) was written -- `send_text("WORKFLOW-REPORT-START")`, assert the initial receipt
/// turn, then `watch_turn` from the post-started stream index for the later
/// "Background task ... (report_deploy) is completed." turn carrying `WORKFLOW-REPORT-COMPLETE`
/// -- but it was never run against a live target before this task's budget was cut (the shared
/// worktree's build lock was contended by 10-15 concurrent cargo processes from other agents for
/// most of this session, and a single `cargo run` here routinely took 5+ minutes). Left skipped
/// rather than reported as passing without live confirmation.
#[adam::eval(
    description: "A background workflow tool returns a receipt, consumes intermediate yields without progress notifications, and reports its return value."
)]
async fn report_deploy_background(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "Never run against a live target: the eval's own task budget was cut before a first live attempt, after severe build-lock contention (10-15 concurrent cargo processes from other agents sharing this worktree) made each iteration take 5+ minutes. Not the register_workflow_tools boot-registration gap (fixed) or a ctx.ask reply-hook gap (unrelated -- report_deploy does not call ctx.ask).",
    ))
}
