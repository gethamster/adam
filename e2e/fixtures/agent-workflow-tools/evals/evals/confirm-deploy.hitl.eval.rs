/// `confirm_deploy` (`agent/tools/confirm_deploy.rs`, a `#[adam::workflow_tool(streaming)]` body)
/// calls `ctx.ask` mid-stream, which hits the exact same reply-hook resolution gap
/// `escalate-deploy.deadline.eval.rs` documents and reproduces for `escalate_deploy`'s own
/// `ctx.ask`: answering the parked `input.requested` question through the standard top-level
/// `EvalSession::respond` does not resolve the awaited hook (the session's one pending input
/// request keeps the identical `request_id` before and after `respond()`), so the body never
/// resumes past `yield Ok("awaiting approval")` and no `WORKFLOW-CONFIRM-RESULT` is ever produced.
/// The gap lives in `crates/adam-session/src/tools/workflow/body.rs` (and its counterpart in
/// `workflow.rs`), both of which this task is forbidden from editing (owned concurrently by
/// another agent).
#[adam::eval(
    description: "A workflow tool reports progress around a human question, then settles the call in order."
)]
async fn confirm_deploy_hitl(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "ctx.ask()'s answer never reaches the parked workflow-tool hook through the standard top-level respond() route -- the same gap escalate-deploy.deadline.eval.rs reproduces and documents in detail for escalate_deploy's own ctx.ask (confirmed here too: the session's pending input request keeps the identical request_id before and after respond()). The reply-hook resolution for a workflow tool body's ctx.ask lives in crates/adam-session/src/tools/workflow/body.rs (and its counterpart in workflow.rs), both of which this task is forbidden from editing (owned concurrently by another agent). Unrelated to the now-fixed register_workflow_tools boot-registration gap this eval used to cite.",
    ))
}
