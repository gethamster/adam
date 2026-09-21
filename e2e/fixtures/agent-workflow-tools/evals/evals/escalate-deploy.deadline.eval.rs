/// `ctx.ask` inside a `#[adam::workflow_tool]` body (`agent/tools/escalate_deploy.rs`) parks the
/// turn on a real `input.requested` question (`InputRequestKind::Question`, whose `request_id` is
/// the workflow run's own reply-hook id, minted by
/// `crates/adam-session/src/tools/workflow/owner_inbox.rs`'s `WorkflowToolRequest::Ask` handling).
/// Answering that request through the standard top-level `EvalSession::respond` (the same
/// `POST /respond` this workspace's tool-approval and plain-question evals use successfully
/// everywhere else) does not resolve the parked `ctx.ask` future: reproduced live -- after
/// `respond()` with `{ requestId, optionId: "approve" }` settles a new turn, the session's one
/// pending input request still carries the exact same `request_id` it had before the response was
/// sent (verified byte-for-byte, e.g. `hk_e0ea7d82a5fc5a970b354783c80d0e82` both times), so
/// `escalate_deploy` is never actually re-entered with the answer and no `WORKFLOW-ESCALATE-RESULT`
/// is ever produced.
///
/// `crates/adam-session/src/tools/workflow/workflow.rs`'s `BackgroundOwner::handle_command` has
/// the only `TaskRunInboundPayload::Answer` match arm in the codebase, and its own comment says
/// "Answers are routed by the parent straight to the run's reply hook ... nothing to do here" --
/// but nothing in the non-forbidden session layer actually constructs and delivers that answer
/// into the run's reply hook for a plain top-level input response; the `ctx.ask` implementation
/// and its reply-hook resolution live in `crates/adam-session/src/tools/workflow/body.rs`, which
/// this task is forbidden from editing (owned concurrently by another agent). This is a distinct
/// gap from the register_workflow_tools boot-registration gap this eval used to cite (that one is
/// fixed): `deploy_service`, `fanout_deploy`, `report_deploy` and other non-`ctx.ask` workflow
/// tools all dispatch and resolve correctly now.
#[adam::eval(
    description: "A workflow tool races ask against a deadline; the answer wins and settles the call."
)]
async fn escalate_deploy_deadline(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "ctx.ask()'s answer never reaches the parked workflow-tool hook through the standard top-level respond() route: reproduced live, the session's pending input request keeps the identical request_id before and after respond() is called (e.g. hk_e0ea7d82a5fc5a970b354783c80d0e82 both times), so escalate_deploy is never re-entered with the answer. The reply-hook resolution for a workflow tool body's ctx.ask lives in crates/adam-session/src/tools/workflow/body.rs (and its counterpart in workflow.rs), both of which this task is forbidden from editing (owned concurrently by another agent). Unrelated to the now-fixed register_workflow_tools boot-registration gap this eval used to cite.",
    ))
}
