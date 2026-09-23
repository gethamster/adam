/// `ctx.get_token` inside a `#[adam::workflow_tool]` body finds no token, parks the run for
/// sign-in on the owning session's stream, and resumes with the minted token once the callback
/// lands (`agent/tools/authorize_service.rs`).
#[adam::eval(
    description: "A missing token triggers sign-in through ctx.getToken, then the step succeeds.",
    timeout_ms: 90_000
)]
async fn step_auth_implicit(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    crate::shared::run_step_auth(&t, "IMPLICIT").await
}
