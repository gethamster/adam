/// The fake provider hands out an expired token, the fixture service rejects it, and the body's
/// `ctx.require_auth` parks the run for sign-in; the retried body then succeeds with the minted
/// token (`agent/tools/authorize_service.rs`).
#[adam::eval(
    description: "A rejected token triggers sign-in through ctx.requireAuth, then the step succeeds.",
    timeout_ms: 90_000
)]
async fn step_auth_explicit(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    crate::shared::run_step_auth(&t, "EXPLICIT").await
}
