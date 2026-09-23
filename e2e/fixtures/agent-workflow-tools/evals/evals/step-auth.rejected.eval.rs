/// The fixture service rejects even the freshly minted token: the loop guard turns the second
/// `ctx.require_auth` into a terminal failure instead of another sign-in prompt, and the spent
/// callback URL is disposed (`agent/tools/authorize_service.rs`).
#[adam::eval(
    description: "If the service rejects the token after sign-in, authorization fails without prompting again.",
    timeout_ms: 90_000
)]
async fn step_auth_rejected(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    crate::shared::run_rejected_step_auth(&t).await
}
