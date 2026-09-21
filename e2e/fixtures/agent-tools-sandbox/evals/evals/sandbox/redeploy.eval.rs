#[adam::eval(description: "Sandbox: a parked session adopts request-serving deployments, preserving or rotating its workspace according to the sandbox version.")]
async fn redeploy(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    return Err(t.skip(
        "eve's own eval self-skips everywhere except a dedicated `e2e-vercel` CI workflow \
         (requires EVE_E2E_REDEPLOY_ALIAS plus Vercel credentials and drives `pnpm exec vc \
         deploy`/`vc alias set` to redeploy and repoint a Vercel alias mid-test). adam is \
         self-hosted, not Vercel-deployed (the plan drops the Vercel dependency entirely), so \
         this eval's premise (redeploying to a Vercel alias and observing sandbox-key rotation \
         across deployments) has no adam equivalent to port.",
    ));
}
