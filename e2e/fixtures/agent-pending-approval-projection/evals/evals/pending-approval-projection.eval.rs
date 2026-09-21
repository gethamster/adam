/// A newer user correction supersedes the model-visible pending-approval projection --
/// eve's `pending-approval-projection.eval.ts`.
///
/// eve tags this eval `real-model`, and reading the source explains why: it sends one turn whose
/// `clientContext` carries a synthetic, stale `[Pending approvals]` notice (mimicking the
/// framework's own `PENDING_APPROVALS_LABEL` projection of a genuinely pending tool-approval
/// request) alongside a newer, authoritative user correction, then asserts the model resolves the
/// conflict correctly: it emits `emit-revised-change-plan` with the *corrected* target and never
/// touches `ask_question`. That is a judgment call a real model makes by reading both signals and
/// picking the authoritative one -- there is no deterministic branch to script.
///
/// adam's `ADAM_MOCK_SCRIPT` catalog (`crates/adam/src/models.rs::mock::ScriptedReply`) is a
/// plain ordered reply queue with no visibility into the request content at all, so any mock
/// reply we script here would make the eval pass unconditionally, regardless of whether
/// `client_context` / pending-approval-projection rendering is implemented correctly. That is not
/// exercising the behavior eve's eval exists to check, so it is `t.skip`-ped rather than authored
/// as a vacuous pass. The agent, its tool (`agent/tools/emit-revised-change-plan.rs`) and
/// instructions are still fully ported for authored-surface parity.
#[adam::eval(
    description: "A newer user correction supersedes the model-visible pending-approval projection."
)]
async fn pending_approval_projection(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "eve tags this eval `real-model`: it depends on a real model correctly disambiguating a \
         stale synthetic `[Pending approvals]` clientContext notice from a newer authoritative \
         user correction, a judgment call with no deterministic branch to script. adam's \
         ADAM_MOCK_SCRIPT catalog (crates/adam/src/models.rs::mock::ScriptedReply) is a plain \
         ordered reply queue with no visibility into request content, so any scripted reply would \
         make this eval pass unconditionally without exercising the behavior it exists to check.",
    ))
}
