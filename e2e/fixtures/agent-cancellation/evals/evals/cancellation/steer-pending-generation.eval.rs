/// A correction during pending generation produces one corrected answer in the same turn — eve's
/// `steer-pending-generation.eval.ts`.
///
/// eve's own version self-skips unless `EVE_E2E_MODEL === "mock"`, because it depends on the
/// mock model holding an in-flight reply open (`agent/agent.ts` awaits a 30s `setTimeout` before
/// answering "Alice is preparing the 2026 report.") long enough for the eval to steer the turn
/// with a correction before that first reply resolves, proving the superseded generation never
/// publishes. adam's `ADAM_MOCK_SCRIPT` catalog (`mock.json` /
/// `crates/adam/src/models.rs::mock::ScriptedReply`) has no field for delaying a scripted reply
/// at all (only `text`, `toolCalls`, `usage`), so there is no way to hold a reply open long enough
/// to create the steering race this eval depends on.
#[adam::eval(
    description: "A correction during pending generation produces one corrected answer in the same turn.",
    timeout_ms: 120_000
)]
async fn steer_pending_generation(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "requires holding a scripted mock reply open (eve's fixture awaits a 30s setTimeout) so \
         a steer message can land before the original reply resolves. adam's ScriptedReply \
         (crates/adam/src/models.rs) has no delay/latency field, so this eval's race cannot be \
         reproduced with the scripted mock model.",
    ))
}
