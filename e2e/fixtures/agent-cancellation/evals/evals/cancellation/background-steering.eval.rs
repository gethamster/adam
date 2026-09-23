/// eve's `background-steering.eval.ts` maps 3 parametrized cases (steering after acknowledgment,
/// steering while the parent also has an active turn, and an unrelated follow-up) over
/// `defineEval`, each tagged `["real-model", "background-steering"]`. eve's own comment explains
/// why: "The parent chooses whether and how to redirect work. A scripted parent would bake an
/// implementation option into the acceptance test." Concretely, the parent prompt
/// ("Call steering-worker exactly once in the background with this exact message: ...") is not
/// matched by any branch of the fixture's own scripted mock responder (`agent/agent.ts`'s
/// `respond()`), so exercising it depends on a real model actually reading and following
/// `agent/instructions.md`'s background-delegation rule. adam's `ADAM_MOCK_SCRIPT` catalog
/// (`mock.json`) is a plain ordered reply queue with no branching/instruction-following behavior
/// at all (see `crates/adam/src/models.rs`), so there is no way to script this deterministically,
/// and adam-evals has no real-provider eval path wired into this fixture. All 3 parametrized eve
/// cases collapse to this one skip (adam's `#[adam::eval]` derives one eval id per file, unlike
/// eve's per-case ids from an array `defineEval` export).
#[adam::eval(
    description: "Background subagent steering requires a real, instruction-following model.",
    timeout_ms: 240_000
)]
async fn background_steering(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "eve tags this eval `real-model`: the parent prompt is not matched by any branch of the \
         fixture's scripted mock responder, so it only works when a real model reads and follows \
         `agent/instructions.md`'s background-delegation rule. adam's ADAM_MOCK_SCRIPT catalog \
         (mock.json) is a plain ordered reply queue with no instruction-following behavior \
         (crates/adam/src/models.rs), and this fixture has no real-provider eval path wired up.",
    ))
}
