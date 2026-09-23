// Dynamic model smoke: runtime catalog metadata is reusable across turns.
//
// eve tags this eval `real-model` (`catalog-cache.eval.ts`): its "[model: catalog]" branch returns
// the bare matrix model with no `modelContextWindowTokens`, so the step resolver must fetch the
// context window from the AI Gateway catalog and cache it in durable state for the second turn.
// A mock model is not in that catalog, so on the mock world the selection fails exactly as eve's
// would ("AI Gateway did not provide context window metadata"), which is why eve's mock-world
// suites exclude the `real-model` tag. adam's agent-model fixture is mock-only (its resolver
// selects `adam::models::mock(..)` instances, see `agent/agent.rs`), so the eval skips.
#[adam::eval(
    description: "Dynamic model smoke: runtime catalog metadata is reusable across turns.",
    tags: ["real-model"]
)]
async fn catalog_cache(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "tagged real-model in eve: the \"[model: catalog]\" selection omits \
         modelContextWindowTokens, so the runtime must read the context window from the AI \
         Gateway model catalog (crates/adam-runtime/src/model.rs \
         resolve_runtime_model_selection) and reuse the cached metadata on the next turn. The \
         fixture's resolver selects a scripted mock model \
         (adam::models::mock(\"agent-model-catalog\")), which no catalog lists, so selection \
         fails with MODEL_SELECTION_FAILED on the mock world, exactly as it would in eve.",
    ))
}
