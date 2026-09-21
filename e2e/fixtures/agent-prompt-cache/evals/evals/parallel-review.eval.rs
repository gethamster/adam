//! Mirrors eve's `evals/parallel-review.eval.ts`, which `.map()`s one definition over
//! `["first", "later"]` into two real-model evals (whether the review packet is the session's
//! first message or arrives after an earlier planning turn). Ported here as two named functions
//! rather than a loop, since adam's eval id is derived per `#[adam::eval]` function within a
//! file (`<file-id>/<function-name>`) rather than by array index; see
//! `crates/adam-evals/src/registry.rs`.
#[adam::eval(
    description: "Real provider cache hits survive five parallel reviews (first turn).",
    tags: ["real-model"]
)]
async fn first(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "eve tags both evals in this file real-model: they measure a live Anthropic provider's native prompt-cache reuse (cacheReadTokens >= 98% of the preceding request's input tokens) across five parallel subagent reviewers using process.env.EVE_E2E_MODEL, the matrix model. adam_protocol::TokenUsage (crates/adam-protocol/src/token_usage.rs) does carry cache_read_tokens/cache_write_tokens end to end, so the plumbing exists, but there is no live provider credential in this sandbox's mock-only e2e harness to actually produce them, and adam::model::MockModel cannot fabricate a believable cache-hit ratio.",
    ))
}

#[adam::eval(
    description: "Real provider cache hits survive five parallel reviews (later turn).",
    tags: ["real-model"]
)]
async fn later(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "eve tags both evals in this file real-model: they measure a live Anthropic provider's native prompt-cache reuse (cacheReadTokens >= 98% of the preceding request's input tokens) across five parallel subagent reviewers using process.env.EVE_E2E_MODEL, the matrix model. adam_protocol::TokenUsage (crates/adam-protocol/src/token_usage.rs) does carry cache_read_tokens/cache_write_tokens end to end, so the plumbing exists, but there is no live provider credential in this sandbox's mock-only e2e harness to actually produce them, and adam::model::MockModel cannot fabricate a believable cache-hit ratio.",
    ))
}
