// Adapted from eve's `agent-prompt-cache/agent/agent.ts`. eve's `e2eAgentConfig()` resolves to
// the real matrix model under test (an Anthropic model, when the fixture pins
// `providerOptions: { gateway: { only: ["anthropic"] } }` to measure its native cache reuse);
// both evals in `evals/parallel-review.eval.rs` are tagged `real-model` in eve and are
// `t.skip`-ped here (no live provider credentials in this sandbox's mock-only e2e harness), so
// the exact model reference below is a structural stand-in, not something any currently-wired
// eval exercises.
adam::agent! {
    description: "Helps Alice and Bob prepare purchasing reviews for a community centre event.",
    model: adam::models::anthropic::default(),
    reasoning: "high",
    limits: {
        session_usage: adam::SessionUsageLimit::new(|usage| Ok(usage.window.input_tokens >= 300_000)),
    },
}
