// The agent-tools e2e fixture: exercises the authored-tool surface (static tools, dynamic
// tool resolvers, custom channels and an observe-only hook) against one scripted mock model.
//
// eve's `agent/agent.ts` builds its mock reply programmatically (`e2eAgentConfig({ mock })`),
// branching on `request.lastUserMessage` to run two deterministic tool-call loops
// (`callback_identity`, `schema_validate`) and otherwise returning a static text echo. adam's
// mock model has no per-request branching (`mock.json` is one ordered, name-scoped queue —
// see `crates/adam/src/models.rs`), so this fixture's `mock.json` instead scripts the exact
// call sequence every fully-wired eval drives, in the alphabetical discovery order
// `evals/evals.config.rs`'s `max_concurrency: 1` guarantees (see that file's comment and the
// fixture's final report for the eval-by-eval mapping).
adam::agent! {
    description: "Exercises the authored tool surface: static tools, dynamic tool resolvers, custom channels and an observe-only hook.",
    model: e2e_config::e2e_model("agent-tools"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 200_000,
    limits: { session_timeout_ms: 3_600_000 },
    reasoning: "high",
    experimental: {
        workflow: { model_calls_per_step: 3 },
    },
}
