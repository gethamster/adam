// Adapted from eve's `agent-compaction-envelope/agent/agent.ts`: exercises request-envelope
// compaction — growing *authored instructions* and an *expanding tool catalog* (not extra chat
// history) push the model-reported input-token usage over the compaction threshold. The mock
// model is registered from a custom `src/main.rs` (not the `ADAM_MOCK_SCRIPT` JSON catalog
// `hello`/`memory` use) because it must branch on request content; see `src/main.rs`.
adam::agent! {
    description: "Verifies request-envelope compaction driven by growing instructions and tool schemas.",
    model: e2e_config::e2e_model("envelope"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 50_000,
    compaction: { threshold_percent: 0.2 },
}
