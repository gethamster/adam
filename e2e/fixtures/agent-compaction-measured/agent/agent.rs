// Adapted from eve's `agent-compaction-measured/agent/agent.ts`: proves compaction triggers off
// provider-*measured* input-token usage even when the character/estimate-based token count of
// the actual conversation stays small. The mock model is registered from a custom
// `src/main.rs`; see that file for why.
adam::agent! {
    description: "Verifies compaction driven by provider-measured usage rather than character-estimated context pressure.",
    model: e2e_config::e2e_model("measured"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 100_000,
    compaction: { threshold_percent: 0.2 },
}
