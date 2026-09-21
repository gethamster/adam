// The Phase 3 HTTP-gate fixture: one agent, one tool, the scripted mock model.
//
// `adam::models::mock("hello")` resolves through the process-local mock registry, which the
// binary fills at boot from the catalog named by `ADAM_MOCK_SCRIPT` (see `mock.json`), so every
// turn is byte-deterministic and no provider is ever contacted.
adam::agent! {
    description: "Greets, and echoes text through its one tool.",
    model: e2e_config::e2e_model("hello"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 200_000,
    limits: { session_timeout_ms: 3_600_000 },
}
