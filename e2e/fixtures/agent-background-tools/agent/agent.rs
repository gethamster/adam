// Port of eve's `agent-background-tools` fixture: generic background-tool execution + task
// receipts. eve scripts a programmatic JS mock responder (`e2eAgentConfig({ mock: respond })`);
// adam has no equivalent programmatic-mock-model authoring surface, so the same branching is
// reproduced as an ordered `mock.json` script instead (see mock.json and the per-eval comments
// in evals/evals/*.eval.rs for exactly how each branch maps to queue entries). The fixture's
// `evals.config.rs` pins `max_concurrency: 1` (mirroring eve's `evals.config.ts`) so the shared
// mock queue is consumed in a stable, one-eval-at-a-time order.
adam::agent! {
    description: "Test agent for generic background tools.",
    model: e2e_config::e2e_model("agent-background-tools"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 1_000_000,
}
