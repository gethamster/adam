// Port of eve's `agent-background-tools` fixture: generic background-tool execution + task
// receipts. eve scripts a programmatic JS mock responder (`e2eAgentConfig({ mock: respond })`);
// adam has no equivalent programmatic-mock-model authoring surface, so the same branching is
// reproduced as a `mock.json` script instead: each eval's session selects its own entries by a
// `whenUserMessageIncludes` marker from its opening message, and indexes them per session. The
// fixture's `evals.config.rs` pins `max_concurrency: 1`, mirroring eve's `evals.config.ts`.
adam::agent! {
    description: "Test agent for generic background tools.",
    model: e2e_config::e2e_model("agent-background-tools"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 1_000_000,
}
