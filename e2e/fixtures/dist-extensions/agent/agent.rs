// The `dist-extensions` e2e fixture: a consuming agent that mounts two registry-style,
// distribution-only extensions (gadget-extension, gizmo-extension) with bare re-exports.
//
// Port of eve's `e2e/fixtures/dist-extensions/agent/agent.ts`. See the sibling `extensions`
// fixture's `agent/agent.rs` for why this fixture's `mock.json` scripts a fixed call sequence
// instead of eve's programmatic `mock-responder.ts`.
adam::agent! {
    description: "Mounts registry-style dist-only gadget and gizmo extensions.",
    model: e2e_config::e2e_model("dist-extensions"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 200_000,
    limits: { session_timeout_ms: 3_600_000 },
    reasoning: "high",
}
