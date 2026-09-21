// The agent-memory e2e fixture: one agent, two memory slots (`memory/file.rs`'s
// `fileMemory()`-equivalent and `memory/profile.rs`'s hand-authored custom provider), the
// scripted mock model. Proves both `adam-memory` dispatch shapes end to end: the file provider's
// advertised `file__save_memory` tool persisting and recalling across brand-new sessions, and a
// custom provider's `turn.started` recall plus its own advertised `profile__save` tool.
adam::agent! {
    description: "Tests eve's first-class memory lifecycle with a file provider and a custom provider.",
    model: e2e_config::e2e_model("agent-memory"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 200_000,
    limits: { session_timeout_ms: 3_600_000 },
}
