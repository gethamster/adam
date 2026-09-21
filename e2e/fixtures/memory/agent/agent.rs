// The memory e2e fixture: one agent, one memory slot (`memory/profile.rs`, `fileMemory()` on the
// fs backend), the scripted mock model. Proves `adam-memory`'s dispatchers end to end: a first
// session's turn saves a fact through the provider's dynamically advertised `save_memory` tool,
// and a brand-new second session recalls it at `turn.started`.
adam::agent! {
    description: "Remembers facts about the user across sessions with a file-backed memory provider.",
    model: e2e_config::e2e_model("memory"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 200_000,
    limits: { session_timeout_ms: 3_600_000 },
}
