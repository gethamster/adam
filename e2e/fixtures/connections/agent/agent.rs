// One MCP connection points at the real in-test server in tests/http_session.rs.
// The scripted model uses connection_search, then connection_execute with its discovered pair.
// helper__greet is retained as a nested action observation, not a newly advertised model tool.
adam::agent! {
    description: "Searches its connections and calls the discovered MCP tool.",
    model: e2e_config::e2e_model("root"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 200_000,
    limits: { session_timeout_ms: 3_600_000 },
}
