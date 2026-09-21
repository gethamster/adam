// The connections e2e fixture: one agent with one MCP connection pointed at an in-test `rmcp`
// server (see `tests/http_session.rs`), the scripted mock model. Proves the connections tier end
// to end: `connection_search` discovers the connection's one tool, and the model then calls it by
// its qualified name (`helper__greet`), routing through `adam-connections`' MCP client to the
// live in-test server.
adam::agent! {
    description: "Searches its connections and calls the discovered MCP tool.",
    model: e2e_config::e2e_model("root"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 200_000,
    limits: { session_timeout_ms: 3_600_000 },
}
