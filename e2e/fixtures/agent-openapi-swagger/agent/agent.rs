// The agent-openapi-swagger e2e fixture: OpenAPI/Swagger connections (one plain, one
// approval-gated) against a fixture-owned Swagger 2.0 document served by this same running
// server (see `agent/channels/petstore.rs`), plus a session-scoped dynamic OpenAPI connection
// and a session-scoped dynamic MCP connection (`agent/connections/dynamic-catalog.rs`,
// `agent/connections/dynamic-mcp.rs`).
//
// eve's `agent/agent.ts` builds its mock reply programmatically (`e2eAgentConfig({ mock })`),
// branching on `lastUserMessage`/`toolResults`/`tools` at request time. adam's mock model has no
// per-request branching over live framework state such as a tool's description (`mock.json` is a
// name-scoped script; see `crates/adam/src/models.rs::mock::ScriptedReply`), but it *does* let a
// script branch per session on that session's opening user message
// (`whenUserMessageIncludes`), which is enough to reproduce this fixture's two distinct
// `*_E2E` marker flows deterministically — see `mock.json`.
adam::agent! {
    description: "Searches its connections for the Petstore OpenAPI operation and calls it; exercises approval-gated OpenAPI operations and session-scoped dynamic OpenAPI/MCP connections.",
    model: e2e_config::e2e_model("agent-openapi-swagger"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 200_000,
    limits: { session_timeout_ms: 3_600_000 },
    reasoning: "high",
}
