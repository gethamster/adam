// A local, single-tool MCP server the e2e test spawns for itself (see `tests/http_session.rs`).
// The URL is a test seam (`HELPER_MCP_URL`) so each spawned server process points at its own
// ephemeral in-test `rmcp` server instead of a fixed address.
adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: helper_mcp_url(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "A tiny in-test MCP server exposing one greeting tool.".to_string(),
        auth: None,
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}

fn helper_mcp_url() -> String {
    std::env::var("HELPER_MCP_URL").unwrap_or_else(|_| "http://127.0.0.1:1/mcp".to_string())
}
