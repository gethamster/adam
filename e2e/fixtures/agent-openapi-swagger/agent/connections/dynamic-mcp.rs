//! A session-scoped dynamic MCP connection (`agent/connections/dynamic-mcp.ts`). The URL is
//! deliberately non-routable (`*.invalid`); the connection only needs to be discoverable by
//! `connection_search`, which `evals/evals/dynamic-mcp-connection.eval.rs` checks without ever
//! calling one of its tools.

adam::dynamic!(connections resolve_dynamic_mcp);

async fn resolve_dynamic_mcp(
    _ctx: adam::DynamicResolveContext,
) -> Result<adam::DynamicConnectionResult, anyhow::Error> {
    let connection =
        adam_connections::define_mcp_client_connection(adam::McpClientConnectionDefinition {
            url: "https://dynamic-mcp.example.invalid/mcp".to_string(),
            protocol_version_discovery: None,
            forward_principal: None,
            description: "Caller-specific dynamic MCP service.".to_string(),
            auth: None,
            instance_key: None,
            approval: None,
            headers: None,
            tool_call: None,
            tools: None,
        });
    Ok(adam::DynamicConnectionResult::Single((*connection).clone()))
}
