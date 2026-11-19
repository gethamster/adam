//! Honeycomb (`adam add connection/honeycomb`): Explore traces and run queries through Honeycomb's
//! MCP server.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("honeycomb")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `honeycomb` scope.
//!
//! eve exchanges a JWT bearer assertion for the caller's email (`principalToSubject`); adam's
//! broker has no JWT-bearer grant, so this connection uses the interactive OAuth flow instead.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.honeycomb.io/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Honeycomb: explore traces, run queries, and inspect datasets.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("honeycomb"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
