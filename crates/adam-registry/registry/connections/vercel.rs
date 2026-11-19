//! Vercel (`adam add connection/vercel`): Manage Vercel projects, deployments, and logs through
//! Vercel's MCP server.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("vercel")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `vercel` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.vercel.com".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Vercel: manage projects and deployments, inspect logs, and search documentation.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("vercel"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
