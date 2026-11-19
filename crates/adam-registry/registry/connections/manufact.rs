//! Manufact (`adam add connection/manufact`): Deploy and monitor MCP servers with Manufact.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("manufact")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `manufact` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.manufact.com/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Manufact: deploy and monitor MCP servers.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("manufact"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
