//! Neon (`adam add connection/neon`): Manage Neon projects, run queries, and make schema changes.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("neon")`): the first tool
//! call runs the consent flow against the server's discovered authorization server and stores one
//! app-owned grant shared by every caller under the `neon` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.neon.tech/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Neon: manage projects, run queries, and make schema changes.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::app_broker_authorization("neon"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
