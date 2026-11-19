//! Airtable (`adam add connection/airtable`): Bases, tables, and records through Airtable's MCP
//! server.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("airtable")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `airtable` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.airtable.com/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Airtable: bases, tables, and records.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("airtable"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
