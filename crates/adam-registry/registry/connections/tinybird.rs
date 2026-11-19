//! Tinybird (`adam add connection/tinybird`): Query pipes and data sources in your Tinybird
//! Workspace.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("tinybird")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! one app-owned grant shared by every caller under the `tinybird` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.tinybird.co".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Tinybird: query pipes and data sources, and run SQL. A token grants one Workspace, so add a connection per Workspace.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::app_broker_authorization("tinybird"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
