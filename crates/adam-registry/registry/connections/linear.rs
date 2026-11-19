//! Linear (`adam add connection/linear`): Issues, projects, cycles, and comments via Linear's MCP
//! server.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("linear")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `linear` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.linear.app/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Linear workspace: issues, projects, cycles, and comments.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("linear"),
        )),
        // For app-scoped authentication, replace the auth block above with:
        // auth: Some(adam::ConnectionAuthDefinition::Provider(
        //     adam::connections::app_broker_authorization("linear"),
        // )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
