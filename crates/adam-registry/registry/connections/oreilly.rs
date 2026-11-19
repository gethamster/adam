//! O'Reilly (`adam add connection/oreilly`): Discover O'Reilly's expert learning content.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("oreilly")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `oreilly` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://api.oreilly.com/api/content-discovery/v1/mcp/".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "O'Reilly: search books, courses, and learning content.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("oreilly"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
