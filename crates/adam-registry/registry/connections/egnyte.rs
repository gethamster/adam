//! Egnyte (`adam add connection/egnyte`): Securely access and analyze Egnyte content.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("egnyte")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `egnyte` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp-server.egnyte.com/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Egnyte: search, access, and analyze governed content.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("egnyte"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
