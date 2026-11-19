//! Postman (`adam add connection/postman`): Give API context to your coding agents with Postman.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("postman")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `postman` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.postman.com/minimal".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Postman: APIs, collections, and workspaces.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("postman"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
