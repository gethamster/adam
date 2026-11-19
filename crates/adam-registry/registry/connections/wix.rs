//! Wix (`adam add connection/wix`): Manage and build sites and apps on Wix.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("wix")`): the first tool
//! call runs the consent flow against the server's discovered authorization server and stores each
//! user's own grant under the `wix` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.wix.com/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Wix: manage and build sites and apps.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("wix"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
