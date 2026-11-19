//! Make (`adam add connection/make`): Run Make scenarios and manage your Make account.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("make")`): the first tool
//! call runs the consent flow against the server's discovered authorization server and stores each
//! user's own grant under the `make` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.make.com".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Make: run scenarios and manage automations.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("make"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
