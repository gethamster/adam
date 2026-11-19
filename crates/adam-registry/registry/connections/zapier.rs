//! Zapier (`adam add connection/zapier`): Automate workflows across thousands of apps.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("zapier")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `zapier` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.zapier.com/api/v1/connect".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Zapier: run and manage automations across apps.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("zapier"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
