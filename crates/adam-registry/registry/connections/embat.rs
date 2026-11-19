//! Embat (`adam add connection/embat`): Ask Embat about cash, debt, payments, and accounting.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("embat")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `embat` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://tellme.embat.io/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Embat: cash, debt, payments, and accounting.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("embat"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
