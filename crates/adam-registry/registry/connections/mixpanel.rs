//! Mixpanel (`adam add connection/mixpanel`): Analyze, query, and manage your Mixpanel data.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("mixpanel")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `mixpanel` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.mixpanel.com/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Mixpanel: analyze, query, and manage analytics data.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("mixpanel"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
