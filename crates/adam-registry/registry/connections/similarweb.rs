//! Similarweb (`adam add connection/similarweb`): Real-time web, mobile app, and market data.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("similarweb")`): the
//! first tool call runs the consent flow against the server's discovered authorization server and
//! stores each user's own grant under the `similarweb` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.similarweb.com".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Similarweb: web traffic, app, and market intelligence data.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("similarweb"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
