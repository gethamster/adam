//! Webflow (`adam add connection/webflow`): Manage Webflow CMS, pages, assets, and sites.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("webflow")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `webflow` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.webflow.com/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Webflow: CMS items, pages, assets, and sites.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("webflow"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
