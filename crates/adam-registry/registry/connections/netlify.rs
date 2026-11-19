//! Netlify (`adam add connection/netlify`): Create, deploy, manage, and secure websites on Netlify.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("netlify")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `netlify` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://netlify-mcp.netlify.app/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Netlify: create, deploy, manage, and secure sites.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("netlify"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
