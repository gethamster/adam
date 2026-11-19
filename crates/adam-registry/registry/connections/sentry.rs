//! Sentry (`adam add connection/sentry`): Search, query, and debug errors intelligently.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("sentry")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `sentry` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.sentry.dev/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Sentry: search, query, and debug errors and issues.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("sentry"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
