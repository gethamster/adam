//! PostHog (`adam add connection/posthog`): Query, analyze, and manage your PostHog insights.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("posthog")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `posthog` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.posthog.com/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "PostHog: insights, events, and feature flags.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("posthog"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
