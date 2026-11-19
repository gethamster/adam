//! Local Falcon (`adam add connection/local-falcon`): AI visibility and local search intelligence.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("local-falcon")`): the
//! first tool call runs the consent flow against the server's discovered authorization server and
//! stores each user's own grant under the `local-falcon` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.localfalcon.com".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Local Falcon: local search rankings and AI visibility reports.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("local-falcon"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
