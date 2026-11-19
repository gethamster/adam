//! Natural (`adam add connection/natural`): Send, request, and manage payments with Natural.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("natural")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `natural` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.natural.com/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Natural: agentic payments — send and request payments, check balances, and move funds.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("natural"),
        )),
        // Natural moves real money. To require human approval for every tool call, set:
        // approval: Some(adam::Approval::always()),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
