//! Stripe (`adam add connection/stripe`): Payment processing and financial infrastructure tools.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("stripe")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `stripe` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.stripe.com".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Stripe: payments, customers, billing, and financial infrastructure.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("stripe"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
