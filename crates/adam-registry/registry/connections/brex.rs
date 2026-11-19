//! Brex (`adam add connection/brex`): Expenses, cards, and cash through Brex's finance automation.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("brex")`): the first tool
//! call runs the consent flow against the server's discovered authorization server and stores each
//! user's own grant under the `brex` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://api.brex.com/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Brex: expenses, cards, budgets, and cash.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("brex"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
