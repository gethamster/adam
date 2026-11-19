//! Ticket Tailor (`adam add connection/ticket-tailor`): Manage tickets, orders, and events with
//! Ticket Tailor.
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("ticket-tailor")`): the
//! first tool call runs the consent flow against the server's discovered authorization server and
//! stores each user's own grant under the `ticket-tailor` scope.

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.tickettailor.ai/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Ticket Tailor: events, tickets, and orders.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("ticket-tailor"),
        )),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
