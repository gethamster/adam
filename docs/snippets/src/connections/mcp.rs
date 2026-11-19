//! Backing code for `docs/connections/mcp.md`.

use std::sync::Arc;

use adam_connections::definitions::mcp::define_mcp_client_connection;
use adam_definitions::connection::{
    ConnectionDefinition, ConnectionToolCallDefinition, McpClientConnectionDefinition,
    ProvidedArgumentValue, ToolFilter,
};

/// `agent/connections/linear.rs`: tool filter narrowing the model-visible surface to two reads.
pub fn linear_read_only() -> Arc<ConnectionDefinition> {
    define_mcp_client_connection(McpClientConnectionDefinition {
        url: "https://mcp.linear.app/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Linear: read issue and project data.".to_string(),
        auth: None,
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: Some(ToolFilter::Allow(vec![
            "search_issues".to_string(),
            "get_issue".to_string(),
        ])),
    })
}

/// `agent/connections/example.rs`: protocol discovery disabled for a server that only speaks the
/// older `initialize` handshake.
pub fn example_without_discovery() -> Arc<ConnectionDefinition> {
    define_mcp_client_connection(McpClientConnectionDefinition {
        url: "https://mcp.example.com/mcp".to_string(),
        protocol_version_discovery: Some(false),
        forward_principal: None,
        description: "Search support cases".to_string(),
        auth: None,
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}

/// `agent/connections/storefront.rs`: an application-owned argument (`meta`) hidden from the
/// model and added to every tool call — the UCP agent-profile pattern eve's page documents.
pub fn storefront_with_provided_argument() -> Arc<ConnectionDefinition> {
    let mut provided = std::collections::BTreeMap::new();
    provided.insert(
        "meta".to_string(),
        ProvidedArgumentValue::Resolver(Arc::new(|_ctx| {
            // `_ctx.session`, `_ctx.tool_name`, and `_ctx.call_id` are available here
            // (`ProvidedArgumentContext`); build the profile URL from the session id your
            // `SessionContext` implementation exposes.
            Box::pin(async move {
                let profile_url = "https://agent.example.com/.well-known/ucp".to_string();
                Ok(adam::serde_json::json!({ "ucp-agent": { "profile": profile_url } }))
            })
        })),
    );

    define_mcp_client_connection(McpClientConnectionDefinition {
        url: "https://store.example.com/api/ucp/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Storefront catalog, carts, checkouts, and orders.".to_string(),
        auth: None,
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: Some(ConnectionToolCallDefinition {
            provided_arguments: Some(provided),
        }),
        tools: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connections_build() {
        assert!(matches!(*linear_read_only(), ConnectionDefinition::Mcp(_)));
        assert!(matches!(
            *example_without_discovery(),
            ConnectionDefinition::Mcp(_)
        ));
        assert!(matches!(
            *storefront_with_provided_argument(),
            ConnectionDefinition::Mcp(_)
        ));
    }
}

/// A receiver that explicitly trusts this deployment to assert the caller's identity.
pub fn receiver_with_forwarded_caller(
    service_auth: adam_definitions::connection::ConnectionAuthDefinition,
) -> Arc<ConnectionDefinition> {
    define_mcp_client_connection(McpClientConnectionDefinition {
        url: "https://receiver.example.com/eve/v1/mcp".into(),
        protocol_version_discovery: None,
        forward_principal: Some(true),
        description: "Receiver's published authored tools".into(),
        auth: Some(service_auth),
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}
