//! Backing code for `docs/connections/overview.md`.

use std::sync::Arc;

use adam::approval::{always, once};
use adam_connections::definitions::mcp::define_mcp_client_connection;
use adam_definitions::connection::{
    ConnectionDefinition, CredentialOwner, GetTokenFn, McpClientConnectionDefinition, TokenResult,
};

fn linear_get_token() -> GetTokenFn {
    Arc::new(|_request| {
        Box::pin(async {
            let token = std::env::var("LINEAR_API_TOKEN").unwrap_or_default();
            Ok(TokenResult {
                token,
                expires_at: None,
                provider_subject: None,
            })
        })
    })
}

/// `agent/connections/linear.rs` with a static app-owned token
/// (`ConnectionAuthDefinition::Provider` wrapping a `GetTokenFn`-backed `Authorization`).
///
/// This is illustrative of the shape; adam's `Authorization` is a trait
/// (`adam_definitions::connection::Authorization`), not a plain struct literal the way eve's
/// `{ credentialOwner, getToken }` object is — a real project builds a small struct implementing
/// `Authorization` (or uses whatever convenience constructor `adam-connections` ships; check
/// `crates/adam-connections/src/definitions/mcp.rs` and neighboring files for the current one)
/// rather than constructing `ConnectionAuthDefinition::Provider` by hand as shown here.
pub fn linear_connection() -> Arc<ConnectionDefinition> {
    define_mcp_client_connection(McpClientConnectionDefinition {
        url: "https://mcp.linear.app/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Linear workspace.".to_string(),
        auth: None, // see the doc comment above; a real app supplies a `Provider(..)` here.
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}

/// `agent/connections/local.rs`: no auth at all, for an intentionally public or loopback server.
pub fn local_dev_connection() -> Arc<ConnectionDefinition> {
    define_mcp_client_connection(McpClientConnectionDefinition {
        url: "http://localhost:3001/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Local dev server.".to_string(),
        auth: None,
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    })
}

/// `agent/connections/linear.rs` gated on approval the first time it runs in a session.
pub fn linear_connection_with_approval() -> Arc<ConnectionDefinition> {
    define_mcp_client_connection(McpClientConnectionDefinition {
        url: "https://mcp.linear.app/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Linear workspace.".to_string(),
        auth: None,
        instance_key: None,
        approval: Some(once()),
        headers: None,
        tool_call: None,
        tools: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connections_build() {
        assert!(matches!(*linear_connection(), ConnectionDefinition::Mcp(_)));
        assert!(matches!(
            *local_dev_connection(),
            ConnectionDefinition::Mcp(_)
        ));
        assert!(matches!(
            *linear_connection_with_approval(),
            ConnectionDefinition::Mcp(_)
        ));
        let _ = always();
        let _ = once();
        let _: CredentialOwner = CredentialOwner::App;
    }
}
