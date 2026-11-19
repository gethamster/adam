//! Which wire protocol a connection definition speaks
//! (`public/definitions/connections/protocol.ts`).
//!
//! eve stamps a `Symbol.for("eve.connection-protocol")` property on the authored object because
//! a plain JavaScript object carries no type. adam's [`ConnectionDefinition`] is an enum, so the
//! marker *is* the variant; these helpers keep eve's call sites readable.

use adam_definitions::connection::{ConnectionDefinition, ConnectionProtocol};

/// Reads the protocol from a connection definition.
pub fn read_connection_protocol(definition: &ConnectionDefinition) -> ConnectionProtocol {
    read_stamped_connection_protocol(definition).unwrap_or(ConnectionProtocol::Mcp)
}

/// Reads the protocol marker without applying the legacy MCP fallback. Dynamic connection
/// resolvers use this to distinguish one branded connection definition from a map of them.
pub fn read_stamped_connection_protocol(
    definition: &ConnectionDefinition,
) -> Option<ConnectionProtocol> {
    Some(definition.protocol())
}

#[cfg(test)]
mod tests {
    use adam_definitions::connection::{
        McpClientConnectionDefinition, OpenApiConnectionDefinition, OpenApiSpecSource,
    };

    use super::*;

    #[test]
    fn reads_the_protocol_each_factory_stamped() {
        let mcp = ConnectionDefinition::Mcp(McpClientConnectionDefinition {
            url: "https://mcp.example.com".into(),
            protocol_version_discovery: None,
            forward_principal: None,
            description: "MCP".into(),
            auth: None,
            instance_key: None,
            approval: None,
            headers: None,
            tool_call: None,
            tools: None,
        });
        let openapi = ConnectionDefinition::OpenApi(OpenApiConnectionDefinition {
            spec: OpenApiSpecSource::Url("https://api.example.com/openapi.json".into()),
            base_url: None,
            description: "API".into(),
            auth: None,
            instance_key: None,
            approval: None,
            headers: None,
            tool_call: None,
            operations: None,
        });
        assert_eq!(read_connection_protocol(&mcp), ConnectionProtocol::Mcp);
        assert_eq!(
            read_connection_protocol(&openapi),
            ConnectionProtocol::OpenApi
        );
        assert_eq!(
            read_stamped_connection_protocol(&openapi),
            Some(ConnectionProtocol::OpenApi)
        );
    }
}
