//! `define_mcp_client_connection` (`public/definitions/connections/mcp.ts`).

use std::sync::Arc;

pub use adam_definitions::connection::McpClientConnectionDefinition;
use adam_definitions::connection::{ConnectionAuthDefinition, ConnectionDefinition};

use crate::validate_authorization::{AuthorizationSpec, normalize_authorization_spec};

/// Defines an MCP client connection.
///
/// The connection's runtime name is derived from its filename (the slug under
/// `agent/connections/`, without the extension): a connection authored at
/// `agent/connections/linear.rs` is registered as `"linear"`.
///
/// eve validates the authored `auth` object here — in particular the "both-or-neither"
/// constraint for `startAuthorization`/`completeAuthorization`. adam's [`ConnectionAuthDefinition`]
/// makes those states unrepresentable, so the equivalent check runs in
/// [`mcp_client_connection_auth`] for authors who build an [`AuthorizationSpec`] dynamically.
pub fn define_mcp_client_connection(
    definition: McpClientConnectionDefinition,
) -> Arc<ConnectionDefinition> {
    Arc::new(ConnectionDefinition::Mcp(definition))
}

/// Validates and normalizes an authored auth spec for `define_mcp_client_connection`.
pub fn mcp_client_connection_auth(
    spec: &AuthorizationSpec,
) -> Result<ConnectionAuthDefinition, String> {
    normalize_authorization_spec(Some(spec), "defineMcpClientConnection:", "auth")
        .map(ConnectionAuthDefinition::Provider)
}

#[cfg(test)]
mod tests {
    use adam_definitions::connection::{
        ConnectionProtocol, CredentialOwner, GetTokenFn, TokenResult, ToolFilter,
    };

    use super::*;

    fn definition(auth: Option<ConnectionAuthDefinition>) -> McpClientConnectionDefinition {
        McpClientConnectionDefinition {
            url: "https://mcp.linear.app/mcp".into(),
            protocol_version_discovery: None,
            forward_principal: None,
            description: "Linear".into(),
            auth,
            instance_key: None,
            approval: None,
            headers: None,
            tool_call: None,
            tools: Some(ToolFilter::Allow(vec!["list_issues".into()])),
        }
    }

    fn get_token_fn() -> GetTokenFn {
        std::sync::Arc::new(|_request| {
            Box::pin(async {
                Ok(TokenResult {
                    token: "t".into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        })
    }

    #[test]
    fn stamps_the_mcp_protocol_and_definition_key() {
        let connection = define_mcp_client_connection(definition(None));
        assert_eq!(connection.protocol(), ConnectionProtocol::Mcp);
        assert_eq!(
            connection.definition_key().0,
            r#"connection:["https://mcp.linear.app/mcp","Linear"]"#
        );
    }

    #[test]
    fn keeps_the_authored_fields() {
        let connection = define_mcp_client_connection(definition(None));
        assert_eq!(connection.description(), "Linear");
        assert_eq!(connection.authorization_url(), "https://mcp.linear.app/mcp");
    }

    #[test]
    fn validates_an_authored_auth_spec() {
        let valid = mcp_client_connection_auth(&AuthorizationSpec::get_token(get_token_fn()))
            .expect("normalized");
        let ConnectionAuthDefinition::Provider(provider) = valid else {
            panic!("a provider");
        };
        assert_eq!(provider.credential_owner(), CredentialOwner::App);

        let Err(error) = mcp_client_connection_auth(
            &AuthorizationSpec::get_token(get_token_fn()).with_display_name(""),
        ) else {
            panic!("rejected");
        };
        assert!(error.starts_with("defineMcpClientConnection: "), "{error}");
    }
}
