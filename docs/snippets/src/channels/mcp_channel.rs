//! Backing code for `docs/channels/mcp.md`.

use adam::channels::auth::{
    OAuthResourceOptions, VerifyOidcConfig, local_dev, none, oauth_resource, oidc,
};
use adam::channels::mcp::BoxError;
use adam::channels::mcp::channel::{McpChannelInput, mcp_channel};
use adam_channel::compiled_channel::Channel;

fn base_input(auth: adam::channels::auth::AuthList) -> McpChannelInput {
    McpChannelInput {
        auth,
        route: None,
        agent_name: "my-agent".to_string(),
        agent_description: None,
        agent: None,
        tools: None,
        trusted_forwarders: None,
        server_version: env!("CARGO_PKG_VERSION").to_string(),
    }
}

/// `agent/channels/mcp.rs`: development-only auth. Accepts a synthetic local principal under
/// `adam dev` / `serve --dev` and rejects all requests otherwise (`local_dev()` checks the
/// running environment, not the request hostname).
pub fn mcp_channel_dev_only() -> Result<Channel, BoxError> {
    mcp_channel(base_input(vec![local_dev()]))
}

/// `agent/channels/mcp.rs` with the route overridden from the default `/eve/v1/mcp`.
pub fn mcp_channel_with_custom_route() -> Result<Channel, BoxError> {
    let mut input = base_input(vec![local_dev()]);
    input.route = Some("/mcp".to_string());
    mcp_channel(input)
}

/// `agent/channels/mcp.rs` configured as an OAuth protected resource (RFC 9728), so an MCP
/// client can open an interactive sign-in flow. `oauth_resource` decorates an inbound `AuthFn`
/// with protected-resource metadata; it does not issue tokens or run an authorization server.
pub fn mcp_channel_with_interactive_oauth() -> Result<Channel, BoxError> {
    let issuer = "https://auth.example.com".to_string();
    let resource = "https://agent.example.com/eve/v1/mcp".to_string();

    let authenticate = oidc(VerifyOidcConfig {
        audiences: vec![resource.clone()],
        issuer: issuer.clone(),
        discovery_url: None,
        clock_skew_seconds: None,
        subjects: None,
        claims: None,
    });

    let auth = oauth_resource(
        vec![authenticate],
        OAuthResourceOptions {
            metadata_path: None,
            resource: Some(resource),
            scopes: Some(vec!["agent:invoke".to_string()]),
            authorization_servers: vec![issuer],
        },
    )?;

    mcp_channel(base_input(vec![auth]))
}

/// `agent/channels/mcp.rs` deliberately public. Every caller shares the anonymous principal, so
/// invocation IDs become bearer capabilities until workflow retention expires.
pub fn mcp_channel_public() -> Result<Channel, BoxError> {
    mcp_channel(base_input(vec![none()]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channels_build() {
        assert!(mcp_channel_dev_only().is_ok());
        assert!(mcp_channel_with_custom_route().is_ok());
        assert!(mcp_channel_public().is_ok());
        assert!(mcp_channel_with_interactive_oauth().is_ok());
    }
}

/// Publish compiled authored tools without the durable `agent_*` tools.
pub fn mcp_channel_authored_tools_only() -> Result<Channel, BoxError> {
    let mut input = base_input(vec![local_dev()]);
    input.agent = Some(false);
    input.tools = Some(true);
    mcp_channel(input)
}

/// Accept a precisely authenticated router's user assertion for published authored tools.
pub fn mcp_channel_forwarded_tools() -> Result<Channel, BoxError> {
    let mut input = base_input(vec![oidc(VerifyOidcConfig {
        audiences: vec!["https://agent.example.com/eve/v1/mcp".into()],
        issuer: "https://idp.example.com".into(),
        discovery_url: None,
        clock_skew_seconds: None,
        subjects: None,
        claims: None,
    })]);
    input.tools = Some(true);
    input.trusted_forwarders = Some(adam_channel::forwarded_principal::trusted_forwarders(
        |forwarder, assertion| async move {
            Ok(forwarder.authenticator == "oidc"
                && forwarder.issuer.as_deref() == Some("https://idp.example.com")
                && forwarder.principal_id == "router-deployment"
                && assertion.principal.as_ref().is_some_and(|principal| {
                    principal.current.principal_type == "user"
                        && principal.initiator.principal_type == "user"
                }))
        },
    ));
    mcp_channel(input)
}
