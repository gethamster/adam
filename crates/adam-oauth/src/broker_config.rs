//! OAuth broker configuration and durable authorization resume values.
//!
//! Public types remain re-exported from `broker` to preserve existing callers.
use crate::routes::oauth_callback_redirect_uri;
use adam_definitions::connection::CredentialOwner;
use serde::{Deserialize, Serialize};

/// The endpoints one provider exposes, from static configuration or discovery.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderEndpoints {
    pub issuer: String,
    pub authorization_endpoint: String,
    pub token_endpoint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_authorization_endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registration_endpoint: Option<String>,
    #[serde(default)]
    pub scopes: Vec<String>,
}

/// How one broker instance is wired.
#[derive(Clone, Debug)]
pub struct BrokerConfig {
    /// The authorization scope: a connection name, or a tool's auth key. Keys the token vault.
    pub scope: String,
    /// Human-readable provider name for the sign-in challenge.
    pub display_name: Option<String>,
    /// Deployment base URL; the stable redirect is derived from it.
    pub public_url: String,
    /// The protected resource (an MCP server URL) discovery starts from, and the RFC 8707
    /// resource indicator sent with the grant.
    pub resource: Option<String>,
    /// Statically configured endpoints; discovery runs when this is `None`.
    pub endpoints: Option<ProviderEndpoints>,
    /// Pre-provisioned client credentials; dynamic client registration runs when this is `None`.
    pub client_id: Option<String>,
    pub client_secret: Option<String>,
    /// The client registration's issuer, supplied by the application. Resource discovery
    /// cannot establish ownership of an existing confidential client.
    pub client_issuer: Option<String>,
    pub scopes: Vec<String>,
    pub credential_owner: CredentialOwner,
    /// How long an authorization attempt stays pending. Defaults to ten minutes.
    pub authorization_ttl_ms: u64,
    /// Treat a token as expired this long before its stated expiry. Defaults to one minute.
    pub expiry_skew_ms: u64,
}

impl BrokerConfig {
    pub fn new(scope: impl Into<String>, public_url: impl Into<String>) -> Self {
        Self {
            scope: scope.into(),
            display_name: None,
            public_url: public_url.into(),
            resource: None,
            endpoints: None,
            client_id: None,
            client_secret: None,
            client_issuer: None,
            scopes: Vec::new(),
            credential_owner: CredentialOwner::User,
            authorization_ttl_ms: 10 * 60 * 1_000,
            expiry_skew_ms: 60 * 1_000,
        }
    }

    pub fn with_display_name(mut self, display_name: impl Into<String>) -> Self {
        self.display_name = Some(display_name.into());
        self
    }

    pub fn with_resource(mut self, resource: impl Into<String>) -> Self {
        self.resource = Some(resource.into());
        self
    }

    pub fn with_endpoints(mut self, endpoints: ProviderEndpoints) -> Self {
        self.endpoints = Some(endpoints);
        self
    }

    pub fn with_client(
        mut self,
        client_id: impl Into<String>,
        client_secret: Option<String>,
    ) -> Self {
        self.client_id = Some(client_id.into());
        self.client_secret = client_secret;
        self
    }

    pub fn with_client_issuer(mut self, issuer: impl Into<String>) -> Self {
        self.client_issuer = Some(issuer.into());
        self
    }

    pub fn with_scopes(mut self, scopes: Vec<String>) -> Self {
        self.scopes = scopes;
        self
    }

    pub fn with_credential_owner(mut self, credential_owner: CredentialOwner) -> Self {
        self.credential_owner = credential_owner;
        self
    }

    /// The stable redirect registered with the provider.
    pub fn redirect_uri(&self) -> String {
        oauth_callback_redirect_uri(&self.public_url)
    }
}

/// The value journaled across the park so `complete_authorization` finds its pending row.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrokerResume {
    pub state: String,
}
