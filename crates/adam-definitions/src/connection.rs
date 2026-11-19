//! Connections (`shared/connection-types.ts`, `public/definitions/connections/*`, `tools/auth.ts`).

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_protocol::{AuthAttributes, ConnectionAuthorizationChallenge, JsonValue};
use serde::{Deserialize, Serialize};

use crate::approval::Approval;
use crate::context::SessionContext;
use crate::{BoxError, BoxFuture, DefinitionKey};

/// Credential returned by a connection's `get_token` or `complete_authorization`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenResult {
    pub token: String,
    /// Absolute expiration in milliseconds since the Unix epoch. Advisory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<u64>,
    /// Stable subject of the provider account represented by this credential.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_subject: Option<String>,
}

/// Wire protocol a connection speaks; stamped by the `define_*` factory that produced it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ConnectionProtocol {
    Mcp,
    #[serde(rename = "openapi")]
    OpenApi,
}

/// A single header value: static or resolved per caller.
#[derive(Clone)]
pub enum HeaderValue {
    Static(String),
    Resolver(
        Arc<
            dyn Fn(Arc<dyn SessionContext>) -> BoxFuture<'static, Result<String, BoxError>>
                + Send
                + Sync,
        >,
    ),
}

/// Arbitrary HTTP headers sent with every request to a connection server.
#[derive(Clone)]
pub enum HeadersDefinition {
    Map(BTreeMap<String, HeaderValue>),
    Resolver(
        Arc<
            dyn Fn(
                    Arc<dyn SessionContext>,
                )
                    -> BoxFuture<'static, Result<BTreeMap<String, String>, BoxError>>
                + Send
                + Sync,
        >,
    ),
}

impl HeadersDefinition {
    pub async fn resolve(
        &self,
        ctx: Arc<dyn SessionContext>,
    ) -> Result<BTreeMap<String, String>, BoxError> {
        match self {
            HeadersDefinition::Resolver(f) => f(ctx).await,
            HeadersDefinition::Map(map) => {
                let mut out = BTreeMap::new();
                for (key, value) in map {
                    let resolved = match value {
                        HeaderValue::Static(s) => s.clone(),
                        HeaderValue::Resolver(f) => f(Arc::clone(&ctx)).await?,
                    };
                    out.insert(key.clone(), resolved);
                }
                Ok(out)
            }
        }
    }
}

/// Client-side tool filter applied after listing tools; exactly one of allow/block.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ToolFilter {
    Allow(Vec<String>),
    Block(Vec<String>),
}

impl ToolFilter {
    pub fn permits(&self, name: &str) -> bool {
        match self {
            ToolFilter::Allow(names) => names.iter().any(|n| n == name),
            ToolFilter::Block(names) => !names.iter().any(|n| n == name),
        }
    }
}

/// Framework-resolved identity on whose behalf a connection is authenticating.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum ConnectionPrincipal {
    App,
    User {
        id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        issuer: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        attributes: Option<AuthAttributes>,
    },
}

impl ConnectionPrincipal {
    /// The exact user identity selected by authorization; application principals have no
    /// private-message recipient. Empty user identities fail closed.
    pub fn user_id(&self) -> Option<&str> {
        match self {
            Self::User { id, .. } if !id.trim().is_empty() => Some(id),
            _ => None,
        }
    }

    /// Stable cache key: `"app"`, or the JSON tuple of issuer and id for a user.
    pub fn key(&self) -> String {
        match self {
            ConnectionPrincipal::App => "app".to_string(),
            ConnectionPrincipal::User { id, issuer, .. } => {
                serde_json::to_string(&serde_json::json!(["user", issuer, id])).expect("serializes")
            }
        }
    }
}

/// Parsed projection of the OAuth callback received at the connection's callback URL.
/// Request headers are intentionally excluded.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthorizationCallback {
    /// Query-string params merged with form-encoded body params.
    pub params: BTreeMap<String, String>,
    pub method: String,
    /// Raw request body, present only for non-GET callbacks (`form_post`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
}

/// Per-connection metadata handed to every authorization callback.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectionAuthorizationContext {
    /// The connection's declared server URL, verbatim.
    pub url: String,
}

/// Declares whether a connection credential belongs to the agent or the end user.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CredentialOwner {
    #[default]
    App,
    User,
}

/// Errors from the connection authorization lifecycle.
#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
pub enum ConnectionAuthError {
    #[error(transparent)]
    Required(adam_protocol::ConnectionAuthorizationRequiredError),
    #[error(transparent)]
    Failed(adam_protocol::ConnectionAuthorizationFailedError),
    #[error("{0}")]
    Other(String),
}

impl ConnectionAuthError {
    pub fn required(connection_name: impl Into<String>) -> Self {
        ConnectionAuthError::Required(adam_protocol::ConnectionAuthorizationRequiredError::new(
            connection_name,
            None,
        ))
    }
    pub fn failed(
        connection_name: impl Into<String>,
        reason: Option<String>,
        retryable: Option<bool>,
    ) -> Self {
        ConnectionAuthError::Failed(adam_protocol::ConnectionAuthorizationFailedError::new(
            connection_name,
            None,
            reason,
            retryable,
        ))
    }
}

/// Arguments to `get_token` / `evict`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TokenRequest {
    pub principal: ConnectionPrincipal,
    pub connection: ConnectionAuthorizationContext,
}

/// Result of `start_authorization`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StartedAuthorization {
    /// Forwarded verbatim on `authorization.required`.
    pub challenge: ConnectionAuthorizationChallenge,
    /// Opaque JSON journaled across the park and handed back to `complete_authorization`.
    pub resume: Option<JsonValue>,
}

/// Arguments to `complete_authorization`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompleteAuthorizationRequest {
    pub principal: ConnectionPrincipal,
    pub connection: ConnectionAuthorizationContext,
    pub callback_url: String,
    pub resume: Option<JsonValue>,
    pub callback: AuthorizationCallback,
}

/// Authorization strategy for a connection or an inline tool provider.
///
/// Non-interactive strategies implement only `get_token`. Interactive OAuth strategies also
/// return `Some` from [`Authorization::interactive`]; the runtime then suspends the turn on a
/// framework-owned callback URL between `start_authorization` and `complete_authorization`.
pub trait Authorization: Send + Sync {
    /// Whether tokens are shared by the app or scoped per end user.
    fn credential_owner(&self) -> CredentialOwner;
    /// Human-readable provider name for sign-in UI; presentation only.
    fn display_name(&self) -> Option<&str> {
        None
    }
    /// Vercel Connect connector marker, kept for manifest parity with eve.
    fn connector(&self) -> Option<&str> {
        None
    }
    /// Probes for a cached or freshly fetched token.
    fn get_token(
        &self,
        request: TokenRequest,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>>;
    /// Best-effort invalidation of any strategy-owned token cache for the principal.
    fn evict(&self, request: TokenRequest) -> BoxFuture<'_, ()> {
        let _ = request;
        Box::pin(async {})
    }
    /// Invalidates the exact access token rejected by a resource server. Strategies with
    /// refresh grants should expire only that token and preserve newer credentials.
    /// Existing authored strategies retain their explicit eviction hook by default.
    fn invalidate_rejected_token<'a>(
        &'a self,
        request: TokenRequest,
        _rejected: &'a str,
    ) -> BoxFuture<'a, ()> {
        self.evict(request)
    }
    fn interactive(&self) -> Option<&dyn InteractiveAuthorization> {
        None
    }
}

/// The interactive half of an OAuth strategy (`principalType: "user"` only).
pub trait InteractiveAuthorization: Send + Sync {
    fn start_authorization(
        &self,
        request: TokenRequest,
        callback_url: String,
    ) -> BoxFuture<'_, Result<StartedAuthorization, ConnectionAuthError>>;
    fn complete_authorization(
        &self,
        request: CompleteAuthorizationRequest,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>>;
}

/// Whether an authorization strategy supports the framework-owned interactive OAuth flow.
pub fn supports_interactive_authorization(authorization: &dyn Authorization) -> bool {
    authorization.interactive().is_some()
}

pub type GetTokenFn = Arc<
    dyn Fn(TokenRequest) -> BoxFuture<'static, Result<TokenResult, ConnectionAuthError>>
        + Send
        + Sync,
>;
pub type EvictFn = Arc<dyn Fn(TokenRequest) -> BoxFuture<'static, ()> + Send + Sync>;
pub type StartAuthorizationFn = Arc<
    dyn Fn(
            TokenRequest,
            String,
        ) -> BoxFuture<'static, Result<StartedAuthorization, ConnectionAuthError>>
        + Send
        + Sync,
>;
pub type CompleteAuthorizationFn = Arc<
    dyn Fn(
            CompleteAuthorizationRequest,
        ) -> BoxFuture<'static, Result<TokenResult, ConnectionAuthError>>
        + Send
        + Sync,
>;

/// A closure-backed non-interactive authorization (`getToken`-only). Defaults to the app owner.
pub struct StaticAuthorization {
    pub credential_owner: CredentialOwner,
    pub display_name: Option<String>,
    pub connector: Option<String>,
    pub get_token: GetTokenFn,
    pub evict: Option<EvictFn>,
}

impl Authorization for StaticAuthorization {
    fn credential_owner(&self) -> CredentialOwner {
        self.credential_owner
    }
    fn display_name(&self) -> Option<&str> {
        self.display_name.as_deref()
    }
    fn connector(&self) -> Option<&str> {
        self.connector.as_deref()
    }
    fn get_token(
        &self,
        request: TokenRequest,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
        (self.get_token)(request)
    }
    fn evict(&self, request: TokenRequest) -> BoxFuture<'_, ()> {
        match &self.evict {
            Some(evict) => evict(request),
            None => Box::pin(async {}),
        }
    }
}

/// A closure-backed interactive authorization (`define_interactive_authorization`), always user-owned.
pub struct InteractiveAuthorizationDefinition {
    pub display_name: Option<String>,
    pub connector: Option<String>,
    pub get_token: GetTokenFn,
    pub evict: Option<EvictFn>,
    pub start_authorization: StartAuthorizationFn,
    pub complete_authorization: CompleteAuthorizationFn,
}

impl Authorization for InteractiveAuthorizationDefinition {
    fn credential_owner(&self) -> CredentialOwner {
        CredentialOwner::User
    }
    fn display_name(&self) -> Option<&str> {
        self.display_name.as_deref()
    }
    fn connector(&self) -> Option<&str> {
        self.connector.as_deref()
    }
    fn get_token(
        &self,
        request: TokenRequest,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
        (self.get_token)(request)
    }
    fn evict(&self, request: TokenRequest) -> BoxFuture<'_, ()> {
        match &self.evict {
            Some(evict) => evict(request),
            None => Box::pin(async {}),
        }
    }
    fn interactive(&self) -> Option<&dyn InteractiveAuthorization> {
        Some(self)
    }
}

impl InteractiveAuthorization for InteractiveAuthorizationDefinition {
    fn start_authorization(
        &self,
        request: TokenRequest,
        callback_url: String,
    ) -> BoxFuture<'_, Result<StartedAuthorization, ConnectionAuthError>> {
        (self.start_authorization)(request, callback_url)
    }
    fn complete_authorization(
        &self,
        request: CompleteAuthorizationRequest,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
        (self.complete_authorization)(request)
    }
}

/// Defines an interactive authorization strategy; `credential_owner` is always `user`.
pub fn define_interactive_authorization(
    definition: InteractiveAuthorizationDefinition,
) -> Arc<dyn Authorization> {
    Arc::new(definition)
}

/// Protocol-agnostic `auth` shape accepted by every connection factory: a provider, or a resolver
/// that selects the provider from the active caller's session context.
#[derive(Clone)]
pub enum ConnectionAuthDefinition {
    Provider(Arc<dyn Authorization>),
    Resolver(
        Arc<
            dyn Fn(
                    Arc<dyn SessionContext>,
                ) -> BoxFuture<'static, Result<Arc<dyn Authorization>, BoxError>>
                + Send
                + Sync,
        >,
    ),
}

/// Authorization provider passed to `ctx.get_token` / `ctx.require_auth`.
pub type ToolAuthProvider = Arc<dyn Authorization>;

/// Controls runtime behavior for an inline tool auth provider.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ToolAuthOptions {
    pub connection: Option<ConnectionAuthorizationContext>,
    pub display_name: Option<String>,
    /// Auth-flow key for token caches, callback URLs and pending authorization state.
    pub auth_key: Option<String>,
}

/// Context available while resolving an application-provided connection tool argument.
pub struct ProvidedArgumentContext {
    pub session: Arc<dyn SessionContext>,
    pub call_id: String,
    pub tool_name: String,
}

/// A static or per-call value for one application-provided connection tool argument.
#[derive(Clone)]
pub enum ProvidedArgumentValue {
    Static(JsonValue),
    Resolver(
        Arc<
            dyn Fn(ProvidedArgumentContext) -> BoxFuture<'static, Result<JsonValue, BoxError>>
                + Send
                + Sync,
        >,
    ),
}

/// Per-call behavior shared by tools exposed through a connection.
#[derive(Clone, Default)]
pub struct ConnectionToolCallDefinition {
    /// Application-owned arguments hidden from the model and added at execution time.
    pub provided_arguments: Option<BTreeMap<String, ProvidedArgumentValue>>,
}

/// The OpenAPI document backing a connection.
#[derive(Clone, Debug, PartialEq)]
pub enum OpenApiSpecSource {
    /// HTTPS URL fetched on first use.
    Url(String),
    /// Inline parsed OpenAPI 3.x / Swagger 2.0 document.
    Inline(JsonValue),
}

/// Public definition for an MCP client connection authored in `connections/*.rs`.
#[derive(Clone)]
pub struct McpClientConnectionDefinition {
    pub url: String,
    /// Whether to discover the server's protocol before initialization (default enabled).
    pub protocol_version_discovery: Option<bool>,
    /// Opt in to forwarding the actual caller/initiator to a trusting MCP receiver.
    pub forward_principal: Option<bool>,
    pub description: String,
    pub auth: Option<ConnectionAuthDefinition>,
    /// Stable, non-secret identity for the resolved connection instance.
    pub instance_key: Option<String>,
    pub approval: Option<Approval>,
    pub headers: Option<HeadersDefinition>,
    pub tool_call: Option<ConnectionToolCallDefinition>,
    pub tools: Option<ToolFilter>,
}

/// Public definition for an OpenAPI connection authored in `connections/*.rs`.
#[derive(Clone)]
pub struct OpenApiConnectionDefinition {
    pub spec: OpenApiSpecSource,
    pub base_url: Option<String>,
    pub description: String,
    pub auth: Option<ConnectionAuthDefinition>,
    pub instance_key: Option<String>,
    pub approval: Option<Approval>,
    pub headers: Option<HeadersDefinition>,
    pub tool_call: Option<ConnectionToolCallDefinition>,
    /// Operation filter keyed on `operationId`.
    pub operations: Option<ToolFilter>,
}

/// One connection definition, discriminated by the protocol its factory stamped.
#[derive(Clone)]
pub enum ConnectionDefinition {
    Mcp(McpClientConnectionDefinition),
    OpenApi(OpenApiConnectionDefinition),
}

impl ConnectionDefinition {
    pub fn protocol(&self) -> ConnectionProtocol {
        match self {
            ConnectionDefinition::Mcp(_) => ConnectionProtocol::Mcp,
            ConnectionDefinition::OpenApi(_) => ConnectionProtocol::OpenApi,
        }
    }
    pub fn forward_principal(&self) -> bool {
        matches!(self,Self::Mcp(connection) if connection.forward_principal==Some(true))
    }
    pub fn description(&self) -> &str {
        match self {
            ConnectionDefinition::Mcp(c) => &c.description,
            ConnectionDefinition::OpenApi(c) => &c.description,
        }
    }
    pub fn auth(&self) -> Option<&ConnectionAuthDefinition> {
        match self {
            ConnectionDefinition::Mcp(c) => c.auth.as_ref(),
            ConnectionDefinition::OpenApi(c) => c.auth.as_ref(),
        }
    }
    pub fn approval(&self) -> Option<&Approval> {
        match self {
            ConnectionDefinition::Mcp(c) => c.approval.as_ref(),
            ConnectionDefinition::OpenApi(c) => c.approval.as_ref(),
        }
    }
    pub fn instance_key(&self) -> Option<&str> {
        match self {
            ConnectionDefinition::Mcp(c) => c.instance_key.as_deref(),
            ConnectionDefinition::OpenApi(c) => c.instance_key.as_deref(),
        }
    }
    /// The server URL the authorization context carries (`ConnectionAuthorizationContext.url`).
    pub fn authorization_url(&self) -> String {
        match self {
            ConnectionDefinition::Mcp(c) => c.url.clone(),
            ConnectionDefinition::OpenApi(c) => {
                c.base_url.clone().unwrap_or_else(|| match &c.spec {
                    OpenApiSpecSource::Url(url) => url.clone(),
                    OpenApiSpecSource::Inline(_) => String::new(),
                })
            }
        }
    }
    /// Fallback correlation identity shared by connection factories and runtime registration.
    /// Source-stamped keys and the explicit legacy `DefinitionKey::connection` API are separate.
    pub fn definition_key(&self) -> DefinitionKey {
        let (url, description) = match self {
            ConnectionDefinition::Mcp(c) => (c.url.as_str(), c.description.as_str()),
            ConnectionDefinition::OpenApi(c) => {
                (c.base_url.as_deref().unwrap_or(""), c.description.as_str())
            }
        };
        DefinitionKey(format!(
            "connection:{}",
            serde_json::json!([url, description])
        ))
    }
}

impl std::fmt::Debug for ConnectionDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectionDefinition")
            .field("protocol", &self.protocol())
            .field("description", &self.description())
            .finish()
    }
}

/// Return value of a dynamic connection resolver.
#[derive(Clone)]
pub enum DynamicConnectionResult {
    Single(ConnectionDefinition),
    Map(BTreeMap<String, ConnectionDefinition>),
    None,
}

/// Metadata for a single tool exposed by a connection.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectionToolMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub annotations: Option<serde_json::Map<String, JsonValue>>,
    pub description: String,
    pub input_schema: serde_json::Map<String, JsonValue>,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<serde_json::Map<String, JsonValue>>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn private_authorization_recipients_require_a_user_principal() {
        assert_eq!(ConnectionPrincipal::App.user_id(), None);
        for id in ["", " "] {
            assert_eq!(
                ConnectionPrincipal::User {
                    id: id.into(),
                    issuer: None,
                    attributes: None
                }
                .user_id(),
                None
            );
        }
        assert_eq!(
            ConnectionPrincipal::User {
                id: "employee:alice".into(),
                issuer: Some("corp".into()),
                attributes: None
            }
            .user_id(),
            Some("employee:alice")
        );
    }

    #[test]
    fn principal_keys_are_stable() {
        assert_eq!(ConnectionPrincipal::App.key(), "app");
        assert_eq!(
            ConnectionPrincipal::User {
                id: "U1".into(),
                issuer: Some("slack".into()),
                attributes: None
            }
            .key(),
            "[\"user\",\"slack\",\"U1\"]"
        );
        assert_eq!(
            ConnectionPrincipal::User {
                id: "U1".into(),
                issuer: None,
                attributes: None
            }
            .key(),
            "[\"user\",null,\"U1\"]"
        );
        assert!(ToolFilter::Allow(vec!["a".into()]).permits("a"));
        assert!(!ToolFilter::Block(vec!["a".into()]).permits("a"));
    }
}

#[cfg(test)]
#[path = "connection_identity_tests.rs"]
mod identity_tests;
