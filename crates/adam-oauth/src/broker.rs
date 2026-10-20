//! The OAuth broker: one `Authorization` strategy per connection or inline auth key.
//!
//! `start_authorization` mints PKCE + `state`, records the pending request against eve's
//! per-attempt hook URL and returns the provider's authorization URL as the challenge.
//! `complete_authorization` exchanges the code the stable redirect forwarded and seals the
//! credential in the vault. `get_token` serves the vault, refreshing under single flight when
//! the access token has expired, and reports `Required` when there is nothing to serve.

use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_definitions::connection::{
    Authorization, CompleteAuthorizationRequest, ConnectionAuthError, ConnectionPrincipal,
    CredentialOwner, InteractiveAuthorization, StartedAuthorization, TokenRequest, TokenResult,
};
use adam_protocol::{ConnectionAuthorizationChallenge, JsonValue};
use oauth2::basic::BasicClient;
use oauth2::{
    AuthUrl, AuthorizationCode, ClientId, ClientSecret, CsrfToken, PkceCodeChallenge,
    PkceCodeVerifier, RedirectUrl, RefreshToken, Scope, TokenResponse, TokenUrl,
};
use serde::{Deserialize, Serialize};

use crate::clock::{Clock, system_clock};
use crate::db::OAuthPool;
use crate::discovery::{discover_authorization_server, discover_protected_resource};
use crate::error::OAuthError;
use crate::pending::{PendingAuthorization, PendingStore};
use crate::pkce::random_token;
use crate::refresh::SingleFlight;
use crate::registration::{ClientRegistrationRequest, RegisteredClient, register_client};
use crate::routes::oauth_callback_redirect_uri;
use crate::vault::{StoredToken, TokenVault};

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

/// One provider's broker.
pub struct OAuthBroker {
    config: BrokerConfig,
    vault: Arc<TokenVault>,
    pending: Arc<PendingStore>,
    http: reqwest::Client,
    clock: Arc<dyn Clock>,
    refresh: SingleFlight,
    endpoints: tokio::sync::Mutex<Option<ProviderEndpoints>>,
}

impl std::fmt::Debug for OAuthBroker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OAuthBroker")
            .field("scope", &self.config.scope)
            .field("resource", &self.config.resource)
            .finish()
    }
}

impl OAuthBroker {
    /// Builds a broker over an existing pool, sharing one vault and pending table.
    pub fn new(config: BrokerConfig, vault: Arc<TokenVault>, pending: Arc<PendingStore>) -> Self {
        let endpoints = config.endpoints.clone();
        Self {
            config,
            vault,
            pending,
            http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .expect("OAuth HTTP client configuration is valid"),
            clock: system_clock(),
            refresh: SingleFlight::new(),
            endpoints: tokio::sync::Mutex::new(endpoints),
        }
    }

    pub fn with_http_client(mut self, http: reqwest::Client) -> Self {
        self.http = http;
        self
    }

    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    pub fn config(&self) -> &BrokerConfig {
        &self.config
    }

    pub fn pool(&self) -> &OAuthPool {
        self.vault.pool()
    }

    fn now_ms(&self) -> u64 {
        self.clock.now_ms()
    }

    /// The vault key for one principal.
    fn principal_key(principal: &ConnectionPrincipal) -> String {
        principal.key()
    }

    /// Resolves (and caches) the provider's endpoints.
    pub async fn resolve_endpoints(&self) -> Result<ProviderEndpoints, OAuthError> {
        let mut cached = self.endpoints.lock().await;
        if let Some(endpoints) = cached.as_ref() {
            return Ok(endpoints.clone());
        }
        let Some(resource) = self.config.resource.as_deref() else {
            return Err(OAuthError::Discovery(format!(
                "connection \"{}\" has neither configured endpoints nor a resource URL to discover them from",
                self.config.scope
            )));
        };
        let protected = discover_protected_resource(&self.http, resource).await?;
        let Some(issuer) = protected.authorization_servers.first() else {
            return Err(OAuthError::Discovery(format!(
                "{resource}: the protected-resource metadata lists no authorization server"
            )));
        };
        let metadata = discover_authorization_server(&self.http, issuer).await?;
        let endpoints = ProviderEndpoints {
            issuer: if metadata.issuer.is_empty() {
                issuer.clone()
            } else {
                metadata.issuer.clone()
            },
            authorization_endpoint: metadata.authorization_endpoint.clone().ok_or_else(|| {
                OAuthError::Discovery(format!("{issuer}: no authorization_endpoint"))
            })?,
            token_endpoint: metadata
                .token_endpoint
                .clone()
                .ok_or_else(|| OAuthError::Discovery(format!("{issuer}: no token_endpoint")))?,
            device_authorization_endpoint: metadata.device_authorization_endpoint.clone(),
            registration_endpoint: metadata.registration_endpoint.clone(),
            scopes: if self.config.scopes.is_empty() {
                protected
                    .scopes_supported
                    .or(metadata.scopes_supported)
                    .unwrap_or_default()
            } else {
                self.config.scopes.clone()
            },
        };
        *cached = Some(endpoints.clone());
        Ok(endpoints)
    }

    /// Resolves the client credentials, registering one dynamically on first use.
    pub async fn resolve_client(
        &self,
        endpoints: &ProviderEndpoints,
    ) -> Result<RegisteredClient, OAuthError> {
        let expected = self.resolve_endpoints().await?;
        if endpoints.issuer != expected.issuer {
            return Err(OAuthError::AuthorizationServerMismatch {
                expected: expected.issuer,
                actual: endpoints.issuer.clone(),
            });
        }
        if let Some(client_id) = self.config.client_id.clone() {
            return Ok(RegisteredClient {
                client_id,
                client_secret: self.config.client_secret.clone(),
                ..Default::default()
            });
        }
        let redirect_uri = self.config.redirect_uri();
        if let Some(cached) = self
            .vault
            .get_client(&endpoints.issuer, &redirect_uri)
            .await?
            && !cached.secret_expired(self.now_ms())
        {
            return Ok(cached);
        }
        let Some(registration_endpoint) = endpoints.registration_endpoint.as_deref() else {
            return Err(OAuthError::Registration(format!(
                "{}: the authorization server supports no dynamic client registration and no client_id is configured",
                endpoints.issuer
            )));
        };
        let request = ClientRegistrationRequest::new(
            self.config
                .display_name
                .clone()
                .unwrap_or_else(|| format!("adam ({})", self.config.scope)),
            redirect_uri.clone(),
        )
        .with_scope((!endpoints.scopes.is_empty()).then(|| endpoints.scopes.clone()));
        let registered = register_client(&self.http, registration_endpoint, &request).await?;
        self.vault
            .put_client(&endpoints.issuer, &redirect_uri, &registered, self.now_ms())
            .await?;
        Ok(registered)
    }

    fn oauth_client(
        &self,
        endpoints: &ProviderEndpoints,
        client: &RegisteredClient,
    ) -> Result<
        BasicClient<
            oauth2::EndpointSet,
            oauth2::EndpointNotSet,
            oauth2::EndpointNotSet,
            oauth2::EndpointNotSet,
            oauth2::EndpointSet,
        >,
        OAuthError,
    > {
        let mut basic = BasicClient::new(ClientId::new(client.client_id.clone()));
        if let Some(secret) = client.client_secret.clone() {
            basic = basic.set_client_secret(ClientSecret::new(secret));
        }
        Ok(basic
            .set_auth_uri(
                AuthUrl::new(endpoints.authorization_endpoint.clone())
                    .map_err(|error| OAuthError::Discovery(error.to_string()))?,
            )
            .set_token_uri(
                TokenUrl::new(endpoints.token_endpoint.clone())
                    .map_err(|error| OAuthError::Discovery(error.to_string()))?,
            )
            .set_redirect_uri(
                RedirectUrl::new(self.config.redirect_uri())
                    .map_err(|error| OAuthError::Other(error.to_string()))?,
            ))
    }

    /// Starts one interactive authorization and records it against `callback_url`.
    pub async fn start(
        &self,
        principal: &ConnectionPrincipal,
        callback_url: &str,
    ) -> Result<(ConnectionAuthorizationChallenge, BrokerResume), OAuthError> {
        let endpoints = self.resolve_endpoints().await?;
        let client = self.resolve_client(&endpoints).await?;
        let oauth_client = self.oauth_client(&endpoints, &client)?;

        let state = random_token(32);
        let verifier = PkceCodeVerifier::new(crate::pkce::generate_pkce().verifier);
        let challenge = PkceCodeChallenge::from_code_verifier_sha256(&verifier);

        let mut request = oauth_client
            .authorize_url(|| CsrfToken::new(state.clone()))
            .set_pkce_challenge(challenge);
        for scope in &endpoints.scopes {
            request = request.add_scope(Scope::new(scope.clone()));
        }
        if let Some(resource) = self.config.resource.as_deref() {
            request = request.add_extra_param("resource", resource);
        }
        let (url, _csrf) = request.url();

        let now = self.now_ms();
        let expires_at = now + self.config.authorization_ttl_ms;
        self.pending
            .insert(&PendingAuthorization {
                state: state.clone(),
                scope: self.config.scope.clone(),
                principal_key: Self::principal_key(principal),
                hook_url: callback_url.to_string(),
                attempt_id: None,
                instance_id: None,
                code_verifier: Some(verifier.secret().clone()),
                redirect_uri: self.config.redirect_uri(),
                authorization_endpoint: endpoints.authorization_endpoint.clone(),
                token_endpoint: endpoints.token_endpoint.clone(),
                client_id: client.client_id.clone(),
                client_secret: client.client_secret.clone(),
                resource: self.config.resource.clone(),
                scopes: endpoints.scopes.clone(),
                created_at: now,
                expires_at,
            })
            .await?;

        Ok((
            ConnectionAuthorizationChallenge {
                url: Some(url.to_string()),
                user_code: None,
                expires_at: Some(to_iso8601(expires_at)),
                instructions: None,
                display_name: self.config.display_name.clone(),
            },
            BrokerResume { state },
        ))
    }

    /// Completes one authorization from the callback the stable redirect forwarded.
    pub async fn complete(
        &self,
        principal: &ConnectionPrincipal,
        resume: Option<&JsonValue>,
        callback_params: &std::collections::BTreeMap<String, String>,
    ) -> Result<StoredToken, OAuthError> {
        let state = resume
            .and_then(|resume| serde_json::from_value::<BrokerResume>(resume.clone()).ok())
            .map(|resume| resume.state)
            .or_else(|| callback_params.get("state").cloned())
            .ok_or_else(|| OAuthError::UnknownState(String::new()))?;
        if callback_params
            .get("state")
            .is_some_and(|callback| callback != &state)
        {
            return Err(OAuthError::AccessDenied);
        }
        if let Some(error) = callback_params.get("error") {
            self.pending
                .take_for(
                    &state,
                    self.now_ms(),
                    &self.config.scope,
                    &Self::principal_key(principal),
                )
                .await?;
            return Err(OAuthError::Provider {
                error: error.clone(),
                description: callback_params.get("error_description").cloned(),
            });
        }
        let Some(code) = callback_params.get("code") else {
            return Err(OAuthError::Token(
                "the authorization callback carried no code".into(),
            ));
        };

        let pending = self
            .pending
            .take_for(
                &state,
                self.now_ms(),
                &self.config.scope,
                &Self::principal_key(principal),
            )
            .await?;
        let endpoints = ProviderEndpoints {
            issuer: String::new(),
            authorization_endpoint: pending.authorization_endpoint.clone(),
            token_endpoint: pending.token_endpoint.clone(),
            device_authorization_endpoint: None,
            registration_endpoint: None,
            scopes: pending.scopes.clone(),
        };
        let client = RegisteredClient {
            client_id: pending.client_id.clone(),
            client_secret: pending.client_secret.clone(),
            ..Default::default()
        };
        let oauth_client = self.oauth_client(&endpoints, &client)?;

        let mut request = oauth_client.exchange_code(AuthorizationCode::new(code.clone()));
        if let Some(verifier) = pending.code_verifier.clone() {
            request = request.set_pkce_verifier(PkceCodeVerifier::new(verifier));
        }
        if let Some(resource) = pending.resource.as_deref() {
            request = request.add_extra_param("resource", resource);
        }
        let response = request
            .request_async(&self.http)
            .await
            .map_err(|error| OAuthError::Token(error.to_string()))?;

        let token = stored_token_from_oauth2(&response, self.now_ms());
        self.vault
            .put(
                &self.config.scope,
                &Self::principal_key(principal),
                &token,
                self.now_ms(),
            )
            .await?;
        Ok(token)
    }

    /// Reads a live credential, refreshing under single flight when it has expired.
    pub async fn resolve_token(
        &self,
        principal: &ConnectionPrincipal,
    ) -> Result<Option<StoredToken>, OAuthError> {
        let principal_key = Self::principal_key(principal);
        let Some(stored) = self.vault.get(&self.config.scope, &principal_key).await? else {
            return Ok(None);
        };
        if !stored.is_expired(self.now_ms(), self.config.expiry_skew_ms) {
            return Ok(Some(stored));
        }
        let Some(refresh_token) = stored.refresh_token.clone() else {
            return Ok(None);
        };

        let flight_key = format!("{}::{principal_key}", self.config.scope);
        let refreshed = self
            .refresh
            .run(
                &flight_key,
                async || {
                    let current = self.vault.get(&self.config.scope, &principal_key).await?;
                    Ok(current.filter(|token| {
                        !token.is_expired(self.now_ms(), self.config.expiry_skew_ms)
                    }))
                },
                async || self.refresh_token(&principal_key, &refresh_token).await,
            )
            .await?;
        Ok(Some(refreshed))
    }

    async fn refresh_token(
        &self,
        principal_key: &str,
        refresh_token: &str,
    ) -> Result<StoredToken, OAuthError> {
        let endpoints = self.resolve_endpoints().await?;
        let client = self.resolve_client(&endpoints).await?;
        let oauth_client = self.oauth_client(&endpoints, &client)?;
        let refresh = RefreshToken::new(refresh_token.to_string());
        let mut request = oauth_client.exchange_refresh_token(&refresh);
        if let Some(resource) = self.config.resource.as_deref() {
            request = request.add_extra_param("resource", resource);
        }
        let response = request
            .request_async(&self.http)
            .await
            .map_err(|error| OAuthError::Token(error.to_string()))?;

        let mut token = stored_token_from_oauth2(&response, self.now_ms());
        // Providers that do not rotate refresh tokens omit it; keep the one we have.
        if token.refresh_token.is_none() {
            token.refresh_token = Some(refresh_token.to_string());
        }
        self.vault
            .put(&self.config.scope, principal_key, &token, self.now_ms())
            .await?;
        Ok(token)
    }

    fn required(&self) -> ConnectionAuthError {
        ConnectionAuthError::Required(adam_protocol::ConnectionAuthorizationRequiredError::new(
            self.config.scope.clone(),
            None,
        ))
    }
}

impl Authorization for OAuthBroker {
    fn credential_owner(&self) -> CredentialOwner {
        self.config.credential_owner
    }

    fn display_name(&self) -> Option<&str> {
        self.config.display_name.as_deref()
    }

    fn get_token(
        &self,
        request: TokenRequest,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
        Box::pin(async move {
            match self.resolve_token(&request.principal).await {
                Ok(Some(token)) => Ok(TokenResult {
                    token: token.access_token,
                    expires_at: token.expires_at,
                    provider_subject: token.provider_subject,
                }),
                Ok(None) => Err(self.required()),
                Err(error) => Err(error.into_connection_auth_error(&self.config.scope)),
            }
        })
    }

    fn evict(&self, request: TokenRequest) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let _ = self
                .vault
                .delete(&self.config.scope, &Self::principal_key(&request.principal))
                .await;
        })
    }

    fn invalidate_rejected_token<'a>(
        &'a self,
        request: TokenRequest,
        rejected: &'a str,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            if let Err(error) = self
                .vault
                .invalidate_access_token(
                    &self.config.scope,
                    &Self::principal_key(&request.principal),
                    rejected,
                    self.now_ms(),
                )
                .await
            {
                tracing::warn!(
                    reason = error.reason(),
                    "Failed to invalidate rejected OAuth access token"
                );
            }
        })
    }

    fn interactive(&self) -> Option<&dyn InteractiveAuthorization> {
        Some(self)
    }
}

impl InteractiveAuthorization for OAuthBroker {
    fn start_authorization(
        &self,
        request: TokenRequest,
        callback_url: String,
    ) -> BoxFuture<'_, Result<StartedAuthorization, ConnectionAuthError>> {
        Box::pin(async move {
            match self.start(&request.principal, &callback_url).await {
                Ok((challenge, resume)) => Ok(StartedAuthorization {
                    challenge,
                    resume: Some(serde_json::to_value(resume).expect("serializes")),
                }),
                Err(error) => Err(error.into_connection_auth_error(&self.config.scope)),
            }
        })
    }

    fn complete_authorization(
        &self,
        request: CompleteAuthorizationRequest,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
        Box::pin(async move {
            match self
                .complete(
                    &request.principal,
                    request.resume.as_ref(),
                    &request.callback.params,
                )
                .await
            {
                Ok(token) => Ok(TokenResult {
                    token: token.access_token,
                    expires_at: token.expires_at,
                    provider_subject: token.provider_subject,
                }),
                Err(error) => Err(error.into_connection_auth_error(&self.config.scope)),
            }
        })
    }
}

/// Projects an `oauth2` token response into a [`StoredToken`].
pub fn stored_token_from_oauth2(
    response: &oauth2::basic::BasicTokenResponse,
    now_ms: u64,
) -> StoredToken {
    StoredToken {
        access_token: response.access_token().secret().clone(),
        refresh_token: response.refresh_token().map(|token| token.secret().clone()),
        expires_at: response
            .expires_in()
            .map(|expires_in| now_ms + expires_in.as_millis() as u64),
        scope: response.scopes().map(|scopes| {
            scopes
                .iter()
                .map(|scope| scope.to_string())
                .collect::<Vec<_>>()
                .join(" ")
        }),
        provider_subject: None,
        token_type: Some("Bearer".into()),
    }
}

/// Projects a raw token-endpoint JSON body into a [`StoredToken`] (the device-code path).
pub fn stored_token_from_response(
    value: &JsonValue,
    now_ms: u64,
) -> Result<StoredToken, OAuthError> {
    let Some(access_token) = value.get("access_token").and_then(JsonValue::as_str) else {
        return Err(OAuthError::Token(
            "the token response carried no access_token".into(),
        ));
    };
    Ok(StoredToken {
        access_token: access_token.to_string(),
        refresh_token: value
            .get("refresh_token")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        expires_at: value
            .get("expires_in")
            .and_then(JsonValue::as_u64)
            .map(|expires_in| now_ms + expires_in * 1_000),
        scope: value
            .get("scope")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        provider_subject: value
            .get("sub")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        token_type: value
            .get("token_type")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
    })
}

/// Formats an absolute millisecond timestamp as the ISO-8601 string challenges carry.
pub fn to_iso8601(timestamp_ms: u64) -> String {
    chrono::DateTime::from_timestamp_millis(timestamp_ms as i64)
        .unwrap_or_else(|| chrono::DateTime::from_timestamp_millis(0).expect("the epoch"))
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

#[cfg(test)]
#[path = "broker_tests.rs"]
mod tests;
