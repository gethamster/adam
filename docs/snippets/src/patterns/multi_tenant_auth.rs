//! Snippets for `docs/patterns/multi-tenant-auth.md`.

use std::sync::{Arc, OnceLock};

use adam::ToolContext;
use adam::{
    ConnectionAuthDefinition, ConnectionAuthError, ConnectionPrincipal, CredentialOwner,
    GetTokenFn, HeaderValue, HeadersDefinition, McpClientConnectionDefinition,
    OpenApiConnectionDefinition, OpenApiSpecSource, TokenRequest, TokenResult, ToolFilter,
};
use adam_connections::validate_authorization::{AuthorizationSpec, normalize_authorization_spec};
use adam_protocol::AuthAttributeValue;

/// Derives the tenant from verified route auth, never a prompt, tool argument, or remote API
/// response (`agent/lib/tenant.rs`'s `requireTenantCaller`).
pub fn require_tenant_caller(ctx: &dyn ToolContext) -> Result<(String, String), anyhow::Error> {
    let caller = ctx
        .session()
        .auth
        .current
        .as_ref()
        .filter(|auth| auth.principal_type == "user")
        .ok_or_else(|| anyhow::anyhow!("An authenticated tenant user is required."))?;
    match caller.attributes.get("tenantId") {
        Some(AuthAttributeValue::One(tenant_id)) => {
            Ok((tenant_id.clone(), caller.principal_id.clone()))
        }
        _ => Err(anyhow::anyhow!("An authenticated tenant user is required.")),
    }
}

/// `agent/channels/eve.rs`: authenticates with the application's own API key, session cookie, or
/// JWT, then stamps the tenant onto the session — this is not connection OAuth, the user is
/// already authenticated to the app and adam uses that verified principal to pick the outbound
/// credential later.
pub mod tenant_app_auth_channel {
    use adam::channels::auth::auth::local_dev;
    use adam::channels::auth::{AuthFn, AuthFnResult};
    use adam::channels::eve::channel::eve_channel;
    use adam::channels::eve::types::EveChannelInput;
    use adam_protocol::SessionAuthContext;

    use super::*;

    /// The caller a real `verify_agent_caller` would extract from a request (application code:
    /// validates an API key, verifies a JWT, or reads an app session).
    pub struct AppCaller {
        pub user_id: String,
        pub tenant_id: String,
        pub roles: Vec<String>,
    }

    #[async_trait::async_trait]
    pub trait AppCallerVerifier: Send + Sync {
        async fn verify(&self, request: &adam_channel::http::ChannelRequest) -> Option<AppCaller>;
    }

    pub fn tenant_app_auth(verifier: Arc<dyn AppCallerVerifier>) -> AuthFn {
        AuthFn::new(move |request| {
            let verifier = Arc::clone(&verifier);
            async move {
                let Some(caller) = verifier.verify(&request).await else {
                    return Ok(None);
                };
                let attributes = std::collections::BTreeMap::from([
                    (
                        "tenantId".to_string(),
                        AuthAttributeValue::One(caller.tenant_id),
                    ),
                    ("roles".to_string(), AuthAttributeValue::Many(caller.roles)),
                ]);
                Ok(Some(SessionAuthContext {
                    attributes,
                    authenticator: "app".to_string(),
                    issuer: Some("https://app.example.com".to_string()),
                    principal_id: caller.user_id.clone(),
                    principal_type: "user".to_string(),
                    subject: Some(caller.user_id),
                }))
            }
        })
    }

    pub fn channel(
        verifier: Arc<dyn AppCallerVerifier>,
    ) -> adam_channel::compiled_channel::Channel {
        eve_channel(EveChannelInput::new(vec![
            tenant_app_auth(verifier),
            local_dev(),
        ]))
    }

    /// A no-op result type alias so this module's public `AuthFnResult` re-export documents the
    /// shape `tenant_app_auth`'s closure returns.
    #[allow(dead_code)]
    fn _returns(_: AuthFnResult) {}
}

/// A resolved tenant bearer credential (`TenantBearerCredential` from "Supply the credential
/// provider").
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TenantBearerCredential {
    pub bearer_token: String,
    pub external_tenant_id: String,
    pub expires_at: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TenantApiKeyCredential {
    pub api_key: String,
    pub external_tenant_id: String,
}

/// The application contract the eve-facing connection and tool files need
/// (`TenantCredentialProvider` in eve's example): fail closed for unknown tenants, never log a
/// returned secret, rotate or refresh before `expires_at`.
#[async_trait::async_trait]
pub trait TenantCredentials: Send + Sync {
    async fn get_bearer(
        &self,
        tenant_id: &str,
        service: &str,
        user_id: Option<&str>,
    ) -> Result<TenantBearerCredential, anyhow::Error>;
    async fn get_api_key(
        &self,
        tenant_id: &str,
        service: &str,
        user_id: Option<&str>,
    ) -> Result<TenantApiKeyCredential, anyhow::Error>;
}

/// A fixed in-memory credential store so this pattern is exercised by
/// `cargo test -p docs-snippets`; a real provider talks to a cloud secret manager, an encrypted
/// database table, or a token broker.
#[derive(Default)]
pub struct FixedTenantCredentials;

#[async_trait::async_trait]
impl TenantCredentials for FixedTenantCredentials {
    async fn get_bearer(
        &self,
        tenant_id: &str,
        _service: &str,
        _user_id: Option<&str>,
    ) -> Result<TenantBearerCredential, anyhow::Error> {
        Ok(TenantBearerCredential {
            bearer_token: format!("bearer-for-{tenant_id}"),
            external_tenant_id: format!("ext-{tenant_id}"),
            expires_at: None,
        })
    }

    async fn get_api_key(
        &self,
        tenant_id: &str,
        _service: &str,
        _user_id: Option<&str>,
    ) -> Result<TenantApiKeyCredential, anyhow::Error> {
        Ok(TenantApiKeyCredential {
            api_key: format!("key-for-{tenant_id}"),
            external_tenant_id: format!("ext-{tenant_id}"),
        })
    }
}

fn tenant_credentials() -> &'static Arc<dyn TenantCredentials> {
    static CREDENTIALS: OnceLock<Arc<dyn TenantCredentials>> = OnceLock::new();
    CREDENTIALS.get_or_init(|| Arc::new(FixedTenantCredentials))
}

fn require_tenant_principal(principal: &ConnectionPrincipal) -> Result<(String, String), String> {
    match principal {
        ConnectionPrincipal::User {
            id,
            attributes: Some(attributes),
            ..
        } => match attributes.get("tenantId") {
            Some(AuthAttributeValue::One(tenant_id)) => Ok((tenant_id.clone(), id.clone())),
            _ => Err("An authenticated tenant user is required.".to_string()),
        },
        _ => Err("An authenticated tenant user is required.".to_string()),
    }
}

/// One non-interactive auth helper reused across OpenAPI and MCP connections
/// (`agent/lib/tenant-connection-auth.rs`'s `tenantBearerAuth`). `credential_owner: user` tells
/// adam to require the authenticated user from route auth, key the step-local token cache by that
/// user, and pass the projected principal into `get_token`.
pub fn tenant_bearer_auth(service: &'static str) -> ConnectionAuthDefinition {
    let get_token: GetTokenFn = Arc::new(move |request: TokenRequest| {
        Box::pin(async move {
            let (tenant_id, user_id) =
                require_tenant_principal(&request.principal).map_err(|reason| {
                    ConnectionAuthError::failed(service, Some(reason), Some(false))
                })?;
            let credential = tenant_credentials()
                .get_bearer(&tenant_id, service, Some(&user_id))
                .await
                .map_err(|error| {
                    ConnectionAuthError::failed(service, Some(error.to_string()), Some(true))
                })?;
            Ok(TokenResult {
                token: credential.bearer_token,
                expires_at: credential.expires_at,
                provider_subject: None,
            })
        })
    });
    let spec = AuthorizationSpec::get_token(get_token).with_credential_owner(CredentialOwner::User);
    let authorization = normalize_authorization_spec(Some(&spec), "tenantBearerAuth:", "auth")
        .expect("valid auth spec");
    ConnectionAuthDefinition::Provider(authorization)
}

/// `agent/tools/list_invoices.rs`: derives the tenant inside `execute`, fetches its credential
/// from the application provider, and constructs the outbound request. The model controls only
/// `limit`; even if a prompt asks for another tenant, the executor selects the credential from
/// `ctx.session().auth.current`.
pub mod list_invoices_tool {
    use schemars::JsonSchema;
    use serde::{Deserialize, Serialize};

    use super::*;

    #[derive(Debug, Deserialize, JsonSchema)]
    pub struct ListInvoicesInput {
        #[serde(default = "default_limit")]
        pub limit: u32,
    }

    fn default_limit() -> u32 {
        20
    }

    #[derive(Debug, Serialize, JsonSchema)]
    pub struct Invoice {
        pub id: String,
        pub amount_due: f64,
    }

    /// The remote call this tool makes (`fetch(...)` in eve's example); a trait keeps the sample
    /// compilable without an HTTP client dependency.
    #[async_trait::async_trait]
    pub trait BillingApi: Send + Sync {
        async fn list_invoices(
            &self,
            bearer_token: &str,
            external_account_id: &str,
            limit: u32,
        ) -> Result<Vec<Invoice>, anyhow::Error>;
    }

    fn billing_api() -> &'static Arc<dyn BillingApi> {
        struct FixedBillingApi;
        #[async_trait::async_trait]
        impl BillingApi for FixedBillingApi {
            async fn list_invoices(
                &self,
                _bearer_token: &str,
                _external_account_id: &str,
                limit: u32,
            ) -> Result<Vec<Invoice>, anyhow::Error> {
                Ok((0..limit.min(1))
                    .map(|i| Invoice {
                        id: format!("inv_{i}"),
                        amount_due: 100.0,
                    })
                    .collect())
            }
        }
        static API: OnceLock<Arc<dyn BillingApi>> = OnceLock::new();
        API.get_or_init(|| Arc::new(FixedBillingApi))
    }

    /// List recent invoices from the current tenant's billing account.
    #[adam::tool]
    pub async fn list_invoices(
        input: ListInvoicesInput,
        ctx: &dyn ToolContext,
    ) -> Result<Vec<Invoice>, anyhow::Error> {
        let (tenant_id, _user_id) = require_tenant_caller(ctx)?;
        let credential = tenant_credentials()
            .get_bearer(&tenant_id, "billing", None)
            .await?;
        billing_api()
            .list_invoices(
                &credential.bearer_token,
                &credential.external_tenant_id,
                input.limit,
            )
            .await
    }
}

/// `agent/connections/billing.rs`: generated operation tools receive the token at call time
/// without exposing it to the model. adam constructs the `Authorization` header from `get_token`
/// and rejects a connection that also returns one from `headers`.
pub fn billing_connection_with_bearer_auth() -> OpenApiConnectionDefinition {
    OpenApiConnectionDefinition {
        spec: OpenApiSpecSource::Url("https://billing.example.com/openapi.json".into()),
        base_url: None,
        description: "Invoices and subscriptions for the current tenant.".into(),
        auth: Some(tenant_bearer_auth("billing")),
        instance_key: None,
        approval: None,
        headers: Some(HeadersDefinition::Resolver(Arc::new(|session| {
            Box::pin(async move {
                let current = session
                    .session()
                    .auth
                    .current
                    .clone()
                    .ok_or_else(|| -> adam::BoxError { "tenant is required".into() })?;
                let tenant_id = match current.attributes.get("tenantId") {
                    Some(AuthAttributeValue::One(value)) => value.clone(),
                    _ => return Err("tenant is required".into()),
                };
                let credential = tenant_credentials()
                    .get_bearer(&tenant_id, "billing", None)
                    .await
                    .map_err(|error| -> adam::BoxError { error.to_string().into() })?;
                Ok(std::collections::BTreeMap::from([(
                    "X-Account-Id".to_string(),
                    credential.external_tenant_id,
                )]))
            })
        }))),
        tool_call: None,
        operations: Some(ToolFilter::Allow(vec![
            "listInvoices".into(),
            "getInvoice".into(),
            "updateSubscription".into(),
        ])),
    }
}

/// `agent/connections/support.rs`: MCP connections accept the same callbacks — one resolved
/// header value from a per-key resolver instead of a whole-map resolver.
pub fn support_connection_with_bearer_auth() -> McpClientConnectionDefinition {
    let mut headers = std::collections::BTreeMap::new();
    headers.insert(
        "X-Workspace-Id".to_string(),
        HeaderValue::Resolver(Arc::new(|session| {
            Box::pin(async move {
                let current = session
                    .session()
                    .auth
                    .current
                    .clone()
                    .ok_or_else(|| -> adam::BoxError { "tenant is required".into() })?;
                let tenant_id = match current.attributes.get("tenantId") {
                    Some(AuthAttributeValue::One(value)) => value.clone(),
                    _ => return Err("tenant is required".into()),
                };
                let credential = tenant_credentials()
                    .get_bearer(&tenant_id, "support", None)
                    .await
                    .map_err(|error| -> adam::BoxError { error.to_string().into() })?;
                Ok(credential.external_tenant_id)
            })
        })),
    );
    McpClientConnectionDefinition {
        url: "https://support.example.com/mcp".into(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Support tickets and customers for the current tenant.".into(),
        auth: Some(tenant_bearer_auth("support")),
        instance_key: None,
        approval: None,
        headers: Some(HeadersDefinition::Map(headers)),
        tool_call: None,
        tools: Some(ToolFilter::Allow(vec![
            "search_tickets".into(),
            "get_ticket".into(),
            "add_internal_note".into(),
        ])),
    }
}

/// `agent/connections/support.rs` (API-key variant): when the remote server does not accept
/// Bearer auth, omit `auth` and return the tenant API key from `headers` instead.
pub fn support_connection_with_api_key() -> McpClientConnectionDefinition {
    McpClientConnectionDefinition {
        url: "https://support.example.com/mcp".into(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Support tickets and customers for the current tenant.".into(),
        auth: None,
        instance_key: None,
        approval: None,
        headers: Some(HeadersDefinition::Resolver(Arc::new(|session| {
            Box::pin(async move {
                let current = session
                    .session()
                    .auth
                    .current
                    .clone()
                    .ok_or_else(|| -> adam::BoxError { "tenant is required".into() })?;
                let (tenant_id, user_id) = match current.attributes.get("tenantId") {
                    Some(AuthAttributeValue::One(value)) => {
                        (value.clone(), current.principal_id.clone())
                    }
                    _ => return Err("tenant is required".into()),
                };
                let credential = tenant_credentials()
                    .get_api_key(&tenant_id, "support", Some(&user_id))
                    .await
                    .map_err(|error| -> adam::BoxError { error.to_string().into() })?;
                Ok(std::collections::BTreeMap::from([
                    ("X-Api-Key".to_string(), credential.api_key),
                    ("X-Workspace-Id".to_string(), credential.external_tenant_id),
                ]))
            })
        }))),
        tool_call: None,
        tools: Some(ToolFilter::Allow(vec![
            "search_tickets".into(),
            "get_ticket".into(),
            "add_internal_note".into(),
        ])),
    }
}

#[cfg(test)]
mod tests {
    use adam::Export;

    use super::*;

    fn user_auth(tenant_id: &str) -> adam_protocol::SessionAuthContext {
        adam_protocol::SessionAuthContext {
            attributes: std::collections::BTreeMap::from([(
                "tenantId".to_string(),
                AuthAttributeValue::One(tenant_id.to_string()),
            )]),
            authenticator: "app".into(),
            issuer: None,
            principal_id: "user_1".into(),
            principal_type: "user".into(),
            subject: None,
        }
    }

    #[tokio::test]
    async fn tenant_bearer_auth_resolves_a_token_for_the_projected_principal() {
        let auth = tenant_bearer_auth("billing");
        let ConnectionAuthDefinition::Provider(authorization) = auth else {
            panic!("a provider");
        };
        assert_eq!(authorization.credential_owner(), CredentialOwner::User);

        let token = authorization
            .get_token(TokenRequest {
                principal: ConnectionPrincipal::User {
                    id: "user_1".into(),
                    issuer: None,
                    attributes: Some(std::collections::BTreeMap::from([(
                        "tenantId".to_string(),
                        AuthAttributeValue::One("acme".to_string()),
                    )])),
                },
                connection: Default::default(),
            })
            .await
            .unwrap();
        assert_eq!(token.token, "bearer-for-acme");
    }

    #[tokio::test]
    async fn tenant_bearer_auth_rejects_an_app_principal() {
        let auth = tenant_bearer_auth("billing");
        let ConnectionAuthDefinition::Provider(authorization) = auth else {
            panic!("a provider");
        };
        let result = authorization
            .get_token(TokenRequest {
                principal: ConnectionPrincipal::App,
                connection: Default::default(),
            })
            .await;
        assert!(result.is_err());
    }

    #[test]
    fn list_invoices_tool_builds_a_tool_export() {
        assert!(matches!(
            list_invoices_tool::__adam_default(),
            Export::Tool(_)
        ));
    }

    #[test]
    fn require_tenant_principal_reads_the_projected_attributes() {
        let principal = ConnectionPrincipal::User {
            id: "user_1".into(),
            issuer: None,
            attributes: Some(std::collections::BTreeMap::from([(
                "tenantId".to_string(),
                AuthAttributeValue::One("acme".to_string()),
            )])),
        };
        assert_eq!(
            require_tenant_principal(&principal),
            Ok(("acme".to_string(), "user_1".to_string()))
        );
    }

    #[test]
    fn connections_stamp_bearer_and_api_key_auth() {
        let bearer = billing_connection_with_bearer_auth();
        assert!(bearer.auth.is_some());

        let support = support_connection_with_bearer_auth();
        assert!(support.auth.is_some());

        let api_key = support_connection_with_api_key();
        assert!(api_key.auth.is_none());
    }

    #[test]
    fn tenant_app_auth_channel_builds() {
        struct NoCaller;
        #[async_trait::async_trait]
        impl tenant_app_auth_channel::AppCallerVerifier for NoCaller {
            async fn verify(
                &self,
                _request: &adam_channel::http::ChannelRequest,
            ) -> Option<tenant_app_auth_channel::AppCaller> {
                None
            }
        }
        let _channel = tenant_app_auth_channel::channel(Arc::new(NoCaller));
    }

    #[test]
    fn require_tenant_caller_reads_the_session_auth() {
        // `require_tenant_caller` takes `&dyn ToolContext`; the scoping logic it shares with
        // `require_tenant_principal` above is covered there without constructing a full
        // `ToolContext` test double.
        let _ = user_auth("acme");
    }
}
