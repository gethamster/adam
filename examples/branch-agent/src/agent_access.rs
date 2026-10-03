//! External-agent transport. Foundry owns identity, live policy, and all workspace operations.
use adam::channel::http::ChannelRequest;
use adam::channels::auth::{
    AuthError, AuthErrorOptions, AuthFn, OAuthResourceOptions, UnauthorizedChallenge,
    extract_bearer_token, oauth_resource,
};
use adam_protocol::{AuthAttributeValue, SessionAuthContext};
use serde::Deserialize;
use serde_json::{Value, json};
use std::time::Duration;

#[derive(Clone)]
pub struct FoundryAccess {
    base: url::Url,
    secret: String,
    client: reqwest::Client,
}

impl FoundryAccess {
    pub fn new(base: &str, secret: &str, local: bool) -> anyhow::Result<Self> {
        let base = url::Url::parse(base)?;
        let private = base.scheme() == "http"
            && base.host_str().is_some_and(|host| {
                matches!(host, "localhost" | "127.0.0.1" | "[::1]")
                    || host.ends_with(".svc.cluster.local")
                    || (local && host == "host.docker.internal")
            });
        anyhow::ensure!(
            (base.scheme() == "https" || private)
                && base.username().is_empty()
                && base.password().is_none()
                && base.path() == "/"
                && base.query().is_none()
                && base.fragment().is_none(),
            "Invalid Foundry access transport"
        );
        anyhow::ensure!(
            secret.len() >= 32 && secret.is_ascii() && !secret.chars().any(char::is_control),
            "Foundry service authorization unavailable"
        );
        Ok(Self {
            base,
            secret: secret.into(),
            client: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(40))
                .build()?,
        })
    }

    #[allow(clippy::disallowed_methods)] // Configuration is resolved outside durable workflow bodies.
    pub fn configured() -> anyhow::Result<Self> {
        Self::new(
            &std::env::var("ADAM_FOUNDRY_TOOLS_URL")?,
            &std::env::var("ADAM_FOUNDRY_SERVICE_SECRET")?,
            std::env::var("ADAM_LOCAL_MODE").ok().as_deref() == Some("loopback-compose"),
        )
    }

    async fn post(&self, path: &str, body: Value) -> anyhow::Result<(u16, Value)> {
        let response = self
            .client
            .post(self.base.join(path)?)
            .bearer_auth(&self.secret)
            .json(&body)
            .send()
            .await
            .map_err(|_| {
                anyhow::anyhow!(
                    "Foundry unavailable; reconcile with the original operationId before retrying"
                )
            })?;
        let status = response.status().as_u16();
        // Do not surface infrastructure errors or an intermediary HTML page to an agent.
        if status >= 500 || (300..400).contains(&status) {
            return Ok((
                status,
                json!({"error":"Foundry unavailable; reconcile with the original operationId before retrying"}),
            ));
        }
        let body = response
            .json()
            .await
            .map_err(|_| anyhow::anyhow!("Invalid Foundry response"))?;
        Ok((status, body))
    }

    /// Each request resolves the opaque token again. Tokens never enter session state.
    pub async fn authenticate(
        &self,
        request: &ChannelRequest,
    ) -> Result<Option<SessionAuthContext>, AuthError> {
        let token =
            extract_bearer_token(request.header("authorization")).ok_or_else(unauthenticated)?;
        if token.len() < 16
            || token.len() > 4096
            || !token.is_ascii()
            || token.chars().any(char::is_whitespace)
        {
            return Err(unauthenticated());
        }
        let (status, value) = self
            .post("internal/agent-access/authenticate", json!({"token":token}))
            .await
            .map_err(|_| unavailable())?;
        match status {
            200 => {}
            401 => return Err(unauthenticated()),
            403 => return Err(AuthError::forbidden(AuthErrorOptions::default())),
            _ => return Err(unavailable()),
        }
        let grant: Grant = serde_json::from_value(value).map_err(|_| unavailable())?;
        grant.context().map(Some).map_err(|_| unavailable())
    }

    /// The owner rechecks the grant and each resource's Casbin policy at execution time.
    pub async fn operation(
        &self,
        auth: &SessionAuthContext,
        operation: &str,
        arguments: Value,
    ) -> anyhow::Result<(u16, Value)> {
        let grant_attribute = match (auth.authenticator.as_str(), auth.principal_type.as_str()) {
            ("external-agent", "user") => "agent_connection_id",
            ("foundry-service", "service") => "foundry_external_grant_id",
            _ => anyhow::bail!("External-agent authorization required"),
        };
        anyhow::ensure!(
            OPERATIONS.contains(&operation) && arguments.is_object(),
            "Unknown operation or invalid arguments"
        );
        let grant_id = match auth.attributes.get(grant_attribute) {
            Some(AuthAttributeValue::One(value)) => value,
            _ => anyhow::bail!("Verified agent grant unavailable"),
        };
        uuid::Uuid::parse_str(grant_id)
            .map_err(|_| anyhow::anyhow!("Verified agent grant unavailable"))?;
        self.post(
            "internal/agent-access/operations",
            json!({"grant_id":grant_id,"operation":operation,"arguments":arguments}),
        )
        .await
    }
}

#[derive(Deserialize)]
struct Grant {
    id: String,
    actor_id: String,
    org_id: String,
    project_id: String,
    client_id: String,
}
impl Grant {
    fn context(self) -> anyhow::Result<SessionAuthContext> {
        for value in [&self.id, &self.actor_id, &self.org_id, &self.project_id] {
            uuid::Uuid::parse_str(value)?;
        }
        anyhow::ensure!(!self.client_id.trim().is_empty(), "Missing client identity");
        Ok(SessionAuthContext {
            authenticator: "external-agent".into(),
            principal_type: "user".into(),
            principal_id: self.actor_id.clone(),
            subject: Some(self.actor_id),
            issuer: None,
            attributes: [
                ("browser_tenant_id", self.org_id),
                ("browser_project_id", self.project_id),
                ("agent_connection_id", self.id),
                ("agent_client_id", self.client_id),
            ]
            .into_iter()
            .map(|(k, v)| (k.into(), AuthAttributeValue::One(v)))
            .collect(),
        })
    }
}
fn unauthenticated() -> AuthError {
    AuthError::unauthenticated(AuthErrorOptions {
        challenges: vec![UnauthorizedChallenge::bearer()],
        ..Default::default()
    })
}
fn unavailable() -> AuthError {
    AuthError::Other("Agent authorization unavailable".into())
}

/// Explicit resource URL prevents proxy host headers from defining the OAuth audience.
#[allow(clippy::disallowed_methods)]
pub fn channel_auth() -> AuthFn {
    let auth = AuthFn::new(|request| async move {
        if extract_bearer_token(request.header("authorization")).is_none() {
            return Err(unauthenticated());
        }
        FoundryAccess::configured()
            .map_err(|_| unavailable())?
            .authenticate(&request)
            .await
    });
    let resource = std::env::var("ADAM_EXTERNAL_MCP_RESOURCE");
    let issuer = std::env::var("ADAM_FOUNDRY_PUBLIC_ORIGIN");
    match (resource, issuer) {
        (Err(_), Err(_)) => auth,
        (Ok(resource), Ok(issuer)) => with_resource_metadata(auth, &resource, &issuer)
            .expect("Valid external MCP resource and Foundry authorization origin"),
        _ => panic!(
            "ADAM_EXTERNAL_MCP_RESOURCE and ADAM_FOUNDRY_PUBLIC_ORIGIN must be configured together"
        ),
    }
}

pub const OPERATIONS: &[&str] = &[
    "projects.list",
    "threads.list",
    "threads.get",
    "threads.create",
    "threads.command",
    "decisions.request",
    "decisions.get",
    "documents.list",
    "documents.get",
    "documents.edit",
    "documents.checkpoints",
    "documents.checkpoint",
    "conversations.get",
    "conversations.create",
    "conversations.message",
];

/// Use the exact same scope as Foundry's authorization and token endpoints.
pub fn with_resource_metadata(
    auth: AuthFn,
    resource: &str,
    issuer: &str,
) -> Result<AuthFn, adam::channels::mcp::BoxError> {
    oauth_resource(
        vec![auth],
        OAuthResourceOptions {
            metadata_path: None,
            resource: Some(resource.into()),
            scopes: Some(vec!["system:access".into()]),
            authorization_servers: vec![issuer.into()],
        },
    )
}
