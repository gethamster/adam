//! Remote, workspace and dynamic subagents (`public/definitions/{remote-agent,workspace-agent}.ts`,
//! `public/agents/auth.ts`).

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_protocol::JsonObject;
use adam_protocol::routes::EVE_SESSION_ROUTE_PATH;
use serde::{Deserialize, Serialize};

use crate::agent::AgentDefinition;
use crate::dynamic::DynamicDefinition;
use crate::{BoxError, BoxFuture};

/// A static string or a per-request resolver.
#[derive(Clone)]
pub enum TokenValue {
    Static(String),
    Resolver(Arc<dyn Fn() -> BoxFuture<'static, Result<String, BoxError>> + Send + Sync>),
}

impl TokenValue {
    pub async fn resolve(&self) -> Result<String, BoxError> {
        match self {
            TokenValue::Static(s) => Ok(s.clone()),
            TokenValue::Resolver(f) => f().await,
        }
    }
}

/// Static headers or a per-request resolver.
#[derive(Clone)]
pub enum HeadersValue {
    Static(BTreeMap<String, String>),
    Resolver(
        Arc<
            dyn Fn() -> BoxFuture<'static, Result<BTreeMap<String, String>, BoxError>>
                + Send
                + Sync,
        >,
    ),
}

impl HeadersValue {
    pub async fn resolve(&self) -> Result<BTreeMap<String, String>, BoxError> {
        match self {
            HeadersValue::Static(h) => Ok(h.clone()),
            HeadersValue::Resolver(f) => f().await,
        }
    }
}

/// Headers an outbound auth hook merges onto a remote-agent request.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OutboundAuth {
    pub headers: BTreeMap<String, String>,
}

/// Outbound request auth hook for remote agent dispatch; runs once per outbound request.
pub type OutboundAuthFn =
    Arc<dyn Fn() -> BoxFuture<'static, Result<OutboundAuth, BoxError>> + Send + Sync>;

/// `Bearer` authorization from a static token or resolver.
pub fn bearer(token: TokenValue) -> OutboundAuthFn {
    Arc::new(move || {
        let token = token.clone();
        Box::pin(async move {
            let value = token.resolve().await?;
            Ok(OutboundAuth {
                headers: BTreeMap::from([("authorization".to_string(), format!("Bearer {value}"))]),
            })
        })
    })
}

/// HTTP Basic authorization; base64-encodes the credentials per request.
pub fn basic(username: impl Into<String>, password: TokenValue) -> OutboundAuthFn {
    let username = username.into();
    Arc::new(move || {
        let username = username.clone();
        let password = password.clone();
        Box::pin(async move {
            use base64::Engine;
            let secret = password.resolve().await?;
            let encoded =
                base64::engine::general_purpose::STANDARD.encode(format!("{username}:{secret}"));
            Ok(OutboundAuth {
                headers: BTreeMap::from([(
                    "authorization".to_string(),
                    format!("Basic {encoded}"),
                )]),
            })
        })
    })
}

/// Base URL of a remote deployment: static (baked into the manifest) or resolved at runtime.
#[derive(Clone)]
pub enum RemoteAgentUrl {
    Static(String),
    Resolver(Arc<dyn Fn() -> BoxFuture<'static, Result<String, BoxError>> + Send + Sync>),
}

impl From<&str> for RemoteAgentUrl {
    fn from(value: &str) -> Self {
        RemoteAgentUrl::Static(value.to_string())
    }
}
impl From<String> for RemoteAgentUrl {
    fn from(value: String) -> Self {
        RemoteAgentUrl::Static(value)
    }
}

impl RemoteAgentUrl {
    pub fn static_url(&self) -> Option<&str> {
        match self {
            RemoteAgentUrl::Static(u) => Some(u),
            RemoteAgentUrl::Resolver(_) => None,
        }
    }
    pub async fn resolve(&self) -> Result<String, BoxError> {
        match self {
            RemoteAgentUrl::Static(u) => Ok(u.clone()),
            RemoteAgentUrl::Resolver(f) => f().await,
        }
    }
}

/// Public definition for a remote agent, lowered by the compiler to a subagent tool.
#[derive(Clone)]
pub struct RemoteAgentDefinition {
    pub auth: Option<OutboundAuthFn>,
    /// The parent reads this as the lowered subagent tool's description.
    pub description: String,
    /// Forwards the dispatching turn's session principal to the remote deployment. Defaults to `false`.
    pub forward_principal: Option<bool>,
    pub headers: Option<HeadersValue>,
    pub output_schema: Option<JsonObject>,
    /// Route appended to `url` for the create-session request (default `/eve/v1/session`).
    pub path: String,
    /// Whether the remote agent is exposed to the parent model as a tool. Defaults to `true`.
    pub tool: Option<bool>,
    pub url: RemoteAgentUrl,
    /// Set when produced by [`define_workspace_agent`].
    pub workspace_name: Option<String>,
    /// Stable id of the authored `define_remote_agent(...)` call site whose `auth`/`headers`
    /// these are (eve's hoisted `__eveResolveRemoteAgentCredentials.stepId`). A dynamic remote
    /// selection persists only this id, never the credential values or closures; the runtime
    /// re-reads the live functions from its credential registry at dispatch time. `None` when the
    /// definition carries no `auth`/`headers` or was built without [`define_remote_agent`].
    pub credentials_step_id: Option<String>,
}

impl std::fmt::Debug for RemoteAgentDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteAgentDefinition")
            .field("description", &self.description)
            .field("path", &self.path)
            .field("url", &self.url.static_url())
            .field("workspace_name", &self.workspace_name)
            .finish()
    }
}

/// Authored input that [`define_remote_agent`] accepts.
#[derive(Clone, Default)]
pub struct RemoteAgentInput {
    pub auth: Option<OutboundAuthFn>,
    pub description: String,
    pub forward_principal: Option<bool>,
    pub headers: Option<HeadersValue>,
    pub output_schema: Option<JsonObject>,
    pub path: Option<String>,
    pub tool: Option<bool>,
    pub url: Option<RemoteAgentUrl>,
}

/// Prefix of a dynamic remote agent's credentials step id (`eve:dynamic-remote-agent//...`).
pub const DYNAMIC_REMOTE_AGENT_CREDENTIALS_STEP_PREFIX: &str = "eve:dynamic-remote-agent//";

/// Content-addressed credentials step id for one authored call site
/// (`transformDynamicRemoteAgentCredentials`). eve hashes `<moduleId>//<call source>`; so does
/// `adam::dynamic!(subagent { .. })` for every inline `define_remote_agent(Input { .. })` call it
/// hoists (with the module path as the module id), which also registers the credentials at link
/// time so the id resolves after a restart. A call the macro cannot see falls back to hashing
/// [`define_remote_agent`]'s `file:line:column`, equally stable across rebuilds.
pub fn dynamic_remote_agent_credentials_step_id(call_site: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(call_site.as_bytes());
    let hash: String = digest
        .iter()
        .take(8)
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("{DYNAMIC_REMOTE_AGENT_CREDENTIALS_STEP_PREFIX}__eve_dynamic_remote_credentials_{hash}")
}

/// Defines a remote agent; `path` defaults to the framework create-session route.
///
/// When `auth` or `headers` is present, the caller's source location becomes the definition's
/// [`credentials_step_id`](RemoteAgentDefinition::credentials_step_id), so a dynamic resolver
/// that returns this definition can keep its credentials out of durable workflow state.
#[track_caller]
pub fn define_remote_agent(input: RemoteAgentInput) -> RemoteAgentDefinition {
    // Read outside the closure: `#[track_caller]` does not propagate into closures.
    let location = std::panic::Location::caller();
    let credentials_step_id = (input.auth.is_some() || input.headers.is_some()).then(|| {
        dynamic_remote_agent_credentials_step_id(&format!(
            "{}:{}:{}",
            location.file(),
            location.line(),
            location.column()
        ))
    });
    RemoteAgentDefinition {
        credentials_step_id,
        auth: input.auth,
        description: input.description,
        forward_principal: input.forward_principal,
        headers: input.headers,
        output_schema: input.output_schema,
        path: input
            .path
            .unwrap_or_else(|| EVE_SESSION_ROUTE_PATH.to_string()),
        tool: input.tool,
        url: input.url.unwrap_or(RemoteAgentUrl::Static(String::new())),
        workspace_name: None,
    }
}

/// Runtime transport for one workspace peer.
#[derive(Clone)]
pub struct WorkspaceAgentTransport {
    pub auth: Option<OutboundAuthFn>,
    pub headers: Option<HeadersValue>,
    pub url: RemoteAgentUrl,
}

/// A workspace peer exposed as one remote subagent.
#[derive(Clone)]
pub struct WorkspaceAgentDefinition {
    pub description: Option<String>,
    pub forward_principal: Option<bool>,
    pub output_schema: Option<JsonObject>,
    /// Name of the peer workspace member, such as `research`.
    pub name: String,
    pub tool: Option<bool>,
    pub transport: Option<WorkspaceAgentTransport>,
}

/// Environment variable naming the public base URL of this deployment (adam's stand-in for
/// `VERCEL_URL` / `VERCEL_PROJECT_PRODUCTION_URL`).
pub const PUBLIC_URL_ENV: &str = "ADAM_PUBLIC_URL";
/// Environment variable carrying the public route prefix of a workspace member (`EVE_PUBLIC_ROUTE_PREFIX`).
pub const PUBLIC_ROUTE_PREFIX_ENV: &str = "EVE_PUBLIC_ROUTE_PREFIX";

#[allow(clippy::disallowed_methods)] // deployment configuration is read from the environment by design
fn default_workspace_transport(name: &str) -> WorkspaceAgentTransport {
    let name = name.to_string();
    WorkspaceAgentTransport {
        auth: None,
        headers: None,
        url: RemoteAgentUrl::Resolver(Arc::new(move || {
            let name = name.clone();
            Box::pin(async move {
                let base = std::env::var(PUBLIC_URL_ENV).ok();
                let prefix = std::env::var(PUBLIC_ROUTE_PREFIX_ENV).ok();
                resolve_workspace_agent_url(&name, base.as_deref(), prefix.as_deref())
            })
        })),
    }
}

/// The default workspace transport's URL for peer `name`, from this deployment's public base URL
/// and its own public route prefix: the peer shares the caller's route namespace (the prefix
/// minus its last segment), `/eve` by default.
pub fn resolve_workspace_agent_url(
    name: &str,
    public_url: Option<&str>,
    public_route_prefix: Option<&str>,
) -> Result<String, BoxError> {
    let base = public_url.filter(|v| !v.is_empty()).ok_or_else(|| -> BoxError {
        format!("No default workspace-agent transport is available in this environment. Set {PUBLIC_URL_ENV} or provide transport to define_workspace_agent().").into()
    })?;
    let namespace = match public_route_prefix.filter(|v| !v.is_empty()) {
        Some(prefix) => prefix
            .rsplit_once('/')
            .map(|(head, _)| head.to_string())
            .unwrap_or_default(),
        None => "/eve".to_string(),
    };
    Ok(format!("{}{namespace}/{name}", base.trim_end_matches('/')))
}

/// Defines one workspace peer as a remote subagent.
#[track_caller]
pub fn define_workspace_agent(definition: WorkspaceAgentDefinition) -> RemoteAgentDefinition {
    let transport = definition
        .transport
        .unwrap_or_else(|| default_workspace_transport(&definition.name));
    let mut remote = define_remote_agent(RemoteAgentInput {
        auth: transport.auth,
        description: definition.description.unwrap_or_default(),
        forward_principal: definition.forward_principal,
        headers: transport.headers,
        output_schema: definition.output_schema,
        path: None,
        tool: definition.tool,
        url: Some(transport.url),
    });
    remote.workspace_name = Some(definition.name);
    remote
}

/// Reads the workspace member name from a branded workspace subagent (`workspaceSubagentName`).
pub fn workspace_subagent_name(definition: &RemoteAgentDefinition) -> Option<&str> {
    definition.workspace_name.as_deref()
}

/// Configuration a dynamic subagent resolver may select at runtime.
#[derive(Clone, Debug)]
pub enum DynamicSubagentResult {
    /// A local subagent; `description` is required so the parent knows when to delegate.
    Local(AgentDefinition),
    Remote(RemoteAgentDefinition),
    None,
}

/// A `subagents/<id>.rs` or `subagents/<id>/agent.rs` export that is not a plain local agent.
#[derive(Clone)]
pub enum SubagentExport {
    Remote(Arc<RemoteAgentDefinition>),
    Dynamic {
        definition: Arc<DynamicDefinition<DynamicSubagentResult>>,
        build: Option<crate::agent::BuildConfig>,
    },
}

impl std::fmt::Debug for SubagentExport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SubagentExport::Remote(r) => f.debug_tuple("Remote").field(r).finish(),
            SubagentExport::Dynamic { definition, .. } => f
                .debug_tuple("Dynamic")
                .field(&definition.event_names())
                .finish(),
        }
    }
}

/// Serializable descriptor of a remote agent for the compiled manifest.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteAgentDescriptor {
    pub description: String,
    pub forward_principal: bool,
    pub has_auth: bool,
    pub has_headers: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<JsonObject>,
    pub path: String,
    pub tool: bool,
    /// Present when the URL is static; dynamic URLs resolve at runtime.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_name: Option<String>,
}

impl RemoteAgentDefinition {
    pub fn describe(&self) -> RemoteAgentDescriptor {
        RemoteAgentDescriptor {
            description: self.description.clone(),
            forward_principal: self.forward_principal.unwrap_or(false),
            has_auth: self.auth.is_some(),
            has_headers: self.headers.is_some(),
            output_schema: self.output_schema.clone(),
            path: self.path.clone(),
            tool: self.tool.unwrap_or(true),
            url: self.url.static_url().map(str::to_string),
            workspace_name: self.workspace_name.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    //! Port of `internal/workflow-bundle/dynamic-remote-agent-transform.test.ts`'s id contract:
    //! a content-addressed id per authored call site, present only when credentials are.

    use super::*;

    fn with_headers() -> RemoteAgentInput {
        RemoteAgentInput {
            description: "Remote research.".into(),
            headers: Some(HeadersValue::Static(BTreeMap::from([(
                "x-runtime".to_string(),
                "fresh".to_string(),
            )]))),
            url: Some("https://research.example.com".into()),
            ..Default::default()
        }
    }

    #[test]
    fn a_credentialed_call_site_gets_a_stable_content_addressed_step_id() {
        let ids: Vec<_> = (0..2)
            .map(|_| define_remote_agent(with_headers()).credentials_step_id)
            .collect();
        let id = ids[0].clone().expect("step id");
        let prefix = "eve:dynamic-remote-agent//__eve_dynamic_remote_credentials_";
        assert!(id.starts_with(prefix));
        assert_eq!(id.len(), prefix.len() + 16);
        // The same call site (one line, evaluated twice) shares one id.
        assert_eq!(ids[0], ids[1]);
    }

    #[test]
    fn distinct_call_sites_get_distinct_step_ids() {
        let first = define_remote_agent(with_headers()).credentials_step_id;
        let second = define_remote_agent(with_headers()).credentials_step_id;
        assert_ne!(first, second);
    }

    #[test]
    fn a_definition_without_auth_or_headers_has_no_step_id() {
        let definition = define_remote_agent(RemoteAgentInput {
            description: "Remote research.".into(),
            url: Some("https://research.example.com".into()),
            ..Default::default()
        });
        assert!(definition.credentials_step_id.is_none());
    }

    #[test]
    fn the_step_id_hashes_the_call_site() {
        assert_eq!(
            dynamic_remote_agent_credentials_step_id("a.rs:1:1"),
            dynamic_remote_agent_credentials_step_id("a.rs:1:1")
        );
        assert_ne!(
            dynamic_remote_agent_credentials_step_id("a.rs:1:1"),
            dynamic_remote_agent_credentials_step_id("b.rs:1:1")
        );
    }
}

#[cfg(test)]
#[path = "workspace_agent_eve_tests.rs"]
mod workspace_agent_eve_tests;
