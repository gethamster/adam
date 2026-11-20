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

/// The authored outbound contract selected before opening a remote child.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RemoteAgentProtocol {
    /// Existing native Adam requests without an Eve protocol-version negotiation.
    #[default]
    NativeUnversioned,
    /// Current Eve protocol-3 interactions, with supported protocol-2 result negotiation.
    Current,
}

impl RemoteAgentProtocol {
    /// Omits the existing default from durable descriptors and captures.
    pub fn is_native_unversioned(&self) -> bool {
        matches!(self, Self::NativeUnversioned)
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
    /// Selects the remote contract before any request; never inferred from the destination.
    pub remote_protocol: RemoteAgentProtocol,
    /// Route appended to `url` for the create-session request (default `/eve/v1/session`).
    pub path: String,
    /// Whether the remote agent is exposed to the parent model as a tool. Defaults to `true`.
    pub tool: Option<bool>,
    pub url: RemoteAgentUrl,
    /// Set when produced by [`define_workspace_agent`].
    pub workspace_name: Option<String>,
}

impl std::fmt::Debug for RemoteAgentDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteAgentDefinition")
            .field("description", &self.description)
            .field("remote_protocol", &self.remote_protocol)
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
    pub remote_protocol: RemoteAgentProtocol,
    pub path: Option<String>,
    pub tool: Option<bool>,
    pub url: Option<RemoteAgentUrl>,
}

/// Defines a remote agent; credentials remain live callbacks, never durable values.
pub fn define_remote_agent(input: RemoteAgentInput) -> RemoteAgentDefinition {
    RemoteAgentDefinition {
        auth: input.auth,
        description: input.description,
        forward_principal: input.forward_principal,
        headers: input.headers,
        output_schema: input.output_schema,
        remote_protocol: input.remote_protocol,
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
        remote_protocol: RemoteAgentProtocol::NativeUnversioned,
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
                .field(&definition.definition_key)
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
    #[serde(
        default,
        skip_serializing_if = "RemoteAgentProtocol::is_native_unversioned"
    )]
    pub remote_protocol: RemoteAgentProtocol,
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
            remote_protocol: self.remote_protocol,
            path: self.path.clone(),
            tool: self.tool.unwrap_or(true),
            url: self.url.static_url().map(str::to_string),
            workspace_name: self.workspace_name.clone(),
        }
    }
}

#[cfg(test)]
#[path = "workspace_agent_eve_tests.rs"]
mod workspace_agent_eve_tests;

#[cfg(test)]
mod remote_protocol_tests {
    use super::*;

    #[test]
    fn remote_protocol_requires_authored_opt_in_and_preserves_absent_native_descriptors() {
        let native = define_remote_agent(RemoteAgentInput::default());
        assert_eq!(
            native.remote_protocol,
            RemoteAgentProtocol::NativeUnversioned
        );
        let native_wire = serde_json::to_value(native.describe()).unwrap();
        assert!(native_wire.get("remoteProtocol").is_none());
        let decoded: RemoteAgentDescriptor = serde_json::from_value(native_wire.clone()).unwrap();
        assert_eq!(
            decoded.remote_protocol,
            RemoteAgentProtocol::NativeUnversioned
        );
        assert_eq!(serde_json::to_value(decoded).unwrap(), native_wire);

        let current = define_remote_agent(RemoteAgentInput {
            remote_protocol: RemoteAgentProtocol::Current,
            ..Default::default()
        });
        let current_wire = serde_json::to_value(current.describe()).unwrap();
        assert_eq!(current_wire["remoteProtocol"], "current");
        let decoded: RemoteAgentDescriptor = serde_json::from_value(current_wire).unwrap();
        assert_eq!(decoded.remote_protocol, RemoteAgentProtocol::Current);
        assert!(serde_json::from_value::<RemoteAgentProtocol>(serde_json::json!("auto")).is_err());
    }
}
