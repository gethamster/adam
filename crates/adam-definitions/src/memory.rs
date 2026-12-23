//! Memory providers (`public/memory/index.ts`, `public/memory/scope.ts`, `shared/memory-definition.ts`).

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_protocol::{JsonValue, ModelMessage};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::approval::Approval;
use crate::context::{CancelToken, SessionAuth, SessionContext};
use crate::dynamic::DynamicResolveContext;
use crate::tool::{ToModelOutputFn, ToolExecuteFn};
use crate::{BoxError, BoxFuture};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemoryNamespaceContext {
    pub app_root: String,
    pub node: String,
    pub slot: String,
}

#[derive(Clone)]
pub enum MemoryNamespaceDefinition {
    Static(String),
    None,
    Resolver(
        Arc<
            dyn Fn(MemoryNamespaceContext) -> BoxFuture<'static, Result<Option<String>, BoxError>>
                + Send
                + Sync,
        >,
    ),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum MemoryScopeValue {
    One(String),
    Many(Vec<String>),
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct MemoryScopeChannel {
    pub kind: Option<String>,
    pub continuation_token: Option<String>,
    pub metadata: Option<serde_json::Map<String, JsonValue>>,
}

#[derive(Clone, Debug)]
pub struct MemoryScopeContext {
    pub abort: CancelToken,
    pub session_id: String,
    pub auth: SessionAuth,
    pub channel: MemoryScopeChannel,
}

#[derive(Clone)]
pub enum MemoryScopeDefinition {
    Static(String),
    None,
    Resolver(
        Arc<
            dyn Fn(
                    MemoryScopeContext,
                )
                    -> BoxFuture<'static, Result<Option<MemoryScopeValue>, BoxError>>
                + Send
                + Sync,
        >,
    ),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryScope {
    pub key: String,
    pub namespace: String,
    pub value: MemoryScopeValue,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryRecallMessage {
    pub content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

/// Messages a provider contributes at a recall point; `None` contributes nothing.
pub type MemoryRecallResult = Option<Vec<MemoryRecallMessage>>;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MemoryTurnContext {
    pub id: String,
    pub input: Vec<ModelMessage>,
    pub sequence: u64,
}

/// Shared context for every memory operation.
#[derive(Clone)]
pub struct MemoryOperationContext {
    pub session: Arc<dyn SessionContext>,
    pub abort: CancelToken,
    pub messages: Vec<ModelMessage>,
    pub operation_id: String,
    pub scope: MemoryScope,
    pub slot: String,
}

#[derive(Clone)]
pub struct MemoryTurnStartedContext {
    pub operation: MemoryOperationContext,
    pub turn: MemoryTurnContext,
}

#[derive(Clone)]
pub struct MemoryCompactionCompletedContext {
    pub operation: MemoryOperationContext,
    pub turn: Option<MemoryTurnContext>,
    pub compaction_model_id: String,
}

pub struct MemoryCompactionRequestedContext {
    pub operation: MemoryOperationContext,
    pub turn: Option<MemoryTurnContext>,
    pub compaction_model_id: String,
    pub usage_input_tokens: Option<u64>,
}

pub struct MemoryTurnCompletedContext {
    pub operation: MemoryOperationContext,
    pub turn: MemoryTurnContext,
}

pub struct MemoryToolsContext {
    pub resolve: DynamicResolveContext,
    pub scope: MemoryScope,
    pub slot: String,
    pub turn: MemoryTurnContext,
}

/// A tool a memory provider contributes (`save_memory`, `remove_memory`, ...).
#[derive(Clone)]
pub struct MemoryToolDefinition {
    pub approval: Option<Approval>,
    pub description: String,
    pub execute: ToolExecuteFn,
    pub input_schema: serde_json::Map<String, JsonValue>,
    pub output_schema: Option<serde_json::Map<String, JsonValue>>,
    pub to_model_output: Option<ToModelOutputFn>,
}

pub type MemoryToolSet = BTreeMap<String, MemoryToolDefinition>;

/// Memory provider lifecycle: recall at turn/compaction boundaries, capture after them, tools.
///
/// A recall that fails quickly is asked once more with the same `operation_id`. When it still
/// fails, the turn goes on without recalled memory.
pub trait MemoryProvider: Send + Sync {
    fn recall_turn_started(
        &self,
        context: MemoryTurnStartedContext,
    ) -> BoxFuture<'_, Result<MemoryRecallResult, BoxError>>;
    fn recall_compaction_completed(
        &self,
        context: MemoryCompactionCompletedContext,
    ) -> BoxFuture<'_, Result<MemoryRecallResult, BoxError>> {
        let _ = context;
        Box::pin(async { Ok(None) })
    }
    fn capture_compaction_requested(
        &self,
        context: MemoryCompactionRequestedContext,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        let _ = context;
        Box::pin(async { Ok(()) })
    }
    fn capture_turn_completed(
        &self,
        context: MemoryTurnCompletedContext,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        let _ = context;
        Box::pin(async { Ok(()) })
    }
    fn tools(
        &self,
        context: MemoryToolsContext,
    ) -> BoxFuture<'_, Result<Option<MemoryToolSet>, BoxError>> {
        let _ = context;
        Box::pin(async { Ok(None) })
    }
    fn has_compaction_recall(&self) -> bool {
        false
    }
    fn has_capture(&self) -> bool {
        false
    }
    fn has_tools(&self) -> bool {
        false
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MemoryVisibility {
    #[default]
    Scope,
    Session,
}

/// A `define_memory` export.
#[derive(Clone)]
pub struct MemoryDefinition {
    pub description: Option<String>,
    pub namespace: Option<MemoryNamespaceDefinition>,
    pub provider: Arc<dyn MemoryProvider>,
    pub scope: MemoryScopeDefinition,
    pub visibility: Option<MemoryVisibility>,
}

impl std::fmt::Debug for MemoryDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryDefinition")
            .field("description", &self.description)
            .field("visibility", &self.visibility)
            .finish()
    }
}

const NAMESPACE_VERSION: &str = "eve-memory-default-namespace-v1";
/// Environment variable marking this deployment as a workspace member mounted under a route
/// prefix (`internal/application/build-output-environment.ts`'s
/// `EVE_INTERNAL_AGENT_WORKSPACE_MEMBER_ENV`).
const WORKSPACE_MEMBER_ENV: &str = "EVE_INTERNAL_AGENT_WORKSPACE_MEMBER";

/// Vercel project id visible to this process: `VERCEL_PROJECT_ID` when exposed, else the
/// `project_id` claim of `VERCEL_OIDC_TOKEN` (`shared/vercel-project.ts`).
///
/// Duplicated from `adam_runtime::vercel_project::resolve_vercel_project_id_from` because
/// `adam-definitions` sits below `adam-runtime` in the crate dependency DAG (PLAN.md decision 14)
/// and cannot depend on it.
fn resolve_vercel_project_id(env: &impl Fn(&str) -> Option<String>) -> Option<String> {
    if let Some(project_id) = env("VERCEL_PROJECT_ID")
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
    {
        return Some(project_id);
    }
    let token = env("VERCEL_OIDC_TOKEN")
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())?;
    decode_vercel_oidc_project_claim(&token)
}

/// The `project_id` claim of a Vercel OIDC token payload, decoded without signature
/// verification (`shared/vercel-project.ts`'s `decodeVercelOidcTokenClaims`).
fn decode_vercel_oidc_project_claim(token: &str) -> Option<String> {
    use base64::Engine;
    use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};

    let base64url = GeneralPurpose::new(
        &base64::alphabet::URL_SAFE,
        GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
    );
    let payload_segment = token
        .split('.')
        .nth(1)
        .filter(|segment| !segment.is_empty())?;
    let bytes = base64url.decode(payload_segment).ok()?;
    let serde_json::Value::Object(payload) = serde_json::from_slice(&bytes).ok()? else {
        return None;
    };
    payload
        .get("project_id")
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
}

/// Normalizes a configured mount prefix into `/prefix` form, or `None` when unset
/// (`shared/public-route-prefix.ts`). Duplicated from
/// `adam_session::workflow_callback_url::normalize_public_route_prefix` for the same layering
/// reason as [`resolve_vercel_project_id`].
fn normalize_public_route_prefix(value: Option<&str>) -> Option<String> {
    let value = value?.trim().trim_end_matches('/');
    if value.is_empty() || value == "/" {
        return None;
    }
    Some(match value.strip_prefix('/') {
        Some(rest) => format!("/{rest}"),
        None => format!("/{value}"),
    })
}

/// Default namespace: a local identity is a hash of the app root; on Vercel, identity is the
/// project id plus deployment environment, preview identity, and workspace mount prefix
/// (`public/memory/index.ts`'s `defaultNamespace`).
#[allow(clippy::disallowed_methods)] // deployment configuration is read from the environment by design
pub fn default_namespace(context: &MemoryNamespaceContext) -> String {
    default_namespace_from(context, &|name| std::env::var(name).ok())
}

fn default_namespace_from(
    context: &MemoryNamespaceContext,
    env: &impl Fn(&str) -> Option<String>,
) -> String {
    let Some(project_id) = resolve_vercel_project_id(env) else {
        use base64::Engine;
        let digest = Sha256::digest(context.app_root.as_bytes());
        let hash = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(digest);
        return serde_json::to_string(&serde_json::json!([
            NAMESPACE_VERSION,
            "local",
            hash,
            context.node,
            context.slot
        ]))
        .expect("serializes");
    };

    let trimmed = |name: &str| {
        env(name)
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
    };
    let environment = trimmed("VERCEL_TARGET_ENV")
        .or_else(|| trimmed("VERCEL_ENV"))
        .unwrap_or_else(|| "production".to_string());
    let preview_identity = (environment == "preview").then(|| {
        trimmed("VERCEL_GIT_COMMIT_REF")
            .or_else(|| trimmed("VERCEL_DEPLOYMENT_ID"))
            .or_else(|| trimmed("VERCEL_URL"))
            .unwrap_or_else(|| "unknown-preview".to_string())
    });
    let public_route_prefix = (env(WORKSPACE_MEMBER_ENV).as_deref() == Some("1")).then(|| {
        normalize_public_route_prefix(env(crate::subagent::PUBLIC_ROUTE_PREFIX_ENV).as_deref())
    });

    let mut parts = vec![
        JsonValue::String(NAMESPACE_VERSION.to_string()),
        JsonValue::String("vercel".to_string()),
        JsonValue::String(project_id),
        JsonValue::String(environment),
        preview_identity.map_or(JsonValue::Null, JsonValue::String),
    ];
    if let Some(prefix) = public_route_prefix {
        parts.push(prefix.map_or(JsonValue::Null, JsonValue::String));
    }
    parts.push(JsonValue::String(context.node.clone()));
    parts.push(JsonValue::String(context.slot.clone()));
    serde_json::to_string(&parts).expect("serializes")
}

/// Scope memory by the current authenticated principal (`scope.byPrincipal`).
pub fn by_principal(context: &MemoryScopeContext) -> Option<String> {
    let principal = context.auth.current.as_ref()?;
    if principal.principal_type == "anonymous" || principal.principal_type == "runtime" {
        return None;
    }
    if principal.principal_type == "local-dev" {
        return Some("local-dev".to_string());
    }
    Some(
        serde_json::to_string(&serde_json::json!([
            principal.principal_type,
            principal.authenticator,
            principal.issuer,
            principal.principal_id
        ]))
        .expect("serializes"),
    )
}

/// eve `public/memory/index.test.ts`.
#[cfg(test)]
mod tests {
    use super::*;

    fn env_of(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> + use<> {
        let pairs: Vec<(String, String)> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |name| {
            pairs
                .iter()
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.clone())
        }
    }

    fn root_profile_context(app_root: &str) -> MemoryNamespaceContext {
        MemoryNamespaceContext {
            app_root: app_root.into(),
            node: "__root__".into(),
            slot: "profile".into(),
        }
    }

    #[test]
    fn derives_stable_local_namespaces_without_persisting_the_raw_application_root() {
        let env = env_of(&[("VERCEL_PROJECT_ID", ""), ("VERCEL_OIDC_TOKEN", "")]);
        let input = root_profile_context("/Users/example/private/app");

        let first = default_namespace_from(&input, &env);
        let second = default_namespace_from(&input, &env);

        assert_eq!(first, second);
        assert!(!first.contains(&input.app_root));
        let parsed: serde_json::Value = serde_json::from_str(&first).unwrap();
        let array = parsed.as_array().expect("array");
        assert_eq!(array.len(), 5);
        assert_eq!(array[0], "eve-memory-default-namespace-v1");
        assert_eq!(array[1], "local");
        assert!(array[2].is_string());
        assert_eq!(array[3], "__root__");
        assert_eq!(array[4], "profile");
    }

    #[test]
    fn separates_production_and_preview_namespaces_by_stable_deployment_coordinates() {
        let input = root_profile_context("/app");
        let preview_env = env_of(&[
            ("VERCEL_PROJECT_ID", "prj_123"),
            ("VERCEL_ENV", "preview"),
            ("VERCEL_GIT_COMMIT_REF", "feature/memory"),
        ]);
        let preview = default_namespace_from(&input, &preview_env);
        let production_env = env_of(&[
            ("VERCEL_PROJECT_ID", "prj_123"),
            ("VERCEL_ENV", "production"),
            ("VERCEL_GIT_COMMIT_REF", "feature/memory"),
        ]);
        let production = default_namespace_from(&input, &production_env);

        let parsed: serde_json::Value = serde_json::from_str(&preview).unwrap();
        assert_eq!(
            parsed,
            serde_json::json!([
                "eve-memory-default-namespace-v1",
                "vercel",
                "prj_123",
                "preview",
                "feature/memory",
                "__root__",
                "profile",
            ])
        );
        assert_ne!(preview, production);
    }

    #[test]
    fn separates_workspace_agents_mounted_within_the_same_vercel_project() {
        let input = root_profile_context("/app");
        let support_env = env_of(&[
            ("VERCEL_PROJECT_ID", "prj_123"),
            ("VERCEL_ENV", "production"),
            ("EVE_INTERNAL_AGENT_WORKSPACE_MEMBER", "1"),
            ("EVE_PUBLIC_ROUTE_PREFIX", "/support/"),
        ]);
        let support = default_namespace_from(&input, &support_env);
        let research_env = env_of(&[
            ("VERCEL_PROJECT_ID", "prj_123"),
            ("VERCEL_ENV", "production"),
            ("EVE_INTERNAL_AGENT_WORKSPACE_MEMBER", "1"),
            ("EVE_PUBLIC_ROUTE_PREFIX", "/research"),
        ]);
        let research = default_namespace_from(&input, &research_env);

        let parsed: serde_json::Value = serde_json::from_str(&support).unwrap();
        assert_eq!(
            parsed,
            serde_json::json!([
                "eve-memory-default-namespace-v1",
                "vercel",
                "prj_123",
                "production",
                null,
                "/support",
                "__root__",
                "profile",
            ])
        );
        assert_ne!(support, research);
    }

    #[test]
    fn preserves_standalone_vercel_namespaces_when_a_public_route_prefix_is_configured() {
        let input = root_profile_context("/app");
        let base_env = env_of(&[
            ("VERCEL_PROJECT_ID", "prj_123"),
            ("VERCEL_ENV", "production"),
        ]);
        let unprefixed = default_namespace_from(&input, &base_env);

        let prefixed_env = env_of(&[
            ("VERCEL_PROJECT_ID", "prj_123"),
            ("VERCEL_ENV", "production"),
            ("EVE_PUBLIC_ROUTE_PREFIX", "/support"),
        ]);

        assert_eq!(default_namespace_from(&input, &prefixed_env), unprefixed);
    }

    fn context_with_principal(
        principal_type: Option<&str>,
        principal_id: &str,
    ) -> MemoryScopeContext {
        MemoryScopeContext {
            abort: CancelToken::new(),
            session_id: "session_1".into(),
            auth: SessionAuth {
                current: principal_type.map(|principal_type| adam_protocol::SessionAuthContext {
                    attributes: Default::default(),
                    authenticator: principal_type.into(),
                    issuer: None,
                    principal_id: principal_id.into(),
                    principal_type: principal_type.into(),
                    subject: None,
                }),
                initiator: None,
            },
            channel: Default::default(),
        }
    }

    #[test]
    fn disables_anonymous_and_runtime_principals_and_normalizes_local_development() {
        assert_eq!(
            by_principal(&context_with_principal(None, "principal")),
            None
        );
        assert_eq!(
            by_principal(&context_with_principal(Some("anonymous"), "principal")),
            None
        );
        assert_eq!(
            by_principal(&context_with_principal(Some("runtime"), "principal")),
            None
        );
        assert_eq!(
            by_principal(&context_with_principal(
                Some("local-dev"),
                "machine-specific"
            )),
            Some("local-dev".into())
        );
    }

    #[test]
    fn includes_the_authenticated_principal_coordinates_without_delimiter_flattening() {
        let ctx = MemoryScopeContext {
            abort: CancelToken::new(),
            session_id: "session_1".into(),
            auth: SessionAuth {
                current: Some(adam_protocol::SessionAuthContext {
                    attributes: Default::default(),
                    authenticator: "oidc:primary".into(),
                    issuer: Some("https://issuer.example".into()),
                    principal_id: "user:123".into(),
                    principal_type: "user".into(),
                    subject: None,
                }),
                initiator: None,
            },
            channel: Default::default(),
        };

        let result = by_principal(&ctx).expect("some");
        let parsed: serde_json::Value = serde_json::from_str(&result).unwrap();
        assert_eq!(
            parsed,
            serde_json::json!(["user", "oidc:primary", "https://issuer.example", "user:123"])
        );
    }
}
