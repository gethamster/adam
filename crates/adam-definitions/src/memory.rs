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
pub struct MemoryOperationContext {
    pub session: Arc<dyn SessionContext>,
    pub abort: CancelToken,
    pub messages: Vec<ModelMessage>,
    pub operation_id: String,
    pub scope: MemoryScope,
    pub slot: String,
}

pub struct MemoryTurnStartedContext {
    pub operation: MemoryOperationContext,
    pub turn: MemoryTurnContext,
}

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

/// Environment variable naming this deployment for memory namespacing.
pub const DEPLOYMENT_ID_ENV: &str = "ADAM_DEPLOYMENT_ID";
const NAMESPACE_VERSION: &str = "eve-memory-default-namespace-v1";

/// Default namespace: local identity is a hash of the app root; a deployment identity is used
/// when [`DEPLOYMENT_ID_ENV`] is set.
#[allow(clippy::disallowed_methods)] // deployment configuration is read from the environment by design
pub fn default_namespace(context: &MemoryNamespaceContext) -> String {
    match std::env::var(DEPLOYMENT_ID_ENV)
        .ok()
        .filter(|v| !v.trim().is_empty())
    {
        None => {
            use base64::Engine;
            let digest = Sha256::digest(context.app_root.as_bytes());
            let hash = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(digest);
            serde_json::to_string(&serde_json::json!([
                NAMESPACE_VERSION,
                "local",
                hash,
                context.node,
                context.slot
            ]))
            .expect("serializes")
        }
        Some(deployment) => serde_json::to_string(&serde_json::json!([
            NAMESPACE_VERSION,
            "deployment",
            deployment.trim(),
            context.node,
            context.slot
        ]))
        .expect("serializes"),
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scopes_by_principal() {
        let auth = |principal_type: &str| SessionAuth {
            current: Some(adam_protocol::SessionAuthContext {
                attributes: Default::default(),
                authenticator: "jwt-hmac".into(),
                issuer: Some("iss".into()),
                principal_id: "p1".into(),
                principal_type: principal_type.into(),
                subject: None,
            }),
            initiator: None,
        };
        let ctx = |principal_type: &str| MemoryScopeContext {
            abort: CancelToken::new(),
            session_id: "s".into(),
            auth: auth(principal_type),
            channel: Default::default(),
        };
        assert_eq!(
            by_principal(&ctx("user")),
            Some("[\"user\",\"jwt-hmac\",\"iss\",\"p1\"]".into())
        );
        assert_eq!(by_principal(&ctx("anonymous")), None);
        assert_eq!(by_principal(&ctx("local-dev")), Some("local-dev".into()));
    }
}
