//! The runtime a parent starts and addresses local children through
//! (`execution/workflow-runtime.ts` `createWorkflowRuntime` as the subagent tier uses it).

use std::sync::Arc;

use adam_channel::runtime::Runtime;
use adam_context::keys::DynamicSubagentAgentConfig;
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::Engine;

use crate::http::{RemoteHttp, ReqwestRemoteHttp};

/// Creates the runtime that owns local child sessions of one graph node.
pub trait ChildRuntimeFactory: Send + Sync {
    /// `createWorkflowRuntime({ compiledArtifactsSource, dynamicSubagentAgentConfig, nodeId })`.
    fn child_runtime(
        &self,
        node_id: Option<&str>,
        dynamic_subagent_agent_config: Option<DynamicSubagentAgentConfig>,
    ) -> Arc<dyn Runtime>;
    /// Creates a runtime with invocation-bound model configuration. Custom factories must
    /// explicitly support overrides; the default never silently drops an authored selection.
    fn child_runtime_with_overrides(
        &self,
        node_id: Option<&str>,
        config: Option<DynamicSubagentAgentConfig>,
        overrides: Option<adam_context::keys::AgentSessionRuntimeOverrides>,
    ) -> Result<Arc<dyn Runtime>, adam_channel::BoxError> {
        if overrides.is_some() {
            return Err(
                "This child runtime factory does not support session model overrides.".into(),
            );
        }
        Ok(self.child_runtime(node_id, config))
    }
}

/// Everything the subagent tier needs to reach the world: the durable engine that starts child
/// runs, the artifacts every child resolves its bundle from, the parent's public callback origin,
/// and the outbound HTTP client remote dispatch uses.
#[derive(Clone)]
pub struct SubagentTierConfig {
    pub engine: Arc<Engine>,
    pub compiled_artifacts_source: RuntimeCompiledArtifactsSource,
    /// Session lifetime for child runs, in the nested-option shape
    /// [`SessionRuntimeConfig`] uses (`None` = default, `Some(None)` = no deadline).
    pub session_timeout_ms: Option<Option<i64>>,
    pub model_calls_per_step: u32,
    /// Public origin a remote child posts its callback to. When absent, dispatch falls back to
    /// the deployment origin the host installed at boot (eve's
    /// `resolveWorkflowCallbackBaseUrl(getWorkflowMetadata().url)`, see
    /// [`SubagentTierConfig::resolved_callback_base_url`]); with neither, remote dispatch fails
    /// closed.
    pub callback_base_url: Option<String>,
    pub http: Arc<dyn RemoteHttp>,
}

impl std::fmt::Debug for SubagentTierConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubagentTierConfig")
            .field("deployment_id", &self.engine.deployment_id())
            .field("callback_base_url", &self.callback_base_url)
            .finish_non_exhaustive()
    }
}

impl SubagentTierConfig {
    /// A config over `engine` with the process HTTP client and no public callback origin.
    pub fn new(
        engine: Arc<Engine>,
        compiled_artifacts_source: RuntimeCompiledArtifactsSource,
    ) -> Self {
        SubagentTierConfig {
            engine,
            compiled_artifacts_source,
            session_timeout_ms: None,
            model_calls_per_step: 1,
            callback_base_url: None,
            http: Arc::new(ReqwestRemoteHttp::default()),
        }
    }
    pub fn with_callback_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.callback_base_url = Some(base_url.into());
        self
    }
    /// The callback base URL a remote child posts back to: the configured public origin, else
    /// the served deployment's own origin (`resolveWorkflowCallbackBaseUrl`).
    pub fn resolved_callback_base_url(&self) -> Option<String> {
        self.callback_base_url
            .clone()
            .or_else(adam_session::workflow_callback_url::callback_base_url)
    }
    fn configured_child_runtime(
        &self,
        node_id: Option<&str>,
        config: Option<DynamicSubagentAgentConfig>,
    ) -> Arc<SessionRuntime> {
        SessionRuntime::new(
            self.engine.clone(),
            SessionRuntimeConfig {
                compiled_artifacts_source: self.compiled_artifacts_source.clone(),
                node_id: node_id.map(str::to_string),
                session_timeout_ms: self.session_timeout_ms,
                model_calls_per_step: self.model_calls_per_step,
            },
        )
        .with_dynamic_subagent_agent_config(config)
    }
    pub fn with_http(mut self, http: Arc<dyn RemoteHttp>) -> Self {
        self.http = http;
        self
    }
}

impl ChildRuntimeFactory for SubagentTierConfig {
    fn child_runtime(
        &self,
        node_id: Option<&str>,
        dynamic_subagent_agent_config: Option<DynamicSubagentAgentConfig>,
    ) -> Arc<dyn Runtime> {
        self.configured_child_runtime(node_id, dynamic_subagent_agent_config)
    }
    fn child_runtime_with_overrides(
        &self,
        node_id: Option<&str>,
        config: Option<DynamicSubagentAgentConfig>,
        overrides: Option<adam_context::keys::AgentSessionRuntimeOverrides>,
    ) -> Result<Arc<dyn Runtime>, adam_channel::BoxError> {
        Ok(self
            .configured_child_runtime(node_id, config)
            .with_agent_session_runtime_overrides(overrides))
    }
}
