//! Boots the subagent tier (plan decision, the adam-subagents report's boot wiring).
//!
//! `install_subagents` is the facade's single call at boot, after the workflow engine exists:
//! it installs the process-wide child-session runtime, the parent hook resumer and the workflow
//! agent delegate (all via [`adam_subagents::runtime::install_subagent_runtime`]), installs the
//! prepared-tool-lowering seam `adam-session` reads every turn step to build a delegation tool's
//! harness definition, and returns the framework route handlers and remote-stream-header resolver
//! the host mounts.

use std::sync::Arc;

use adam_channel::route_context::RemoteAgentStreamHeadersResolver;
use adam_channel::routes::RouteHandler;
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_subagents::callback_route::session_callback_route_handler;
use adam_subagents::child_runtime::SubagentTierConfig;
use adam_subagents::dynamic_tools::prepared_tool_lowering_fn;
use adam_subagents::runtime::install_subagent_runtime;
use adam_subagents::stream_proxy::remote_agent_stream_headers_resolver;
use adam_subagents::task_input_route::task_input_route_handler;
use adam_workflow::Engine;

/// The routing pieces [`crate::serve::build_deployment`] folds into the host's
/// `FrameworkRouteHandlers` and route extensions after installing the subagent tier.
pub struct SubagentRouting {
    /// `POST /eve/v1/callback/:token`.
    pub session_callback: Option<RouteHandler>,
    /// `POST /eve/v1/task-input/:token`.
    pub task_input: Option<RouteHandler>,
    pub stream_headers_resolver: RemoteAgentStreamHeadersResolver,
}

/// Installs the subagent tier process-wide, once per process, and builds the routing the host
/// needs. `public_url` becomes the base a remote child posts its callback to; a deployment with
/// no public URL leaves remote dispatch failing closed, matching
/// [`SubagentTierConfig::callback_base_url`]'s documented behavior.
pub fn install_subagents(
    engine: Arc<Engine>,
    compiled_artifacts_source: RuntimeCompiledArtifactsSource,
    public_url: Option<&str>,
) -> SubagentRouting {
    let mut config = SubagentTierConfig::new(engine.clone(), compiled_artifacts_source.clone());
    if let Some(url) = public_url {
        config = config.with_callback_base_url(url);
    }
    install_subagent_runtime(config);
    adam_session::install_default_prepared_tool_lowering(prepared_tool_lowering_fn());

    let stream_headers_resolver =
        remote_agent_stream_headers_resolver(compiled_artifacts_source, engine.clone());
    SubagentRouting {
        session_callback: Some(session_callback_route_handler(engine.clone())),
        task_input: Some(task_input_route_handler(engine)),
        stream_headers_resolver,
    }
}
