//! Outbound credentials for the remote subagent stream proxy
//! (`/eve/v1/session/:parentSessionId/subagents/:callId/:childSessionId/stream`).
//!
//! The eve channel owns the route itself (it scans the parent's stream for the `subagent.called`
//! binding and pipes the upstream response); what it cannot do is mint the upstream's credentials,
//! because those are authored on the remote subagent definition. The channel asks for them through
//! [`adam_channel::route_context::RemoteAgentStreamHeadersResolver`], which the host builds from
//! this module.

use adam_workflow::Engine;
use std::collections::BTreeMap;
use std::sync::Arc;

use adam_channel::route_context::{
    RemoteAgentStreamHeadersInput, RemoteAgentStreamHeadersResolver,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle;
use adam_runtime::subagent_registry::RuntimeSubagentRegistry;

use crate::remote_dispatch::{
    resolve_remote_agent_request_headers, resolve_remote_agent_stream_headers,
};

/// Resolves the outbound headers for one remote child's stream, checking every node's registry.
///
/// The matched static definition must agree with the event's `name`/`url`, so a stale or
/// mismatched `resolver_id` fails closed rather than minting headers for the wrong upstream.
pub async fn resolve_stream_headers(
    registries: &[&RuntimeSubagentRegistry],
    input: &RemoteAgentStreamHeadersInput,
) -> Result<BTreeMap<String, String>, String> {
    resolve_remote_agent_stream_headers(
        registries,
        &input.name,
        &input.url,
        input.resolver_id.as_deref(),
    )
    .await
    .map_err(|error| error.to_string())
}

/// The resolver the host installs on the eve channel's route extensions.
pub fn remote_agent_stream_headers_resolver(
    source: RuntimeCompiledArtifactsSource,
    engine: Arc<Engine>,
) -> RemoteAgentStreamHeadersResolver {
    RemoteAgentStreamHeadersResolver::new(move |input: RemoteAgentStreamHeadersInput| {
        let source = source.clone();
        let engine = engine.clone();
        async move {
            let bundle = get_compiled_runtime_agent_bundle(&source, None).await?;
            if crate::child_binding::is_dynamic_resolver(input.resolver_id.as_deref()) {
                let bindings = crate::child_binding::ChildBindingLog::for_parent(
                    &engine,
                    &input.parent_session_id,
                )?;
                let remote = crate::child_credentials::resolve_child_remote(
                    &bundle,
                    &bindings,
                    crate::child_credentials::ChildRemote {
                        parent_session_id: &input.parent_session_id,
                        child_session_id: &input.child_session_id,
                        call_id: Some(&input.call_id),
                        name: &input.name,
                        url: &input.url,
                        resolver_id: input.resolver_id.as_deref(),
                        owner_node_id: None,
                    },
                )
                .await?;
                return resolve_remote_agent_request_headers(
                    remote.headers.as_ref(),
                    remote.auth.as_ref(),
                )
                .await
                .map_err(|_| crate::child_binding::invalid());
            }
            let mut owners = BTreeMap::new();
            owners.insert(
                bundle.graph.root.node_id.as_str(),
                &bundle.graph.root.subagent_registry,
            );
            for node in bundle.graph.nodes_by_node_id.values() {
                owners.insert(node.node_id.as_str(), &node.subagent_registry);
            }
            let registries: Vec<_> = owners.into_values().collect();
            resolve_stream_headers(&registries, &input)
                .await
                .map_err(|_| crate::child_binding::invalid())
        }
    })
}
