//! Outbound credentials for the remote subagent stream proxy
//! (`/eve/v1/session/:parentSessionId/subagents/:callId/:childSessionId/stream`).
//!
//! The eve channel owns the route itself (it scans the parent's stream for the `subagent.called`
//! binding and pipes the upstream response); what it cannot do is mint the upstream's credentials,
//! because those are authored on the remote subagent definition. The channel asks for them through
//! [`adam_channel::route_context::RemoteAgentStreamHeadersResolver`], which the host builds from
//! this module.

use std::collections::BTreeMap;

use adam_channel::route_context::{
    RemoteAgentStreamHeadersInput, RemoteAgentStreamHeadersResolver,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle;
use adam_runtime::subagent_registry::RuntimeSubagentRegistry;

use crate::remote_dispatch::{DynamicRemoteAgentCredentials, resolve_remote_agent_stream_headers};

/// Resolves the outbound headers for one remote child's stream, checking every node's registry.
///
/// The matched static definition must agree with the event's `name`/`url`, so a stale or
/// mismatched `resolver_id` fails closed rather than minting headers for the wrong upstream.
pub async fn resolve_stream_headers(
    registries: &[&RuntimeSubagentRegistry],
    input: &RemoteAgentStreamHeadersInput,
    dynamic_credentials: Option<&DynamicRemoteAgentCredentials>,
) -> Result<BTreeMap<String, String>, String> {
    resolve_remote_agent_stream_headers(
        registries,
        &input.name,
        &input.url,
        input.resolver_id.as_deref(),
        dynamic_credentials,
    )
    .await
    .map_err(|error| error.to_string())
}

/// The resolver the host installs on the eve channel's route extensions.
pub fn remote_agent_stream_headers_resolver(
    source: RuntimeCompiledArtifactsSource,
) -> RemoteAgentStreamHeadersResolver {
    RemoteAgentStreamHeadersResolver::new(move |input: RemoteAgentStreamHeadersInput| {
        let source = source.clone();
        async move {
            let bundle = get_compiled_runtime_agent_bundle(&source, None).await?;
            let mut registries: Vec<&RuntimeSubagentRegistry> =
                vec![&bundle.graph.root.subagent_registry];
            for node in bundle.graph.nodes_by_node_id.values() {
                registries.push(&node.subagent_registry);
            }
            resolve_stream_headers(&registries, &input, None)
                .await
                .map_err(|error| -> adam_channel::BoxError { error.into() })
        }
    })
}
