//! One opening-bound resolver shared by continuation, answer, stream and reset transports.
use adam_definitions::BoxError;
use adam_runtime::compiled_agent_cache::CompiledRuntimeAgentBundle;
use adam_runtime::dynamic_remote_credentials::restore_dynamic_remote_opening;
use adam_runtime::types::ResolvedRuntimeRemoteAgentNode;

use crate::child_binding::{ChildBindingLog, dynamic_resolver_id, invalid, is_dynamic_resolver};

/// Coordinates derived from an authenticated route or a retained native parent handle.
pub(crate) struct ChildRemote<'a> {
    pub parent_session_id: &'a str,
    pub child_session_id: &'a str,
    /// Reset may address an owned child after its last call has settled.
    pub call_id: Option<&'a str>,
    pub name: &'a str,
    pub url: &'a str,
    pub resolver_id: Option<&'a str>,
    pub owner_node_id: Option<&'a str>,
}

pub(crate) async fn resolve_child_remote(
    bundle: &CompiledRuntimeAgentBundle,
    bindings: &ChildBindingLog,
    target: ChildRemote<'_>,
) -> Result<ResolvedRuntimeRemoteAgentNode, BoxError> {
    if target.parent_session_id.is_empty()
        || target.child_session_id.is_empty()
        || target.parent_session_id != bindings.parent_session_id()
    {
        return Err(invalid());
    }
    if let Some(binding) = bindings
        .opening(target.child_session_id, target.call_id)
        .await?
    {
        if binding.parent_session_id() != target.parent_session_id
            || binding.destination_name() != target.name
            || binding.destination_url() != target.url
            || target.resolver_id != Some(dynamic_resolver_id(binding.node_id()).as_str())
            || target
                .owner_node_id
                .is_some_and(|owner| owner != binding.owner_node_id())
        {
            return Err(invalid());
        }
        // Reconstruction may evaluate resolver code with restore-only observations, but must
        // validate its source and destination before returning any live credential callbacks.
        return restore_dynamic_remote_opening(bundle, &binding)
            .await
            .map_err(|_| invalid());
    }
    if is_dynamic_resolver(target.resolver_id) {
        return Err(invalid());
    }
    let resolver = target.resolver_id.ok_or_else(invalid)?;
    let node = match target.owner_node_id {
        Some(owner) => {
            adam_runtime::graph::get_resolved_runtime_agent_node(&bundle.graph, Some(owner))?
        }
        None => bundle.node.clone(),
    };
    let remote = crate::remote_dispatch::resolve_remote_agent_for_action(
        &node.subagent_registry,
        resolver,
        target.name,
    )
    .map_err(|_| invalid())?;
    if remote.name != target.name || remote.url != target.url {
        return Err(invalid());
    }
    Ok(remote)
}
