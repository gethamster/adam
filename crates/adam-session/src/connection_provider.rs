//! Binding the connections tier's per-session registry into the durable session
//! (`runtime/connections/registry.ts` wired onto `execution/`).
//!
//! `adam-connections` sits below the session tier in the DAG (it must never depend on
//! `adam-session` or `adam-runtime`), so this module is the seam: it builds one
//! [`adam_connections::ConnectionRegistry`] per session from the resolved agent's authored
//! connections, caches it for the session's process lifetime (mirroring how the sandbox handle
//! cache and the compiled-bundle cache are process-lifetime caches keyed by session/bundle
//! identity — there is no eviction here yet; a long-running process accumulates one entry per
//! session it has ever served), installs it and the tool-authorization factory into the step
//! context every turn step, and adapts it to [`DynamicConnectionRegistry`] so
//! `adam-runtime`'s dynamic-connection lifecycle can replace session/turn-scoped connections.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use adam_connections::ConnectionRegistry;
use adam_connections::registry::DynamicScope;
use adam_connections::resolved::ResolvedConnection;
use adam_context::keys::SESSION_ID_KEY;
use adam_context::provider::{FrameworkContextProvider, ProviderResult};
use adam_context::{ContextContainer, ContextReaderExt, SharedContext};
use adam_definitions::{BoxError, BoxFuture};
use adam_harness::types::{HarnessSession, StepResult};
use adam_runtime::compiled_agent_cache::CompiledRuntimeAgentBundle;
use adam_runtime::lifecycles::dynamic_connection_lifecycle::{
    DynamicConnectionRegistry, DynamicConnectionScope,
};
use adam_runtime::runtime_context_keys::BUNDLE_KEY;
use adam_runtime::types::ResolvedConnectionDefinition;
use indexmap::IndexMap;
use parking_lot::Mutex;

/// Process-wide registries, one per session id.
static REGISTRIES: OnceLock<Mutex<HashMap<String, Arc<ConnectionRegistry>>>> = OnceLock::new();

fn registries() -> &'static Mutex<HashMap<String, Arc<ConnectionRegistry>>> {
    REGISTRIES.get_or_init(|| Mutex::new(HashMap::new()))
}

fn to_resolved_connection(definition: &ResolvedConnectionDefinition) -> ResolvedConnection {
    ResolvedConnection::new(
        definition.connection_name.clone(),
        definition.description.clone(),
        definition.definition.clone(),
    )
    .with_instance_id(definition.instance_id.clone())
}

/// The registry for `session_id`, building and caching it from `bundle`'s statically resolved
/// connections on first use.
pub fn connection_registry_for_session(
    bundle: &CompiledRuntimeAgentBundle,
    session_id: &str,
) -> Arc<ConnectionRegistry> {
    let mut guard = registries().lock();
    if let Some(existing) = guard.get(session_id) {
        return existing.clone();
    }
    let connections = bundle
        .resolved_agent()
        .connections
        .iter()
        .map(to_resolved_connection)
        .collect::<Vec<_>>();
    let registry = Arc::new(ConnectionRegistry::new(connections));
    guard.insert(session_id.to_string(), registry.clone());
    registry
}

/// Drops the cached registry for a session that has ended, so a long-running process does not
/// grow this table without bound.
pub fn forget_connection_registry(session_id: &str) {
    registries().lock().remove(session_id);
}

/// Installs the registry and the connections-backed tool-authorization factory for one step.
pub fn install_connection_context(ctx: &mut ContextContainer, registry: &Arc<ConnectionRegistry>) {
    adam_connections::registry_access::install_connection_registry(ctx, registry.clone());
    adam_connections::install_tool_authorization_factory(ctx);
}

fn to_dynamic_scope(scope: DynamicConnectionScope) -> DynamicScope {
    match scope {
        DynamicConnectionScope::Session => DynamicScope::Session,
        DynamicConnectionScope::Turn => DynamicScope::Turn,
    }
}

/// Adapts [`ConnectionRegistry`] to the runtime's [`DynamicConnectionRegistry`] seam.
pub struct RuntimeConnectionRegistry(pub Arc<ConnectionRegistry>);

impl DynamicConnectionRegistry for RuntimeConnectionRegistry {
    fn replace_dynamic_connections<'a>(
        &'a self,
        scope: DynamicConnectionScope,
        updates: IndexMap<String, Vec<ResolvedConnectionDefinition>>,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        let converted: IndexMap<String, Vec<ResolvedConnection>> = updates
            .into_iter()
            .map(|(slug, definitions)| {
                (
                    slug,
                    definitions.iter().map(to_resolved_connection).collect(),
                )
            })
            .collect();
        Box::pin(async move {
            self.0
                .replace_dynamic_connections(to_dynamic_scope(scope), converted)
                .await
                .map_err(BoxError::from)
        })
    }
}

/// The framework connection provider (`context/providers/connection.ts`'s `connectionProvider`).
///
/// `with_context_scope` clears every virtual value before it builds its providers, so the
/// registry access and the tool-authorization factory have to be installed *by a provider*
/// inside the scope; anything set on the context before the step starts is wiped. Like eve, the
/// provider is a no-op for an agent with neither authored nor dynamic connections.
#[derive(Clone, Copy, Debug, Default)]
pub struct ConnectionProvider;

impl FrameworkContextProvider<HarnessSession, StepResult> for ConnectionProvider {
    fn key_name(&self) -> &str {
        adam_tools::connections::CONNECTION_REGISTRY_KEY.name()
    }

    fn create<'a>(
        &'a self,
        ctx: &'a SharedContext,
        _session: &'a HarnessSession,
    ) -> BoxFuture<'a, Result<Option<ProviderResult<HarnessSession>>, BoxError>> {
        Box::pin(async move {
            let mut guard = ctx.lock();
            let Some(bundle) = guard.get(&BUNDLE_KEY).cloned() else {
                return Ok(None);
            };
            let Some(session_id) = guard.get(&SESSION_ID_KEY).cloned() else {
                return Ok(None);
            };
            // `ctx.get_token` / `ctx.require_auth` with an inline provider need the factory even
            // on an agent without connections (`execution/tool-auth.ts` installs it for every
            // step); only the registry itself is conditional, as in eve.
            adam_connections::install_tool_authorization_factory(&mut guard);
            let agent = bundle.resolved_agent();
            if agent.connections.is_empty() && agent.dynamic_connection_resolvers.is_empty() {
                return Ok(None);
            }
            let registry = connection_registry_for_session(&bundle, &session_id);
            install_connection_context(&mut guard, &registry);
            Ok(Some(ProviderResult::created()))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn caches_the_registry_by_session_id() {
        let registry = Arc::new(ConnectionRegistry::new(vec![]));
        registries()
            .lock()
            .insert("session-caches-test".into(), registry.clone());
        let looked_up = registries()
            .lock()
            .get("session-caches-test")
            .cloned()
            .expect("cached");
        assert!(Arc::ptr_eq(&registry, &looked_up));
        forget_connection_registry("session-caches-test");
        assert!(registries().lock().get("session-caches-test").is_none());
    }
}
