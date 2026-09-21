//! Snippets for `docs/memory/overview.md`.

use std::sync::Arc;

use adam_memory::definitions::{
    MemoryDefinition, MemoryScopeContext, MemoryScopeDefinition, MemoryScopeValue, by_principal,
};
use adam_memory::file::{FileMemoryOptions, file_memory};

/// Wraps a synchronous scope function (the common authoring shape) as the async
/// [`MemoryScopeDefinition::Resolver`] the runtime calls (`scope(ctx) { ... }` in eve).
fn scope_resolver<F>(f: F) -> MemoryScopeDefinition
where
    F: Fn(&MemoryScopeContext) -> Option<MemoryScopeValue> + Send + Sync + 'static,
{
    MemoryScopeDefinition::Resolver(Arc::new(move |ctx| {
        let value = f(&ctx);
        Box::pin(async move { Ok(value) })
    }))
}

/// `agent/memory/profile.rs`: the minimal slot from "How a memory slot works" — file memory,
/// scoped to the authenticated principal.
pub mod profile_memory {
    use super::*;

    adam::memory!(MemoryDefinition {
        description: Some("Remember stable facts and preferences about the caller.".into()),
        namespace: None,
        provider: Arc::new(file_memory(FileMemoryOptions::default()).expect("valid options")),
        scope: scope_resolver(|ctx| by_principal(ctx).map(MemoryScopeValue::One)),
        visibility: None,
    });
}

/// `agent/memory/account.rs`: a resolver scope that requires a tenant attribute on top of the
/// authenticated principal, from "Scope".
pub mod account_memory {
    use super::*;

    fn account_scope(ctx: &MemoryScopeContext) -> Option<MemoryScopeValue> {
        let caller = ctx.auth.current.as_ref()?;
        let tenant_id = caller.attributes.get("tenantId")?;
        let tenant_id = match tenant_id {
            adam_protocol::AuthAttributeValue::One(value) => value.clone(),
            adam_protocol::AuthAttributeValue::Many(_) => return None,
        };
        if caller.principal_type != "user" {
            return None;
        }
        Some(MemoryScopeValue::Many(vec![
            tenant_id,
            caller.principal_id.clone(),
        ]))
    }

    adam::memory!(MemoryDefinition {
        description: None,
        namespace: None,
        provider: Arc::new(file_memory(FileMemoryOptions::default()).expect("valid options")),
        scope: scope_resolver(account_scope),
        visibility: None,
    });
}

/// `agent/memory/shared.rs`: a static namespace string, from "Namespace" — shares memory across
/// deployments instead of using `default_namespace`.
pub mod shared_namespace_memory {
    use adam_memory::definitions::MemoryNamespaceDefinition;

    use super::*;

    adam::memory!(MemoryDefinition {
        description: None,
        namespace: Some(MemoryNamespaceDefinition::Static("acme-support-v1".into())),
        provider: Arc::new(file_memory(FileMemoryOptions::default()).expect("valid options")),
        scope: scope_resolver(|ctx| by_principal(ctx).map(MemoryScopeValue::One)),
        visibility: None,
    });
}

#[cfg(test)]
mod tests {
    use adam::Export;

    #[test]
    fn profile_slot_builds_a_memory_export() {
        assert!(matches!(
            super::profile_memory::__adam_default(),
            Export::Memory(_)
        ));
    }

    #[test]
    fn account_slot_builds_a_memory_export() {
        assert!(matches!(
            super::account_memory::__adam_default(),
            Export::Memory(_)
        ));
    }

    #[test]
    fn shared_namespace_slot_builds_a_memory_export() {
        assert!(matches!(
            super::shared_namespace_memory::__adam_default(),
            Export::Memory(_)
        ));
    }
}
