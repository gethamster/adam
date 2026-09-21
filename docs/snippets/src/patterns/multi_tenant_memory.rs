//! Snippets for `docs/patterns/multi-tenant-memory.md`.

use std::sync::Arc;

use adam_memory::definitions::{
    MemoryDefinition, MemoryScopeContext, MemoryScopeDefinition, MemoryScopeValue,
    MemoryVisibility, by_principal,
};
use adam_memory::file::{FileMemoryOptions, file_memory};
use adam_protocol::AuthAttributeValue;

/// Derives scope from authenticated context, never the model: a tenant-and-caller tuple, so the
/// same principal ID in two authentication systems still separates cleanly
/// (`agent/memory/profile.rs`'s `scope(ctx)`).
fn tenant_and_principal_scope(ctx: &MemoryScopeContext) -> Option<MemoryScopeValue> {
    let caller = ctx.auth.current.as_ref()?;
    if caller.principal_type != "user" {
        return None;
    }
    let tenant_id = match caller.attributes.get("tenantId") {
        Some(AuthAttributeValue::One(value)) => value.clone(),
        _ => return None,
    };
    let principal = by_principal(ctx)?;
    Some(MemoryScopeValue::Many(vec![tenant_id, principal]))
}

/// `agent/memory/profile.rs`: binds `fileMemory()` to a trusted tenant-and-caller scope. Swap the
/// provider for a hosted or custom one without changing the resolver — tenant isolation stays in
/// the definition, not the store.
pub mod tenant_profile_memory {
    use super::*;

    adam::memory!(MemoryDefinition {
        description: Some("Remember durable facts for the authenticated tenant user.".into()),
        namespace: None,
        provider: Arc::new(file_memory(FileMemoryOptions::default()).expect("valid options")),
        scope: MemoryScopeDefinition::Resolver(Arc::new(|ctx| {
            let value = tenant_and_principal_scope(&ctx);
            Box::pin(async move { Ok(value) })
        })),
        visibility: Some(MemoryVisibility::Scope),
    });
}

#[cfg(test)]
mod tests {
    use adam::Export;

    use super::*;

    fn ctx_with(tenant_id: Option<&str>, principal_type: &str) -> MemoryScopeContext {
        let attributes = match tenant_id {
            Some(id) => std::collections::BTreeMap::from([(
                "tenantId".to_string(),
                AuthAttributeValue::One(id.to_string()),
            )]),
            None => std::collections::BTreeMap::new(),
        };
        MemoryScopeContext {
            abort: adam::CancelToken::new(),
            session_id: "session_1".into(),
            auth: adam_protocol::SessionAuth {
                current: Some(adam_protocol::SessionAuthContext {
                    attributes,
                    authenticator: "jwt-hmac".into(),
                    issuer: Some("iss".into()),
                    principal_id: "p1".into(),
                    principal_type: principal_type.into(),
                    subject: None,
                }),
                initiator: None,
            },
            channel: Default::default(),
        }
    }

    #[test]
    fn scopes_by_tenant_and_principal() {
        let ctx = ctx_with(Some("acme"), "user");
        let scope = tenant_and_principal_scope(&ctx).expect("scoped");
        let MemoryScopeValue::Many(parts) = scope else {
            panic!("expected a tuple");
        };
        assert_eq!(parts[0], "acme");
        // The second component is `by_principal`'s digest: type, authenticator, issuer, id.
        assert!(parts[1].contains("jwt-hmac"));
    }

    #[test]
    fn disables_memory_without_a_tenant_attribute() {
        let ctx = ctx_with(None, "user");
        assert_eq!(tenant_and_principal_scope(&ctx), None);
    }

    #[test]
    fn disables_memory_for_a_non_user_principal() {
        let ctx = ctx_with(Some("acme"), "runtime");
        assert_eq!(tenant_and_principal_scope(&ctx), None);
    }

    #[test]
    fn profile_slot_builds_a_memory_export() {
        assert!(matches!(
            super::tenant_profile_memory::__adam_default(),
            Export::Memory(_)
        ));
    }
}
