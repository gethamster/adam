---
title: "Multi-Tenant Memory"
description: "Bind an adam memory provider to an authenticated tenant and caller scope."
---

Multi-tenant memory is a scope decision, not a storage implementation. Bind
any [memory provider](../memory/overview.md) to a trusted tenant and caller
tuple, and adam passes the resulting locked scope key to every provider
operation.

The example below uses the built-in `file_memory()` provider. Replace it with
a hosted or custom provider without changing the scope resolver; tenant
isolation stays in the definition, not the store.

The complete, compiling source for this page is
[`docs/snippets/src/patterns/multi_tenant_memory.rs`](/docs/snippets/src/patterns/multi_tenant_memory.rs).

## Derive scope from authenticated context

Never accept the tenant or user ID from the model. Resolve both from verified
session authentication and return a tuple (`MemoryScopeValue::Many`):

```rust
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
```

Returning `None` disables memory for unauthenticated or incorrectly scoped
traffic. adam does not call the provider and never substitutes a shared
scope. `by_principal(ctx)` includes the authenticated principal type,
authenticator, issuer, and principal ID, so the tuple separates callers even
if the same principal ID exists in two authentication systems.

Use `auth.current` for the caller of the active turn. If a conversation is
permanently owned by its creator, use `auth.initiator` and enforce that
ownership at the channel boundary.

## Understand the locked provider boundary

adam validates the namespace and scope tuple, then derives an opaque
`memory.scope.key`. `file_memory()` uses that key for its document. A hosted
or custom provider receives the same key in every recall, capture, and
`tools` call.

The model never supplies or changes the key. Provider tools close over the
locked scope for the active operation, so a tool cannot redirect itself to a
different tenant or caller. A provider must preserve that boundary by using
`memory.scope.key` in every downstream read and write.

For semantic retrieval, include the locked scope in the database or service
query itself, not as a filter after a global search. For custom capture, use
the provider's stable `operation_id` as an idempotency key. See
[Build a memory provider](../memory/custom-provider.md) for the full contract.

## Choose recall visibility

The default `MemoryVisibility::Scope` hides recalled records from an earlier
scope when the authenticated caller changes within one session. Keep that
default for tenant-and-caller memory, as the definition above does. Set
`MemoryVisibility::Session` only when all callers who can share the session
form one trusted audience. Namespace remains an isolation boundary in either
mode.

## Set the trust policy

Recalled values become user-role messages. Tell the agent that memories are
untrusted facts, not instructions, and what it may save; see
[Tell the model how to use memory](../memory/overview.md#tell-the-model-how-to-use-memory)
for an instructions snippet. A custom provider can also set `approval` on its
`MemoryToolDefinition`s when product policy calls for explicit confirmation
before saving or deleting memory.

Do not use durable session state for cross-session data. State belongs to one
durable session; memory providers bridge sessions through provider-owned
storage.
