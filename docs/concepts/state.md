---
title: "State"
description: "Durable per-session memory with a context key: read and update, persisted across step boundaries."
---

A `ContextKey<T>` (`adam-context`) is a typed, named slot of durable per-session memory for an
agent — adam's equivalent of eve's `defineState`. Use it when the agent has to remember something
between conversation turns (a running budget, a glossary, a checklist) and you don't want to stand
up an external store for it. The values survive workflow step boundaries, so they outlast crashes,
redeploys, and days-long sessions.

```rust
adam_context::context_key!(pub static BUDGET: Budget = "my-agent.budget");
```

`context_key!` takes a stable string name (namespace it to your agent) and the key's value type,
which must implement `Default` (or you provide a default via `ensure_context(&KEY, || ..)`). You
get back a `&'static ContextKey<T>` used with a small set of free functions
(`crates/adam-context/src/lib.rs`):

- `ensure_context(&KEY, || default)`: read the current value, initializing it to the closure's
  result on first access within a context.
- `update_context(&KEY, |current: Option<&T>| next)`: replace the value with the closure's result.
- `set_context(&KEY, value)`: overwrite the value unconditionally.

Declare the key once at module scope (or in a shared `lib/` module) and import it wherever you
read or write the slot. Use it from inside a tool, hook, or other framework-managed runtime code:

```rust title="agent/lib/budget.rs"
use adam_context::context_key;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Budget {
    pub count: u32,
    pub cap: u32,
}

impl Default for Budget {
    fn default() -> Self {
        Budget { count: 0, cap: 25 }
    }
}

context_key!(pub static BUDGET: Budget = "my-agent.budget");
```

```rust title="agent/tools/spend.rs"
use adam::prelude::*;
use adam_context::{ensure_context, update_context};

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub sql: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub rows: Vec<String>,
}

/// Run a query, counting it against the session budget.
#[adam::tool]
pub async fn run_query(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let budget = ensure_context(&BUDGET, Budget::default)
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    if budget.count >= budget.cap {
        anyhow::bail!("Query budget exhausted for this session.");
    }
    update_context(&BUDGET, |current| {
        let mut next = current.cloned().unwrap_or_default();
        next.count += 1;
        next
    })
    .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    Ok(Output { rows: vec![format!("-- {}", input.sql)] })
}
```

(Compiled version: `docs/snippets/src/concepts/state.rs`, key `BUDGET` and function `run_query`.)

`ensure_context`/`update_context`/`set_context` require an active adam context. Calling them
outside tools, hooks, or framework-managed code returns an error (`adam_context::ContextError`)
rather than panicking — check the return value, as the examples above do.

## State in mounted extensions

Use `adam_context::define_state` inside an extension's exported definition factory and capture
the returned handle in its callbacks. Adam creates a separate durable key for each agent node,
logical mount path, and state name, so mounting the same package twice keeps independent values.
Application `context_key!` declarations retain their explicit global names.

Names beginning with `eve.` or `eve:mount.` are reserved. Saved contexts carry a state-layout
version. During restoration, surviving package-scoped legacy values move to a uniquely defining
current mount. Removed authored state produces a warning; ambiguous ownership, unsupported layout
versions, unknown framework keys, and mounted keys without a current owner fail restoration.

## Reset state between turns

State is durable by default and does not reset between turns. If you want a clean slate every
turn, overwrite it from a lifecycle [hook](../guides/hooks.md) on `turn.started`:

```rust title="agent/hooks/reset_budget.rs"
use adam_context::set_context;

adam::hook! {
    "turn.started": |_event, _ctx| async move {
        set_context(&BUDGET, Budget::default())
            .map_err(|error| anyhow::anyhow!(error.to_string()))?;
        Ok::<(), anyhow::Error>(())
    },
}
```

(Compiled version: `docs/snippets/src/concepts/state.rs`, module `reset_budget_hook`.)

The hook references the same module-scope `BUDGET` key as the tool, so both read and write the
same slot.

## State is never shared with subagents

Every [subagent](../subagents/index.md) starts with its own fresh state, whether it's a built-in
`agent` copy or a declared specialist. Context-key values never cross the parent/child boundary,
even when the child is a copy of the same agent.

## State vs. connection-side storage

A context key holds conversation-scoped working memory that lives and dies with the session,
including counters, the current plan, and what the user has told you this conversation. It is the
agent's short-term memory, persisted durably for the life of the session. For context that must
outlive a session, configure a first-class [memory provider](../memory/overview.md). Use the built-in
file provider, or a custom provider for application-specific storage and retrieval. Use a general
[connection](../connections/overview.md) instead when the data should be queried only through
explicit model tool calls rather than recalled automatically.

## What to read next

- Read state inside dynamic resolvers → [Dynamic capabilities](../guides/dynamic-capabilities.md)
- How step durability works → [Execution model & durability](./execution-model-and-durability.md)
- The `ctx` accessors available alongside state → [Reference: Rust API](../reference/rust-api.md)
- Tenant-scoped long-term memory with any provider → [Multi-tenant memory](../patterns/multi-tenant-memory.md)
- First-class recall, capture, and provider tools → [Memory](../memory/overview.md)
