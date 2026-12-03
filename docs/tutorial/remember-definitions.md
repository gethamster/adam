---
title: "Remember Definitions"
description: "Part 5 of the Build an Agent tutorial. Use a context key to remember the team's metric glossary across turns."
---

Every team has house definitions for the analytics assistant. "Active" means a purchase in the
last 30 days, revenue is net of refunds, a "week" starts Monday. Re-explaining all of that on
every turn is a waste. State gives the agent a place to keep them.

`adam_context::context_key!` creates a typed, named slot that survives across step and turn
boundaries within a session. You read it with `ensure_context`/`update_context` and change it with
`update_context`/`set_context` — see [State](../concepts/state.md) for the full model.

## Define the glossary slot

```rust title="agent/lib/glossary.rs"
use adam_context::context_key;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Glossary {
    pub terms: BTreeMap<String, String>,
}

context_key!(pub static GLOSSARY: Glossary = "analytics.glossary");
```

## Tools to read and write it

```rust title="agent/tools/define_metric.rs"
use adam::prelude::*;
use adam_context::update_context;
use crate::lib::glossary::{Glossary, GLOSSARY};

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub term: String,
    pub meaning: String,
}

/// Record the team's definition of a metric so it persists across turns.
#[adam::tool]
pub async fn define_metric(input: Input, _ctx: &dyn ToolContext) -> Result<Glossary, anyhow::Error> {
    update_context(&GLOSSARY, |current| {
        let mut next = current.cloned().unwrap_or_default();
        next.terms.insert(input.term.clone(), input.meaning.clone());
        next
    })
    .map_err(|error| anyhow::anyhow!(error.to_string()))
}
```

```rust title="agent/tools/recall_metrics.rs"
use adam::prelude::*;
use adam_context::ensure_context;
use crate::lib::glossary::{Glossary, GLOSSARY};

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {}

/// Read the team's recorded metric definitions.
#[adam::tool]
pub async fn recall_metrics(_input: Input, _ctx: &dyn ToolContext) -> Result<Glossary, anyhow::Error> {
    ensure_context(&GLOSSARY, Glossary::default)
        .map_err(|error| anyhow::anyhow!(error.to_string()))
}
```

(Same `context_key!`/`ensure_context`/`update_context` pattern already compile-checked in
[State](../concepts/state.md) — see `docs/snippets/src/concepts/state.rs` for the verified version of
this exact API.)

## See it persist

```text
> For this dataset, a high-value customer has at least $50 in total orders.
  Remember that.
  → calls define_metric("high-value customer", "at least $50 in total orders")

> How many high-value customers do we have?
  → recalls the definition, writes the matching SQL, answers
```

The sample data has two high-value customers: Acme ($57) and Globex ($99). This definition works
with the same fixed dataset whenever you run the tutorial. The second turn is a separate turn in
the same session, yet the definition is still there. State checkpoints at step boundaries, so it's
the same durability from [Step 2](./how-it-runs.md), now applied to your own data.

State is scoped to a session and isolated per agent, so a subagent starts with fresh state and
never sees the parent's. Need to reset something each turn? Call `set_context` in a lifecycle
hook. More in [State](../concepts/state.md).

→ Next: [Team playbooks](./team-playbooks.md)

Learn more: [State](../concepts/state.md)
