//! Snippets for `docs/concepts/state.md`.

use adam::prelude::*;
use adam_context::{context_key, ensure_context, update_context};
use serde::{Deserialize, Serialize};

/// Durable per-session budget state, namespaced to this agent. Declared once at module scope
/// (`agent/lib/budget.rs`) and imported wherever the slot is read or written.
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

context_key!(pub static BUDGET: Budget = "weather-agent.budget");

#[derive(Debug, Deserialize, JsonSchema)]
pub struct RunQueryInput {
    pub sql: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct RunQueryOutput {
    pub rows: Vec<String>,
}

/// `agent/tools/run_query.rs`: run a query, counting it against the session budget.
#[adam::tool]
pub async fn run_query(
    input: RunQueryInput,
    _ctx: &dyn ToolContext,
) -> Result<RunQueryOutput, anyhow::Error> {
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
    Ok(RunQueryOutput {
        rows: vec![format!("-- {}", input.sql)],
    })
}

/// `agent/hooks/reset-budget.rs`: overwrite durable state on every `turn.started` for a clean
/// slate each turn, instead of the default (state persists for the life of the session).
pub mod reset_budget_hook {
    use adam_context::set_context;

    adam::hook! {
        "turn.started": |_event, _ctx| async move {
            set_context(&super::BUDGET, super::Budget::default())
                .map_err(|error| anyhow::anyhow!(error.to_string()))?;
            Ok::<(), anyhow::Error>(())
        },
    }
}

#[cfg(test)]
mod tests {
    use adam::Export;

    #[test]
    fn hook_sample_builds_a_hook_export() {
        assert!(matches!(
            super::reset_budget_hook::__adam_default(),
            Export::Hook(_)
        ));
    }
}
