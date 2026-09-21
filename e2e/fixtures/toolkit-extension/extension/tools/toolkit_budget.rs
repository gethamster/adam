//! Port of eve's `extension/tools/toolkit_budget.ts`.
//!
//! eve: `defineState("budget", () => ({ count: 0 }))` — a bare `"budget"` name that eve namespaces
//! per package at runtime so it can't collide with another extension's identically-named state.
//! adam's durable-state primitive is `adam_context::context_key!` (`docs/concepts/state.md`: "adam's
//! equivalent of eve's `defineState`"), which has no such automatic per-extension scoping yet
//! (`docs/extensions.md`: "namespace any durable state key yourself ... until that lands") — so the
//! key name below is prefixed with this crate's own package name by hand.

use adam::prelude::*;

adam::context::context_key!(
    /// Durable toolkit-budget counter, namespaced by hand (see the module doc comment) since
    /// `adam_context::context_key!` has no automatic per-extension-package scoping yet.
    static BUDGET_COUNT: u64 = "toolkit-extension.budget.count"
);

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub scope: String,
    pub count: u64,
}

/// Increment and read the toolkit budget counter. Call when asked to bump the toolkit budget.
#[adam::tool]
pub async fn toolkit_budget(
    _input: Input,
    _ctx: &dyn ToolContext,
) -> Result<Output, anyhow::Error> {
    let count = adam::context::update_context(&BUDGET_COUNT, |current| {
        current.copied().unwrap_or(0) + 1
    })?;
    Ok(Output {
        scope: crate::extension::brand::PROVIDER.to_string(),
        count,
    })
}
