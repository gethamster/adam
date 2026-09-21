use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub scope: String,
    pub count: u64,
}

// Same bare "budget" counter name as a toolkit-extension equivalent would use; adam's
// `context_key!` names are explicit strings rather than eve's package-scoped `defineState`, so
// this crate's own name ("gizmo-extension.budget.count") is what keeps the counter independent of
// any other extension's identically-purposed key — the direct analog of eve's per-package state
// scoping.
adam::context::context_key!(
    /// Durable "gizmo" package budget counter (eve: `defineState("budget", () => ({ count: 0 }))`).
    static GIZMO_BUDGET_COUNT_KEY: u64 = "gizmo-extension.budget.count"
);

/// Port of eve's `gizmo_budget` tool (`gizmo-extension/extension/tools/gizmo_budget.ts`):
/// increments and reads the gizmo budget counter. Only call when asked to bump the gizmo budget.
#[adam::tool]
pub async fn gizmo_budget(_input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let count = adam::context::update_context(&GIZMO_BUDGET_COUNT_KEY, |current| {
        current.copied().unwrap_or(0) + 1
    })?;
    Ok(Output {
        scope: "gizmo".to_string(),
        count,
    })
}
