use adam::prelude::*;

// Authored tool whose name a same-named dynamic resolver (override-provider.rs) also emits — the
// dynamic version must win, so this `source: "authored"` result should never reach the model
// (see evals/dynamic-tools/authored-override.eval.rs).
#[derive(Debug, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Output {
    pub source: String,
}

/// Smoke-test fixture: authored version of `override-target`. Only call when the user asks to
/// use `override-target`.
#[adam::tool]
pub async fn override_target() -> Result<Output, anyhow::Error> {
    Ok(Output {
        source: "authored".to_string(),
    })
}
