use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// Any label string.
    pub label: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Nested {
    pub ok: bool,
}

#[derive(Debug, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Output {
    pub echoed: String,
    pub timestamp: u64,
    pub nested: Nested,
}

/// Smoke-test fixture: echoes the input as structured output. Only call when the user
/// explicitly asks to use `structured-echo`.
#[adam::tool]
pub async fn structured_echo(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    Ok(Output {
        echoed: input.label,
        timestamp: 1_700_000_000,
        nested: Nested { ok: true },
    })
}
