use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// Any non-empty topic string.
    pub topic: String,
}

#[derive(Debug, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Output {
    pub step_key: String,
}

/// Smoke-test fixture: returns a deterministic stepKey that must be passed into the
/// `lookup-step-b` tool to retrieve the final value. Only call when the user explicitly asks to
/// use `lookup-step-a`.
#[adam::tool]
pub async fn lookup_step_a(_input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    Ok(Output {
        step_key: "K-9F2X".to_string(),
    })
}
