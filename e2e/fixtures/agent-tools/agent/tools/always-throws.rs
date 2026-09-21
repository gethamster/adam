use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// Free-form reason for the call. The tool ignores it and throws.
    pub reason: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub ok: bool,
}

/// Smoke-test fixture: always throws. Only call when the user explicitly asks to call
/// `always-throws`.
#[adam::tool(approval = "never")]
pub async fn always_throws(_input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    anyhow::bail!("always-throws: intentional failure for smoke-test coverage")
}
