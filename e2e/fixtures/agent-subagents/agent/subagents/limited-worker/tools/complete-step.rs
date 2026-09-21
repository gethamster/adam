use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub completed: bool,
}

/// Completes the limited-worker's deterministic test step. Call this exactly once before
/// replying.
#[adam::tool]
pub async fn complete_step(_input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    Ok(Output { completed: true })
}
