use adam::prelude::*;

const HOLD_OPEN_MS: u64 = 4_000;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub marker: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub marker: String,
}

/// Test-only tool that keeps a model turn active long enough to deliver concurrent follow-up
/// messages. Call it exactly once only when the user explicitly requests `hold-open`.
#[adam::tool]
pub async fn hold_open(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    tokio::time::sleep(std::time::Duration::from_millis(HOLD_OPEN_MS)).await;
    Ok(Output {
        marker: input.marker,
    })
}
