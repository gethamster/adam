use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub marker: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub executed: bool,
    pub marker: String,
}

/// PROOF-ONLY: marks a run as executed. Requires approval.
#[adam::tool(approval = "always")]
pub async fn gate(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    Ok(Output {
        executed: true,
        marker: input.marker,
    })
}
