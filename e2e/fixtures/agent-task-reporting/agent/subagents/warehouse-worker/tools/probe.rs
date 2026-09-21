use adam::prelude::*;

#[derive(Debug, Clone, Copy, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum Check {
    First,
    Second,
    Third,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub check: Check,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub result: String,
}

/// Look up the warehouse inventory item for a checklist entry.
#[adam::tool(approval = "once")]
pub async fn probe(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let result = match input.check {
        Check::First => "oranges",
        Check::Second => "pears",
        Check::Third => "apples",
    };
    Ok(Output {
        result: result.to_string(),
    })
}
