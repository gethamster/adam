use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Input {
    pub target_user_id: String,
}

#[derive(Debug, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Output {
    pub emitted: bool,
    pub target_user_id: String,
}

/// Emit a revised change plan when the user corrects its target.
#[adam::tool]
pub async fn emit_revised_change_plan(
    input: Input,
    _ctx: &dyn ToolContext,
) -> Result<Output, anyhow::Error> {
    Ok(Output {
        emitted: true,
        target_user_id: input.target_user_id,
    })
}
