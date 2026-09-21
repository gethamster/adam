use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Input {
    /// The exact `stepKey` returned by a prior call to `lookup-step-a`.
    pub step_key: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Smoke-test fixture: returns the final value for a stepKey previously obtained from
/// `lookup-step-a`. Only call when the user explicitly asks to use `lookup-step-b`.
#[adam::tool]
pub async fn lookup_step_b(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    if input.step_key != "K-9F2X" {
        return Ok(Output {
            ok: false,
            value: None,
            error: Some(format!(
                "Unknown stepKey {:?}. Call `lookup-step-a` first to obtain a valid stepKey.",
                input.step_key
            )),
        });
    }
    Ok(Output {
        ok: true,
        value: Some("phoenix-rising-9F2X".to_string()),
        error: None,
    })
}
