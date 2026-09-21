use adam::prelude::*;

pub const GUARDED_ECHO_OPENAI_TOKEN: &str = "guarded-echo-openai-ok-R2D7";

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// Any note string.
    #[serde(default)]
    pub note: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub echoed: Option<String>,
    pub token: String,
}

/// Deterministic HITL fixture matching eve issue #236's repro. It is an authored tool with both
/// a real `execute` and `always()` approval, so every call parks the turn for a human decision.
#[adam::tool(approval = "always")]
pub async fn guarded_echo(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    Ok(Output {
        echoed: input.note,
        token: GUARDED_ECHO_OPENAI_TOKEN.to_string(),
    })
}
