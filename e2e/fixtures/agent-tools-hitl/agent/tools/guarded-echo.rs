use adam::prelude::*;

pub const GUARDED_ECHO_TOKEN: &str = "guarded-echo-ok-T4Q9";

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

/// Smoke-test fixture gated by HITL approval. Echoes the note input. Only call when the user
/// explicitly asks for `guarded-echo`.
///
/// Deterministic HITL fixture: every call is gated by `once()` approval, so the first invocation
/// parks the turn and an approval grant persists for the rest of the session while a denial does
/// not.
#[adam::tool(approval = "once")]
pub async fn guarded_echo(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    Ok(Output {
        echoed: input.note,
        token: GUARDED_ECHO_TOKEN.to_string(),
    })
}
