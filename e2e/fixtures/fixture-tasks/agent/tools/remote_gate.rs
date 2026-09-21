use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// Always "C8" (eve's `z.literal("C8")`).
    pub marker: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub marker: String,
}

/// Remote-child approval gate that reports the resumed HTTP principal
/// (`agent/tools/remote_gate.ts`).
#[adam::tool(approval = "once")]
pub async fn remote_gate(input: Input, ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    anyhow::ensure!(input.marker == "C8", "remote_gate only accepts \"C8\"");
    let current = ctx.session().auth.current.as_ref();
    let principal = match current {
        None => "none".to_string(),
        Some(auth) => format!("{}:{}", auth.principal_type, auth.principal_id),
    };
    Ok(Output {
        marker: format!("C8-REMOTE-PRINCIPAL:{principal}"),
    })
}
