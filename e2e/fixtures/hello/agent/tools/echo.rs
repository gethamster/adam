use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// Text to echo back verbatim.
    pub text: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub echoed: String,
}

/// Echo the given text back to the caller.
#[adam::tool]
pub async fn echo(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    Ok(Output {
        echoed: input.text,
    })
}
