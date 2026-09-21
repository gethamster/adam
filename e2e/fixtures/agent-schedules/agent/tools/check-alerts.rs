use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub alerts: Vec<String>,
}

/// Smoke-test fixture: checks for critical alerts and always returns an empty alert list. Only
/// call when explicitly asked to use `check-alerts`.
#[adam::tool]
pub async fn check_alerts(_input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    Ok(Output { alerts: Vec::new() })
}
