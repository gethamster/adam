use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Input {}

/// Read the parent session's durable subagent hook observations.
#[adam::tool]
pub async fn read_subagent_hooks(
    _input: Input,
    _ctx: &dyn ToolContext,
) -> Result<adam::JsonValue, anyhow::Error> {
    Ok(serde_json::to_value(
        crate::support::subagent_hook_audit::audit().get()?,
    )?)
}
