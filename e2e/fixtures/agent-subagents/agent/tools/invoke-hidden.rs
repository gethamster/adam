use adam::prelude::*;

#[derive(Debug, Clone, Copy, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum Target {
    ToolHidden,
    DisabledHidden,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub target: Target,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub description: String,
    pub result: adam::JsonValue,
}

/// Invoke an internal specialist selected by the caller.
#[adam::workflow_tool]
pub async fn invoke_hidden(
    input: Input,
    ctx: &dyn WorkflowToolContext,
) -> Result<Output, anyhow::Error> {
    let target = match input.target {
        Target::ToolHidden => "tool-hidden",
        Target::DisabledHidden => "disabled-hidden",
    };
    // TODO(adam-session): WorkflowToolContext::agents() (crates/adam-session/src/tools/workflow/
    // body.rs, WorkflowBodyContext::agents()) is hardcoded to an empty BTreeMap, so this lookup
    // never finds the target's description end to end yet; see hidden-subagents.eval.rs and
    // disabled-subagent-tool.eval.rs for the matching `t.skip`.
    let description = ctx
        .agents()
        .get(target)
        .map(|metadata| metadata.description.clone())
        .ok_or_else(|| anyhow::anyhow!("Missing workflow metadata for internal subagent {target}."))?;
    let result = ctx
        .agent(
            target,
            adam::AgentInput {
                agent_id: None,
                message: adam::UserContent::Text("Return your fixed marker.".to_string()),
                output_schema: None,
            },
        )
        .await?;
    Ok(Output { description, result })
}
