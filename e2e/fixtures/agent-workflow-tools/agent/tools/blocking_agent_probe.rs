use adam::prelude::*;

/// `workflowAgentProbeInputSchema` (`agent/lib/workflow-agent-probe.ts`).
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Auth,
    Hitl,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub kind: Kind,
}

/// Run a blocking local or remote subagent HITL/authorization probe
/// (`agent/tools/blocking_agent_probe.ts`, executing
/// `executeWorkflowAgentProbe` from `agent/lib/workflow-agent-probe.ts`).
#[adam::workflow_tool]
pub async fn blocking_agent_probe(
    input: Input,
    ctx: &dyn WorkflowToolContext,
) -> Result<adam::JsonValue, anyhow::Error> {
    let (target, label) = match input.kind {
        Kind::Hitl => ("workflow-hitl", "hitl"),
        Kind::Auth => ("workflow-auth", "auth"),
    };
    Ok(ctx
        .agent(
            target,
            adam::AgentInput {
                agent_id: None,
                message: adam::UserContent::Text(format!("Run the {label} probe.")),
                output_schema: None,
            },
        )
        .await?)
}
