//! The `agent_router` workflow tool (`tools/provided/agent-router.ts`,
//! `execution/tools/agent-router-workflow.ts`).

use std::sync::Arc;

use adam_definitions::tool::{
    AgentInput, ToolDefinition, ToolError, ToolExecution, ToolOutcome, WorkflowToolContext,
};
use adam_model::{EvaluateInput, EvaluationModel, EvaluationQuestion, evaluate};
use adam_protocol::{JsonObject, UserContent};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::schema::{
    described, loose_object, optional, required, schema_object, strict_object, string_min,
};
use crate::{parse_input, to_output};

pub const AGENT_ROUTER_TOOL_DESCRIPTION: &str =
    "Route a task to the best available subagent based on each subagent's declared description.";
pub const AGENT_ROUTER_WORKFLOW_ID: &str = "workflow//adam//tools/agent_router//execute";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentRouterInput {
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<JsonObject>,
}

pub fn agent_router_input_schema() -> JsonObject {
    schema_object(strict_object(&[
        required(
            "message",
            described(
                string_min(1),
                "The complete task to send to the selected agent.",
            ),
        ),
        optional(
            "outputSchema",
            described(
                loose_object(&[]),
                "Only provide a non-empty JSON Schema when the caller explicitly requests structured output; otherwise omit this field. The selected agent must match a provided schema, and that structured output becomes the tool result.",
            ),
        ),
    ]))
}

fn descriptions(ctx: &dyn WorkflowToolContext) -> IndexMap<String, String> {
    ctx.agents()
        .into_iter()
        .filter_map(|(name, metadata)| {
            let description = metadata.description.trim().to_string();
            (!description.is_empty()).then_some((name, description))
        })
        .collect()
}

/// Chooses the target agent for a message from the available descriptions.
pub async fn choose_target(
    message: &str,
    criteria: IndexMap<String, String>,
    abort: Option<adam_definitions::context::CancelToken>,
) -> Result<String, ToolError> {
    if criteria.is_empty() {
        return Err(ToolError::message(
            "agentRouter requires at least one available agent with a description.",
        ));
    }
    if criteria.len() == 1 {
        return Ok(criteria.keys().next().cloned().unwrap_or_default());
    }
    let mut questions = IndexMap::new();
    questions.insert(
        "route".to_string(),
        EvaluationQuestion::Choice {
            instructions: "Which subagent should handle this task?".into(),
            criteria,
        },
    );
    let result = evaluate(EvaluateInput {
        model: EvaluationModel::Default,
        state: serde_json::json!({ "message": message }),
        questions,
        abort,
        headers: Default::default(),
        provider_options: None,
    })
    .await
    .map_err(|error| ToolError::message(error.to_string()))?;
    result.answers["route"]
        .choice()
        .map(str::to_string)
        .ok_or_else(|| ToolError::message("agentRouter evaluation produced no choice."))
}

/// Routes one task through the complete workflow agent metadata snapshot.
pub async fn execute_agent_router_tool(
    input: &AgentRouterInput,
    ctx: Arc<dyn WorkflowToolContext>,
) -> Result<adam_protocol::JsonValue, ToolError> {
    let target = choose_target(
        &input.message,
        descriptions(ctx.as_ref()),
        Some(ctx.abort().clone()),
    )
    .await?;
    ctx.agent(
        &target,
        AgentInput {
            agent_id: None,
            message: UserContent::Text(input.message.clone()),
            output_schema: input.output_schema.clone(),
        },
    )
    .await
}

/// Defines a workflow tool that routes a task across all available agent targets.
pub fn agent_router() -> ToolDefinition {
    let mut definition = ToolDefinition::new(
        AGENT_ROUTER_TOOL_DESCRIPTION,
        agent_router_input_schema(),
        crate::framework::unreachable_execute("agent_router"),
    );
    definition.available_in_subagents = Some(false);
    definition.execution = ToolExecution::Workflow {
        workflow_id: AGENT_ROUTER_WORKFLOW_ID.to_string(),
        execute: Arc::new(|input, ctx| {
            Box::pin(async move {
                let input: AgentRouterInput = parse_input(input)?;
                let output = execute_agent_router_tool(&input, ctx).await?;
                Ok(ToolOutcome::Value(to_output(&output)?))
            })
        }),
    };
    definition
}
