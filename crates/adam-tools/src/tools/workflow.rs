//! The model-facing `workflow` program tool (`tools/provided/workflow.ts`,
//! `execution/dynamic-workflow/schema.ts`).

use std::sync::Arc;

use adam_definitions::tool::{ToolDefinition, ToolError, ToolExecution, WorkflowProgramOptions};
use adam_protocol::JsonObject;

use crate::schema::{described, required, schema_object, strict_object, string};

pub const DEFAULT_WORKFLOW_PROGRAM_MAX_SUBAGENTS: u32 = 100;
pub const MAX_WORKFLOW_PROGRAM_MAX_SUBAGENTS: u32 = 128;
pub const WORKFLOW_PROGRAM_BRIDGE_REQUEST_LIMIT: u32 = 256;
pub const WORKFLOW_PROGRAM_CALL_INTERRUPT_KIND: &str = "eve.workflow-program-agent-call";
pub const WORKFLOW_TOOL_WORKFLOW_ID: &str = "workflow//adam//tools/workflow//execute";

const WORKFLOW_PROGRAM_AGENT_CONTRACT: &str = "Call ctx.agent(name, { message: string, agentId?: string, outputSchema?: object }). It resolves directly to the child's JSON-serializable output; when outputSchema is provided, the output matches that schema. It does not return an agent metadata wrapper. Use an agentId from the conversation's <agents> block to continue that child. The owning agent resolves the target and applies its existing availability and authorization checks.";

/// Options accepted by [`workflow`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WorkflowToolOptions {
    /// Maximum child-agent calls per program, from 1 to 128. Defaults to 100.
    pub max_subagents: Option<u32>,
}

/// Validates the generated-program limits (`parseWorkflowProgramOptions`).
pub fn parse_workflow_program_options(
    max_subagents: u32,
) -> Result<WorkflowProgramOptions, String> {
    if max_subagents == 0 || max_subagents > MAX_WORKFLOW_PROGRAM_MAX_SUBAGENTS {
        return Err(format!(
            "workflow maxSubagents must be an integer between 1 and {MAX_WORKFLOW_PROGRAM_MAX_SUBAGENTS}."
        ));
    }
    Ok(WorkflowProgramOptions { max_subagents })
}

pub fn workflow_input_schema() -> JsonObject {
    schema_object(strict_object(&[required(
        "js",
        described(
            string(),
            &format!(
                "JavaScript statements executed inside an async function. Supply only the body, without a surrounding function declaration or arrow function. {WORKFLOW_PROGRAM_AGENT_CONTRACT} Return one JSON-serializable value."
            ),
        ),
    )]))
}

/// Defines a model-facing workflow tool backed by an isolated program runtime.
///
/// The program interpreter is part of the dynamic-workflow tier; until it lands, invoking the
/// tool fails with a clear error while the definition, schema and limits stay compile-complete.
pub fn workflow(options: WorkflowToolOptions) -> Result<ToolDefinition, String> {
    let normalized = parse_workflow_program_options(
        options
            .max_subagents
            .unwrap_or(DEFAULT_WORKFLOW_PROGRAM_MAX_SUBAGENTS),
    )?;
    let description = [
        "Run an async JavaScript function body that invokes agents and returns one JSON-serializable value.".to_string(),
        WORKFLOW_PROGRAM_AGENT_CONTRACT.to_string(),
        "Supply the body directly, for example: return await ctx.agent(\"researcher\", { message: \"Describe the task\" });".to_string(),
        format!("The program may invoke at most {} agents.", normalized.max_subagents),
    ]
    .join(" ");
    let mut definition = ToolDefinition::new(
        description,
        workflow_input_schema(),
        crate::framework::unreachable_execute("workflow"),
    );
    definition.execution = ToolExecution::Workflow {
        workflow_id: WORKFLOW_TOOL_WORKFLOW_ID.to_string(),
        execute: Arc::new(|_input, _ctx| {
            Box::pin(async {
                Err(ToolError::message(
                    "The workflow program runtime is not available in this build of adam.",
                ))
            })
        }),
    };
    definition.workflow_program = Some(normalized);
    Ok(definition)
}
