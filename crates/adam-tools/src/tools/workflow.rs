//! The model-facing `workflow` program tool (`tools/provided/workflow.ts`,
//! `execution/dynamic-workflow/{schema,tool,workflow}.ts`).

use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_definitions::tool::{
    AgentInput, ToolDefinition, ToolError, ToolExecution, ToolOutcome, WorkflowProgramOptions,
    WorkflowToolContext,
};
use adam_protocol::{JsonObject, JsonValue, UserContent};
use adam_workflow_program::{
    JsProgramOptions, ProgramError, WorkflowProgramAgentCall, WorkflowProgramOwner, run_js_program,
};

use crate::schema::{described, required, schema_object, strict_object, string};

pub const DEFAULT_WORKFLOW_PROGRAM_MAX_SUBAGENTS: u32 =
    adam_workflow_program::DEFAULT_WORKFLOW_PROGRAM_MAX_SUBAGENTS;
pub const MAX_WORKFLOW_PROGRAM_MAX_SUBAGENTS: u32 =
    adam_workflow_program::MAX_WORKFLOW_PROGRAM_MAX_SUBAGENTS;
pub const WORKFLOW_PROGRAM_BRIDGE_REQUEST_LIMIT: u32 =
    adam_workflow_program::WORKFLOW_PROGRAM_BRIDGE_REQUEST_LIMIT as u32;
pub const WORKFLOW_PROGRAM_CALL_INTERRUPT_KIND: &str =
    adam_workflow_program::WORKFLOW_PROGRAM_CALL_INTERRUPT_KIND;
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
    adam_workflow_program::parse_workflow_program_max_subagents(max_subagents)
        .map_err(|error| error.to_string())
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

/// The owner a generated program's `ctx.agent()` calls are dispatched through
/// (eve passes the `WorkflowToolContext` straight into `runJsProgram`).
struct WorkflowToolOwner {
    ctx: Arc<dyn WorkflowToolContext>,
}

impl WorkflowProgramOwner for WorkflowToolOwner {
    fn call_id(&self) -> &str {
        self.ctx.call_id()
    }

    fn throw_if_aborted(&self) -> Result<(), ProgramError> {
        if self.ctx.abort().is_cancelled() {
            return Err(ProgramError::cancelled("tool execution was cancelled"));
        }
        Ok(())
    }

    fn agent<'a>(
        &'a self,
        call: &'a WorkflowProgramAgentCall,
    ) -> BoxFuture<'a, Result<JsonValue, String>> {
        Box::pin(async move {
            let input = AgentInput {
                agent_id: call.input.agent_id.clone(),
                message: UserContent::Text(call.input.message.clone()),
                output_schema: call.input.output_schema.clone(),
            };
            self.ctx
                .agent(&call.target, input)
                .await
                .map_err(|error| error.to_string())
        })
    }
}

/// eve's `executeWorkflowProgram`: the static workflow body the provided tool runs.
async fn execute_workflow_program(
    input: JsonValue,
    ctx: Arc<dyn WorkflowToolContext>,
    max_subagents: u32,
) -> Result<ToolOutcome, ToolError> {
    let Some(js) = input.get("js").and_then(JsonValue::as_str) else {
        return Err(ToolError::InvalidInput(
            "workflow requires a \"js\" string.".to_string(),
        ));
    };
    // eve's `createWorkflowProgramExecuteInput` substitutes the definition's own `maxSubagents`
    // into the execute input; adam's factory captures it on the closure instead, and an input
    // that carries one still wins so the durable input stays authoritative on replay.
    let max_subagents = input
        .get("maxSubagents")
        .and_then(JsonValue::as_u64)
        .and_then(|value| u32::try_from(value).ok())
        .unwrap_or(max_subagents);
    let owner = WorkflowToolOwner { ctx };
    match run_js_program(
        js,
        &owner,
        JsProgramOptions {
            max_subagents: Some(max_subagents),
        },
    )
    .await
    {
        Ok(output) => Ok(ToolOutcome::Value(output)),
        Err(ProgramError::Cancelled(_)) => Err(ToolError::Cancelled),
        Err(error) => Err(ToolError::message(error.to_string())),
    }
}

/// Defines a model-facing workflow tool backed by an isolated program runtime.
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
    let max_subagents = normalized.max_subagents;
    definition.execution = ToolExecution::Workflow {
        workflow_id: WORKFLOW_TOOL_WORKFLOW_ID.to_string(),
        execute: Arc::new(move |input, ctx| {
            Box::pin(execute_workflow_program(input, ctx, max_subagents))
        }),
    };
    definition.workflow_program = Some(normalized);
    Ok(definition)
}
