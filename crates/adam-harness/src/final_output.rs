//! `harness/final-output.ts`.

use adam_protocol::JsonObject;

use crate::model_call::ModelTool;

/// Stable model-visible name for the kernel structured-output interception.
pub const FINAL_OUTPUT_TOOL_NAME: &str = "final_output";

const FINAL_OUTPUT_TOOL_DESCRIPTION: &str = "Deliver your final answer in the required structure by calling this tool. Call it exactly once, when you are done; do not answer in prose.";

/// The model-facing `final_output` tool from a lowered output schema. It has no executor:
/// calling it is the terminal signal the harness intercepts.
pub fn build_final_output_tool(schema: &JsonObject) -> ModelTool {
    ModelTool::client_side(
        FINAL_OUTPUT_TOOL_NAME,
        Some(FINAL_OUTPUT_TOOL_DESCRIPTION.into()),
        schema.clone(),
    )
    .with_output_schema(Some(schema.clone()))
}
