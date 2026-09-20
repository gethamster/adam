//! The opt-in durable `sleep` tool (`tools/provided/sleep.ts`, `execution/tools/sleep.ts`).

use std::sync::Arc;

use adam_definitions::tool::{ToolDefinition, ToolExecution, ToolOutcome};
use adam_protocol::JsonObject;
use serde::{Deserialize, Serialize};

use crate::schema::{
    described, positive_number, positive_number_max, required, schema_object, strict_object,
};
use crate::{parse_input, to_output};

/// `Math.floor(Number.MAX_SAFE_INTEGER / 1000)`.
pub const MAX_SLEEP_SECONDS: f64 = 9_007_199_254.0;
pub const SLEEP_TOOL_DESCRIPTION: &str = "Wait for a specified amount of time before continuing. Use this when a process or condition needs time to change before it is useful to check its progress or status again.";
/// Stable durable workflow identity of the sleep tool run.
pub const SLEEP_WORKFLOW_ID: &str = "workflow//adam//tools/sleep//execute";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SleepToolInput {
    pub seconds: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SleepToolOutput {
    pub waited_seconds: f64,
}

pub fn sleep_input_schema() -> JsonObject {
    schema_object(strict_object(&[required(
        "seconds",
        described(
            positive_number_max(MAX_SLEEP_SECONDS),
            "How long to wait, in seconds.",
        ),
    )]))
}

pub fn sleep_output_schema() -> JsonObject {
    schema_object(strict_object(&[required(
        "waitedSeconds",
        positive_number(),
    )]))
}

/// Defines the opt-in durable `sleep` tool. Each call runs as a durable workflow, so the wait
/// does not hold an application runtime open.
pub fn sleep() -> ToolDefinition {
    let mut definition = ToolDefinition::new(
        SLEEP_TOOL_DESCRIPTION,
        sleep_input_schema(),
        crate::framework::unreachable_execute("sleep"),
    );
    definition.execution = ToolExecution::Workflow {
        workflow_id: SLEEP_WORKFLOW_ID.to_string(),
        execute: Arc::new(|input, ctx| {
            Box::pin(async move {
                let input: SleepToolInput = parse_input(input)?;
                let ms = (input.seconds * 1000.0).ceil() as u64;
                ctx.sleep(ms).await?;
                Ok(ToolOutcome::Value(to_output(&SleepToolOutput {
                    waited_seconds: input.seconds,
                })?))
            })
        }),
    };
    definition.output_schema = Some(sleep_output_schema());
    definition
}
