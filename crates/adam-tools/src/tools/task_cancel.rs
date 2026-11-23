//! The native `task_cancel` tool (`tools/framework/task-cancel.ts`, `task-contract.ts`).

use adam_definitions::tool::{
    CompiledToolBehavior, CompiledToolHandling, DispatchAction, ToolAvailabilityCondition,
    ToolDefinition, ToolExecution,
};
use adam_protocol::{JsonObject, JsonValue};

use crate::schema::{
    SchemaIo, array, array_min, described, optional, plain_object, required, schema_object,
    strict_object, string, string_enum, string_literal, string_min, unknown,
};

pub const TASK_CANCEL_TOOL_NAME: &str = "task_cancel";
/// Framework task-control tool names lowered by the runtime.
pub const TASK_TOOL_NAMES: &[&str] =
    &[TASK_CANCEL_TOOL_NAME, super::task_wait::TASK_WAIT_TOOL_NAME];
pub const TASK_CANCEL_DESCRIPTION: &str = "Request cooperative cancellation of one or more background tasks. Cancellation is final: a task that finishes after you cancel it stays cancelled. Cancelling an already-finished task changes nothing.";

pub fn task_cancel_input_schema() -> JsonObject {
    schema_object(strict_object(&[required(
        "taskIds",
        described(
            array_min(string_min(1), 1),
            "Task ids from earlier subagent task receipts.",
        ),
    )]))
}

fn task_metadata_schema(io: SchemaIo) -> JsonValue {
    plain_object(
        &[
            optional("agentId", string()),
            required("kind", string()),
            optional("mode", string_enum(&["local", "remote"])),
            required("name", string()),
        ],
        io,
    )
}

/// Broad schema advertised by task-control tool outputs (`TASK_VIEW_OUTPUT_SCHEMA`).
pub fn task_view_output_schema(io: SchemaIo) -> JsonValue {
    plain_object(
        &[
            optional("inputRequests", array(unknown())),
            optional(
                "lastOutput",
                plain_object(
                    &[
                        optional("data", unknown()),
                        required("type", string_enum(&["result", "error"])),
                    ],
                    io,
                ),
            ),
            required("metadata", task_metadata_schema(io)),
            required(
                "status",
                string_enum(&[
                    "working",
                    "input_required",
                    "completed",
                    "failed",
                    "cancelled",
                ]),
            ),
            required("taskId", string()),
        ],
        io,
    )
}

pub fn task_views_output_schema() -> JsonObject {
    schema_object(plain_object(
        &[required(
            "tasks",
            array(task_view_output_schema(SchemaIo::Output)),
        )],
        SchemaIo::Output,
    ))
}

/// `SUBAGENT_TASK_RECEIPT_OUTPUT_SCHEMA`.
pub fn subagent_task_receipt_output_schema() -> JsonObject {
    schema_object(strict_object(&[
        required("agentId", string()),
        required("status", string_literal("working")),
        required("taskId", string()),
    ]))
}

/// The framework `task_cancel` tool: no executor, dispatched by the harness.
pub fn task_cancel() -> ToolDefinition {
    let mut definition = ToolDefinition::new(
        TASK_CANCEL_DESCRIPTION,
        task_cancel_input_schema(),
        crate::framework::unreachable_execute(TASK_CANCEL_TOOL_NAME),
    );
    definition.execution = ToolExecution::Native;
    definition.output_schema = Some(task_views_output_schema());
    definition.behavior = Some(CompiledToolBehavior {
        availability: vec![ToolAvailabilityCondition::RootSession],
        handling: Some(CompiledToolHandling::Dispatch {
            action: DispatchAction::TaskCancel,
        }),
        presentation: None,
        shape: None,
    });
    definition
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_the_broad_task_control_output_contract() {
        assert_eq!(
            task_cancel().output_schema,
            Some(task_views_output_schema())
        );
    }
}
