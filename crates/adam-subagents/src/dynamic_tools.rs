//! Lowering a prepared delegation tool onto a live harness tool
//! (`execution/tools/workflow/background.ts` `createPreparedWorkflowToolHarnessDefinition`, the
//! seam `adam_runtime::lifecycles::dynamic_subagent_lifecycle::build_dynamic_subagent_tools`
//! takes).
//!
//! A delegation entry is model-visible but never executed inline: the harness turns it into a
//! dispatch request the session's coordination step performs, so the lowered definition carries
//! only its schema, behavior and the workflow id of `subagentToolExecuteWorkflow`.

use std::sync::Arc;

use adam_harness::background_tools::{
    WorkflowToolHarnessDefinitionInput, create_workflow_tool_harness_definition,
};
use adam_harness::error::HarnessResult;
use adam_harness::execute_tool::{HarnessToolDefinition, ToolExecutionMode};
use adam_harness::types::DynamicSubagentToolsFn;
use adam_runtime::lifecycles::dynamic_subagent_lifecycle::{
    PreparedToolLoweringFn, create_dynamic_subagent_tools_fn,
};
use adam_runtime::turn::PreparedRuntimeTool;

/// Lowers one prepared workflow-backed tool onto the live harness definition.
pub fn create_prepared_workflow_tool_harness_definition(
    prepared: &PreparedRuntimeTool,
) -> HarnessToolDefinition {
    let mut definition = HarnessToolDefinition::new(
        prepared.name.clone(),
        prepared.description.clone(),
        prepared.input_schema.clone().unwrap_or_default(),
    );
    definition.output_schema = prepared.output_schema.clone();
    definition.available_in_subagents = prepared.available_in_subagents;
    definition.behavior = prepared.behavior.clone();
    definition.node_id = prepared.node_id.clone();
    definition.root_only = prepared.root_only;
    if prepared.execution.is_some() {
        definition.execution = Some(ToolExecutionMode::Background);
    }
    let Some(task) = &prepared.task else {
        return definition;
    };
    // `createWorkflowToolHarnessDefinition`: the harness admits a background call only through
    // an executor; the task runtime starts the body by workflow id.
    create_workflow_tool_harness_definition(WorkflowToolHarnessDefinitionInput {
        node_id: task.node_id.clone().or(definition.node_id.clone()),
        definition,
        execute_input: None,
        workflow_id: task.workflow_id.clone(),
    })
}

/// The lowering seam the runtime's dynamic subagent lifecycle takes.
pub fn prepared_tool_lowering_fn() -> PreparedToolLoweringFn {
    Arc::new(|prepared: &PreparedRuntimeTool| {
        HarnessResult::Ok(create_prepared_workflow_tool_harness_definition(prepared))
    })
}

/// `buildDynamicSubagentTools` as the tool loop consumes it. The facade installs this on
/// [`adam_harness::types::ToolLoopHarnessConfig::dynamic_subagent_tools`].
pub fn dynamic_subagent_tools_fn() -> DynamicSubagentToolsFn {
    create_dynamic_subagent_tools_fn(prepared_tool_lowering_fn())
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_runtime::turn::{
        PreparedDispatchTarget, PreparedRuntimeToolKind, PreparedRuntimeWorkflowTask,
        PreparedToolBehavior, PreparedToolHandling,
    };

    fn prepared() -> PreparedRuntimeTool {
        PreparedRuntimeTool {
            kind: PreparedRuntimeToolKind::Subagent,
            name: "writer".into(),
            description: "writes".into(),
            input_schema: Some(Default::default()),
            output_schema: None,
            available_in_subagents: None,
            execution: Some(adam_compiler::manifest::BackgroundExecution),
            behavior: Some(PreparedToolBehavior {
                availability: Vec::new(),
                handling: Some(PreparedToolHandling::Dispatch {
                    target: PreparedDispatchTarget::SubagentCall {
                        node_id: "node-1".into(),
                        subagent_name: "writer".into(),
                    },
                }),
                presentation: None,
            }),
            logical_path: "agent/subagents/writer".into(),
            source_id: "src".into(),
            owner: None,
            node_id: Some("node-1".into()),
            root_only: None,
            task: Some(PreparedRuntimeWorkflowTask {
                node_id: Some("node-1".into()),
                workflow_id: "workflow//eve//subagentToolExecuteWorkflow".into(),
            }),
        }
    }

    #[test]
    fn a_lowered_delegation_tool_is_a_background_workflow_task() {
        let definition = create_prepared_workflow_tool_harness_definition(&prepared());
        assert_eq!(definition.name, "writer");
        assert_eq!(
            definition.workflow_id.as_deref(),
            Some("workflow//eve//subagentToolExecuteWorkflow")
        );
        assert_eq!(definition.node_id.as_deref(), Some("node-1"));
        assert_eq!(definition.execution, Some(ToolExecutionMode::Background));
        assert!(
            definition.execute.is_some(),
            "a background delegation tool carries the task-runtime placeholder executor"
        );
        assert!(definition.behavior.is_some());
    }
}
