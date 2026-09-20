//! The process-wide registry of workflow-tool bodies (`execution/workflow-registry.ts`).
//!
//! A durable run resolves its body by workflow id, not by closure identity: a run started by one
//! deployment must find the same body in the next. The host registers every authored workflow
//! tool at boot.

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use adam_definitions::tool::{ToolExecution, WorkflowToolExecuteFn};

static REGISTRY: RwLock<Option<BTreeMap<String, WorkflowToolExecuteFn>>> = RwLock::new(None);

/// Registers one workflow body under its stable workflow id.
pub fn register_workflow(workflow_id: impl Into<String>, execute: WorkflowToolExecuteFn) {
    let mut guard = REGISTRY.write().unwrap_or_else(|error| error.into_inner());
    guard
        .get_or_insert_with(BTreeMap::new)
        .insert(workflow_id.into(), execute);
}

/// Registers every workflow-backed tool of one definition set.
pub fn register_workflow_tools<'a>(
    definitions: impl IntoIterator<Item = &'a Arc<adam_definitions::tool::ToolDefinition>>,
) {
    for definition in definitions {
        match &definition.execution {
            ToolExecution::Workflow {
                workflow_id,
                execute,
            }
            | ToolExecution::Background {
                workflow_id,
                execute,
            } => register_workflow(workflow_id.clone(), execute.clone()),
            _ => {}
        }
    }
}

/// Reads one registered workflow body.
pub fn read_registered_workflow(workflow_id: &str) -> Option<WorkflowToolExecuteFn> {
    REGISTRY
        .read()
        .unwrap_or_else(|error| error.into_inner())
        .as_ref()?
        .get(workflow_id)
        .cloned()
}

/// Every registered workflow id, in registration order.
pub fn registered_workflow_ids() -> Vec<String> {
    REGISTRY
        .read()
        .unwrap_or_else(|error| error.into_inner())
        .as_ref()
        .map(|registry| registry.keys().cloned().collect())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registers_and_reads_a_workflow_body() {
        register_workflow(
            "workflow//adam//tests//execute",
            Arc::new(|_input, _ctx| {
                Box::pin(async {
                    Ok(adam_definitions::tool::ToolOutcome::Value(
                        serde_json::json!("ok"),
                    ))
                })
            }),
        );
        assert!(read_registered_workflow("workflow//adam//tests//execute").is_some());
        assert!(read_registered_workflow("workflow//adam//missing//execute").is_none());
        assert!(registered_workflow_ids().contains(&"workflow//adam//tests//execute".to_string()));
    }
}
