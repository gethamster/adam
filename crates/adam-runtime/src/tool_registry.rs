//! Runtime-owned tool registry (`runtime/tools/registry.ts`).

use std::collections::HashMap;

use adam_definitions::tool::{CompiledToolBehavior, CompiledToolHandling, DispatchAction};
use adam_tools::AGENT_TOOL_NAME;

use crate::graph::ROOT_RUNTIME_AGENT_NODE_ID;
use crate::registry::{
    RuntimeRegistry, RuntimeRegistryEntryLocation, RuntimeRegistryError,
    RuntimeRegistryRegisterOptions,
};
use crate::turn::{
    PreparedDispatchTarget, PreparedRuntimeTool, PreparedRuntimeToolKind,
    PreparedRuntimeWorkflowTask, PreparedToolBehavior, PreparedToolHandling,
};
use crate::types::ResolvedToolDefinition;
use crate::workflow_reference::subagent_tool_execute_workflow_id;

/// One executable authored tool tracked by the registry.
#[derive(Clone, Debug)]
pub struct RuntimeRegisteredTool {
    pub definition: ResolvedToolDefinition,
    pub prepared: PreparedRuntimeTool,
}

/// Exposes authored tools to the harness and executes them later inside framework-owned steps.
#[derive(Clone, Debug, Default)]
pub struct RuntimeToolRegistry {
    pub prepared_tools: Vec<PreparedRuntimeTool>,
    pub tools_by_name: HashMap<String, RuntimeRegisteredTool>,
}

/// Builds the registry for one resolved authored agent.
pub fn create_runtime_tool_registry(
    tools: &[ResolvedToolDefinition],
    node_id: Option<&str>,
    reserved_tool_names: &[String],
) -> Result<RuntimeToolRegistry, RuntimeRegistryError> {
    let mut prepared_tools = Vec::new();
    let mut registry = RuntimeRegistry::new("tool", reserved_tool_names.iter().cloned());
    for definition in tools {
        let prepared = create_prepared_runtime_tool(definition, node_id)?;
        registry.register(
            &definition.name,
            RuntimeRegisteredTool {
                definition: definition.clone(),
                prepared: prepared.clone(),
            },
            RuntimeRegistryRegisterOptions {
                location: RuntimeRegistryEntryLocation {
                    logical_path: Some(definition.source.logical_path.clone()),
                    source_id: Some(definition.source.source_id.clone()),
                },
                duplicate_message: Some(format!(
                    "Found multiple authored tools named \"{}\". Tool names must be unique at runtime.",
                    definition.name
                )),
                reserved_message: Some(format!(
                    "Tool \"{}\" collides with another runtime-visible tool name.",
                    definition.name
                )),
            },
        )?;
        prepared_tools.push(prepared);
    }
    Ok(RuntimeToolRegistry {
        prepared_tools,
        tools_by_name: registry.into_map(),
    })
}

/// Looks up one authored tool by name.
pub fn find_registered_runtime_tool<'a>(
    registry: &'a RuntimeToolRegistry,
    tool_name: &str,
) -> Option<&'a RuntimeRegisteredTool> {
    registry.tools_by_name.get(tool_name)
}

fn create_prepared_runtime_tool(
    definition: &ResolvedToolDefinition,
    node_id: Option<&str>,
) -> Result<PreparedRuntimeTool, RuntimeRegistryError> {
    let behavior = definition.compiled.behavior.as_ref();
    if matches!(
        behavior.and_then(|behavior| behavior.handling.as_ref()),
        Some(CompiledToolHandling::Inline { .. })
    ) && (!definition.compiled.has_execute
        || definition.compiled.execution.is_some()
        || behavior
            .and_then(|behavior| behavior.shape.as_ref())
            .is_some_and(|shape| {
                shape.lifetime != adam_definitions::tool::ToolLifetime::Step
                    || shape.suspend != adam_definitions::tool::ToolSuspend::None
            }))
    {
        return Err(RuntimeRegistryError::new(
            "tool",
            "Inline completion policy requires an inline executor.",
            &RuntimeRegistryEntryLocation::default(),
            Some(&definition.name),
        ));
    }

    let is_self_agent = matches!(
        behavior.and_then(|b| b.handling.as_ref()),
        Some(CompiledToolHandling::Dispatch {
            action: DispatchAction::SelfAgent
        })
    );
    let workflow_id = if is_self_agent {
        Some(subagent_tool_execute_workflow_id())
    } else {
        match behavior.and_then(|b| b.handling.as_ref()) {
            Some(CompiledToolHandling::WorkflowTool { workflow_id }) => Some(workflow_id.clone()),
            _ => None,
        }
    };
    let prepared_behavior = prepare_tool_behavior(
        behavior,
        node_id,
        is_self_agent
            .then(subagent_tool_execute_workflow_id)
            .as_deref(),
    )?;
    Ok(PreparedRuntimeTool {
        kind: PreparedRuntimeToolKind::AuthoredTool,
        name: definition.name.clone(),
        description: definition.description.clone(),
        input_schema: definition.compiled.input_schema.clone(),
        output_schema: definition.compiled.output_schema.clone(),
        available_in_subagents: definition.compiled.available_in_subagents,
        execution: definition.compiled.execution,
        behavior: prepared_behavior,
        logical_path: definition.source.logical_path.clone(),
        source_id: definition.source.source_id.clone(),
        owner: Some(definition.owner.clone()),
        node_id: None,
        root_only: is_self_agent.then_some(true),
        task: workflow_id.map(|workflow_id| PreparedRuntimeWorkflowTask {
            node_id: is_self_agent.then(|| ROOT_RUNTIME_AGENT_NODE_ID.to_string()),
            workflow_id,
        }),
    })
}

/// Lowers compiled behavior onto the prepared shape the harness consumes.
pub fn prepare_tool_behavior(
    behavior: Option<&CompiledToolBehavior>,
    node_id: Option<&str>,
    workflow_id_override: Option<&str>,
) -> Result<Option<PreparedToolBehavior>, RuntimeRegistryError> {
    let Some(behavior) = behavior else {
        return Ok(None);
    };
    let handling = if let (Some(_), Some(node_id)) = (workflow_id_override, node_id) {
        Some(PreparedToolHandling::Dispatch {
            target: PreparedDispatchTarget::SelfAgentCall {
                node_id: node_id.to_string(),
                subagent_name: AGENT_TOOL_NAME.to_string(),
            },
        })
    } else {
        match &behavior.handling {
            Some(CompiledToolHandling::Inline {
                completion_on_abort_ms,
            }) => {
                if !(1..=adam_definitions::tool::MAX_TOOL_COMPLETION_ON_ABORT_MS)
                    .contains(completion_on_abort_ms)
                {
                    return Err(RuntimeRegistryError::new(
                        "tool",
                        "Inline completionOnAbortMs must be 1..=60000.",
                        &RuntimeRegistryEntryLocation::default(),
                        None,
                    ));
                }
                Some(PreparedToolHandling::Inline {
                    completion_on_abort_ms: *completion_on_abort_ms,
                })
            }
            Some(CompiledToolHandling::Dispatch { action }) => {
                let target = match action {
                    DispatchAction::SelfAgent => {
                        let Some(node_id) = node_id else {
                            return Err(RuntimeRegistryError::new(
                                "tool",
                                "The self-agent tool requires a concrete runtime node id.",
                                &RuntimeRegistryEntryLocation::default(),
                                Some(AGENT_TOOL_NAME),
                            ));
                        };
                        PreparedDispatchTarget::SelfAgentCall {
                            node_id: node_id.to_string(),
                            subagent_name: AGENT_TOOL_NAME.to_string(),
                        }
                    }
                    DispatchAction::TaskCancel => PreparedDispatchTarget::TaskCancel,
                    DispatchAction::TaskWait => PreparedDispatchTarget::TaskWait,
                };
                Some(PreparedToolHandling::Dispatch { target })
            }
            Some(CompiledToolHandling::WorkflowTool { workflow_id }) => {
                Some(PreparedToolHandling::Dispatch {
                    target: PreparedDispatchTarget::WorkflowToolCall {
                        workflow_id: workflow_id_override
                            .map(str::to_string)
                            .unwrap_or_else(|| workflow_id.clone()),
                    },
                })
            }
            Some(CompiledToolHandling::ProviderTool { provider }) => {
                Some(PreparedToolHandling::ProviderTool {
                    provider: *provider,
                })
            }
            Some(CompiledToolHandling::RequestInput { request }) => {
                Some(PreparedToolHandling::RequestInput { request: *request })
            }
            None => None,
        }
    };
    Ok(Some(PreparedToolBehavior {
        availability: behavior.availability.clone(),
        handling,
        presentation: behavior.presentation,
    }))
}
