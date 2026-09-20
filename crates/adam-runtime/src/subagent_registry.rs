//! Runtime-owned subagent registry (`runtime/subagents/registry.ts`).

use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

use adam_protocol::JsonObject;
use adam_tools::subagent_tool_input_schema;
use adam_tools::tools::task_cancel::subagent_task_receipt_output_schema;

use crate::registry::{
    RuntimeRegistry, RuntimeRegistryEntryLocation, RuntimeRegistryError,
    RuntimeRegistryRegisterOptions,
};
use crate::turn::{
    PreparedDispatchTarget, PreparedRuntimeTool, PreparedRuntimeToolKind,
    PreparedRuntimeWorkflowTask, PreparedToolBehavior, PreparedToolHandling,
};
use crate::types::{ResolvedDynamicSubagentDefinition, ResolvedRuntimeDelegationNode};
use crate::workflow_reference::subagent_tool_execute_workflow_id;

/// One runtime-owned subagent tracked by the registry.
#[derive(Clone, Debug)]
pub struct RuntimeRegisteredSubagent {
    pub definition: ResolvedRuntimeDelegationNode,
    pub prepared: Option<PreparedRuntimeTool>,
}

/// A dynamic subagent resolver with its node identity.
#[derive(Clone, Debug)]
pub struct ResolvedDynamicSubagentResolver {
    pub dynamic: ResolvedDynamicSubagentDefinition,
    pub name: String,
    pub node_id: String,
    pub tool: Option<bool>,
    pub logical_path: String,
    pub source_id: String,
}

/// Keeps all resolved subagents addressable while preparing only their selected model-tool
/// projections.
#[derive(Clone, Debug, Default)]
pub struct RuntimeSubagentRegistry {
    pub dynamic_node_ids: HashSet<String>,
    pub dynamic_resolvers: Vec<ResolvedDynamicSubagentResolver>,
    pub prepared_tools: Vec<PreparedRuntimeTool>,
    pub subagents_by_name: HashMap<String, RuntimeRegisteredSubagent>,
    pub subagents_by_node_id: HashMap<String, RuntimeRegisteredSubagent>,
}

static SUBAGENT_TOOL_INPUT_JSON_SCHEMA: LazyLock<JsonObject> =
    LazyLock::new(subagent_tool_input_schema);
static SUBAGENT_TOOL_OUTPUT_JSON_SCHEMA: LazyLock<JsonObject> =
    LazyLock::new(subagent_task_receipt_output_schema);

/// Inputs for [`create_runtime_subagent_registry`].
pub struct CreateSubagentRegistryInput<'a> {
    pub disabled_tool_names: &'a [String],
    pub reserved_tool_names: &'a [String],
    pub subagents: Vec<ResolvedRuntimeDelegationNode>,
}

/// Builds the registry for the resolved subagents owned by one runtime agent node.
pub fn create_runtime_subagent_registry(
    input: CreateSubagentRegistryInput<'_>,
) -> Result<RuntimeSubagentRegistry, RuntimeRegistryError> {
    let mut prepared_tools = Vec::new();
    let mut dynamic_node_ids = HashSet::new();
    let mut dynamic_resolvers = Vec::new();
    let mut registry = RuntimeRegistry::new("subagent", Vec::new());
    let reserved: HashSet<&str> = input
        .reserved_tool_names
        .iter()
        .map(String::as_str)
        .collect();
    let disabled: HashSet<&str> = input
        .disabled_tool_names
        .iter()
        .map(String::as_str)
        .collect();
    let mut subagents_by_node_id = HashMap::new();

    for definition in input.subagents {
        let location = RuntimeRegistryEntryLocation {
            logical_path: Some(definition.source().logical_path.clone()),
            source_id: Some(definition.source().source_id.clone()),
        };
        if subagents_by_node_id.contains_key(definition.node_id()) {
            return Err(RuntimeRegistryError::new(
                "subagent",
                format!(
                    "Found multiple runtime subagents mapped to node id \"{}\".",
                    definition.node_id()
                ),
                &location,
                Some(definition.name()),
            ));
        }
        let dynamic = match &definition {
            ResolvedRuntimeDelegationNode::Subagent(node) => node.dynamic.clone(),
            ResolvedRuntimeDelegationNode::Remote(_) => None,
        };
        let registered = match dynamic {
            None => {
                let prepared = create_prepared_runtime_subagent_tool(&definition, None)?;
                let registered = RuntimeRegisteredSubagent {
                    definition: definition.clone(),
                    prepared: Some(prepared.clone()),
                };
                registry.register(
                    definition.name(),
                    registered.clone(),
                    RuntimeRegistryRegisterOptions {
                        location: location.clone(),
                        duplicate_message: Some(format!(
                            "Found multiple subagents named \"{}\". Subagent names must be unique at runtime.",
                            definition.name()
                        )),
                        reserved_message: None,
                    },
                )?;
                let model_visible =
                    definition.tool() != Some(false) && !disabled.contains(definition.name());
                if model_visible && reserved.contains(definition.name()) {
                    return Err(RuntimeRegistryError::new(
                        "subagent",
                        format!(
                            "Subagent \"{}\" collides with another runtime-visible tool name.",
                            definition.name()
                        ),
                        &location,
                        Some(definition.name()),
                    ));
                }
                if model_visible {
                    prepared_tools.push(prepared);
                }
                registered
            }
            Some(dynamic) => {
                dynamic_node_ids.insert(definition.node_id().to_string());
                dynamic_resolvers.push(ResolvedDynamicSubagentResolver {
                    dynamic,
                    name: definition.name().to_string(),
                    node_id: definition.node_id().to_string(),
                    tool: disabled.contains(definition.name()).then_some(false),
                    logical_path: definition.source().logical_path.clone(),
                    source_id: definition.source().source_id.clone(),
                });
                RuntimeRegisteredSubagent {
                    definition: definition.clone(),
                    prepared: None,
                }
            }
        };
        subagents_by_node_id.insert(definition.node_id().to_string(), registered);
    }

    Ok(RuntimeSubagentRegistry {
        dynamic_node_ids,
        dynamic_resolvers,
        prepared_tools,
        subagents_by_name: registry.into_map(),
        subagents_by_node_id,
    })
}

/// Lowers one delegation node onto the model-visible subagent tool shape.
pub fn create_prepared_runtime_subagent_tool(
    definition: &ResolvedRuntimeDelegationNode,
    input_schema: Option<JsonObject>,
) -> Result<PreparedRuntimeTool, RuntimeRegistryError> {
    let Some(description) = definition.description() else {
        return Err(RuntimeRegistryError::new(
            "subagent",
            format!(
                "Static subagent \"{}\" is missing a description.",
                definition.name()
            ),
            &RuntimeRegistryEntryLocation::default(),
            Some(definition.name()),
        ));
    };
    let target = match definition {
        ResolvedRuntimeDelegationNode::Remote(node) => PreparedDispatchTarget::RemoteAgentCall {
            node_id: node.node_id.clone(),
            remote_agent_name: node.name.clone(),
        },
        ResolvedRuntimeDelegationNode::Subagent(node) => PreparedDispatchTarget::SubagentCall {
            node_id: node.node_id.clone(),
            subagent_name: node.name.clone(),
        },
    };
    Ok(PreparedRuntimeTool {
        kind: if definition.is_remote() {
            PreparedRuntimeToolKind::Remote
        } else {
            PreparedRuntimeToolKind::Subagent
        },
        name: definition.name().to_string(),
        description: format!(
            "{description}\n\nThis call starts a background task and returns a task receipt immediately."
        ),
        input_schema: Some(input_schema.unwrap_or_else(|| SUBAGENT_TOOL_INPUT_JSON_SCHEMA.clone())),
        output_schema: Some(SUBAGENT_TOOL_OUTPUT_JSON_SCHEMA.clone()),
        available_in_subagents: None,
        execution: Some(adam_compiler::manifest::BackgroundExecution),
        behavior: Some(PreparedToolBehavior {
            availability: Vec::new(),
            handling: Some(PreparedToolHandling::Dispatch { target }),
            presentation: None,
        }),
        logical_path: definition.source().logical_path.clone(),
        source_id: definition.source().source_id.clone(),
        owner: None,
        node_id: Some(definition.node_id().to_string()),
        root_only: None,
        task: Some(PreparedRuntimeWorkflowTask {
            node_id: Some(definition.node_id().to_string()),
            workflow_id: subagent_tool_execute_workflow_id(),
        }),
    })
}
