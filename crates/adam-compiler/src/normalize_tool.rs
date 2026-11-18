//! Compiles one authored tool module (`compiler/normalize-tool.ts`,
//! `internal/authored-definition/schema-backed.ts`).

use adam_definitions::Export;
use adam_definitions::source_ref::ModuleSourceRef;
use adam_definitions::tool::{
    CompiledToolBehavior, CompiledToolHandling, DispatchAction, ToolExecution, ToolExecutionShape,
    ToolLifetime, ToolSuspend,
};
use adam_discover::filesystem::strip_logical_path_extension;

use crate::error::CompileResult;
use crate::manifest::{BackgroundExecution, CompiledDynamicToolDefinition, CompiledToolDefinition};
use crate::normalize_helpers::{
    LoadModuleBackedDefinitionInput, ModuleBackedDefinitionLoadOptions, event_names,
    load_module_backed_definition, serialize_schema, shape_message,
};

pub const WEB_SEARCH_TOOL_DESCRIPTION: &str = "Search the web for real-time information. Use this to find up-to-date information about current events, recent developments, or topics that may have changed since the knowledge cutoff.";

pub enum CompiledToolEntry {
    Tool {
        definition: CompiledToolDefinition,
    },
    Disabled {
        name: String,
    },
    WebSearch {
        definition: CompiledToolDefinition,
    },
    Dynamic {
        definition: CompiledDynamicToolDefinition,
    },
}

/// Derives the model-facing tool name from the file path under `tools/`.
pub fn tool_name_from_logical_path(logical_path: &str) -> String {
    let stripped = strip_logical_path_extension(logical_path);
    stripped
        .strip_prefix("tools/")
        .unwrap_or(&stripped)
        .replace('/', "-")
}

pub fn compile_tool_entry(
    _agent_root: &str,
    source: &ModuleSourceRef,
    options: &ModuleBackedDefinitionLoadOptions<'_>,
) -> CompileResult<CompiledToolEntry> {
    let loaded = load_module_backed_definition(LoadModuleBackedDefinitionInput {
        binding: options.binding,
        display_path: None,
        kind: "tool",
        load_namespace: options.load_namespace,
        source,
    })?;
    let message = shape_message("tool", source);
    let tool_name = tool_name_from_logical_path(&source.logical_path);

    match loaded {
        Some(Export::DynamicTools(definition)) => Ok(CompiledToolEntry::Dynamic {
            definition: CompiledDynamicToolDefinition {
                event_names: event_names(&definition),
                export_name: source.export_name.clone(),
                logical_path: source.logical_path.clone(),
                rebind_missing_callbacks: definition.rebind_missing_callbacks.then_some(true),
                slug: tool_name,
                source_id: source.source_id.clone(),
                source_kind: Default::default(),
                extension_namespace: None,
            },
        }),
        Some(Export::DisabledTool) => Ok(CompiledToolEntry::Disabled { name: tool_name }),
        Some(Export::WebSearch(provider)) => {
            if tool_name != "web_search" {
                return Err(compile_err!(
                    "The webSearch() definition must be exported from \"tools/web_search.ts\", not \"{}\".",
                    source.logical_path
                ));
            }
            Ok(CompiledToolEntry::WebSearch {
                definition: CompiledToolDefinition {
                    available_in_subagents: None,
                    behavior: Some(CompiledToolBehavior {
                        availability: vec![],
                        handling: Some(CompiledToolHandling::ProviderTool { provider }),
                        presentation: None,
                        shape: None,
                    }),
                    description: WEB_SEARCH_TOOL_DESCRIPTION.to_string(),
                    execution: None,
                    export_name: source.export_name.clone(),
                    has_execute: false,
                    has_model_output_projection: false,
                    input_schema: None,
                    logical_path: source.logical_path.clone(),
                    name: tool_name,
                    output_schema: None,
                    requires_approval: false,
                    source_id: source.source_id.clone(),
                    workflow_program: None,
                    web_search_layout: true,
                },
            })
        }
        Some(Export::Tool(definition)) => {
            if let Some(CompiledToolHandling::Inline {
                completion_on_abort_ms,
            }) = definition
                .behavior
                .as_ref()
                .and_then(|behavior| behavior.handling.as_ref())
                && (!(1..=adam_definitions::tool::MAX_TOOL_COMPLETION_ON_ABORT_MS)
                    .contains(completion_on_abort_ms)
                    || !matches!(definition.execution, ToolExecution::Inline(_)))
            {
                return Err(compile_err!(
                    "Inline completionOnAbortMs must be 1..=60000 and requires an inline executor: {}",
                    source.logical_path
                ));
            }
            let workflow_id = definition.execution.workflow_id().map(str::to_string);
            let is_background = definition.execution.is_background();
            if is_background
                && workflow_id.is_none()
                && !matches!(
                    definition
                        .behavior
                        .as_ref()
                        .and_then(|b| b.handling.as_ref()),
                    Some(CompiledToolHandling::Dispatch {
                        action: DispatchAction::SelfAgent
                    })
                )
            {
                return Err(compile_err!(
                    "Background tool \"{}\" must use defineWorkflowTool(). defineTool() tools run in the foreground.",
                    source.logical_path
                ));
            }
            if !definition.has_execute()
                && !matches!(
                    definition
                        .behavior
                        .as_ref()
                        .and_then(|b| b.handling.as_ref()),
                    Some(CompiledToolHandling::Dispatch { .. })
                        | Some(CompiledToolHandling::RequestInput { .. })
                )
            {
                return Err(compile_err!("{message}"));
            }
            let shape = ToolExecutionShape {
                lifetime: if is_background {
                    ToolLifetime::Task
                } else {
                    ToolLifetime::Step
                },
                suspend: if workflow_id.is_some() {
                    ToolSuspend::Workflow
                } else {
                    ToolSuspend::None
                },
            };
            let behavior = match (&workflow_id, &definition.behavior) {
                (Some(workflow_id), _) => CompiledToolBehavior {
                    availability: vec![],
                    handling: Some(CompiledToolHandling::WorkflowTool {
                        workflow_id: workflow_id.clone(),
                    }),
                    presentation: None,
                    shape: Some(shape),
                },
                (None, None) => CompiledToolBehavior {
                    availability: vec![],
                    handling: None,
                    presentation: None,
                    shape: Some(shape),
                },
                (None, Some(existing)) => CompiledToolBehavior {
                    availability: existing.availability.clone(),
                    handling: existing.handling.clone(),
                    presentation: existing.presentation,
                    shape: Some(shape),
                },
            };
            Ok(CompiledToolEntry::Tool {
                definition: CompiledToolDefinition {
                    available_in_subagents: definition.available_in_subagents,
                    behavior: Some(behavior),
                    description: definition.description.clone(),
                    execution: is_background.then_some(BackgroundExecution),
                    export_name: source.export_name.clone(),
                    has_execute: definition.has_execute(),
                    has_model_output_projection: definition.has_model_output_projection(),
                    input_schema: Some(serialize_schema(&definition.input_schema)),
                    logical_path: source.logical_path.clone(),
                    name: tool_name,
                    output_schema: definition.output_schema.as_ref().map(serialize_schema),
                    requires_approval: definition.requires_approval(),
                    source_id: source.source_id.clone(),
                    workflow_program: definition.workflow_program,
                    web_search_layout: false,
                },
            })
        }
        _ => Err(compile_err!("{message}")),
    }
}

/// Whether the execution form is background for shape purposes (exposed for the framework).
pub fn execution_is_background(execution: &ToolExecution) -> bool {
    execution.is_background()
}
