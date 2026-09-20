//! Compiles one authored instructions source (`compiler/normalize-instructions.ts`).

use adam_definitions::Export;
use adam_definitions::dynamic::ALLOWED_DYNAMIC_INSTRUCTION_EVENTS;
use adam_definitions::instructions::InstructionsDefinition;
use adam_definitions::source_ref::{MarkdownSourceRef, ModuleSourceRef};
use adam_discover::filesystem::strip_logical_path_extension;

use crate::error::CompileResult;
use crate::manifest::{CompiledDynamicInstructionsDefinition, CompiledInstructionsDefinition};
use crate::normalize_helpers::{
    LoadModuleBackedDefinitionInput, SourceDefinitionCompileOptions, event_names,
    load_module_backed_definition, require_module_backed_definition_load_options, shape_message,
};

pub enum CompiledInstructionsEntry {
    Instructions(CompiledInstructionsDefinition),
    Dynamic(CompiledDynamicInstructionsDefinition),
}

/// Compiles the markdown form of an instructions source.
pub fn compile_markdown_instructions(
    source: &MarkdownSourceRef<InstructionsDefinition>,
    options: &SourceDefinitionCompileOptions<'_>,
) -> CompiledInstructionsEntry {
    CompiledInstructionsEntry::Instructions(CompiledInstructionsDefinition::Markdown {
        name: strip_logical_path_extension(&source.logical_path),
        logical_path: source.logical_path.clone(),
        owner: options.owner.clone(),
        content: source.definition.content.clone(),
        role: source.definition.effective_role(),
        source_id: source.source_id.clone(),
    })
}

/// Compiles the module form of an instructions source.
pub fn compile_module_instructions(
    source: &ModuleSourceRef,
    options: &SourceDefinitionCompileOptions<'_>,
) -> CompileResult<CompiledInstructionsEntry> {
    let load_options =
        require_module_backed_definition_load_options(options, &source.logical_path)?;
    let loaded = load_module_backed_definition(LoadModuleBackedDefinitionInput {
        binding: load_options.binding,
        display_path: None,
        kind: "instructions",
        load_namespace: load_options.load_namespace,
        source,
    })?;
    match loaded {
        Some(Export::DynamicInstructions(definition)) => {
            if let Some(unsupported) = definition
                .events
                .keys()
                .find(|event| !ALLOWED_DYNAMIC_INSTRUCTION_EVENTS.contains(event))
            {
                return Err(compile_err!(
                    "Expected the instructions export \"{}\" from \"{}\" to use only \"session.started\" or \"turn.started\" events. Unsupported event: \"{}\".",
                    source.export_name.as_deref().unwrap_or("default"),
                    source.logical_path,
                    unsupported.as_str()
                ));
            }
            let slug = strip_logical_path_extension(&source.logical_path);
            Ok(CompiledInstructionsEntry::Dynamic(
                CompiledDynamicInstructionsDefinition {
                    event_names: event_names(&definition),
                    export_name: source.export_name.clone(),
                    logical_path: source.logical_path.clone(),
                    slug: slug
                        .strip_prefix("instructions/")
                        .unwrap_or(&slug)
                        .to_string(),
                    source_id: source.source_id.clone(),
                    source_kind: Default::default(),
                },
            ))
        }
        Some(Export::Instructions(definition)) => Ok(CompiledInstructionsEntry::Instructions(
            CompiledInstructionsDefinition::Module {
                name: strip_logical_path_extension(&source.logical_path),
                logical_path: source.logical_path.clone(),
                content: definition.content.clone(),
                role: definition.effective_role(),
                source_id: source.source_id.clone(),
            },
        )),
        _ => Err(compile_err!("{}", shape_message("instructions", source))),
    }
}
