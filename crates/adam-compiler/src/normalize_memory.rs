//! Compiles one memory module (`compiler/normalize-memory.ts`).

use adam_definitions::Export;
use adam_definitions::source_ref::ModuleSourceRef;
use adam_discover::filesystem::strip_logical_path_extension;

use crate::error::CompileResult;
use crate::manifest::CompiledMemoryDefinition;
use crate::normalize_helpers::{
    LoadModuleBackedDefinitionInput, ModuleBackedDefinitionLoadOptions,
    load_module_backed_definition,
};

pub fn compile_memory_definition(
    source: &ModuleSourceRef,
    options: &ModuleBackedDefinitionLoadOptions<'_>,
) -> CompileResult<CompiledMemoryDefinition> {
    let loaded = load_module_backed_definition(LoadModuleBackedDefinitionInput {
        binding: options.binding,
        display_path: None,
        kind: "memory",
        load_namespace: options.load_namespace,
        source,
    })?;
    let message = format!(
        "Expected the memory export \"{}\" from \"{}\" to be created with defineMemory().",
        source.export_name.as_deref().unwrap_or("default"),
        source.logical_path
    );
    let Some(Export::Memory(definition)) = loaded else {
        return Err(compile_err!("{message}"));
    };
    if let Some(description) = &definition.description
        && description.trim().is_empty()
    {
        return Err(compile_err!(
            "{message} \"description\" must be a non-empty string when provided."
        ));
    }
    Ok(CompiledMemoryDefinition {
        description: definition.description.clone(),
        export_name: source.export_name.clone(),
        logical_path: source.logical_path.clone(),
        slot: derive_memory_slot(&source.logical_path),
        source_id: source.source_id.clone(),
        source_kind: Default::default(),
        visibility: definition.visibility.unwrap_or_default(),
    })
}

pub fn derive_memory_slot(logical_path: &str) -> String {
    let extensionless = strip_logical_path_extension(logical_path);
    if extensionless == "memory" {
        "memory".to_string()
    } else {
        extensionless["memory/".len()..].to_string()
    }
}
