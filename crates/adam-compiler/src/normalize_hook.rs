//! Compiles one selected hook (`compiler/normalize-hook.ts`).

use adam_definitions::Export;
use adam_definitions::source_ref::ModuleSourceRef;
use adam_discover::filesystem::strip_logical_path_extension;

use crate::error::CompileResult;
use crate::manifest::CompiledHookDefinition;
use crate::normalize_helpers::{
    LoadModuleBackedDefinitionInput, ModuleBackedDefinitionLoadOptions,
    load_module_backed_definition,
};

pub fn compile_hook_entry(
    source: &ModuleSourceRef,
    options: &ModuleBackedDefinitionLoadOptions<'_>,
) -> CompileResult<CompiledHookDefinition> {
    let loaded = load_module_backed_definition(LoadModuleBackedDefinitionInput {
        binding: options.binding,
        display_path: None,
        kind: "hook",
        load_namespace: options.load_namespace,
        source,
    })?;
    let Some(Export::Hook(hook)) = loaded else {
        return Err(compile_err!(
            "Expected the hook export \"{}\" from \"{}\" to return an object.",
            source.export_name.as_deref().unwrap_or("default"),
            source.logical_path
        ));
    };
    let slug = strip_logical_path_extension(&source.logical_path);
    Ok(CompiledHookDefinition {
        event_names: hook.event_names().into_iter().map(str::to_string).collect(),
        export_name: source.export_name.clone(),
        logical_path: source.logical_path.clone(),
        slug: slug.strip_prefix("hooks/").unwrap_or(&slug).to_string(),
        source_id: source.source_id.clone(),
        source_kind: Default::default(),
    })
}
