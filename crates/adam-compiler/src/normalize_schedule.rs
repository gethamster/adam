//! Compiles one authored schedule (`compiler/normalize-schedule.ts`).

use adam_definitions::Export;
use adam_definitions::schedule::{MarkdownScheduleDefinition, ScheduleBody};
use adam_definitions::source_ref::{MarkdownSourceRef, ModuleSourceRef};
use adam_discover::filesystem::strip_logical_path_extension;

use crate::error::CompileResult;
use crate::manifest::{
    CompiledScheduleCollectionDefinition, CompiledScheduleDefinition, CompiledScheduleSourceKind,
};
use crate::normalize_helpers::{
    LoadModuleBackedDefinitionInput, SourceDefinitionCompileOptions, load_module_backed_definition,
    require_module_backed_definition_load_options, shape_message,
};

pub fn compile_markdown_schedule(
    source: &MarkdownSourceRef<MarkdownScheduleDefinition>,
    options: &SourceDefinitionCompileOptions<'_>,
) -> CompiledScheduleDefinition {
    CompiledScheduleDefinition {
        cron: source.definition.cron.clone(),
        has_run: false,
        logical_path: source.logical_path.clone(),
        name: derive_schedule_name(&source.logical_path),
        source_id: source.source_id.clone(),
        source_kind: CompiledScheduleSourceKind::Markdown,
        markdown: Some(source.definition.markdown.trim().to_string()),
        owner: Some(options.owner.clone()),
    }
}

/// Either one static cron entry or one source-bound dynamic collection.
pub enum CompiledScheduleEntry {
    Static(CompiledScheduleDefinition),
    Collections(Vec<CompiledScheduleCollectionDefinition>),
}

/// Preserves the static-only compilation API for existing callers.
pub fn compile_module_schedule(
    source: &ModuleSourceRef,
    options: &SourceDefinitionCompileOptions<'_>,
) -> CompileResult<CompiledScheduleDefinition> {
    match compile_schedule_entry(source, options)? {
        CompiledScheduleEntry::Static(schedule) => Ok(schedule),
        CompiledScheduleEntry::Collections(_) => {
            Err(compile_err!("{}", shape_message("static schedule", source)))
        }
    }
}

/// Compiles either supported export from the discovered schedules slot.
pub fn compile_schedule_entry(
    source: &ModuleSourceRef,
    options: &SourceDefinitionCompileOptions<'_>,
) -> CompileResult<CompiledScheduleEntry> {
    let load_options =
        require_module_backed_definition_load_options(options, &source.logical_path)?;
    let loaded = load_module_backed_definition(LoadModuleBackedDefinitionInput {
        binding: load_options.binding,
        display_path: None,
        kind: "schedule",
        load_namespace: load_options.load_namespace,
        source,
    })?;
    let definition = match loaded {
        Some(Export::DynamicSchedules(definition)) => {
            definition
                .validate()
                .map_err(|error| compile_err!("{}: {error}", source.logical_path))?;
            let root = definition
                .id
                .clone()
                .unwrap_or_else(|| derive_schedule_name(&source.logical_path));
            let compile = |name: String, description: Option<String>, named_scope| {
                CompiledScheduleCollectionDefinition {
                    name,
                    description,
                    named_scope,
                    input_schema: definition.input_schema.clone(),
                    provider_kind: definition.provider.kind().to_string(),
                    source_id: source.source_id.clone(),
                    logical_path: source.logical_path.clone(),
                    export_name: source.export_name.clone(),
                    tool: definition.tool,
                }
            };
            let collections = match &definition.scopes {
                None => vec![compile(root, definition.description.clone(), None)],
                Some(scopes) => scopes
                    .iter()
                    .map(|(name, scope)| {
                        compile(
                            scope.id.clone().unwrap_or_else(|| format!("{root}/{name}")),
                            scope
                                .description
                                .clone()
                                .or_else(|| definition.description.clone()),
                            Some(crate::manifest::CompiledScheduleNamedScope {
                                definition: root.clone(),
                                name: name.clone(),
                            }),
                        )
                    })
                    .collect(),
            };
            return Ok(CompiledScheduleEntry::Collections(collections));
        }
        Some(Export::Schedule(definition)) => definition,
        _ => {
            return Err(compile_err!(
                "{}",
                shape_message("schedule or dynamic schedules", source)
            ));
        }
    };
    let markdown = match &definition.body {
        ScheduleBody::Markdown(markdown) => Some(markdown.trim().to_string()),
        ScheduleBody::Run(_) => None,
    };
    Ok(CompiledScheduleEntry::Static(CompiledScheduleDefinition {
        cron: definition.cron.clone(),
        has_run: definition.has_run(),
        logical_path: source.logical_path.clone(),
        name: derive_schedule_name(&source.logical_path),
        source_id: source.source_id.clone(),
        source_kind: CompiledScheduleSourceKind::Module,
        markdown,
        owner: None,
    }))
}

fn derive_schedule_name(logical_path: &str) -> String {
    let stripped = strip_logical_path_extension(logical_path);
    stripped
        .strip_prefix("schedules/")
        .unwrap_or(&stripped)
        .to_string()
}

#[cfg(test)]
mod tests {
    use adam_definitions::source_ref::MarkdownSourceKind;

    use super::*;
    use crate::source_graph::AgentSourceOwner;

    #[test]
    fn markdown_schedule_compiles_unbound_with_its_owner() {
        let owner = AgentSourceOwner::Application;
        let source = MarkdownSourceRef {
            definition: MarkdownScheduleDefinition {
                cron: "0 9 * * 1".to_string(),
                markdown: "\nSend the weekly digest.\n".to_string(),
            },
            source_kind: MarkdownSourceKind,
            logical_path: "schedules/reports/weekly.md".to_string(),
            source_id: "schedules/reports/weekly.md".to_string(),
        };
        let compiled = compile_markdown_schedule(
            &source,
            &SourceDefinitionCompileOptions {
                binding: None,
                load_namespace: None,
                owner: &owner,
            },
        );
        assert_eq!(compiled.source_kind, CompiledScheduleSourceKind::Markdown);
        assert!(!compiled.is_module());
        assert!(!compiled.has_run);
        assert_eq!(compiled.name, "reports/weekly");
        assert_eq!(compiled.cron, "0 9 * * 1");
        assert_eq!(
            compiled.markdown.as_deref(),
            Some("Send the weekly digest.")
        );
        assert_eq!(compiled.owner, Some(owner));
    }
}
