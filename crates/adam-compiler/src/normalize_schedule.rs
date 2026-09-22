//! Compiles one authored schedule (`compiler/normalize-schedule.ts`).

use adam_definitions::Export;
use adam_definitions::schedule::{MarkdownScheduleDefinition, ScheduleBody};
use adam_definitions::source_ref::{MarkdownSourceRef, ModuleSourceRef};
use adam_discover::filesystem::strip_logical_path_extension;

use crate::error::CompileResult;
use crate::manifest::{CompiledScheduleDefinition, CompiledScheduleSourceKind};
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

pub fn compile_module_schedule(
    source: &ModuleSourceRef,
    options: &SourceDefinitionCompileOptions<'_>,
) -> CompileResult<CompiledScheduleDefinition> {
    let load_options =
        require_module_backed_definition_load_options(options, &source.logical_path)?;
    let loaded = load_module_backed_definition(LoadModuleBackedDefinitionInput {
        binding: load_options.binding,
        display_path: None,
        kind: "schedule",
        load_namespace: load_options.load_namespace,
        source,
    })?;
    let Some(Export::Schedule(definition)) = loaded else {
        return Err(compile_err!("{}", shape_message("schedule", source)));
    };
    let markdown = match &definition.body {
        ScheduleBody::Markdown(markdown) => Some(markdown.trim().to_string()),
        ScheduleBody::Run(_) => None,
    };
    Ok(CompiledScheduleDefinition {
        cron: definition.cron.clone(),
        has_run: definition.has_run(),
        logical_path: source.logical_path.clone(),
        name: derive_schedule_name(&source.logical_path),
        source_id: source.source_id.clone(),
        source_kind: CompiledScheduleSourceKind::Module,
        markdown,
        owner: None,
    })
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
            source_kind: MarkdownSourceKind::default(),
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
