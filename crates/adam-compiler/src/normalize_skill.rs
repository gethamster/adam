//! Compiles one authored skill source (`compiler/normalize-skill.ts`).

use adam_definitions::Export;
use adam_definitions::skill::SkillDefinition;
use adam_definitions::source_ref::{MarkdownSourceRef, ModuleSourceRef};
use adam_discover::filesystem::strip_logical_path_extension;
use adam_discover::manifest::SkillPackageSourceEntry;

use crate::error::CompileResult;
use crate::manifest::{
    CompiledDynamicSkillDefinition, CompiledSkillDefinition, CompiledSkillSourceKind,
};
use crate::normalize_helpers::{
    LoadModuleBackedDefinitionInput, SourceDefinitionCompileOptions, event_names,
    load_module_backed_definition, require_module_backed_definition_load_options, shape_message,
};

pub enum CompiledSkillEntry {
    Skill(CompiledSkillDefinition),
    Dynamic(CompiledDynamicSkillDefinition),
}

pub fn compile_skill_package(
    source: &SkillPackageSourceEntry,
    options: &SourceDefinitionCompileOptions<'_>,
) -> CompiledSkillEntry {
    CompiledSkillEntry::Skill(CompiledSkillDefinition {
        assets_path: source.assets_path.clone(),
        description: source.description.clone(),
        files: None,
        license: source.license.clone(),
        logical_path: source.logical_path.clone(),
        owner: Some(options.owner.clone()),
        markdown: source.markdown.clone(),
        metadata: source.metadata.clone(),
        name: source.name.clone(),
        references_path: source.references_path.clone(),
        root_path: Some(source.root_path.clone()),
        scripts_path: source.scripts_path.clone(),
        skill_id: Some(source.skill_id.clone()),
        skill_file_path: Some(source.skill_file_path.clone()),
        source_id: source.source_id.clone(),
        source_kind: CompiledSkillSourceKind::SkillPackage,
        export_name: None,
    })
}

pub fn compile_markdown_skill(
    source: &MarkdownSourceRef<SkillDefinition>,
    options: &SourceDefinitionCompileOptions<'_>,
) -> CompiledSkillEntry {
    CompiledSkillEntry::Skill(CompiledSkillDefinition {
        assets_path: None,
        description: source.definition.description.clone(),
        files: source.definition.files.clone(),
        license: source.definition.license.clone(),
        logical_path: source.logical_path.clone(),
        owner: Some(options.owner.clone()),
        markdown: source.definition.markdown.clone(),
        metadata: source.definition.metadata.clone(),
        name: skill_name(&source.logical_path),
        references_path: None,
        root_path: None,
        scripts_path: None,
        skill_id: None,
        skill_file_path: None,
        source_id: source.source_id.clone(),
        source_kind: CompiledSkillSourceKind::Markdown,
        export_name: None,
    })
}

pub fn compile_module_skill(
    source: &ModuleSourceRef,
    options: &SourceDefinitionCompileOptions<'_>,
) -> CompileResult<CompiledSkillEntry> {
    let load_options =
        require_module_backed_definition_load_options(options, &source.logical_path)?;
    let loaded = load_module_backed_definition(LoadModuleBackedDefinitionInput {
        binding: load_options.binding,
        display_path: None,
        kind: "skill",
        load_namespace: load_options.load_namespace,
        source,
    })?;
    match loaded {
        Some(Export::DynamicSkills(definition)) => Ok(CompiledSkillEntry::Dynamic(
            CompiledDynamicSkillDefinition {
                event_names: event_names(&definition),
                export_name: source.export_name.clone(),
                logical_path: source.logical_path.clone(),
                slug: skill_name(&source.logical_path),
                source_id: source.source_id.clone(),
                source_kind: Default::default(),
                extension_namespace: None,
            },
        )),
        Some(Export::Skill(definition)) => Ok(CompiledSkillEntry::Skill(CompiledSkillDefinition {
            assets_path: None,
            description: definition.description.clone(),
            files: definition.files.clone(),
            license: definition.license.clone(),
            logical_path: source.logical_path.clone(),
            owner: None,
            markdown: definition.markdown.clone(),
            metadata: definition.metadata.clone(),
            name: skill_name(&source.logical_path),
            references_path: None,
            root_path: None,
            scripts_path: None,
            skill_id: None,
            skill_file_path: None,
            source_id: source.source_id.clone(),
            source_kind: CompiledSkillSourceKind::Module,
            export_name: None,
        })),
        _ => Err(compile_err!("{}", shape_message("skill", source))),
    }
}

fn skill_name(logical_path: &str) -> String {
    let stripped = strip_logical_path_extension(logical_path);
    stripped
        .strip_prefix("skills/")
        .unwrap_or(&stripped)
        .to_string()
}
