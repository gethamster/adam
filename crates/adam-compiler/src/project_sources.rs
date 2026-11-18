//! Projects a discovery manifest (and its mounted extensions) into composition candidates
//! (`compiler/project-sources.ts`).

use adam_definitions::instructions::InstructionsDefinition;
use adam_definitions::schedule::MarkdownScheduleDefinition;
use adam_definitions::source_ref::{MarkdownSourceRef, ModuleSourceRef};
use adam_discover::filesystem::strip_logical_path_extension;
use adam_discover::manifest::{
    AgentSourceManifest, InstructionsSourceRef, LocalSubagentSourceRef, MarkdownOrModuleSourceRef,
    ScheduleSourceRef, SkillPackageSourceEntry, SkillSourceRef,
};
use adam_discover::path;

use crate::error::CompileResult;
use crate::source_graph::{
    AgentModuleCandidate, AgentSourceBacking, AgentSourceCandidate, AgentSourceForm,
    AgentSourceLayer, AgentSourceOwner, ExtensionScope, canonical_source_slot,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ProjectedModuleKind {
    Channel,
    Config,
    Connection,
    Extension,
    Hook,
    Instrumentation,
    Instructions,
    Memory,
    Sandbox,
    Schedule,
    Skill,
    Tool,
}

/// A selected module-backed source with its projected source ref.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectedModuleSource {
    pub candidate: AgentModuleCandidate,
    pub kind: ProjectedModuleKind,
    pub source: ModuleSourceRef,
    /// Set for `connections/*` modules.
    pub connection_name: Option<String>,
}

/// A markdown or skill-package resource with its projected (namespaced) source ref.
#[derive(Clone, Debug, PartialEq)]
pub enum ProjectedResourceRef {
    Instructions(MarkdownSourceRef<InstructionsDefinition>),
    Schedule(MarkdownSourceRef<MarkdownScheduleDefinition>),
    SkillMarkdown(MarkdownSourceRef<adam_definitions::skill::SkillDefinition>),
    SkillPackage(SkillPackageSourceEntry),
}

impl ProjectedResourceRef {
    pub fn logical_path(&self) -> &str {
        match self {
            Self::Instructions(r) => &r.logical_path,
            Self::Schedule(r) => &r.logical_path,
            Self::SkillMarkdown(r) => &r.logical_path,
            Self::SkillPackage(r) => &r.logical_path,
        }
    }
    pub fn source_id(&self) -> &str {
        match self {
            Self::Instructions(r) => &r.source_id,
            Self::Schedule(r) => &r.source_id,
            Self::SkillMarkdown(r) => &r.source_id,
            Self::SkillPackage(r) => &r.source_id,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ProjectedResourceSource {
    pub candidate: AgentSourceCandidate,
    pub source: ProjectedResourceRef,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ProjectedSource {
    Module(ProjectedModuleSource),
    Resource(ProjectedResourceSource),
}

impl ProjectedSource {
    pub fn candidate(&self) -> &AgentSourceCandidate {
        match self {
            ProjectedSource::Module(m) => &m.candidate,
            ProjectedSource::Resource(r) => &r.candidate,
        }
    }
    pub fn candidate_mut(&mut self) -> &mut AgentSourceCandidate {
        match self {
            ProjectedSource::Module(m) => &mut m.candidate,
            ProjectedSource::Resource(r) => &mut r.candidate,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ProjectedSubagentSource {
    pub candidate: AgentSourceCandidate,
    pub extension_scope: Option<ExtensionScope>,
    pub owner: AgentSourceOwner,
    /// The discovery ref with its projected logical path, source id and subagent id.
    pub source: LocalSubagentSourceRef,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ProjectedAgentSources {
    pub candidates: Vec<AgentSourceCandidate>,
    pub resources: Vec<ProjectedResourceSource>,
    pub subagents: Vec<ProjectedSubagentSource>,
}

pub struct ProjectAgentSourcesInput<'a> {
    pub external_dependencies: &'a [String],
    pub extension_scope: Option<ExtensionScope>,
    pub layer: AgentSourceLayer,
    pub manifest: &'a AgentSourceManifest,
    pub node_id: &'a str,
    pub owner: AgentSourceOwner,
}

pub fn project_agent_sources(
    input: ProjectAgentSourcesInput<'_>,
) -> CompileResult<ProjectedAgentSources> {
    let mut projected = ProjectedAgentSources::default();
    project_manifest(ProjectManifestInput {
        external_dependencies: input.external_dependencies.to_vec(),
        projection: Projection::application(input.extension_scope.clone()),
        layer: input.layer,
        manifest: input.manifest,
        node_id: input.node_id,
        owner: input.owner.clone(),
        source_id_prefix: "",
        out: &mut projected,
    })?;

    project_mounts(
        input.manifest,
        None,
        input.external_dependencies,
        input.node_id,
        &mut projected,
    )?;
    Ok(projected)
}

/// Projects every mount using its full logical ancestry, independently of package identity.
fn project_mounts(
    manifest: &AgentSourceManifest,
    parent_namespace: Option<&str>,
    dependencies: &[String],
    node_id: &str,
    out: &mut ProjectedAgentSources,
) -> CompileResult<()> {
    let mut mounts: Vec<_> = manifest.resolved_extensions.iter().collect();
    mounts.sort_by(|left, right| {
        adam_discover::collate::locale_compare(&left.namespace, &right.namespace)
    });
    for mount in mounts {
        let namespace = match parent_namespace {
            Some(parent) => format!("{parent}__{}", mount.namespace),
            None => mount.namespace.clone(),
        };
        let projection = Projection::extension(&namespace, &mount.source_root);
        let dependencies = merge_dependencies(&[dependencies, &mount.external_dependencies]);
        project_manifest(ProjectManifestInput {
            external_dependencies: dependencies.clone(),
            projection: projection.clone(),
            layer: AgentSourceLayer::ExtensionPackage,
            manifest: &mount.manifest,
            node_id,
            owner: AgentSourceOwner::extension(&namespace, &mount.package_name),
            source_id_prefix: &format!("ext:{namespace}:"),
            out,
        })?;
        project_mounts(
            &mount.manifest,
            Some(&namespace),
            &dependencies,
            node_id,
            out,
        )?;
        if let Some(overrides) = &mount.overrides {
            project_manifest(ProjectManifestInput {
                external_dependencies: dependencies.clone(),
                projection,
                layer: AgentSourceLayer::ExtensionOverride,
                manifest: overrides,
                node_id,
                owner: AgentSourceOwner::Application,
                source_id_prefix: &format!("ext-override:{namespace}:"),
                out,
            })?;
            project_mounts(overrides, Some(&namespace), &dependencies, node_id, out)?;
        }
    }
    Ok(())
}

/// Pairs selected candidates with their projected sources.
pub fn project_selected_sources<'a>(
    candidates: impl IntoIterator<Item = &'a AgentSourceCandidate>,
    resources: &[ProjectedResourceSource],
) -> CompileResult<Vec<ProjectedSource>> {
    let mut projected = Vec::new();
    for candidate in candidates {
        if candidate.is_module() {
            projected.push(ProjectedSource::Module(project_module_candidate(
                candidate,
            )?));
        } else if let Some(resource) = resources
            .iter()
            .find(|entry| entry.candidate.source_id == candidate.source_id)
        {
            projected.push(ProjectedSource::Resource(resource.clone()));
        }
    }
    Ok(projected)
}

pub struct FilesystemCandidateInput<'a> {
    pub external_dependencies: &'a [String],
    pub extension_scope: Option<&'a ExtensionScope>,
    pub layer: AgentSourceLayer,
    pub logical_path: &'a str,
    pub node_id: &'a str,
    pub owner: &'a AgentSourceOwner,
    pub source: &'a ModuleSourceRef,
    pub source_id: Option<&'a str>,
    pub source_root: &'a str,
}

pub fn create_filesystem_module_candidate(
    input: FilesystemCandidateInput<'_>,
) -> AgentModuleCandidate {
    AgentSourceCandidate {
        backing: AgentSourceBacking::Filesystem {
            external_dependencies: input.external_dependencies.to_vec(),
            extension_scope: input.extension_scope.cloned(),
            source_path: path::join2(input.source_root, &input.source.logical_path),
        },
        export_name: input.source.export_name.clone(),
        form: AgentSourceForm::Direct,
        layer: input.layer,
        logical_path: input.logical_path.to_string(),
        node_id: input.node_id.to_string(),
        owner: input.owner.clone(),
        source_id: input
            .source_id
            .map(str::to_string)
            .unwrap_or_else(|| input.source.source_id.clone()),
    }
}

#[derive(Clone)]
struct Projection {
    extension_scope: Option<ExtensionScope>,
    namespace: Option<String>,
}

impl Projection {
    fn application(extension_scope: Option<ExtensionScope>) -> Self {
        Self {
            extension_scope,
            namespace: None,
        }
    }
    fn extension(namespace: &str, source_root: &str) -> Self {
        Self {
            extension_scope: Some(ExtensionScope {
                namespace: namespace.to_string(),
                source_root: source_root.to_string(),
            }),
            namespace: Some(namespace.to_string()),
        }
    }
    fn logical_path(&self, logical_path: &str) -> CompileResult<String> {
        match &self.namespace {
            None => Ok(logical_path.to_string()),
            Some(namespace) => qualify_extension_contribution_logical_path(logical_path, namespace),
        }
    }
    fn name(&self, name: &str) -> String {
        match &self.namespace {
            None => name.to_string(),
            Some(namespace) => format!("{namespace}__{name}"),
        }
    }
}

struct ProjectManifestInput<'a> {
    external_dependencies: Vec<String>,
    projection: Projection,
    layer: AgentSourceLayer,
    manifest: &'a AgentSourceManifest,
    node_id: &'a str,
    owner: AgentSourceOwner,
    source_id_prefix: &'a str,
    out: &'a mut ProjectedAgentSources,
}

fn project_manifest(input: ProjectManifestInput<'_>) -> CompileResult<()> {
    let ProjectManifestInput {
        external_dependencies,
        projection,
        layer,
        manifest,
        node_id,
        owner,
        source_id_prefix,
        out,
    } = input;
    let source_id = |id: &str| format!("{source_id_prefix}{id}");

    let push_module = |out: &mut ProjectedAgentSources,
                       source: &ModuleSourceRef,
                       logical_path_override: Option<&str>|
     -> CompileResult<()> {
        let logical_path =
            projection.logical_path(logical_path_override.unwrap_or(&source.logical_path))?;
        let sid = source_id(&source.source_id);
        out.candidates.push(create_filesystem_module_candidate(
            FilesystemCandidateInput {
                external_dependencies: &external_dependencies,
                extension_scope: projection.extension_scope.as_ref(),
                layer,
                logical_path: &logical_path,
                node_id,
                owner: &owner,
                source,
                source_id: Some(&sid),
                source_root: &manifest.agent_root,
            },
        ));
        Ok(())
    };

    if let Some(config_module) = &manifest.config_module {
        let override_path = if canonical_source_slot(&config_module.logical_path)? == "agent" {
            None
        } else {
            Some("agent.ts")
        };
        push_module(out, config_module, override_path)?;
    }
    for source in &manifest.extensions {
        let relative = source
            .logical_path
            .strip_prefix("extensions/")
            .unwrap_or(&source.logical_path);
        let namespace = match relative.split_once('/') {
            Some((namespace, _)) => namespace.to_string(),
            None => strip_logical_path_extension(relative),
        };
        // Discovery already diagnosed an unresolved mount. Selecting its declaration would
        // mask that diagnosis with an unused-binding failure before diagnostics are emitted.
        if !manifest
            .resolved_extensions
            .iter()
            .any(|mount| mount.namespace == namespace)
        {
            continue;
        }
        push_module(out, source, None)?;
    }
    for source in &manifest.channels {
        push_module(out, source, None)?;
    }
    for source in &manifest.connections {
        push_module(out, &source.module, None)?;
    }
    for source in &manifest.hooks {
        push_module(out, source, None)?;
    }
    for source in &manifest.instrumentation {
        push_module(out, source, None)?;
    }
    for source in &manifest.memories {
        push_module(out, &source.module, None)?;
    }
    if let Some(sandbox) = &manifest.sandbox {
        push_module(out, sandbox, None)?;
    }
    for source in &manifest.tools {
        push_module(out, source, None)?;
    }

    let push_resource = |out: &mut ProjectedAgentSources,
                         resource: ProjectedResourceRef,
                         original_logical_path: &str,
                         original_source_id: &str,
                         skill_file_path: Option<&str>|
     -> CompileResult<()> {
        let candidate = AgentSourceCandidate {
            backing: AgentSourceBacking::Resource {
                source_path: match skill_file_path {
                    Some(path) => path.to_string(),
                    None => path::join2(&manifest.agent_root, original_logical_path),
                },
            },
            export_name: None,
            form: AgentSourceForm::Direct,
            layer,
            logical_path: resource.logical_path().to_string(),
            node_id: node_id.to_string(),
            owner: owner.clone(),
            source_id: source_id(original_source_id),
        };
        out.candidates.push(candidate.clone());
        out.resources.push(ProjectedResourceSource {
            candidate,
            source: resource,
        });
        Ok(())
    };

    for source in &manifest.instructions {
        match source {
            InstructionsSourceRef::Module(module) => push_module(out, module, None)?,
            InstructionsSourceRef::Markdown(markdown) => {
                let mut projected_ref = markdown.clone();
                projected_ref.logical_path = projection.logical_path(&markdown.logical_path)?;
                projected_ref.source_id = source_id(&markdown.source_id);
                push_resource(
                    out,
                    ProjectedResourceRef::Instructions(projected_ref),
                    &markdown.logical_path,
                    &markdown.source_id,
                    None,
                )?;
            }
        }
    }
    for source in &manifest.schedules {
        match source {
            ScheduleSourceRef::Module(module) => push_module(out, module, None)?,
            MarkdownOrModuleSourceRef::Markdown(markdown) => {
                let mut projected_ref = markdown.clone();
                projected_ref.logical_path = projection.logical_path(&markdown.logical_path)?;
                projected_ref.source_id = source_id(&markdown.source_id);
                push_resource(
                    out,
                    ProjectedResourceRef::Schedule(projected_ref),
                    &markdown.logical_path,
                    &markdown.source_id,
                    None,
                )?;
            }
        }
    }
    for source in &manifest.skills {
        match source {
            SkillSourceRef::Module(module) => push_module(out, module, None)?,
            SkillSourceRef::Markdown(markdown) => {
                let mut projected_ref = markdown.clone();
                projected_ref.logical_path = projection.logical_path(&markdown.logical_path)?;
                projected_ref.source_id = source_id(&markdown.source_id);
                push_resource(
                    out,
                    ProjectedResourceRef::SkillMarkdown(projected_ref),
                    &markdown.logical_path,
                    &markdown.source_id,
                    None,
                )?;
            }
            SkillSourceRef::Package(package) => {
                let mut projected_ref = package.clone();
                projected_ref.name = projection.name(&package.name);
                projected_ref.logical_path = projection.logical_path(&package.logical_path)?;
                projected_ref.source_id = source_id(&package.source_id);
                push_resource(
                    out,
                    ProjectedResourceRef::SkillPackage(projected_ref),
                    &package.logical_path,
                    &package.source_id,
                    Some(&package.skill_file_path),
                )?;
            }
        }
    }
    for source in &manifest.subagents {
        let name = projection.name(&source.subagent_id);
        let logical_path = projection.logical_path(&source.logical_path)?;
        if name == "agent" {
            return Err(compile_err!(
                "Subagent \"{logical_path}\" uses the reserved name \"agent\". Rename its path; eve reserves \"agent\" for the built-in root-copy target."
            ));
        }
        let mut projected_source = source.clone();
        projected_source.logical_path = logical_path.clone();
        projected_source.source_id = source_id(&source.source_id);
        projected_source.subagent_id = name;
        let candidate = AgentSourceCandidate {
            backing: AgentSourceBacking::Resource {
                source_path: source.entry_path.clone(),
            },
            export_name: None,
            form: AgentSourceForm::Direct,
            layer,
            logical_path,
            node_id: node_id.to_string(),
            owner: owner.clone(),
            source_id: projected_source.source_id.clone(),
        };
        out.candidates.push(candidate.clone());
        out.subagents.push(ProjectedSubagentSource {
            candidate,
            extension_scope: projection.extension_scope.clone(),
            owner: owner.clone(),
            source: projected_source,
        });
    }
    Ok(())
}

fn project_module_candidate(
    candidate: &AgentModuleCandidate,
) -> CompileResult<ProjectedModuleSource> {
    let source = ModuleSourceRef {
        source_kind: Default::default(),
        logical_path: candidate.logical_path.clone(),
        source_id: candidate.source_id.clone(),
        export_name: candidate.export_name.clone(),
    };
    let slot = canonical_source_slot(&candidate.logical_path)?;
    if slot.starts_with("connections/") {
        return Ok(ProjectedModuleSource {
            candidate: candidate.clone(),
            kind: ProjectedModuleKind::Connection,
            connection_name: Some(derive_connection_name(&candidate.logical_path)),
            source,
        });
    }
    let root = slot.split('/').next().unwrap_or("");
    let kind = match root {
        "agent" => ProjectedModuleKind::Config,
        "channels" => ProjectedModuleKind::Channel,
        "extensions" => ProjectedModuleKind::Extension,
        "hooks" => ProjectedModuleKind::Hook,
        "instrumentation" => ProjectedModuleKind::Instrumentation,
        "instructions" => ProjectedModuleKind::Instructions,
        "memory" => ProjectedModuleKind::Memory,
        "sandbox" => ProjectedModuleKind::Sandbox,
        "schedules" => ProjectedModuleKind::Schedule,
        "skills" => ProjectedModuleKind::Skill,
        "tools" => ProjectedModuleKind::Tool,
        _ => {
            return Err(compile_err!(
                "Agent module source slot \"{}\" is not compiled yet.",
                candidate.logical_path
            ));
        }
    };
    Ok(ProjectedModuleSource {
        candidate: candidate.clone(),
        kind,
        source,
        connection_name: None,
    })
}

const EXTENSION_CONTRIBUTION_ROOTS: &[&str] = &[
    "channels",
    "connections",
    "extensions",
    "hooks",
    "instructions",
    "schedules",
    "skills",
    "subagents",
    "tools",
];

/// Namespaces one extension contribution's logical path (`tools/search.ts` → `tools/crm__search.ts`).
pub fn qualify_extension_contribution_logical_path(
    logical_path: &str,
    namespace: &str,
) -> CompileResult<String> {
    let mut parts: Vec<String> = logical_path.split('/').map(str::to_string).collect();
    if parts.len() == 1 {
        let slot = strip_logical_path_extension(logical_path);
        if slot == "instructions" || slot == "system" {
            let extension = &logical_path[logical_path.rfind('.').unwrap_or(logical_path.len())..];
            return Ok(format!("instructions/{namespace}{extension}"));
        }
        return Err(compile_err!(
            "Extension source slot \"{logical_path}\" cannot be namespace-scoped."
        ));
    }
    if !EXTENSION_CONTRIBUTION_ROOTS.contains(&parts[0].as_str()) {
        return Err(compile_err!(
            "Extension source slot \"{logical_path}\" cannot be namespace-scoped."
        ));
    }
    parts[1] = format!("{namespace}__{}", parts[1]);
    Ok(parts.join("/"))
}

fn derive_connection_name(logical_path: &str) -> String {
    let stripped = strip_logical_path_extension(logical_path);
    let stripped = stripped.strip_prefix("connections/").unwrap_or(&stripped);
    stripped
        .strip_suffix("/connection")
        .unwrap_or(stripped)
        .to_string()
}

fn merge_dependencies(lists: &[&[String]]) -> Vec<String> {
    let mut merged: Vec<String> = Vec::new();
    for list in lists {
        for item in *list {
            if !merged.contains(item) {
                merged.push(item.clone());
            }
        }
    }
    merged
}
