//! Materializes per-node workspace resource trees under `.adam/compile/workspace-resources/`
//! (`compiler/workspace-resources.ts`, `shared/skill-package.ts`).

use std::fs;
use std::path::{Path, PathBuf};

use adam_definitions::skill::SkillFileContent;
use adam_discover::collate::locale_compare;
use adam_discover::filesystem::normalize_logical_path;
use adam_discover::path;
use sha2::{Digest, Sha256};

use crate::error::{CompileError, CompileResult};
use crate::manifest::{
    CompiledAgentManifest, CompiledAgentResources, CompiledSkillDefinition,
    CompiledSkillSourceKind, CompiledWorkspaceResourceRoot, ROOT_COMPILED_AGENT_NODE_ID,
    derive_resource_root_entries,
};

const RESOURCES_DIRECTORY: &str = "workspace-resources";
const RESOURCE_WORKSPACE_DIRECTORY: &str = "workspace";
const RESOURCE_SKILLS_DIRECTORY: &str = "skills";

fn io(error: std::io::Error, context: &str) -> CompileError {
    compile_err!("{context}: {error}")
}

/// Materializes the per-node workspace resource trees and returns a manifest whose node
/// descriptors point at the freshly-written directories. Idempotent: the resources directory is
/// removed before each invocation.
pub fn materialize_workspace_resources(
    compile_directory_path: &str,
    manifest: &CompiledAgentManifest,
) -> CompileResult<CompiledAgentManifest> {
    let resources_root = path::join2(compile_directory_path, RESOURCES_DIRECTORY);
    if Path::new(&resources_root).exists() {
        fs::remove_dir_all(&resources_root).map_err(|e| io(e, "removing workspace resources"))?;
    }
    let mut materialized = manifest.clone();
    materialize_node(
        &mut materialized.node.resources,
        ROOT_COMPILED_AGENT_NODE_ID,
        &resources_root,
    )?;
    for subagent in &mut materialized.subagents {
        let node_id = subagent.node_id.clone();
        materialize_node(subagent.resources_mut(), &node_id, &resources_root)?;
    }
    Ok(materialized)
}

fn create_resource_root(
    manifest: &CompiledAgentResources,
    node_id: &str,
    content_hash: Option<String>,
) -> CompiledWorkspaceResourceRoot {
    CompiledWorkspaceResourceRoot {
        content_hash,
        logical_path: normalize_logical_path(&path::join2(RESOURCES_DIRECTORY, node_id)),
        root_entries: derive_resource_root_entries(&manifest.sandbox_workspaces),
    }
}

fn materialize_node(
    manifest: &mut CompiledAgentResources,
    node_id: &str,
    resources_root: &str,
) -> CompileResult<()> {
    let node_root = path::join2(resources_root, node_id);
    fs::create_dir_all(&node_root).map_err(|e| io(e, "creating node resources"))?;
    let workspace_root = path::join2(&node_root, RESOURCE_WORKSPACE_DIRECTORY);
    for workspace in &manifest.sandbox_workspaces {
        copy_directory_contents(
            Path::new(&workspace.source_path),
            Path::new(&workspace_root),
        )?;
    }
    for skill in &manifest.skills {
        materialize_skill(&node_root, skill)?;
    }
    let content_hash = hash_workspace_resource_root(Path::new(&node_root))?;
    for skill in &mut manifest.skills {
        skill.files = None;
    }
    manifest.workspace_resource_root = create_resource_root(manifest, node_id, content_hash);
    Ok(())
}

fn materialize_skill(node_root: &str, skill: &CompiledSkillDefinition) -> CompileResult<()> {
    let skill_root = path::join(&[node_root, RESOURCE_SKILLS_DIRECTORY, &skill.name]);
    if skill.source_kind == CompiledSkillSourceKind::SkillPackage {
        let root_path = skill
            .root_path
            .as_deref()
            .ok_or_else(|| compile_err!("Skill package \"{}\" has no root path.", skill.name))?;
        fs::create_dir_all(&skill_root).map_err(|e| io(e, "creating skill directory"))?;
        return copy_directory_contents(Path::new(root_path), Path::new(&skill_root));
    }
    let package = normalize_skill_package(skill)?;
    write_skill_package_directory(node_root, &package)
}

/// One file of a materializable skill package.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NormalizedSkillPackageFile {
    pub content: Vec<u8>,
    pub relative_path: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MaterializableSkillPackage {
    pub description: String,
    pub files: Vec<NormalizedSkillPackageFile>,
    pub license: Option<String>,
    pub markdown: String,
    pub metadata: Option<indexmap::IndexMap<String, String>>,
    pub name: String,
}

/// Normalizes one named skill into the concrete files written to workspace resources or a sandbox.
pub fn normalize_skill_package(
    skill: &CompiledSkillDefinition,
) -> CompileResult<MaterializableSkillPackage> {
    assert_safe_skill_package_name(&skill.name)?;
    let mut files = vec![NormalizedSkillPackageFile {
        content: skill.markdown.as_bytes().to_vec(),
        relative_path: "SKILL.md".to_string(),
    }];
    for (relative_path, content) in skill.files.iter().flatten() {
        assert_safe_skill_package_file_path(relative_path)?;
        files.push(NormalizedSkillPackageFile {
            content: match content {
                SkillFileContent::Text(text) => text.as_bytes().to_vec(),
                SkillFileContent::Bytes(bytes) => bytes.clone(),
            },
            relative_path: relative_path.clone(),
        });
    }
    files.sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
    Ok(MaterializableSkillPackage {
        description: skill.description.clone(),
        files,
        license: skill.license.clone(),
        markdown: skill.markdown.clone(),
        metadata: skill.metadata.clone(),
        name: skill.name.clone(),
    })
}

/// Writes a normalized package under a compiled workspace resource node root.
pub fn write_skill_package_directory(
    root_path: &str,
    skill: &MaterializableSkillPackage,
) -> CompileResult<()> {
    for file in &skill.files {
        let file_path = path::join(&[root_path, "skills", &skill.name, &file.relative_path]);
        if let Some(parent) = Path::new(&file_path).parent() {
            fs::create_dir_all(parent).map_err(|e| io(e, "creating skill file directory"))?;
        }
        fs::write(&file_path, &file.content).map_err(|e| io(e, "writing skill file"))?;
    }
    Ok(())
}

/// Validates a runtime-contributed skill name before it becomes one path segment.
pub fn assert_safe_skill_package_name(name: &str) -> CompileResult<()> {
    let first_ok = name
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphanumeric());
    let rest_ok = name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '_' || c == '-');
    let drive =
        name.len() >= 2 && name.as_bytes()[0].is_ascii_alphabetic() && name.as_bytes()[1] == b':';
    if name.is_empty()
        || name.starts_with('.')
        || name.contains('/')
        || name.contains('\\')
        || name.contains("..")
        || !first_ok
        || !rest_ok
        || drive
    {
        return Err(compile_err!(
            "Expected skill name to be a non-empty shell-safe path segment starting with an alphanumeric character and containing only alphanumerics, \".\", \"_\", or \"-\"."
        ));
    }
    Ok(())
}

fn assert_safe_skill_package_file_path(relative_path: &str) -> CompileResult<()> {
    if relative_path == "SKILL.md" {
        return Err(compile_err!(
            "Skill package files must not include \"SKILL.md\"; eve generates it."
        ));
    }
    let drive = relative_path.len() >= 2
        && relative_path.as_bytes()[0].is_ascii_alphabetic()
        && relative_path.as_bytes()[1] == b':';
    if relative_path.is_empty()
        || relative_path.starts_with('/')
        || relative_path.contains('\\')
        || drive
        || relative_path
            .split('/')
            .any(|segment| segment.is_empty() || segment == "." || segment == "..")
    {
        return Err(compile_err!(
            "Expected skill package file paths to be relative POSIX paths."
        ));
    }
    Ok(())
}

fn copy_directory_contents(source_path: &Path, target_path: &Path) -> CompileResult<()> {
    fs::create_dir_all(target_path).map_err(|e| io(e, "creating target directory"))?;
    let entries = fs::read_dir(source_path).map_err(|e| io(e, "reading source directory"))?;
    for entry in entries {
        let entry = entry.map_err(|e| io(e, "reading source entry"))?;
        let file_type = entry.file_type().map_err(|e| io(e, "reading entry type"))?;
        let target = target_path.join(entry.file_name());
        if file_type.is_dir() {
            copy_directory_contents(&entry.path(), &target)?;
        } else if file_type.is_file() {
            fs::copy(entry.path(), &target).map_err(|e| io(e, "copying file"))?;
        }
    }
    Ok(())
}

fn hash_workspace_resource_root(root_path: &Path) -> CompileResult<Option<String>> {
    let mut files = list_workspace_resource_files(".", root_path)?;
    files.sort_by(|left, right| locale_compare(&left.0, &right.0));
    if files.is_empty() {
        return Ok(None);
    }
    let mut hasher = Sha256::new();
    hasher.update(b"eve-workspace-resource-root-v1\0");
    for (logical_path, source_path) in files {
        let content = fs::read(&source_path).map_err(|e| io(e, "hashing resource file"))?;
        hasher.update(logical_path.as_bytes());
        hasher.update(b"\0");
        hasher.update(content.len().to_string().as_bytes());
        hasher.update(b"\0");
        hasher.update(&content);
        hasher.update(b"\0");
    }
    Ok(Some(hex::encode(hasher.finalize())))
}

fn list_workspace_resource_files(
    logical_directory_path: &str,
    source_directory_path: &Path,
) -> CompileResult<Vec<(String, PathBuf)>> {
    let mut files = Vec::new();
    let entries =
        fs::read_dir(source_directory_path).map_err(|e| io(e, "listing resource directory"))?;
    for entry in entries {
        let entry = entry.map_err(|e| io(e, "reading resource entry"))?;
        let file_type = entry
            .file_type()
            .map_err(|e| io(e, "reading resource entry type"))?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let logical_path = path::join2(logical_directory_path, &name);
        if file_type.is_dir() {
            files.extend(list_workspace_resource_files(&logical_path, &entry.path())?);
        } else if file_type.is_file() {
            files.push((logical_path, entry.path()));
        }
    }
    Ok(files)
}
