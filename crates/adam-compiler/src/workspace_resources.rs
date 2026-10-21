//! Materializes per-node workspace resource trees under `.adam/compile/workspace-resources/`
//! (`compiler/workspace-resources.ts`, `shared/skill-package.ts`).

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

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
/// replaced on each invocation (eve `rm`s it first).
///
/// Several processes can compile the same app root at once (parallel `serve` instances in the
/// e2e tests, `adam dev` next to an eval run). Deleting and rewriting the shared directory in
/// place raced there: one process's `remove_dir_all` met files another was still writing
/// (`ENOTEMPTY`). So the trees are built in a private staging directory and installed with a
/// rename; an identical tree already in place is kept as is.
pub fn materialize_workspace_resources(
    compile_directory_path: &str,
    manifest: &CompiledAgentManifest,
) -> CompileResult<CompiledAgentManifest> {
    let resources_root = path::join2(compile_directory_path, RESOURCES_DIRECTORY);
    let staging_root = unique_sibling(&resources_root, "staging");
    let mut materialized = manifest.clone();
    let built = (|| {
        materialize_node(
            &mut materialized.node.resources,
            ROOT_COMPILED_AGENT_NODE_ID,
            &staging_root,
        )?;
        for subagent in &mut materialized.subagents {
            let node_id = subagent.node_id.clone();
            materialize_node(subagent.resources_mut(), &node_id, &staging_root)?;
        }
        install_resources_root(&staging_root, &resources_root)
    })();
    if Path::new(&staging_root).exists() {
        let _ = fs::remove_dir_all(&staging_root);
    }
    built?;
    Ok(materialized)
}

/// A process-unique sibling path of `target` (`<target>.<label>-<pid>-<n>`).
fn unique_sibling(target: &str, label: &str) -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!(
        "{target}.{label}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

/// Moves the fully-built `staging` tree to `target`. Keeps `target` when it already holds the
/// same tree; otherwise moves the stale tree aside (a rename, so a concurrent writer never sees
/// a half-deleted directory) and retries when another process installed its tree in between.
fn install_resources_root(staging: &str, target: &str) -> CompileResult<()> {
    const ATTEMPTS: usize = 16;
    for _ in 0..ATTEMPTS {
        if Path::new(target).exists() {
            let built = tree_digest(Path::new(staging));
            if built.is_some() && built == tree_digest(Path::new(target)) {
                return Ok(());
            }
            let stale = unique_sibling(target, "stale");
            match fs::rename(target, &stale) {
                Ok(()) => {
                    let _ = fs::remove_dir_all(&stale);
                }
                // Another process moved it first.
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(io(error, "replacing workspace resources")),
            }
        }
        match fs::rename(staging, target) {
            Ok(()) => return Ok(()),
            // Another process installed its tree between the check and the rename: re-check.
            Err(_) if Path::new(target).exists() => continue,
            Err(error) => return Err(io(error, "installing workspace resources")),
        }
    }
    Err(compile_err!(
        "installing workspace resources: {target} kept changing under concurrent compiles"
    ))
}

/// Every directory and file under `root` with file contents, or `None` when the tree cannot be
/// read (for example because another process is moving it).
fn tree_digest(root: &Path) -> Option<String> {
    fn walk(logical: &str, dir: &Path, hasher: &mut Sha256) -> std::io::Result<()> {
        let mut entries = fs::read_dir(dir)?.collect::<std::io::Result<Vec<_>>>()?;
        entries.sort_by_key(|entry| entry.file_name());
        for entry in entries {
            let name = path::join2(logical, &entry.file_name().to_string_lossy());
            if entry.file_type()?.is_dir() {
                hasher.update(format!("d {name}\0").as_bytes());
                walk(&name, &entry.path(), hasher)?;
            } else {
                let content = fs::read(entry.path())?;
                hasher.update(format!("f {name} {}\0", content.len()).as_bytes());
                hasher.update(&content);
            }
        }
        Ok(())
    }
    let mut hasher = Sha256::new();
    walk(".", root, &mut hasher).ok()?;
    Some(hex::encode(hasher.finalize()))
}

// Compiled node IDs contain `:` and `/`. Encode their UTF-8 bytes into one reversible
// directory segment, including `%` so an authored escape-looking name cannot alias another ID.
// Escape uppercase letters and dots too: case folding and trailing-dot normalization must not
// alias distinct IDs on Windows filesystems. The fixed `__root__` directory stays unchanged.
// This changes filesystem names only; the graph's node/source IDs remain untouched.
fn resource_directory_name(node_id: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut name = String::with_capacity(node_id.len());
    for byte in node_id.bytes() {
        if byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_' | b'~')
        {
            name.push(char::from(byte));
        } else {
            name.push('%');
            name.push(char::from(HEX[usize::from(byte >> 4)]));
            name.push(char::from(HEX[usize::from(byte & 15)]));
        }
    }
    name
}

fn create_resource_root(
    manifest: &CompiledAgentResources,
    node_id: &str,
    content_hash: Option<String>,
) -> CompiledWorkspaceResourceRoot {
    CompiledWorkspaceResourceRoot {
        content_hash,
        logical_path: normalize_logical_path(&path::join2(
            RESOURCES_DIRECTORY,
            &resource_directory_name(node_id),
        )),
        root_entries: derive_resource_root_entries(&manifest.sandbox_workspaces),
    }
}

fn materialize_node(
    manifest: &mut CompiledAgentResources,
    node_id: &str,
    resources_root: &str,
) -> CompileResult<()> {
    let node_root = path::join2(resources_root, &resource_directory_name(node_id));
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

/// Validates one skill package file's relative path (also used to validate a dynamic skill's
/// files before it is written to a sandbox, since that path never goes through
/// [`normalize_skill_package`]).
pub fn assert_safe_skill_package_file_path(relative_path: &str) -> CompileResult<()> {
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

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    fn skill_fixture(
        name: &str,
        description: &str,
        markdown: &str,
        files: Option<BTreeMap<String, SkillFileContent>>,
    ) -> CompiledSkillDefinition {
        CompiledSkillDefinition {
            assets_path: None,
            description: description.to_string(),
            files,
            license: None,
            logical_path: format!("skills/{name}"),
            owner: None,
            markdown: markdown.to_string(),
            metadata: None,
            name: name.to_string(),
            references_path: None,
            root_path: None,
            scripts_path: None,
            skill_id: None,
            skill_file_path: None,
            source_id: format!("skill:{name}"),
            source_kind: CompiledSkillSourceKind::Markdown,
            export_name: None,
        }
    }

    #[test]
    fn generates_skill_md_and_sorts_package_files_deterministically() {
        let mut files = BTreeMap::new();
        files.insert(
            "references/checklist.md".to_string(),
            SkillFileContent::Text("# Checklist\n".to_string()),
        );
        files.insert(
            "assets/query.json".to_string(),
            SkillFileContent::Bytes(vec![1, 2, 3]),
        );
        let skill = skill_fixture(
            "research",
            "Research unfamiliar topics.",
            "Use primary sources.\n",
            Some(files),
        );

        let package = normalize_skill_package(&skill).expect("normalized package");

        assert_eq!(
            package
                .files
                .iter()
                .map(|file| file.relative_path.as_str())
                .collect::<Vec<_>>(),
            vec!["SKILL.md", "assets/query.json", "references/checklist.md"]
        );
        assert_eq!(package.files[0].content, b"Use primary sources.\n");
        assert_eq!(package.files[1].content, vec![1, 2, 3]);
        assert_eq!(package.files[2].content, b"# Checklist\n");
    }

    #[test]
    fn rejects_unsafe_names_and_package_relative_paths() {
        for name in [
            "",
            " skill",
            "bad skill",
            ".skill",
            "../skill",
            "a/b",
            "a\\b",
            "C:skill",
            "skill;touch-x",
            "$(touch x)",
        ] {
            let skill = skill_fixture(name, "Broken.", "Broken.", None);
            let error =
                normalize_skill_package(&skill).expect_err(&format!("{name:?} should be rejected"));
            assert!(
                error.to_string().contains("Expected skill name"),
                "{name:?}: {error}"
            );
        }

        for path in [
            "",
            "/asset.txt",
            "references//x.md",
            "../x.md",
            "a\\b.md",
            "SKILL.md",
        ] {
            let mut files = BTreeMap::new();
            files.insert(path.to_string(), SkillFileContent::Text("nope".to_string()));
            let skill = skill_fixture("safe", "Broken.", "Broken.", Some(files));
            let error =
                normalize_skill_package(&skill).expect_err(&format!("{path:?} should be rejected"));
            assert!(
                error.to_string().to_lowercase().contains("skill package"),
                "{path:?}: {error}"
            );
        }
    }

    fn build_staging(target: &str, marker: &str) -> String {
        let staging = unique_sibling(target, "staging");
        let node = Path::new(&staging).join("root").join("workspace");
        fs::create_dir_all(&node).unwrap();
        fs::write(node.join("notes.md"), marker).unwrap();
        staging
    }

    #[test]
    fn concurrent_installs_of_the_same_tree_all_succeed() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join(RESOURCES_DIRECTORY);
        let target = target.to_string_lossy().into_owned();
        for _ in 0..20 {
            let threads: Vec<_> = (0..8)
                .map(|_| {
                    let target = target.clone();
                    std::thread::spawn(move || {
                        let staging = build_staging(&target, "same");
                        let result = install_resources_root(&staging, &target);
                        let _ = fs::remove_dir_all(&staging);
                        result
                    })
                })
                .collect();
            for thread in threads {
                thread.join().unwrap().expect("install");
            }
            let installed = Path::new(&target).join("root/workspace/notes.md");
            assert_eq!(fs::read_to_string(installed).unwrap(), "same");
        }
    }

    #[test]
    fn a_changed_tree_replaces_the_installed_one() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join(RESOURCES_DIRECTORY);
        let target = target.to_string_lossy().into_owned();
        for marker in ["first", "second"] {
            let staging = build_staging(&target, marker);
            install_resources_root(&staging, &target).expect("install");
            let _ = fs::remove_dir_all(&staging);
            let installed = Path::new(&target).join("root/workspace/notes.md");
            assert_eq!(fs::read_to_string(installed).unwrap(), marker);
        }
        // Nothing but the installed tree is left behind.
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }
}
