//! Workspace root, prompt section and seed-file materialization (`runtime/workspace/*`).

use std::path::{Path, PathBuf};

use adam_definitions::link::LinkedResource;
use adam_tools::MODEL_SKILL_ROOT;
use serde::{Deserialize, Serialize};

/// Stable root directory for every workspace adam exposes to agents and sandbox backends. Both
/// the model-facing logical path and the live `bash` cwd for every backend.
pub const WORKSPACE_ROOT: &str = "/workspace";

const RESOURCE_WORKSPACE_DIRECTORY: &str = "workspace";
const RESOURCE_SKILLS_DIRECTORY: &str = "skills";

/// Runtime-facing workspace summary rendered into the prompt: the lexicographically sorted root
/// entries visible at the live workspace cwd.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceRuntimeSpec {
    pub root_entries: Vec<String>,
}

/// The authored-workspace prompt section advertising the paths visible at the workspace root.
pub fn create_workspace_prompt_section(spec: &WorkspaceRuntimeSpec) -> Option<String> {
    if spec.root_entries.is_empty() {
        return None;
    }
    let mut lines = vec![
        "Workspace".to_string(),
        "- You have access to authored files mounted at the workspace root for this run."
            .to_string(),
        format!("- The live workspace root visible to `bash` in this run is `{WORKSPACE_ROOT}`."),
        format!("- Root entries under {WORKSPACE_ROOT}/:"),
    ];
    lines.extend(spec.root_entries.iter().map(|entry| format!("  - {entry}")));
    lines.extend([
        format!("- Treat `{WORKSPACE_ROOT}` as the workspace root for this run unless a `bash` call shows otherwise."),
        "- For questions about workspace paths or file availability, verify with `bash` first using commands like `pwd`, `ls`, and `find`.".to_string(),
        "- If the required `bash` verification fails, report that failure directly instead of answering from this overview.".to_string(),
        "- Use the `bash` tool with `ls`, `find`, and `rg` to inspect deeper contents when needed.".to_string(),
        "- Do not claim these files are unavailable unless a workspace or tool call actually fails.".to_string(),
    ]);
    Some(lines.join("\n"))
}

/// One concrete file materialized from a workspace seed directory for sandbox template
/// preparation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MaterializedWorkspaceFile {
    pub content: Vec<u8>,
    pub path: String,
}

fn posix_join(base: &str, name: &str) -> String {
    if base == "." || base.is_empty() {
        name.to_string()
    } else {
        format!("{base}/{name}")
    }
}

fn posix_target(target_root: &str, logical_path: &str) -> String {
    format!("{}/{logical_path}", target_root.trim_end_matches('/'))
}

/// Walks a directory tree on disk and returns one entry per file rooted at `/workspace/...`
/// (or `$HOME/.agents/skills/...` for a `skills/` sibling), sorted by path.
pub fn materialize_workspace_directory(
    source_directory_path: &Path,
) -> std::io::Result<Vec<MaterializedWorkspaceFile>> {
    let mut files = Vec::new();
    let workspace = source_directory_path.join(RESOURCE_WORKSPACE_DIRECTORY);
    let skills = source_directory_path.join(RESOURCE_SKILLS_DIRECTORY);
    if workspace.is_dir() || skills.is_dir() {
        if workspace.is_dir() {
            add_materialized_directory_files(&mut files, ".", &workspace, WORKSPACE_ROOT)?;
        }
        if skills.is_dir() {
            add_materialized_directory_files(&mut files, ".", &skills, MODEL_SKILL_ROOT)?;
        }
    } else {
        add_materialized_directory_files(&mut files, ".", source_directory_path, WORKSPACE_ROOT)?;
    }
    files.sort_by(|left, right| left.path.cmp(&right.path));
    Ok(files)
}

fn add_materialized_directory_files(
    files: &mut Vec<MaterializedWorkspaceFile>,
    logical_directory_path: &str,
    source_directory_path: &Path,
    target_root: &str,
) -> std::io::Result<()> {
    let mut entries: Vec<PathBuf> = std::fs::read_dir(source_directory_path)?
        .filter_map(|entry| entry.ok().map(|entry| entry.path()))
        .collect();
    entries.sort();
    for source_path in entries {
        let Some(name) = source_path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let logical_path = posix_join(logical_directory_path, name);
        let metadata = std::fs::metadata(&source_path)?;
        if metadata.is_dir() {
            add_materialized_directory_files(files, &logical_path, &source_path, target_root)?;
        } else if metadata.is_file() {
            files.push(MaterializedWorkspaceFile {
                content: std::fs::read(&source_path)?,
                path: posix_target(target_root, &logical_path),
            });
        }
    }
    Ok(())
}

/// Materializes the files a build script embedded for one workspace resource.
pub fn materialize_linked_workspace(resource: &LinkedResource) -> Vec<MaterializedWorkspaceFile> {
    let LinkedResource::Workspace { files, .. } = resource else {
        return Vec::new();
    };
    let has_layout = files
        .iter()
        .any(|file| file.rel.starts_with("workspace/") || file.rel.starts_with("skills/"));
    let mut out: Vec<MaterializedWorkspaceFile> = files
        .iter()
        .map(|file| {
            let path = if has_layout {
                if let Some(rest) = file.rel.strip_prefix("workspace/") {
                    posix_target(WORKSPACE_ROOT, rest)
                } else if let Some(rest) = file.rel.strip_prefix("skills/") {
                    posix_target(MODEL_SKILL_ROOT, rest)
                } else {
                    posix_target(WORKSPACE_ROOT, file.rel)
                }
            } else {
                posix_target(WORKSPACE_ROOT, file.rel)
            };
            MaterializedWorkspaceFile {
                content: file.bytes.to_vec(),
                path,
            }
        })
        .collect();
    out.sort_by(|left, right| left.path.cmp(&right.path));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_the_workspace_prompt_section() {
        assert_eq!(
            create_workspace_prompt_section(&WorkspaceRuntimeSpec::default()),
            None
        );
        let section = create_workspace_prompt_section(&WorkspaceRuntimeSpec {
            root_entries: vec!["README.md".into(), "data/".into()],
        })
        .unwrap();
        assert!(section.starts_with("Workspace\n- You have access"));
        assert!(section.contains("  - README.md\n  - data/\n"));
    }

    /// `runtime/workspace/spec.test.ts`: "tells the model not to answer from the overview when
    /// bash verification fails".
    #[test]
    fn tells_the_model_not_to_answer_from_the_overview_when_bash_verification_fails() {
        let section = create_workspace_prompt_section(&WorkspaceRuntimeSpec {
            root_entries: vec!["weather-codes.md".into()],
        })
        .unwrap();
        assert!(section.contains(
            "If the required `bash` verification fails, report that failure directly instead of answering from this overview."
        ));
    }

    #[test]
    fn materializes_directories_with_and_without_layout() {
        let dir = std::env::temp_dir().join(format!("adam-workspace-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(dir.join("workspace/nested")).unwrap();
        std::fs::create_dir_all(dir.join("skills/s")).unwrap();
        std::fs::write(dir.join("workspace/nested/b.txt"), b"b").unwrap();
        std::fs::write(dir.join("workspace/a.txt"), b"a").unwrap();
        std::fs::write(dir.join("skills/s/SKILL.md"), b"# s").unwrap();
        let files = materialize_workspace_directory(&dir).unwrap();
        let paths: Vec<&str> = files.iter().map(|f| f.path.as_str()).collect();
        assert_eq!(
            paths,
            vec![
                "$HOME/.agents/skills/s/SKILL.md",
                "/workspace/a.txt",
                "/workspace/nested/b.txt"
            ]
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
