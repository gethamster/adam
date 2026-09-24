//! Ancestor `[workspace]` membership and root-manifest patching (eve
//! `setup/scaffold/workspace-root.ts`).
//!
//! eve has two package-manager-specific workspace declarations to check
//! (`pnpm-workspace.yaml` vs. `package.json` `workspaces`); cargo has exactly
//! one (`Cargo.toml` `[workspace] members`/`exclude`), so eve's per-manager
//! branch collapses to a single path.

use std::path::{Path, PathBuf};

use toml_edit::{DocumentMut, Item};

use super::update::manifest::{ManifestPatch, ManifestPatchResult, patch_cargo_manifest};
use super::workspace_glob::{
    is_path_inside, workspace_pattern_for_project, workspace_patterns_claim_project,
};
use crate::path_exists::path_exists_sync;
use crate::primitives::{PackageManagerConfigurationOptions, get_package_manager_strategy};
use crate::toolchain::RustToolchainOverride;
use crate::{SetupError, SetupResult};

/// A workspace-root manifest change made while ensuring a project is a
/// recognized workspace member (eve `WorkspaceRootMutation`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkspaceRootMutationKind {
    /// The root `Cargo.toml` itself changed (a `members` entry was added, or
    /// `rust-version` was reconciled).
    Manifest,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceRootMutation {
    pub kind: WorkspaceRootMutationKind,
    pub rust_version_override: Option<RustToolchainOverride>,
    pub path: PathBuf,
}

fn workspace_members(document: &DocumentMut) -> Vec<String> {
    document
        .get("workspace")
        .and_then(Item::as_table)
        .and_then(|workspace| workspace.get("members"))
        .and_then(Item::as_array)
        .map(|array| {
            array
                .iter()
                .filter_map(|value| value.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

fn workspace_excludes(document: &DocumentMut) -> Vec<String> {
    document
        .get("workspace")
        .and_then(Item::as_table)
        .and_then(|workspace| workspace.get("exclude"))
        .and_then(Item::as_array)
        .map(|array| {
            array
                .iter()
                .filter_map(|value| value.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

/// Ancestor directory whose `Cargo.toml` declares a `[workspace]` table, or
/// `None` when there is no ancestor workspace at all.
fn find_ancestor_workspace_root(project_root: &Path) -> Option<PathBuf> {
    let mut directory = project_root.parent().map(Path::to_path_buf);
    while let Some(current) = directory {
        let manifest = current.join("Cargo.toml");
        if let Ok(text) = std::fs::read_to_string(&manifest)
            && let Ok(document) = text.parse::<DocumentMut>()
            && document.get("workspace").and_then(Item::as_table).is_some()
        {
            return Some(current);
        }
        directory = match current.parent() {
            Some(parent) if parent != current => Some(parent.to_path_buf()),
            _ => None,
        };
    }
    None
}

/// Ancestor workspace root whose `members`/`exclude` globs actually claim
/// `project_root`, distinct from merely having a `[workspace]` table
/// somewhere above it (eve `findClaimingPnpmWorkspaceRoot` /
/// `findClaimingPackageJsonWorkspaceRoot`).
fn find_claiming_workspace_root(project_root: &Path) -> Option<PathBuf> {
    let workspace_root = find_ancestor_workspace_root(project_root)?;
    let text = std::fs::read_to_string(workspace_root.join("Cargo.toml")).ok()?;
    let document: DocumentMut = text.parse().ok()?;
    let members = workspace_members(&document);
    if members.is_empty() {
        return None;
    }
    let mut patterns = members;
    patterns.extend(
        workspace_excludes(&document)
            .into_iter()
            .map(|pattern| format!("!{pattern}")),
    );
    workspace_patterns_claim_project(&patterns, &workspace_root, project_root)
        .then_some(workspace_root)
}

/// True when `project_root` is already claimed as a member of an ancestor
/// workspace distinct from itself.
pub fn is_workspace_member(project_root: &Path) -> bool {
    match find_claiming_workspace_root(project_root) {
        Some(root) => {
            std::path::absolute(&root).unwrap_or(root)
                != std::path::absolute(project_root).unwrap_or_else(|_| project_root.to_path_buf())
        }
        None => false,
    }
}

/// Adds a `members` glob claiming `project_root` to the nearest ancestor
/// workspace, when one exists and does not already claim it. Returns the
/// patched manifest path, or `None` when nothing needed to change.
async fn ensure_workspace_includes_project(project_root: &Path) -> SetupResult<Option<PathBuf>> {
    let Some(workspace_root) = find_ancestor_workspace_root(project_root) else {
        return Ok(None);
    };
    let workspace_root = std::path::absolute(&workspace_root).unwrap_or(workspace_root);
    let project_root_abs =
        std::path::absolute(project_root).unwrap_or_else(|_| project_root.to_path_buf());
    if workspace_root == project_root_abs {
        return Ok(None);
    }
    if find_claiming_workspace_root(project_root).as_deref() == Some(workspace_root.as_path()) {
        return Ok(None);
    }

    let manifest_path = workspace_root.join("Cargo.toml");
    let raw = tokio::fs::read_to_string(&manifest_path)
        .await
        .map_err(|error| SetupError::io(format!("read {}", manifest_path.display()), error))?;
    let mut document: DocumentMut = raw
        .parse()
        .map_err(|error: toml_edit::TomlError| SetupError::message(error.to_string()))?;
    let pattern = workspace_pattern_for_project(&workspace_root, project_root);

    let Some(workspace) = document
        .as_table_mut()
        .get_mut("workspace")
        .and_then(Item::as_table_mut)
    else {
        return Ok(None);
    };
    let members = workspace
        .entry("members")
        .or_insert(Item::Value(toml_edit::Array::new().into()));
    let Some(members) = members.as_array_mut() else {
        return Ok(None);
    };
    members.push(pattern);

    tokio::fs::write(&manifest_path, document.to_string())
        .await
        .map_err(|error| SetupError::io(format!("write {}", manifest_path.display()), error))?;
    Ok(Some(manifest_path))
}

/// Applies adam's `rust-version` requirement to an ancestor workspace root's
/// manifest, only when `project_root` is a member of it (eve
/// `patchWorkspaceRootPackageJson`). Returns the patched manifest's path
/// alongside the patch result, or `None` when nothing needed to change, so a
/// caller can report the ancestor file it touched.
pub async fn patch_workspace_root_manifest(
    project_root: &Path,
    rust_version_requirement: Option<&str>,
) -> SetupResult<(Option<PathBuf>, ManifestPatchResult)> {
    if !is_workspace_member(project_root) {
        return Ok((None, ManifestPatchResult::default()));
    }
    let Some(workspace_root) = find_claiming_workspace_root(project_root) else {
        return Ok((None, ManifestPatchResult::default()));
    };
    let manifest_path = workspace_root.join("Cargo.toml");
    if !path_exists_sync(&manifest_path) {
        return Ok((None, ManifestPatchResult::default()));
    }
    let result = patch_cargo_manifest(
        &manifest_path,
        &ManifestPatch {
            rust_version_requirement: rust_version_requirement.map(str::to_string),
            ..ManifestPatch::default()
        },
    )
    .await?;
    Ok((result.changed.then(|| manifest_path.clone()), result))
}

/// Result of [`apply_workspace_configuration`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkspaceConfigurationResult {
    pub files_written: Vec<PathBuf>,
    pub files_skipped: Vec<PathBuf>,
}

/// Ensures an ancestor workspace's `members` claims the project, then applies
/// cargo-owned project configuration (`crate::primitives::cargo`'s detached
/// `[workspace]` stanza when the project is standalone). Reports any mutation
/// made outside `project_root` by pushing onto `workspace_root_mutations`
/// (eve `applyPackageManagerWorkspaceConfiguration`'s
/// `onWorkspaceRootMutation` callback, collected here as a `Vec` instead of a
/// callback so the caller need not juggle a borrowed closure across an
/// `.await`).
pub async fn apply_workspace_configuration(
    project_root: &Path,
    workspace_probe_root: Option<&Path>,
    mut workspace_root_mutations: Option<&mut Vec<WorkspaceRootMutation>>,
) -> SetupResult<WorkspaceConfigurationResult> {
    let probe_root = workspace_probe_root
        .map(Path::to_path_buf)
        .unwrap_or_else(|| project_root.to_path_buf());
    let probe_root = std::path::absolute(&probe_root).unwrap_or(probe_root);

    let workspace_config_path = ensure_workspace_includes_project(&probe_root).await?;
    // Re-checked after `ensure_workspace_includes_project`: a membership pattern it just added
    // (or already found) means the ancestor now claims this crate, so the package-manager's own
    // configuration step must not also detach it into its own workspace.
    let workspace_member = is_workspace_member(&probe_root);

    let package_manager_result =
        get_package_manager_strategy(crate::package_manager::PackageManagerKind::Cargo)
            .apply_project_configuration(
                project_root,
                &PackageManagerConfigurationOptions {
                    workspace_probe_root: Some(probe_root.clone()),
                    workspace_member,
                },
            )?;

    let mut files_written: Vec<PathBuf> = Vec::new();
    if let Some(path) = &workspace_config_path {
        files_written.push(path.clone());
    }
    files_written.extend(
        package_manager_result
            .files_written
            .into_iter()
            .map(PathBuf::from),
    );
    let files_skipped = package_manager_result
        .files_skipped
        .into_iter()
        .map(PathBuf::from)
        .collect();

    for file_path in &files_written {
        if !is_path_inside(project_root, file_path)
            && let Some(mutations) = workspace_root_mutations.as_deref_mut()
        {
            mutations.push(WorkspaceRootMutation {
                kind: WorkspaceRootMutationKind::Manifest,
                rust_version_override: None,
                path: file_path.clone(),
            });
        }
    }

    Ok(WorkspaceConfigurationResult {
        files_written,
        files_skipped,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn workspace(root: &Path, members: &[&str]) {
        let list = members
            .iter()
            .map(|member| format!("\"{member}\""))
            .collect::<Vec<_>>()
            .join(", ");
        std::fs::write(
            root.join("Cargo.toml"),
            format!("[workspace]\nmembers = [{list}]\n"),
        )
        .expect("seed");
    }

    #[test]
    fn is_workspace_member_true_when_a_glob_claims_the_project() {
        let root = tempfile::tempdir().expect("tempdir");
        workspace(root.path(), &["crates/*"]);
        let project = root.path().join("crates/agent");
        std::fs::create_dir_all(&project).expect("mkdir");
        assert!(is_workspace_member(&project));
    }

    #[test]
    fn is_workspace_member_false_without_a_claiming_glob() {
        let root = tempfile::tempdir().expect("tempdir");
        workspace(root.path(), &["examples/*"]);
        let project = root.path().join("crates/agent");
        std::fs::create_dir_all(&project).expect("mkdir");
        assert!(!is_workspace_member(&project));
    }

    /// Regression: `apply_project_configuration` used to key its detach decision only on "an
    /// ancestor workspace exists", not on whether it actually claims the project. So a fresh
    /// scaffold under a workspace root whose glob *already* claimed it (`apps/*` claiming
    /// `apps/agent`) still got a detached `[workspace]` stanza written into its own manifest,
    /// which conflicts with the membership `ensure_workspace_includes_project` just confirmed.
    #[tokio::test]
    async fn a_project_already_claimed_by_the_ancestor_workspace_is_not_also_detached() {
        let root = tempfile::tempdir().expect("tempdir");
        std::fs::write(
            root.path().join("Cargo.toml"),
            "[workspace]\nmembers = [\"apps/*\"]\n",
        )
        .expect("seed");
        let project = root.path().join("apps/agent");
        std::fs::create_dir_all(&project).expect("mkdir");
        std::fs::write(
            project.join("Cargo.toml"),
            "[package]\nname = \"agent\"\nversion = \"0.1.0\"\n",
        )
        .expect("seed child");

        let result = apply_workspace_configuration(&project, None, None)
            .await
            .expect("apply");
        assert!(result.files_written.is_empty(), "{result:?}");

        let child_text = std::fs::read_to_string(project.join("Cargo.toml")).expect("read child");
        assert!(!child_text.contains("[workspace]"), "{child_text}");
        let root_text = std::fs::read_to_string(root.path().join("Cargo.toml")).expect("read root");
        assert_eq!(root_text, "[workspace]\nmembers = [\"apps/*\"]\n");
    }

    /// The unclaimed counterpart: an ancestor workspace exists but its glob does not (yet) reach
    /// the new project, so `apply_workspace_configuration` must add a membership pattern to the
    /// ancestor, and must not detach the child either, since it is a member as of that patch.
    #[tokio::test]
    async fn a_project_newly_claimed_by_a_patched_ancestor_pattern_is_not_detached() {
        let root = tempfile::tempdir().expect("tempdir");
        std::fs::write(
            root.path().join("Cargo.toml"),
            "[workspace]\nmembers = [\"examples/*\"]\n",
        )
        .expect("seed");
        let project = root.path().join("apps/agent");
        std::fs::create_dir_all(&project).expect("mkdir");
        std::fs::write(
            project.join("Cargo.toml"),
            "[package]\nname = \"agent\"\nversion = \"0.1.0\"\n",
        )
        .expect("seed child");

        let result = apply_workspace_configuration(&project, None, None)
            .await
            .expect("apply");
        assert_eq!(
            result.files_written,
            vec![root.path().join("Cargo.toml")],
            "{result:?}"
        );

        let child_text = std::fs::read_to_string(project.join("Cargo.toml")).expect("read child");
        assert!(!child_text.contains("[workspace]"), "{child_text}");
        let root_text = std::fs::read_to_string(root.path().join("Cargo.toml")).expect("read root");
        assert!(root_text.contains("apps/*"), "{root_text}");
        assert!(is_workspace_member(&project));
    }

    #[tokio::test]
    async fn ensure_workspace_includes_project_appends_a_pattern() {
        let root = tempfile::tempdir().expect("tempdir");
        workspace(root.path(), &["examples/*"]);
        let project = root.path().join("crates/agent");
        std::fs::create_dir_all(&project).expect("mkdir");
        let patched = ensure_workspace_includes_project(&project)
            .await
            .expect("ensure")
            .expect("patched");
        let text = std::fs::read_to_string(&patched).expect("read");
        assert!(text.contains("crates/*"));
        assert!(is_workspace_member(&project));
    }

    #[tokio::test]
    async fn ensure_workspace_includes_project_is_idempotent() {
        let root = tempfile::tempdir().expect("tempdir");
        workspace(root.path(), &["crates/*"]);
        let project = root.path().join("crates/agent");
        std::fs::create_dir_all(&project).expect("mkdir");
        let patched = ensure_workspace_includes_project(&project)
            .await
            .expect("ensure");
        assert!(patched.is_none());
    }

    #[tokio::test]
    async fn ensure_workspace_includes_project_no_op_without_an_ancestor_workspace() {
        let dir = tempfile::tempdir().expect("tempdir");
        let patched = ensure_workspace_includes_project(dir.path())
            .await
            .expect("ensure");
        assert!(patched.is_none());
    }

    #[tokio::test]
    async fn patch_workspace_root_manifest_reconciles_rust_version_for_a_member() {
        let root = tempfile::tempdir().expect("tempdir");
        workspace(root.path(), &["crates/*"]);
        let project = root.path().join("crates/agent");
        std::fs::create_dir_all(&project).expect("mkdir");
        let (path, result) = patch_workspace_root_manifest(&project, Some("1.98"))
            .await
            .expect("patch");
        assert!(result.changed);
        assert_eq!(
            path.as_deref(),
            Some(root.path().join("Cargo.toml")).as_deref()
        );
        let text = std::fs::read_to_string(root.path().join("Cargo.toml")).expect("read");
        assert!(text.contains("rust-version = \"1.98\""));
    }

    #[tokio::test]
    async fn patch_workspace_root_manifest_no_op_for_a_non_member() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (path, result) = patch_workspace_root_manifest(dir.path(), Some("1.98"))
            .await
            .expect("patch");
        assert!(!result.changed);
        assert!(path.is_none());
    }
}
