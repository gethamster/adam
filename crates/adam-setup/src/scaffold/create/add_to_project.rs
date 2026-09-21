//! Adds an adam agent to an existing crate (eve
//! `setup/scaffold/create/add-to-project.ts`).
//!
//! eve's version merges eve into an existing npm package that is not yet an
//! eve project (a plain Next.js app gains `agent/` files and dependencies in
//! its existing `package.json`). adam's closest equivalent is merging adam
//! into an existing cargo crate that is not yet an adam agent: writing
//! `agent/agent.rs` + `agent/instructions.md`, adding the `adam`/`adam-build`
//! dependencies and the `[package.metadata.adam]` marker to its `Cargo.toml`,
//! and reconciling `rust-version` — all without touching a `build.rs`/
//! `src/main.rs` the host crate may already have for its own purposes (eve
//! likewise leaves `tsconfig.json`/scripts/ignore files untouched).

use std::path::{Path, PathBuf};

use toml_edit::{DocumentMut, Item};

use super::project::{agent_template_files, resolve_adam_rust_version, resolve_adam_version};
use crate::path_exists::path_exists;
use crate::scaffold::files::{WriteFileOptions, write_text_file};
use crate::scaffold::update::manifest::{ManifestPatch, patch_cargo_manifest};
use crate::scaffold::workspace_root::{
    WorkspaceRootMutation, apply_workspace_configuration, is_workspace_member,
};
use crate::toolchain::RustToolchainOverride;
use crate::{SetupError, SetupResult};

/// Options for [`add_agent_to_project`].
pub struct AddAgentToProjectOptions<'a> {
    pub project_root: &'a Path,
    pub model: &'a str,
    pub reasoning: Option<&'a str>,
    pub adam_version: Option<&'a str>,
    pub byok_provider: bool,
    pub workspace_root_mutations: Option<&'a mut Vec<WorkspaceRootMutation>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddAgentToProjectResult {
    pub files_written: Vec<PathBuf>,
    pub configuration_files_changed: Vec<PathBuf>,
    /// Dependencies added to `Cargo.toml`; ones the crate already declares
    /// are left untouched.
    pub dependencies_added: Vec<String>,
    pub rust_version_override: Option<RustToolchainOverride>,
}

fn has_declared_dependency(document: &DocumentMut, name: &str) -> bool {
    for field in ["dependencies", "dev-dependencies", "build-dependencies"] {
        if document
            .get(field)
            .and_then(Item::as_table)
            .is_some_and(|table| table.contains_key(name))
        {
            return true;
        }
    }
    false
}

/// Merges an adam agent into an existing cargo crate (eve
/// `addAgentToProject`). All conflicts are gathered and reported before
/// anything is written.
pub async fn add_agent_to_project(
    options: AddAgentToProjectOptions<'_>,
) -> SetupResult<AddAgentToProjectResult> {
    let manifest_path = options.project_root.join("Cargo.toml");
    if !path_exists(&manifest_path).await {
        return Err(SetupError::message(format!(
            "Cannot add an adam agent to \"{}\" because it has no Cargo.toml. Run `adam init <name>` to create a new project instead.",
            options.project_root.display()
        )));
    }
    let raw = tokio::fs::read_to_string(&manifest_path)
        .await
        .map_err(|error| SetupError::io(format!("read {}", manifest_path.display()), error))?;
    let document: DocumentMut = raw.parse().map_err(|error: toml_edit::TomlError| {
        SetupError::message(format!(
            "Cannot add an adam agent because \"{}\" is not valid TOML. No files were changed. Fix the file, then retry adam init. {error}",
            manifest_path.display()
        ))
    })?;

    let files = agent_template_files(options.model, options.reasoning, options.byok_provider)?;
    let mut conflicts = Vec::new();
    for relative_path in files.keys() {
        if path_exists(options.project_root.join(relative_path)).await {
            conflicts.push(relative_path.clone());
        }
    }
    if conflicts.is_empty() && path_exists(options.project_root.join("agent")).await {
        conflicts.push("agent/".to_string());
    }
    if !conflicts.is_empty() {
        return Err(SetupError::message(format!(
            "Cannot add an adam agent to \"{}\" because it already has: {}.",
            options.project_root.display(),
            conflicts.join(", ")
        )));
    }

    let adam_version = resolve_adam_version(options.adam_version)?;
    let rust_version = resolve_adam_rust_version()?;

    let mut files_written = Vec::new();
    for (relative_path, content) in &files {
        let file_path = options.project_root.join(relative_path);
        write_text_file(&file_path, content, WriteFileOptions::default()).await?;
        files_written.push(file_path);
    }

    let mut dependencies = std::collections::BTreeMap::new();
    if !has_declared_dependency(&document, "adam") {
        dependencies.insert("adam".to_string(), adam_version.clone());
    }
    let mut dependencies_added: Vec<String> = dependencies.keys().cloned().collect();
    let workspace_member = is_workspace_member(options.project_root);
    let patch_result = patch_cargo_manifest(
        &manifest_path,
        &ManifestPatch {
            dependencies: (!dependencies.is_empty()).then_some(dependencies),
            rust_version_requirement: (!workspace_member).then(|| rust_version.clone()),
            ..ManifestPatch::default()
        },
    )
    .await?;

    if !has_declared_dependency(&document, "adam-build") {
        let dev = std::collections::BTreeMap::from([("adam-build".to_string(), adam_version)]);
        patch_cargo_manifest(
            &manifest_path,
            &ManifestPatch {
                dev_dependencies: Some(dev),
                ..ManifestPatch::default()
            },
        )
        .await?;
        dependencies_added.push("adam-build".to_string());
    }
    dependencies_added.sort();

    let workspace_configuration =
        apply_workspace_configuration(options.project_root, None, options.workspace_root_mutations)
            .await?;

    let mut configuration_files_changed = Vec::new();
    if patch_result.changed {
        configuration_files_changed.push(manifest_path);
    }
    configuration_files_changed.extend(workspace_configuration.files_written);

    Ok(AddAgentToProjectResult {
        files_written,
        configuration_files_changed,
        dependencies_added,
        rust_version_override: patch_result.rust_version_override,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn adds_the_agent_files_and_dependencies() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(
            dir.path().join("Cargo.toml"),
            "[package]\nname = \"host\"\n",
        )
        .expect("seed");
        let result = add_agent_to_project(AddAgentToProjectOptions {
            project_root: dir.path(),
            model: "anthropic/claude-sonnet-5",
            reasoning: None,
            adam_version: Some("1.2.3"),
            byok_provider: false,
            workspace_root_mutations: None,
        })
        .await
        .expect("add");
        assert!(dir.path().join("agent/agent.rs").exists());
        assert!(dir.path().join("agent/instructions.md").exists());
        assert_eq!(
            result.dependencies_added,
            vec!["adam".to_string(), "adam-build".to_string()]
        );
        let manifest = std::fs::read_to_string(dir.path().join("Cargo.toml")).expect("read");
        assert!(manifest.contains("adam = \"1.2.3\""));
        assert!(manifest.contains("adam-build = \"1.2.3\""));
    }

    #[tokio::test]
    async fn refuses_a_missing_manifest() {
        let dir = tempfile::tempdir().expect("tempdir");
        let error = add_agent_to_project(AddAgentToProjectOptions {
            project_root: dir.path(),
            model: "anthropic/claude-sonnet-5",
            reasoning: None,
            adam_version: Some("1.0.0"),
            byok_provider: false,
            workspace_root_mutations: None,
        })
        .await
        .expect_err("refused");
        assert!(error.to_string().contains("has no Cargo.toml"));
    }

    #[tokio::test]
    async fn refuses_when_the_agent_directory_already_exists() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(
            dir.path().join("Cargo.toml"),
            "[package]\nname = \"host\"\n",
        )
        .expect("seed");
        std::fs::create_dir_all(dir.path().join("agent")).expect("mkdir");
        let error = add_agent_to_project(AddAgentToProjectOptions {
            project_root: dir.path(),
            model: "anthropic/claude-sonnet-5",
            reasoning: None,
            adam_version: Some("1.0.0"),
            byok_provider: false,
            workspace_root_mutations: None,
        })
        .await
        .expect_err("refused");
        assert!(error.to_string().contains("agent/"));
    }

    #[tokio::test]
    async fn leaves_an_already_declared_dependency_untouched() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(
            dir.path().join("Cargo.toml"),
            "[package]\nname = \"host\"\n\n[dependencies]\nadam = \"0.0.1\"\n",
        )
        .expect("seed");
        let result = add_agent_to_project(AddAgentToProjectOptions {
            project_root: dir.path(),
            model: "anthropic/claude-sonnet-5",
            reasoning: None,
            adam_version: Some("1.2.3"),
            byok_provider: false,
            workspace_root_mutations: None,
        })
        .await
        .expect("add");
        assert_eq!(result.dependencies_added, vec!["adam-build".to_string()]);
        let manifest = std::fs::read_to_string(dir.path().join("Cargo.toml")).expect("read");
        assert!(manifest.contains("adam = \"0.0.1\""));
    }
}
