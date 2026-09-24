//! Adds an adam agent to an existing crate (eve
//! `setup/scaffold/create/add-to-project.ts`).
//!
//! eve's version merges eve into an existing npm package that is not yet an
//! eve project (a plain Next.js app gains `agent/` files and dependencies in
//! its existing `package.json`). adam's closest equivalent is merging adam
//! into an existing cargo crate that is not yet an adam agent: writing
//! `agent/agent.rs` + `agent/instructions.md`, adding the `adam` dependency
//! (which is what marks the crate as an adam application for
//! `adam-discover`), the runtime crates the agent macros expand against (eve's
//! `ai`/`zod`/`@vercel/connect`), and `adam-build` as a build-dependency, and
//! reconciling `rust-version`.
//!
//! A cargo agent additionally needs a build script that links the `agent/`
//! tree and a binary that starts with `adam::main!()`. Neither has an eve
//! counterpart (eve's runtime discovers `agent/` itself), so the host crate's
//! own `build.rs`/`src/main.rs` are never overwritten (eve likewise leaves
//! `tsconfig.json`/scripts/ignore files untouched): a missing `build.rs` is
//! written, and anything left for the user to wire is returned as
//! [`AddAgentToProjectResult::manual_steps`].

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use toml_edit::{DocumentMut, Item};

use super::project::{
    BUILD_RS, SCAFFOLD_RUNTIME_DEPENDENCIES, adam_dependency_values, agent_template_files,
    resolve_adam_rust_version, resolve_adam_version,
};
use crate::path_exists::path_exists;
use crate::scaffold::files::{WriteFileOptions, write_text_file};
use crate::scaffold::update::manifest::{ManifestPatch, patch_cargo_manifest};
use crate::scaffold::workspace_root::{
    WorkspaceRootMutation, apply_workspace_configuration, is_workspace_member,
    patch_workspace_root_manifest,
};
use crate::toolchain::RustToolchainOverride;
use crate::{SetupError, SetupResult};

/// Options for [`add_agent_to_project`].
pub struct AddAgentToProjectOptions<'a> {
    pub project_root: &'a Path,
    pub model: &'a str,
    pub reasoning: Option<&'a str>,
    pub adam_version: Option<&'a str>,
    /// Local adam checkout root (`--adam-path`): when set, `adam`/`adam-build`
    /// are added by path under this root instead of by version. Additive, as
    /// on [`super::project::ScaffoldBaseProjectOptions::adam_path`].
    pub adam_path: Option<&'a str>,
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
    /// Wiring adam cannot do without overwriting the host crate's own files
    /// (an existing `build.rs` or `src/main.rs` that does not start adam).
    pub manual_steps: Vec<String>,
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

async fn file_contains(path: &Path, needle: &str) -> bool {
    tokio::fs::read_to_string(path)
        .await
        .is_ok_and(|content| content.contains(needle))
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

    let mut files = agent_template_files(options.model, options.reasoning, options.byok_provider)?;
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
    let (adam_dependency, adam_build_dependency) =
        adam_dependency_values(&adam_version, options.adam_path);

    let mut manual_steps = Vec::new();
    let build_script = options.project_root.join("build.rs");
    if !path_exists(&build_script).await {
        files.insert("build.rs".to_string(), BUILD_RS.to_string());
    } else if !file_contains(&build_script, "adam_build::agent").await {
        manual_steps.push("Call `adam_build::agent();` from your build.rs.".to_string());
    }
    if !file_contains(&options.project_root.join("src/main.rs"), "adam::main!").await {
        manual_steps.push("Start the agent binary with `adam::main!();`.".to_string());
    }

    let mut files_written = Vec::new();
    for (relative_path, content) in &files {
        let file_path = options.project_root.join(relative_path);
        write_text_file(&file_path, content, WriteFileOptions::default()).await?;
        files_written.push(file_path);
    }

    let mut dependency_values = BTreeMap::new();
    if !has_declared_dependency(&document, "adam") {
        dependency_values.insert("adam".to_string(), adam_dependency);
    }
    for (name, value) in SCAFFOLD_RUNTIME_DEPENDENCIES {
        if !has_declared_dependency(&document, name) {
            dependency_values.insert((*name).to_string(), (*value).to_string());
        }
    }
    let mut build_dependency_values = BTreeMap::new();
    if !has_declared_dependency(&document, "adam-build") {
        build_dependency_values.insert("adam-build".to_string(), adam_build_dependency);
    }
    let mut dependencies_added: Vec<String> = dependency_values
        .keys()
        .chain(build_dependency_values.keys())
        .cloned()
        .collect();
    dependencies_added.sort();

    let workspace_member = is_workspace_member(options.project_root);
    let patch_result = patch_cargo_manifest(
        &manifest_path,
        &ManifestPatch {
            dependency_values: (!dependency_values.is_empty()).then_some(dependency_values),
            build_dependency_values: (!build_dependency_values.is_empty())
                .then_some(build_dependency_values),
            rust_version_requirement: (!workspace_member).then(|| rust_version.clone()),
            ..ManifestPatch::default()
        },
    )
    .await?;

    let workspace_configuration =
        apply_workspace_configuration(options.project_root, None, options.workspace_root_mutations)
            .await?;
    // A workspace member's own `rust-version` was left alone above; the ancestor workspace root
    // is the one that needs reconciling instead (eve `patchWorkspaceRootPackageJson`).
    let (root_manifest_path, root_patch_result) =
        patch_workspace_root_manifest(options.project_root, Some(&rust_version)).await?;

    let mut configuration_files_changed = Vec::new();
    if patch_result.changed {
        configuration_files_changed.push(manifest_path);
    }
    configuration_files_changed.extend(workspace_configuration.files_written);
    configuration_files_changed.extend(root_manifest_path);

    Ok(AddAgentToProjectResult {
        files_written,
        configuration_files_changed,
        dependencies_added,
        rust_version_override: patch_result
            .rust_version_override
            .or(root_patch_result.rust_version_override),
        manual_steps,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options(root: &Path) -> AddAgentToProjectOptions<'_> {
        AddAgentToProjectOptions {
            project_root: root,
            model: "anthropic/claude-sonnet-5",
            reasoning: None,
            adam_version: Some("1.2.3"),
            adam_path: None,
            byok_provider: false,
            workspace_root_mutations: None,
        }
    }

    fn seed(dir: &tempfile::TempDir, manifest: &str) {
        std::fs::write(dir.path().join("Cargo.toml"), manifest).expect("seed");
    }

    fn manifest(dir: &tempfile::TempDir) -> toml::Value {
        toml::from_str(&std::fs::read_to_string(dir.path().join("Cargo.toml")).expect("read"))
            .expect("valid toml")
    }

    /// Regression: adding an agent to an existing crate that is already a member of an ancestor
    /// cargo workspace used to reconcile `rust-version` nowhere at all — not on the member's own
    /// manifest (correctly skipped, since a member inherits the workspace's toolchain) and not on
    /// the ancestor's either, unlike the fresh-scaffold path
    /// ([`crate::scaffold::create::project::scaffold_base_project`]), which already calls
    /// `patch_workspace_root_manifest`.
    #[tokio::test]
    async fn adding_to_an_ancestor_workspace_member_reconciles_the_ancestors_rust_version() {
        let root = tempfile::tempdir().expect("tempdir");
        std::fs::write(
            root.path().join("Cargo.toml"),
            "[workspace]\nmembers = [\"host\"]\n",
        )
        .expect("seed root");
        let project_root = root.path().join("host");
        std::fs::create_dir_all(&project_root).expect("mkdir");
        std::fs::write(
            project_root.join("Cargo.toml"),
            "[package]\nname = \"host\"\nversion = \"0.1.0\"\n",
        )
        .expect("seed host");

        let result = add_agent_to_project(options(&project_root))
            .await
            .expect("add");

        let root_manifest = root.path().join("Cargo.toml");
        assert!(
            result.configuration_files_changed.contains(&root_manifest),
            "{result:?}"
        );
        let root_text = std::fs::read_to_string(&root_manifest).expect("read root");
        assert!(root_text.contains("rust-version"), "{root_text}");
        // The member's own manifest still declares no `rust-version`: it inherits the
        // ancestor's.
        let child_text: toml::Value = toml::from_str(
            &std::fs::read_to_string(project_root.join("Cargo.toml")).expect("read"),
        )
        .expect("valid toml");
        assert!(
            child_text
                .get("package")
                .and_then(|package| package.get("rust-version"))
                .is_none()
        );
    }

    #[tokio::test]
    async fn adds_the_agent_files_and_dependencies() {
        let dir = tempfile::tempdir().expect("tempdir");
        seed(&dir, "[package]\nname = \"host\"\n");
        let result = add_agent_to_project(options(dir.path()))
            .await
            .expect("add");
        assert!(dir.path().join("agent/agent.rs").exists());
        assert!(dir.path().join("agent/instructions.md").exists());
        assert_eq!(
            std::fs::read_to_string(dir.path().join("build.rs")).expect("build.rs"),
            BUILD_RS
        );
        assert_eq!(
            result.dependencies_added,
            [
                "adam",
                "adam-build",
                "anyhow",
                "schemars",
                "serde",
                "serde_json"
            ]
        );
        let manifest = manifest(&dir);
        assert_eq!(
            manifest["dependencies"]["adam"]["git"].as_str(),
            Some("https://github.com/gethamster/adam")
        );
        assert_eq!(
            manifest["dependencies"]["adam"]["tag"].as_str(),
            Some("v1.2.3")
        );
        // `build.rs` cannot see dev-dependencies.
        assert_eq!(
            manifest["build-dependencies"]["adam-build"]["tag"].as_str(),
            Some("v1.2.3")
        );
        assert!(manifest.get("dev-dependencies").is_none());
        assert_eq!(
            manifest["dependencies"]["serde"]["features"][0].as_str(),
            Some("derive")
        );
        assert_eq!(
            result.manual_steps,
            ["Start the agent binary with `adam::main!();`."]
        );
    }

    #[tokio::test]
    async fn an_adam_path_adds_path_dependencies() {
        let dir = tempfile::tempdir().expect("tempdir");
        seed(&dir, "[package]\nname = \"host\"\n");
        add_agent_to_project(AddAgentToProjectOptions {
            adam_path: Some("/checkout"),
            ..options(dir.path())
        })
        .await
        .expect("add");
        let manifest = manifest(&dir);
        assert_eq!(
            manifest["dependencies"]["adam"]["path"].as_str(),
            Some("/checkout/crates/adam")
        );
        assert_eq!(
            manifest["build-dependencies"]["adam-build"]["path"].as_str(),
            Some("/checkout/crates/adam-build")
        );
    }

    #[tokio::test]
    async fn leaves_the_host_build_script_and_main_untouched() {
        let dir = tempfile::tempdir().expect("tempdir");
        seed(&dir, "[package]\nname = \"host\"\n");
        std::fs::write(dir.path().join("build.rs"), "fn main() {}\n").expect("build.rs");
        std::fs::create_dir_all(dir.path().join("src")).expect("src");
        std::fs::write(dir.path().join("src/main.rs"), "adam::main!();\n").expect("main");
        let result = add_agent_to_project(options(dir.path()))
            .await
            .expect("add");
        assert_eq!(
            std::fs::read_to_string(dir.path().join("build.rs")).expect("build.rs"),
            "fn main() {}\n"
        );
        assert!(!result.files_written.contains(&dir.path().join("build.rs")));
        assert_eq!(
            result.manual_steps,
            ["Call `adam_build::agent();` from your build.rs."]
        );
    }

    #[tokio::test]
    async fn refuses_a_missing_manifest() {
        let dir = tempfile::tempdir().expect("tempdir");
        let error = add_agent_to_project(options(dir.path()))
            .await
            .expect_err("refused");
        assert!(error.to_string().contains("has no Cargo.toml"));
    }

    #[tokio::test]
    async fn refuses_when_the_agent_directory_already_exists() {
        let dir = tempfile::tempdir().expect("tempdir");
        seed(&dir, "[package]\nname = \"host\"\n");
        std::fs::create_dir_all(dir.path().join("agent")).expect("mkdir");
        let error = add_agent_to_project(options(dir.path()))
            .await
            .expect_err("refused");
        assert!(error.to_string().contains("agent/"));
        assert!(!dir.path().join("build.rs").exists());
    }

    #[tokio::test]
    async fn leaves_an_already_declared_dependency_untouched() {
        let dir = tempfile::tempdir().expect("tempdir");
        seed(
            &dir,
            "[package]\nname = \"host\"\n\n[dependencies]\nadam = \"0.0.1\"\nserde = \"1\"\n",
        );
        let result = add_agent_to_project(options(dir.path()))
            .await
            .expect("add");
        assert_eq!(
            result.dependencies_added,
            ["adam-build", "anyhow", "schemars", "serde_json"]
        );
        let manifest = manifest(&dir);
        assert_eq!(manifest["dependencies"]["adam"].as_str(), Some("0.0.1"));
        assert_eq!(manifest["dependencies"]["serde"].as_str(), Some("1"));
    }
}
