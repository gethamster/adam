//! Scaffolds a standalone adam extension crate (eve
//! `setup/scaffold/create/extension.ts`).
//!
//! This is the setup wizard's path to the same end state
//! `crates/adam-extension/src/init.rs`'s `init_extension` produces for
//! `adam extension init`: an `extension/extension.rs`, a `Cargo.toml` with
//! the `[package.metadata.adam.extension]` marker, and the crate's ignore
//! file. It is not the same *code path* — `adam-extension` is not a
//! dependency of this crate (see `SHARED.md`'s dependency rule), and this
//! version additionally supports the wizard's overwrite-tracking and
//! ancestor-workspace-membership concerns eve's `scaffoldExtensionProject`
//! has and the standalone CLI command does not.

use std::path::{Path, PathBuf};

use minijinja::{Environment, context};

use super::project::{resolve_adam_rust_version, resolve_adam_version};
use crate::path_exists::path_exists;
use crate::primitives::cargo::{CargoStrategy, PackageManagerStrategy};
use crate::scaffold::create_in_place::blocking_create_in_place_entries;
use crate::scaffold::distribution::adam_crate_dependency;
use crate::scaffold::files::{WriteFileOptions, write_text_file};
use crate::scaffold::workspace_root::{
    WorkspaceRootMutation, apply_workspace_configuration, patch_workspace_root_manifest,
};
use crate::state::CURRENT_DIRECTORY_PROJECT_NAME;
use crate::{SetupError, SetupResult};

const CARGO_TOML_TEMPLATE: &str =
    include_str!("../../../templates/scaffold/create/extension/Cargo.toml.jinja");
const EXTENSION_RS_TEMPLATE: &str =
    include_str!("../../../templates/scaffold/create/extension/extension.rs.jinja");
const AGENTS_MD_TEMPLATE: &str =
    include_str!("../../../templates/scaffold/create/extension/AGENTS.md.jinja");
const CLAUDE_MD_TEMPLATE: &str = include_str!("../../../templates/scaffold/create/CLAUDE.md.jinja");
const GITIGNORE_TEMPLATE: &str =
    include_str!("../../../templates/scaffold/create/extension/gitignore.jinja");

fn build_environment() -> SetupResult<Environment<'static>> {
    let mut env = Environment::new();
    for (name, source) in [
        ("Cargo.toml", CARGO_TOML_TEMPLATE),
        ("extension.rs", EXTENSION_RS_TEMPLATE),
    ] {
        env.add_template(name, source)
            .map_err(|error| SetupError::message(format!("{name}: {error}")))?;
    }
    Ok(env)
}

fn template_files(
    env: &Environment<'_>,
    app_name: &str,
    adam_version: &str,
    rust_version: &str,
    root_only: bool,
) -> SetupResult<Vec<(String, String)>> {
    let render = |name: &str| -> SetupResult<String> {
        env.get_template(name)
            .and_then(|template| {
                template.render(context! {
                    app_name => app_name,
                    adam_dependency => adam_crate_dependency("adam", adam_version, None),
                    adam_build_dependency =>
                        adam_crate_dependency("adam-build", adam_version, None),
                    adam_macros_dependency =>
                        adam_crate_dependency("adam-macros", adam_version, None),
                    rust_version => rust_version,
                    root_only => root_only,
                })
            })
            .map_err(|error| SetupError::message(format!("render {name}: {error}")))
    };
    let mut files = vec![
        (
            "extension/extension.rs".to_string(),
            render("extension.rs")?,
        ),
        ("AGENTS.md".to_string(), AGENTS_MD_TEMPLATE.to_string()),
        ("CLAUDE.md".to_string(), CLAUDE_MD_TEMPLATE.to_string()),
        (".gitignore".to_string(), GITIGNORE_TEMPLATE.to_string()),
        ("Cargo.toml".to_string(), render("Cargo.toml")?),
    ];
    files.extend(CargoStrategy.scaffold_files());
    Ok(files)
}

async fn assert_can_create_in_place(
    target_root: &Path,
    overwrite_existing: bool,
) -> SetupResult<()> {
    if !path_exists(target_root).await {
        return Ok(());
    }
    let mut entries = tokio::fs::read_dir(target_root)
        .await
        .map_err(|error| SetupError::io(format!("read {}", target_root.display()), error))?;
    let mut names = Vec::new();
    while let Some(entry) = entries
        .next_entry()
        .await
        .map_err(|error| SetupError::io(format!("read {}", target_root.display()), error))?
    {
        names.push(entry.file_name().to_string_lossy().into_owned());
    }
    let blocking = blocking_create_in_place_entries(&names);
    if !blocking.is_empty() && !overwrite_existing {
        let mut sorted = blocking;
        sorted.sort();
        let visible = sorted
            .iter()
            .take(5)
            .cloned()
            .collect::<Vec<_>>()
            .join(", ");
        let suffix = if sorted.len() > 5 {
            format!(", and {} more", sorted.len() - 5)
        } else {
            String::new()
        };
        return Err(SetupError::message(format!(
            "Cannot create project in current directory because it is not empty. Found: {visible}{suffix}. Use an empty directory."
        )));
    }
    Ok(())
}

/// Options for [`scaffold_extension_project`].
pub struct ScaffoldExtensionProjectOptions<'a> {
    pub project_name: &'a str,
    pub target_directory: Option<&'a Path>,
    pub overwrite_existing: bool,
    pub on_overwrite_file: Option<&'a mut dyn FnMut(&Path)>,
    pub adam_version: Option<&'a str>,
    pub workspace_probe_directory: Option<&'a Path>,
    pub workspace_root_mutations: Option<&'a mut Vec<WorkspaceRootMutation>>,
}

/// Scaffolds a standalone adam extension crate: `extension/extension.rs`,
/// package metadata, and no sample contributions — authors add tools,
/// channels, connections, etc. under `extension/` themselves (eve
/// `scaffoldExtensionProject`).
pub async fn scaffold_extension_project(
    options: ScaffoldExtensionProjectOptions<'_>,
) -> SetupResult<PathBuf> {
    let base = match options.target_directory {
        Some(dir) => dir.to_path_buf(),
        None => std::env::current_dir()
            .map_err(|error| SetupError::io("read current directory", error))?,
    };
    let target_root = std::path::absolute(base.join(options.project_name))
        .map_err(|error| SetupError::io("resolve target directory", error))?;
    let create_in_place = options.project_name == CURRENT_DIRECTORY_PROJECT_NAME;

    let workspace_probe_root = options
        .workspace_probe_directory
        .map(Path::to_path_buf)
        .unwrap_or_else(|| target_root.clone());
    // See `scaffold::create::project::scaffold_base_project`'s identical comment:
    // `apply_workspace_configuration` below unconditionally claims this path in any ancestor
    // workspace it finds, so `root_only` needs that eventual membership, not whether the
    // workspace's glob already matches today.
    let workspace_member = crate::primitives::cargo::has_ancestor_workspace(&workspace_probe_root);

    if create_in_place {
        assert_can_create_in_place(&target_root, options.overwrite_existing).await?;
    } else if path_exists(&target_root).await {
        return Err(SetupError::message(format!(
            "Cannot create project because \"{}\" already exists.",
            target_root.display()
        )));
    }

    let app_name = target_root
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    let adam_version = resolve_adam_version(options.adam_version)?;
    let rust_version = resolve_adam_rust_version()?;

    tokio::fs::create_dir_all(&target_root)
        .await
        .map_err(|error| SetupError::io(format!("create {}", target_root.display()), error))?;

    let env = build_environment()?;
    let mut on_overwrite_file = options.on_overwrite_file;
    for (relative_path, content) in template_files(
        &env,
        &app_name,
        &adam_version,
        &rust_version,
        !workspace_member,
    )? {
        let file_path = target_root.join(&relative_path);
        let existed = path_exists(&file_path).await;
        write_text_file(
            &file_path,
            &content,
            WriteFileOptions {
                force: create_in_place && options.overwrite_existing,
            },
        )
        .await?;
        if existed && let Some(callback) = on_overwrite_file.as_deref_mut() {
            callback(&file_path);
        }
    }

    apply_workspace_configuration(
        &target_root,
        Some(&workspace_probe_root),
        options.workspace_root_mutations,
    )
    .await?;
    // Extensions do not depend on `ai`-equivalent runtime deps; only
    // reconcile `rust-version` on a workspace root when the crate is a
    // member (eve's own comment on this call, adapted).
    patch_workspace_root_manifest(&workspace_probe_root, Some(&rust_version)).await?;

    Ok(target_root)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn scaffolds_a_fresh_extension_project() {
        let dir = tempfile::tempdir().expect("tempdir");
        let target_root = scaffold_extension_project(ScaffoldExtensionProjectOptions {
            project_name: "acme-crm",
            target_directory: Some(dir.path()),
            overwrite_existing: false,
            on_overwrite_file: None,
            adam_version: Some("1.2.3"),
            workspace_probe_directory: None,
            workspace_root_mutations: None,
        })
        .await
        .expect("scaffold");
        assert!(target_root.join("extension/extension.rs").exists());
        assert!(target_root.join("Cargo.toml").exists());
        assert!(target_root.join("rust-toolchain.toml").exists());
        let cargo_toml = std::fs::read_to_string(target_root.join("Cargo.toml")).expect("read");
        assert!(cargo_toml.contains("name = \"acme-crm\""));
        assert!(cargo_toml.contains("links = \"acme-crm\""));
        assert!(
            cargo_toml.contains(
                "adam = { git = \"https://github.com/gethamster/adam\", tag = \"v1.2.3\" }"
            )
        );
    }

    #[tokio::test]
    async fn refuses_an_existing_target_directory() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir_all(dir.path().join("acme-crm")).expect("mkdir");
        let error = scaffold_extension_project(ScaffoldExtensionProjectOptions {
            project_name: "acme-crm",
            target_directory: Some(dir.path()),
            overwrite_existing: false,
            on_overwrite_file: None,
            adam_version: Some("1.0.0"),
            workspace_probe_directory: None,
            workspace_root_mutations: None,
        })
        .await
        .expect_err("refused");
        assert!(error.to_string().contains("already exists"));
    }

    #[tokio::test]
    async fn scaffolds_in_place_over_harmless_entries() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join(".gitkeep"), "").expect("seed");
        let target_root = scaffold_extension_project(ScaffoldExtensionProjectOptions {
            project_name: CURRENT_DIRECTORY_PROJECT_NAME,
            target_directory: Some(dir.path()),
            overwrite_existing: false,
            on_overwrite_file: None,
            adam_version: Some("1.0.0"),
            workspace_probe_directory: None,
            workspace_root_mutations: None,
        })
        .await
        .expect("scaffold");
        assert!(target_root.join("Cargo.toml").exists());
    }
}
