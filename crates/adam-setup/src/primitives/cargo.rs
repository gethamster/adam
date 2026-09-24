//! The cargo package-manager strategy (eve `setup/primitives/pm/pnpm.ts`,
//! `pm/npm.ts`, `pm/yarn.ts`, `pm/bun.ts`, `pm/shared.ts`, `pm/types.ts` and
//! `setup/primitives/run-pnpm.ts`, collapsed onto cargo).
//!
//! eve keeps one strategy per package manager because process lifecycle and
//! output handling are shared while arguments, executable resolution and
//! manager-owned project files differ. adam has exactly one package manager,
//! so the strategy is a single value — but the seam stays, because the same
//! four questions still have to be answered: which executable, which install
//! arguments, which per-project configuration, and which dev arguments.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::env::Env;
use crate::package_manager::PackageManagerKind;
use crate::path_exists::path_exists_sync;
use crate::{SetupError, SetupResult};

/// Executable and arguments used to invoke the package manager.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackageManagerInvocation {
    pub command: String,
    pub args: Vec<String>,
}

/// Files changed while applying package-manager-owned project configuration.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PackageManagerConfigurationResult {
    pub files_skipped: Vec<String>,
    pub files_written: Vec<String>,
}

/// Context for manager-owned project configuration.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PackageManagerConfigurationOptions {
    /// Final project path used to discover ancestor workspaces. This differs
    /// from `project_root` only when a scaffold is staged in a temporary
    /// directory before being moved into place.
    pub workspace_probe_root: Option<PathBuf>,
    /// Whether an ancestor cargo workspace's `members`/`exclude` globs claim
    /// this project, including any membership pattern the caller has already
    /// added on this project's behalf. Only meaningful when an ancestor
    /// workspace exists at all.
    pub workspace_member: bool,
}

/// Knobs for one setup-owned install.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PackageManagerInstallOptions {
    /// Automatically accepts package-manager prompts during setup-owned installs.
    pub auto_approve: bool,
    /// Ignores a lockfile's minimum release age policy for this install.
    pub bypass_minimum_release_age: bool,
    /// Resolves the project standalone even when an ancestor workspace exists.
    pub ignore_workspace: bool,
    /// Requests verbose output for a live progress display.
    pub progress_details: bool,
}

/// Package-manager-specific command and generated-project behavior.
pub trait PackageManagerStrategy: Send + Sync {
    /// Package manager represented by this strategy.
    fn kind(&self) -> PackageManagerKind;
    /// Manager-owned files included when creating a fresh project.
    fn scaffold_files(&self) -> BTreeMap<String, String>;
    /// Adds or reconciles manager-owned configuration in an existing project.
    fn apply_project_configuration(
        &self,
        project_root: &Path,
        options: &PackageManagerConfigurationOptions,
    ) -> SetupResult<PackageManagerConfigurationResult>;
    /// Arguments that run the project-local adam development command.
    fn dev_arguments(&self) -> Vec<String>;
    /// Arguments that install project dependencies.
    fn install_arguments(&self, options: PackageManagerInstallOptions) -> Vec<String>;
    /// Adds any project-scoping arguments required before command execution.
    fn prepare_arguments(&self, project_root: &Path, args: &[String]) -> Vec<String>;
    /// Resolves the executable exposed by the current host environment.
    fn resolve_invocation(&self, args: &[String], env: &dyn Env) -> PackageManagerInvocation;
}

/// The `rust-toolchain.toml` a fresh adam project pins itself with.
pub const RUST_TOOLCHAIN_PATH: &str = "rust-toolchain.toml";

/// The `[workspace]` stanza that detaches a crate from an ancestor workspace
/// that does not claim it. cargo has no `--ignore-workspace` flag; an empty
/// `[workspace]` table in the crate's own manifest is the supported way to say
/// "this crate is its own workspace root", which is exactly what eve's
/// `ignoreWorkspace` means for pnpm.
pub const DETACHED_WORKSPACE_STANZA: &str = "\n[workspace]\n";

/// The cargo strategy.
#[derive(Debug, Default, Clone, Copy)]
pub struct CargoStrategy;

/// The strategy that owns command and project-file behavior for `kind`
/// (eve `getPackageManagerStrategy`).
pub fn get_package_manager_strategy(
    kind: PackageManagerKind,
) -> &'static dyn PackageManagerStrategy {
    match kind {
        PackageManagerKind::Cargo => &CargoStrategy,
    }
}

impl PackageManagerStrategy for CargoStrategy {
    fn kind(&self) -> PackageManagerKind {
        PackageManagerKind::Cargo
    }

    fn scaffold_files(&self) -> BTreeMap<String, String> {
        BTreeMap::from([(
            RUST_TOOLCHAIN_PATH.to_string(),
            format!(
                "[toolchain]\nchannel = \"{}\"\nprofile = \"minimal\"\ncomponents = [\"rustfmt\", \"clippy\"]\n",
                crate::toolchain::REQUIRED_RUST_VERSION
            ),
        )])
    }

    fn apply_project_configuration(
        &self,
        project_root: &Path,
        options: &PackageManagerConfigurationOptions,
    ) -> SetupResult<PackageManagerConfigurationResult> {
        let mut result = PackageManagerConfigurationResult::default();
        let probe_root = options
            .workspace_probe_root
            .clone()
            .unwrap_or_else(|| project_root.to_path_buf());
        let manifest = project_root.join("Cargo.toml");
        let Ok(text) = std::fs::read_to_string(&manifest) else {
            result.files_skipped.push("Cargo.toml".to_string());
            return Ok(result);
        };
        // Only detach when an ancestor workspace exists but does not (still)
        // claim this crate; otherwise cargo's own workspace resolution is
        // correct, and a second `[workspace]` table here would conflict with
        // the membership the caller just secured.
        if !has_ancestor_workspace(&probe_root)
            || options.workspace_member
            || text.contains("[workspace]")
        {
            result.files_skipped.push("Cargo.toml".to_string());
            return Ok(result);
        }
        std::fs::write(&manifest, format!("{text}{DETACHED_WORKSPACE_STANZA}"))
            .map_err(|error| SetupError::io(format!("write {}", manifest.display()), error))?;
        result.files_written.push("Cargo.toml".to_string());
        Ok(result)
    }

    fn dev_arguments(&self) -> Vec<String> {
        vec!["run".to_string(), "--".to_string(), "dev".to_string()]
    }

    fn install_arguments(&self, options: PackageManagerInstallOptions) -> Vec<String> {
        // Never `--locked`: a setup-owned install must update an existing
        // lockfile after scaffolded dependencies change (eve installs with
        // `--no-frozen-lockfile`). cargo has no release-age policy or prompts,
        // so `bypass_minimum_release_age` and `auto_approve` add nothing.
        let mut args = vec!["fetch".to_string()];
        if options.progress_details {
            args.push("--verbose".to_string());
        }
        args
    }

    fn prepare_arguments(&self, project_root: &Path, args: &[String]) -> Vec<String> {
        let manifest = project_root.join("Cargo.toml");
        if !path_exists_sync(&manifest) {
            return args.to_vec();
        }
        // cargo already resolves the manifest from the cwd; naming it makes the
        // invocation independent of how the child inherits its directory.
        let mut prepared = args.to_vec();
        if !prepared.iter().any(|arg| arg == "--manifest-path") {
            prepared.push("--manifest-path".to_string());
            prepared.push(manifest.display().to_string());
        }
        prepared
    }

    fn resolve_invocation(&self, args: &[String], env: &dyn Env) -> PackageManagerInvocation {
        // cargo exports `CARGO` when it runs a binary; honouring it preserves
        // toolchain interposition (rustup shims, a vendored cargo in CI),
        // exactly as eve preserves `npm_execpath`.
        let command = env
            .var("CARGO")
            .filter(|path| !path.is_empty())
            .unwrap_or_else(|| "cargo".to_string());
        PackageManagerInvocation {
            command,
            args: args.to_vec(),
        }
    }
}

/// Whether any ancestor directory declares a cargo workspace
/// (eve `hasAncestorPnpmWorkspace`).
pub fn has_ancestor_workspace(project_root: &Path) -> bool {
    let mut directory = project_root.parent().map(Path::to_path_buf);
    while let Some(current) = directory {
        let manifest = current.join("Cargo.toml");
        if let Ok(text) = std::fs::read_to_string(&manifest)
            && text.contains("[workspace]")
        {
            return true;
        }
        directory = match current.parent() {
            Some(parent) if parent != current => Some(parent.to_path_buf()),
            _ => None,
        };
    }
    false
}

/// The command that asks cargo which crates the ancestor workspace claims
/// (eve `PNPM_WORKSPACE_MEMBERSHIP_ARGUMENTS`).
pub fn workspace_membership_arguments() -> Vec<String> {
    vec![
        "metadata".to_string(),
        "--no-deps".to_string(),
        "--format-version".to_string(),
        "1".to_string(),
    ]
}

/// Whether the ancestor workspace's member list claims `project_root`
/// (eve `pnpmWorkspaceClaimsProject`). `None` means the output could not be
/// recognized, which callers must keep distinct from a definite "no".
pub fn workspace_claims_project(stdout: &str, project_root: &Path) -> Option<bool> {
    let metadata: serde_json::Value = serde_json::from_str(stdout).ok()?;
    let members = metadata.get("workspace_members")?.as_array()?;
    let packages = metadata.get("packages")?.as_array()?;
    let wanted = std::path::absolute(project_root).unwrap_or_else(|_| project_root.to_path_buf());
    let claimed = packages.iter().any(|package| {
        let Some(id) = package.get("id").and_then(serde_json::Value::as_str) else {
            return false;
        };
        if !members.iter().any(|member| member.as_str() == Some(id)) {
            return false;
        }
        package
            .get("manifest_path")
            .and_then(serde_json::Value::as_str)
            .and_then(|path| Path::new(path).parent().map(Path::to_path_buf))
            .is_some_and(|directory| directory == wanted)
    });
    Some(claimed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::MapEnv;

    /// eve: "updates an existing lockfile after scaffolded dependencies change".
    #[test]
    fn install_arguments_update_an_existing_lockfile() {
        let args = CargoStrategy.install_arguments(PackageManagerInstallOptions::default());
        assert_eq!(args, vec!["fetch".to_string()]);
    }

    #[test]
    fn install_arguments_ignore_the_release_age_and_prompt_knobs() {
        let args = CargoStrategy.install_arguments(PackageManagerInstallOptions {
            auto_approve: true,
            bypass_minimum_release_age: true,
            ..PackageManagerInstallOptions::default()
        });
        assert_eq!(args, vec!["fetch".to_string()]);
    }

    /// eve: "requests npm output before registry operations complete".
    #[test]
    fn install_arguments_ask_for_detail_when_a_progress_display_is_live() {
        let args = CargoStrategy.install_arguments(PackageManagerInstallOptions {
            progress_details: true,
            ..PackageManagerInstallOptions::default()
        });
        assert!(args.contains(&"--verbose".to_string()));
    }

    /// eve: "prefers the active pnpm npm_execpath over PNPM_HOME" and "uses
    /// PATH pnpm under pnpm when npm_execpath is not available" (cargo's
    /// `CARGO`, then `cargo` on PATH).
    #[test]
    fn resolve_invocation_prefers_the_launching_cargo() {
        let invocation =
            CargoStrategy.resolve_invocation(&[], &MapEnv::new().with("CARGO", "/rustup/cargo"));
        assert_eq!(invocation.command, "/rustup/cargo");
        let fallback = CargoStrategy.resolve_invocation(&[], &MapEnv::new());
        assert_eq!(fallback.command, "cargo");
    }

    #[test]
    fn prepare_arguments_names_the_manifest_when_one_exists() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("Cargo.toml"), "[package]\n").expect("write");
        let args = CargoStrategy.prepare_arguments(dir.path(), &["fetch".to_string()]);
        assert_eq!(args[0], "fetch");
        assert_eq!(args[1], "--manifest-path");
    }

    #[test]
    fn prepare_arguments_leaves_args_alone_without_a_manifest() {
        let dir = tempfile::tempdir().expect("tempdir");
        let args = CargoStrategy.prepare_arguments(dir.path(), &["fetch".to_string()]);
        assert_eq!(args, vec!["fetch".to_string()]);
    }

    #[test]
    fn detaches_a_crate_an_ancestor_workspace_does_not_claim() {
        let root = tempfile::tempdir().expect("tempdir");
        std::fs::write(
            root.path().join("Cargo.toml"),
            "[workspace]\nmembers = []\n",
        )
        .expect("write");
        let project = root.path().join("agent");
        std::fs::create_dir_all(&project).expect("mkdir");
        std::fs::write(project.join("Cargo.toml"), "[package]\nname = \"agent\"\n").expect("write");
        let result = CargoStrategy
            .apply_project_configuration(&project, &PackageManagerConfigurationOptions::default())
            .expect("configure");
        assert_eq!(result.files_written, vec!["Cargo.toml".to_string()]);
        let text = std::fs::read_to_string(project.join("Cargo.toml")).expect("read");
        assert!(text.contains("[workspace]"));
    }

    #[test]
    fn leaves_a_standalone_crate_alone() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("Cargo.toml"), "[package]\nname = \"a\"\n").expect("write");
        let result = CargoStrategy
            .apply_project_configuration(dir.path(), &PackageManagerConfigurationOptions::default())
            .expect("configure");
        assert!(result.files_written.is_empty());
        assert_eq!(result.files_skipped, vec!["Cargo.toml".to_string()]);
    }

    #[test]
    fn workspace_claims_project_reads_cargo_metadata() {
        let stdout = serde_json::json!({
            "workspace_members": ["agent 0.1.0 (path+file:///w/agent)"],
            "packages": [{
                "id": "agent 0.1.0 (path+file:///w/agent)",
                "manifest_path": "/w/agent/Cargo.toml"
            }]
        })
        .to_string();
        assert_eq!(
            workspace_claims_project(&stdout, Path::new("/w/agent")),
            Some(true)
        );
        assert_eq!(
            workspace_claims_project(&stdout, Path::new("/w/other")),
            Some(false)
        );
    }

    #[test]
    fn workspace_claims_project_reports_unrecognized_output() {
        assert_eq!(workspace_claims_project("not json", Path::new("/w")), None);
        assert_eq!(workspace_claims_project("{}", Path::new("/w")), None);
    }

    #[test]
    fn detects_an_ancestor_workspace() {
        let root = tempfile::tempdir().expect("tempdir");
        std::fs::write(root.path().join("Cargo.toml"), "[workspace]\n").expect("write");
        let project = root.path().join("agent");
        std::fs::create_dir_all(&project).expect("mkdir");
        assert!(has_ancestor_workspace(&project));
    }
}
