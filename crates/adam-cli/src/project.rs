//! Project resolution and cargo helpers shared by the commands.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use adam_discover::DiscoverContext;
use adam_discover::error::DiscoverError;
use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::project::{ResolvedDiscoveryProject, resolve_discovery_project};
use adam_discover::project_source::DiskProjectSource;
use anyhow::{Context, anyhow};

/// Resolves the agent project owning `start_path`. The error is [`DiscoverError`] underneath
/// (`anyhow::Error::downcast_ref`), so [`find_application_root`] can tell "no enclosing project"
/// apart from an unexpected discovery failure.
pub fn resolve_project(start_path: &str) -> anyhow::Result<ResolvedDiscoveryProject> {
    let grammar = ModuleGrammar::rust();
    let source = DiskProjectSource;
    resolve_discovery_project(DiscoverContext::new(&source, &grammar), start_path)
        .map_err(anyhow::Error::from)
}

/// Finds the nearest enclosing adam application, or `None` outside of one
/// (`cli/application-root.ts`'s `findCliApplicationRoot`). An unexpected discovery failure (not
/// "no project here") still propagates.
pub fn find_application_root(start_path: &str) -> anyhow::Result<Option<String>> {
    match resolve_project(start_path) {
        Ok(project) => Ok(Some(project.app_root)),
        Err(error)
            if error
                .downcast_ref::<DiscoverError>()
                .is_some_and(|error| matches!(error, DiscoverError::ProjectResolution(_))) =>
        {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

/// Uses the nearest enclosing adam application, or preserves `start_path` when there is none
/// (`cli/application-root.ts`'s `resolveCliApplicationRoot`).
pub fn resolve_application_root(start_path: &str) -> anyhow::Result<String> {
    Ok(find_application_root(start_path)?.unwrap_or_else(|| lexically_resolve(start_path)))
}

/// The absolute form of `path` without touching the filesystem (eve `resolve(cwd)`; adam has no
/// existing helper this can reuse — `agent_command`'s `resolve_project` variants all require the
/// path to exist).
fn lexically_resolve(path: &str) -> String {
    std::path::absolute(path)
        .map(|absolute| absolute.display().to_string())
        .unwrap_or_else(|_| path.to_string())
}

/// The directory holding the cargo package that builds `app_root`: `app_root` itself, or for an
/// `agents/<name>` workspace member (which has no `Cargo.toml` of its own) the workspace root.
pub fn package_root(app_root: &Path) -> PathBuf {
    app_root
        .ancestors()
        .find(|dir| dir.join("Cargo.toml").is_file())
        .unwrap_or(app_root)
        .to_path_buf()
}

/// The cargo package name declared in the `Cargo.toml` of [`package_root`].
pub fn package_name(app_root: &Path) -> anyhow::Result<String> {
    let manifest = package_root(app_root).join("Cargo.toml");
    let text = std::fs::read_to_string(&manifest)
        .with_context(|| format!("cannot read {}", manifest.display()))?;
    let value: toml::Value = toml::from_str(&text).context("Cargo.toml does not parse")?;
    value
        .get("package")
        .and_then(|p| p.get("name"))
        .and_then(|n| n.as_str())
        .map(str::to_string)
        .ok_or_else(|| anyhow!("Cargo.toml has no [package] name"))
}

/// Builds the agent crate and returns the executable path.
pub fn cargo_build(app_root: &Path, release: bool, quiet: bool) -> anyhow::Result<PathBuf> {
    let name = package_name(app_root)?;
    let profile = if release { "release" } else { "dev" };
    cargo_build_package(app_root, &name, profile, quiet)
}

/// Builds `package` out of the workspace/crate rooted at `app_root` under `profile`
/// (`"dev"`, `"release"`, or a named custom profile such as `"adam-dev"`), returning the
/// executable path cargo reports for it. Shared by `adam build`/`start`/`info` (plain dev/release)
/// and the `adam dev` supervisor's candidate-worker builds (`--profile adam-dev`).
pub fn cargo_build_package(
    app_root: &Path,
    package: &str,
    profile: &str,
    quiet: bool,
) -> anyhow::Result<PathBuf> {
    cargo_build_package_with(app_root, package, profile, quiet, &[])
}

/// [`cargo_build`] with extra environment variables for cargo (and so for build scripts) — the
/// application's development env files for `adam build`.
pub fn cargo_build_with_env(
    app_root: &Path,
    release: bool,
    quiet: bool,
    env: &[(String, String)],
) -> anyhow::Result<PathBuf> {
    let name = package_name(app_root)?;
    let profile = if release { "release" } else { "dev" };
    cargo_build_package_env(app_root, &name, profile, quiet, &[], env)
}

/// [`cargo_build_package`] with extra `cargo build` arguments (for example `--target-dir`).
pub fn cargo_build_package_with(
    app_root: &Path,
    package: &str,
    profile: &str,
    quiet: bool,
    extra_args: &[String],
) -> anyhow::Result<PathBuf> {
    cargo_build_package_env(app_root, package, profile, quiet, extra_args, &[])
}

fn cargo_build_package_env(
    app_root: &Path,
    package: &str,
    profile: &str,
    quiet: bool,
    extra_args: &[String],
    env: &[(String, String)],
) -> anyhow::Result<PathBuf> {
    let mut command = Command::new(cargo());
    command
        .envs(env.iter().map(|(key, value)| (key, value)))
        .current_dir(app_root)
        .arg("build")
        .arg("--package")
        .arg(package)
        .args(extra_args)
        .arg("--message-format=json-render-diagnostics");
    match profile {
        "dev" => {}
        "release" => {
            command.arg("--release");
        }
        other if custom_profile_defined(app_root, other) => {
            command.arg("--profile").arg(other);
        }
        // A crate that never declared the named profile (an `adam init .` into an existing crate,
        // or a hand-assembled one per the manual-install docs) builds under the plain dev profile
        // rather than failing with "profile `adam-dev` is not defined".
        _ => {}
    }
    if quiet {
        command.arg("--quiet");
    }
    let output = command
        .stdin(Stdio::null())
        .stderr(Stdio::inherit())
        .output()
        .context("failed to run cargo")?;
    if !output.status.success() {
        return Err(anyhow!("cargo build failed"));
    }
    let mut executable: Option<PathBuf> = None;
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        let Ok(message) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };
        if message["reason"] == "compiler-artifact"
            && message["target"]["kind"]
                .as_array()
                .is_some_and(|kinds| kinds.iter().any(|kind| kind == "bin"))
            && let Some(path) = message["executable"].as_str()
        {
            executable = Some(PathBuf::from(path));
        }
    }
    executable.ok_or_else(|| anyhow!("cargo did not report an executable for package `{package}`"))
}

/// Whether the cargo workspace owning `app_root` declares `[profile.<profile>]` in its root
/// manifest (cargo only reads profiles from the workspace root). An unreadable workspace counts as
/// declaring it, so cargo reports the real problem.
pub fn custom_profile_defined(app_root: &Path, profile: &str) -> bool {
    let Some(workspace_root) = cargo_workspace_root(app_root) else {
        return true;
    };
    manifest_declares_profile(&workspace_root.join("Cargo.toml"), profile).unwrap_or(true)
}

/// The root of the cargo workspace owning the package in `dir` (`cargo metadata`'s
/// `workspace_root`), or `None` when cargo cannot resolve it.
pub fn cargo_workspace_root(dir: &Path) -> Option<PathBuf> {
    let output = Command::new(cargo())
        .current_dir(dir)
        .args(["metadata", "--no-deps", "--format-version", "1"])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()?;
    serde_json::from_slice::<serde_json::Value>(&output.stdout)
        .ok()
        .and_then(|metadata| metadata["workspace_root"].as_str().map(PathBuf::from))
}

fn manifest_declares_profile(manifest: &Path, profile: &str) -> Option<bool> {
    let text = std::fs::read_to_string(manifest).ok()?;
    let value: toml::Value = toml::from_str(&text).ok()?;
    Some(
        value
            .get("profile")
            .and_then(|profiles| profiles.get(profile))
            .is_some(),
    )
}

/// Runs `<exe> adam-compile <app_root>` and returns the compiled manifest path it printed.
pub fn adam_compile(executable: &Path, app_root: &Path) -> anyhow::Result<PathBuf> {
    adam_compile_with_env(executable, app_root, &[])
}

/// [`adam_compile`] with extra environment variables for the compile step.
pub fn adam_compile_with_env(
    executable: &Path,
    app_root: &Path,
    env: &[(String, String)],
) -> anyhow::Result<PathBuf> {
    let output = Command::new(executable)
        .envs(env.iter().map(|(key, value)| (key, value)))
        .arg("adam-compile")
        .arg(app_root)
        .stdin(Stdio::null())
        .stderr(Stdio::inherit())
        .output()
        .with_context(|| format!("failed to run {}", executable.display()))?;
    if !output.status.success() {
        return Err(anyhow!("adam-compile failed"));
    }
    let printed = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if printed.is_empty() {
        return Err(anyhow!("adam-compile printed no manifest path"));
    }
    Ok(PathBuf::from(printed))
}

fn cargo() -> String {
    std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string())
}

/// Runs `<exe> serve` with the given extra arguments, inheriting stdio, and returns its exit
/// code. This is the `adam start` path (and `adam dev`'s minimal predecessor): build, freeze the
/// manifest, then hand the process over to the agent binary's own runtime entry point. `adam dev`
/// itself now runs through [`crate::dev`]'s supervisor (proxy, watcher, rebuild transaction),
/// which drives [`crate::dev::worker::Worker`] instead of this one-shot foreground handoff.
///
/// On Unix the CLI process is replaced by the agent (`exec`), so `SIGTERM`/`SIGINT` from a
/// supervisor reach the server directly and trigger its drain, instead of killing `adam` and
/// orphaning the server.
pub fn exec_serve(executable: &Path, app_root: &Path, args: &[String]) -> anyhow::Result<i32> {
    let mut command = Command::new(executable);
    command
        .arg("serve")
        .args(args)
        .arg("--app-root")
        .arg(app_root)
        .stdin(Stdio::inherit());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        let error = command.exec();
        Err(anyhow!("failed to run {}: {error}", executable.display()))
    }
    #[cfg(not(unix))]
    {
        let status = command
            .status()
            .with_context(|| format!("failed to run {}", executable.display()))?;
        Ok(status.code().unwrap_or(1))
    }
}

/// The already-built binary `adam start --no-build` runs: `<target dir>/<debug|release>/<package>`
/// under the workspace's cargo target directory.
pub fn built_executable(app_root: &Path, package: &str, release: bool) -> anyhow::Result<PathBuf> {
    let output = Command::new(cargo())
        .current_dir(app_root)
        .args(["metadata", "--no-deps", "--format-version", "1"])
        .stdin(Stdio::null())
        .stderr(Stdio::inherit())
        .output()
        .context("failed to run cargo metadata")?;
    let metadata: serde_json::Value =
        serde_json::from_slice(&output.stdout).context("cargo metadata did not return JSON")?;
    let target_directory = metadata["target_directory"]
        .as_str()
        .ok_or_else(|| anyhow!("cargo metadata reported no target directory"))?;
    let executable = PathBuf::from(target_directory)
        .join(if release { "release" } else { "debug" })
        .join(format!("{package}{}", std::env::consts::EXE_SUFFIX));
    if !executable.is_file() {
        // eve `start`: `Missing eve build output at <path>. Run "eve build" before "eve start".`
        let flag = if release { " --release" } else { "" };
        return Err(anyhow!(
            "Missing adam build output at {}. Run \"adam build{flag}\" before \"adam start{flag} --no-build\".",
            executable.display(),
        ));
    }
    Ok(executable)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_manifest_without_the_custom_profile_does_not_declare_it() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = dir.path().join("Cargo.toml");
        std::fs::write(&manifest, "[package]\nname = \"a\"\nversion = \"0.0.0\"\n").unwrap();
        assert_eq!(
            manifest_declares_profile(&manifest, "adam-dev"),
            Some(false)
        );
        std::fs::write(
            &manifest,
            "[package]\nname = \"a\"\nversion = \"0.0.0\"\n\n[profile.adam-dev]\ninherits = \"dev\"\n",
        )
        .unwrap();
        assert_eq!(manifest_declares_profile(&manifest, "adam-dev"), Some(true));
        assert_eq!(
            manifest_declares_profile(&dir.path().join("missing.toml"), "adam-dev"),
            None
        );
    }

    #[test]
    fn a_standalone_crate_without_the_profile_is_detected_through_cargo_metadata() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("Cargo.toml"),
            "[package]\nname = \"standalone\"\nversion = \"0.0.0\"\nedition = \"2021\"\n\n[workspace]\n",
        )
        .unwrap();
        std::fs::create_dir(dir.path().join("src")).unwrap();
        std::fs::write(dir.path().join("src/main.rs"), "fn main() {}\n").unwrap();
        assert!(!custom_profile_defined(dir.path(), "adam-dev"));
    }
}
