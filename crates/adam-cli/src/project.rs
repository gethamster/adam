//! Project resolution and cargo helpers shared by the commands.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use adam_discover::DiscoverContext;
use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::project::{ResolvedDiscoveryProject, resolve_discovery_project};
use adam_discover::project_source::DiskProjectSource;
use anyhow::{Context, anyhow};

/// Resolves the agent project owning `start_path`.
pub fn resolve_project(start_path: &str) -> anyhow::Result<ResolvedDiscoveryProject> {
    let grammar = ModuleGrammar::rust();
    let source = DiskProjectSource;
    resolve_discovery_project(DiscoverContext::new(&source, &grammar), start_path)
        .map_err(|error| anyhow!("{error}"))
}

/// The cargo package name declared in `<app_root>/Cargo.toml`.
pub fn package_name(app_root: &Path) -> anyhow::Result<String> {
    let text = std::fs::read_to_string(app_root.join("Cargo.toml"))
        .with_context(|| format!("cannot read {}", app_root.join("Cargo.toml").display()))?;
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
    let mut command = Command::new(cargo());
    command
        .current_dir(app_root)
        .arg("build")
        .arg("--package")
        .arg(package)
        .arg("--message-format=json-render-diagnostics");
    match profile {
        "dev" => {}
        "release" => {
            command.arg("--release");
        }
        other => {
            command.arg("--profile").arg(other);
        }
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

/// Runs `<exe> adam-compile <app_root>` and returns the compiled manifest path it printed.
pub fn adam_compile(executable: &Path, app_root: &Path) -> anyhow::Result<PathBuf> {
    let output = Command::new(executable)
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
pub fn exec_serve(executable: &Path, app_root: &Path, args: &[String]) -> anyhow::Result<i32> {
    let status = Command::new(executable)
        .arg("serve")
        .args(args)
        .arg("--app-root")
        .arg(app_root)
        .stdin(Stdio::inherit())
        .status()
        .with_context(|| format!("failed to run {}", executable.display()))?;
    Ok(status.code().unwrap_or(1))
}
