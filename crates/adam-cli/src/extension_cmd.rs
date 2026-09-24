//! `adam extension init|build` (`cli/commands/extension-{init,build}.ts`), wired to
//! `adam-extension`.
//!
//! `build`'s CLI wiring ports `extension-build.integration.test.ts`'s two cases end to end
//! (`crates/adam-cli/tests/extension_build_integration.rs`), driving the real `adam` binary the
//! way eve's test drives `runExtensionBuildCommand` directly; `adam-extension`'s own
//! `build_extension` tests cover the same rejection/success behavior at the library level only.

use std::path::{Path, PathBuf};

use adam_extension::{InitOptions, build_extension, init_extension};
use anyhow::anyhow;

use crate::telemetry::{SetupFlow, SetupStep, SetupTerminalResult};
use crate::ui::{Theme, Tone, render_tagged_line};

fn track_step(step: SetupStep) {
    crate::telemetry::track_setup_step(SetupFlow::ExtensionInit, step);
}

pub fn init(
    root: &str,
    target: Option<String>,
    yes: bool,
    adam_path: Option<String>,
) -> anyhow::Result<i32> {
    if yes {
        eprintln!("warning: --yes has no effect for adam extension init.");
    }
    let theme = Theme::detect();
    // eve's `runExtensionInitCommand` `trackStep` stages. adam's `init_extension` scaffolds in
    // one call with no dependency install or repository step, so those two stages never occur.
    track_step(SetupStep::ResolveTarget);
    // A coding agent with no target: print a setup guide instead of guessing a name, the same
    // gate eve's `runExtensionInitCommand` applies (and the same one `adam init` applies for a
    // malformed launch).
    if target.is_none()
        && adam_setup::primitives::in_coding_agent(adam_setup::env::system_env().as_ref())
    {
        println!("{}", adam_setup::init_extension_instructions());
        return Ok(0);
    }
    let target_dir = match &target {
        Some(target) => PathBuf::from(root).join(target),
        None => PathBuf::from(root),
    };
    let crate_name = target_dir
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "extension".to_string());
    let adam_path = adam_path.map(|path| {
        let path = PathBuf::from(path);
        std::path::absolute(&path).unwrap_or(path)
    });
    track_step(SetupStep::Scaffold);
    match init_extension(
        &target_dir,
        InitOptions {
            crate_name,
            adam_path,
        },
    ) {
        Ok(outcome) => {
            println!(
                "{}",
                render_tagged_line(
                    &theme,
                    "extension",
                    Tone::Success,
                    &format!("created extension at {}", outcome.crate_root.display())
                )
            );
            for file in &outcome.files {
                println!("  {}", file.display());
            }
            track_step(SetupStep::Handoff);
            let package_name = outcome
                .crate_root
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_else(|| "extension".to_string());
            println!(
                "{}",
                adam_setup::init_extension_handoff(&package_name, &outcome.crate_root)
            );
            Ok(0)
        }
        Err(error) => {
            // eve throws here, so its outcome closes the stage as an error; adam reports the
            // failure through its exit code, so it closes the stage explicitly.
            crate::telemetry::track_setup_terminal(
                SetupFlow::ExtensionInit,
                SetupStep::Scaffold,
                SetupTerminalResult::Error,
                None,
            );
            eprintln!("{error}");
            Ok(1)
        }
    }
}

pub fn build(root: &str) -> anyhow::Result<i32> {
    let theme = Theme::detect();
    let crate_root = Path::new(root);
    if !crate_root.join("Cargo.toml").exists() {
        return Err(anyhow!("{} has no Cargo.toml", crate_root.display()));
    }
    match build_extension(crate_root) {
        Ok(outcome) => {
            println!(
                "{}",
                render_tagged_line(
                    &theme,
                    "extension",
                    Tone::Success,
                    &format!(
                        "built extension {} distribution at {}",
                        outcome.package_name,
                        outcome.dist_root.display()
                    )
                )
            );
            Ok(0)
        }
        Err(error) => {
            eprintln!("{error}");
            Ok(1)
        }
    }
}
