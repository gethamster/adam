//! `adam channels list` (`cli/commands/channels.ts`): user-authored channels in the compiled
//! manifest's effective route plan.

use std::path::Path;

use adam_compiler::artifacts::resolve_compiler_artifact_paths;
use adam_compiler::manifest::CompiledAgentManifest;
use anyhow::Context;
use serde_json::json;

use crate::project::{adam_compile, cargo_build, resolve_project};
use crate::ui::{Row, Theme, render_section};

pub fn run(root: &str, json: bool) -> anyhow::Result<i32> {
    let project = resolve_project(root)?;
    let app_root = Path::new(&project.app_root);
    let executable = cargo_build(app_root, false, true)?;
    adam_compile(&executable, app_root)?;

    let paths = resolve_compiler_artifact_paths(&project.app_root);
    let text = std::fs::read_to_string(&paths.compiled_manifest_path)
        .with_context(|| format!("cannot read {}", paths.compiled_manifest_path))?;
    let manifest: CompiledAgentManifest =
        serde_json::from_str(&text).context("compiled manifest does not parse")?;

    let channels = &manifest.resources.channel_routes.effective;
    if json {
        let value: Vec<_> = channels
            .iter()
            .map(|c| {
                json!({
                    "name": c.name,
                    "kind": c.adapter_kind,
                    "method": c.method,
                    "urlPath": c.url_path,
                })
            })
            .collect();
        println!("{}", serde_json::to_string_pretty(&value)?);
        return Ok(0);
    }

    let theme = Theme::detect();
    if channels.is_empty() {
        println!("No user-authored channels in this project.");
        return Ok(0);
    }
    let rows: Vec<Row> = channels
        .iter()
        .map(|c| {
            Row::new(
                &c.name,
                format!(
                    "{:?} {} ({})",
                    c.method,
                    c.url_path,
                    c.adapter_kind.as_deref().unwrap_or("-")
                ),
            )
        })
        .collect();
    println!("{}", render_section(&theme, "Channels", &rows));
    Ok(0)
}
