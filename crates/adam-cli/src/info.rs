//! `adam info` (`cli/commands/info.ts`, `services/inspect-application.ts`).

use std::path::Path;

use adam_compiler::artifacts::{CompileMetadata, resolve_compiler_artifact_paths};
use adam_compiler::manifest::CompiledAgentManifest;
use adam_protocol::routes::{
    EVE_SESSION_ROUTE_PATH, EVE_SESSION_ROUTE_PATTERN, EVE_SESSION_STREAM_ROUTE_PATTERN,
};
use anyhow::Context;
use serde_json::json;

use crate::project::{adam_compile, cargo_build, resolve_project};
use crate::ui::{Row, Theme, Tone, pluralize, render_section};

struct CompiledState {
    manifest: CompiledAgentManifest,
    metadata: CompileMetadata,
}

fn load_compiled_state(app_root: &Path) -> anyhow::Result<Option<CompiledState>> {
    let paths = resolve_compiler_artifact_paths(&app_root.to_string_lossy());
    let Ok(manifest_text) = std::fs::read_to_string(&paths.compiled_manifest_path) else {
        return Ok(None);
    };
    let manifest: CompiledAgentManifest =
        serde_json::from_str(&manifest_text).context("compiled manifest does not parse")?;
    let metadata_text = std::fs::read_to_string(&paths.compile_metadata_path)
        .context("compile metadata is missing")?;
    let metadata: CompileMetadata =
        serde_json::from_str(&metadata_text).context("compile metadata does not parse")?;
    Ok(Some(CompiledState { manifest, metadata }))
}

fn status_text(metadata: &CompileMetadata) -> String {
    serde_json::to_value(metadata.status)
        .ok()
        .and_then(|value| value.as_str().map(str::to_string))
        .unwrap_or_else(|| "unavailable".to_string())
}

fn format_instructions(manifest: &CompiledAgentManifest) -> String {
    manifest
        .resources
        .instructions
        .iter()
        .map(|instructions| {
            format!(
                "{} ({})",
                instructions.logical_path(),
                instructions.role().as_str()
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

pub fn run(root: &str, json: bool, no_build: bool) -> anyhow::Result<i32> {
    let theme = Theme::detect();
    // eve's `preAction` hook announces `info` with the CLI banner; JSON output stays pure.
    if !json {
        println!("{}", crate::ui::cli_banner(&theme));
    }
    let project = resolve_project(root)?;
    let app_root = Path::new(&project.app_root);
    let mut executable = None;
    if !no_build {
        let built = cargo_build(app_root, false, true)?;
        adam_compile(&built, app_root)?;
        executable = Some(built);
    }
    let compiled = load_compiled_state(app_root)?;
    let paths = resolve_compiler_artifact_paths(&project.app_root);
    if json {
        let value = match &compiled {
            Some(state) => {
                let manifest = &state.manifest;
                json!({
                    "appRoot": project.app_root,
                    "agentRoot": project.agent_root,
                    "layout": format!("{:?}", project.layout).to_lowercase(),
                    "status": status_text(&state.metadata),
                    "diagnostics": { "errors": state.metadata.discovery.summary.errors, "warnings": state.metadata.discovery.summary.warnings },
                    "model": manifest.config.model.as_ref().map(|model| model.id.clone()),
                    "instructions": if manifest.resources.instructions.is_empty() { None } else { Some(format_instructions(manifest)) },
                    "skills": manifest.resources.skills.iter().map(|skill| skill.name.clone()).collect::<Vec<_>>(),
                    "tools": manifest.resources.tools.iter().map(|tool| tool.name.clone()).collect::<Vec<_>>(),
                    "subagents": manifest.subagents.iter().map(|subagent| subagent.name.clone()).collect::<Vec<_>>(),
                    "schedules": manifest.resources.schedules.iter().map(|schedule| schedule.name.clone()).collect::<Vec<_>>(),
                    "channels": manifest.resources.channel_routes.effective.iter().map(|channel| json!({
                        "name": channel.name,
                        "kind": channel.adapter_kind,
                        "method": channel.method,
                        "urlPath": channel.url_path,
                    })).collect::<Vec<_>>(),
                    "messaging": {
                        "create": EVE_SESSION_ROUTE_PATH,
                        "messages": EVE_SESSION_ROUTE_PATTERN,
                        "stream": EVE_SESSION_STREAM_ROUTE_PATTERN,
                    },
                    "artifacts": {
                        "compiledManifest": paths.compiled_manifest_path,
                        "discoveryManifest": paths.discovery_manifest_path,
                        "diagnostics": paths.diagnostics_path,
                        "moduleMap": paths.module_map_path,
                        "metadata": paths.compile_metadata_path,
                    },
                    "binary": executable.as_ref().map(|path| path.display().to_string()),
                })
            }
            None => json!({
                "appRoot": project.app_root,
                "agentRoot": null,
                "layout": null,
                "status": "unavailable",
                "diagnostics": null,
                "model": null,
                "instructions": null,
                "skills": [],
                "tools": [],
                "subagents": [],
                "schedules": [],
                "channels": [],
                "messaging": {
                    "create": EVE_SESSION_ROUTE_PATH,
                    "messages": EVE_SESSION_ROUTE_PATTERN,
                    "stream": EVE_SESSION_STREAM_ROUTE_PATTERN,
                },
                "artifacts": null,
                "binary": null,
            }),
        };
        println!("{}", serde_json::to_string_pretty(&value)?);
        return Ok(0);
    }
    let mut application = vec![Row::new("App Root", project.app_root.clone())];
    let mut artifacts = Vec::new();
    let mut instructions = Vec::new();
    match &compiled {
        Some(state) => {
            let manifest = &state.manifest;
            let status = status_text(&state.metadata);
            let tone = match status.as_str() {
                "ready" => Tone::Success,
                "failed" => Tone::Danger,
                _ => Tone::Warning,
            };
            let errors = state.metadata.discovery.summary.errors as usize;
            let warnings = state.metadata.discovery.summary.warnings as usize;
            application.push(Row::new("Agent Root", project.agent_root.clone()));
            application.push(Row::new(
                "Layout",
                format!("{:?}", project.layout).to_lowercase(),
            ));
            application.push(Row::new("Compile", status).tone(tone));
            application.push(
                Row::new(
                    "Diagnostics",
                    format!(
                        "{}, {}",
                        pluralize(errors, "error"),
                        pluralize(warnings, "warning")
                    ),
                )
                .tone(if errors > 0 {
                    Tone::Danger
                } else if warnings > 0 {
                    Tone::Warning
                } else {
                    Tone::Success
                }),
            );
            let instructions_text = if manifest.resources.instructions.is_empty() {
                "none".to_string()
            } else {
                format_instructions(manifest)
            };
            application.push(Row::new("Instructions", instructions_text.clone()));
            application.push(Row::new(
                "Skills",
                pluralize(manifest.resources.skills.len(), "skill"),
            ));
            application.push(Row::new(
                "Tools",
                pluralize(manifest.resources.tools.len(), "tool"),
            ));
            application.push(Row::new(
                "Subagents",
                pluralize(manifest.subagents.len(), "subagent"),
            ));
            application.push(Row::new(
                "Schedules",
                pluralize(manifest.resources.schedules.len(), "schedule"),
            ));
            if let Some(model) = &manifest.config.model {
                application.push(Row::new("Model", model.id.clone()));
            }
            artifacts.push(Row::new(
                "Compiled Manifest",
                paths.compiled_manifest_path.clone(),
            ));
            artifacts.push(Row::new(
                "Discovery Manifest",
                paths.discovery_manifest_path.clone(),
            ));
            artifacts.push(Row::new("Diagnostics", paths.diagnostics_path.clone()));
            artifacts.push(Row::new("Module Map", paths.module_map_path.clone()));
            artifacts.push(Row::new("Metadata", paths.compile_metadata_path.clone()));
            instructions.push(if manifest.resources.instructions.is_empty() {
                Row::new("Instructions", "No instructions prompt discovered.")
            } else {
                Row::new("Instructions", instructions_text)
            });
        }
        None => application.push(Row::new("Compile", "unavailable").tone(Tone::Warning)),
    }
    if let Some(executable) = &executable {
        artifacts.push(Row::new("Binary", executable.display().to_string()));
    }
    let mut sections = vec![render_section(&theme, "Application", &application)];
    sections.push(String::new());
    sections.push(render_section(&theme, "Artifacts", &artifacts));
    if compiled.is_some() {
        sections.push(String::new());
        sections.push(render_section(&theme, "Instructions", &instructions));
    }
    sections.push(String::new());
    sections.push(render_section(
        &theme,
        "Messaging",
        &[
            Row::new("Create", format!("POST {EVE_SESSION_ROUTE_PATH}")).tone(Tone::Info),
            Row::new("Messages", format!("POST {EVE_SESSION_ROUTE_PATTERN}")).tone(Tone::Info),
            Row::new("Stream", format!("GET {EVE_SESSION_STREAM_ROUTE_PATTERN}")).tone(Tone::Info),
        ],
    ));
    println!("{}", sections.join("\n"));
    Ok(0)
}
