//! `adam info` (`cli/commands/info.ts`, `services/inspect-application.ts`).

use std::path::Path;

use adam_compiler::artifacts::{
    CompileMetadata, CompilerArtifactPaths, resolve_compiler_artifact_paths,
};
use adam_compiler::manifest::CompiledAgentManifest;
use adam_discover::project::ResolvedDiscoveryProject;
use adam_protocol::routes::{
    EVE_SESSION_ROUTE_PATH, EVE_SESSION_ROUTE_PATTERN, EVE_SESSION_STREAM_ROUTE_PATTERN,
};
use anyhow::Context;
use serde_json::{Value, json};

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

/// Projects a resolved project, its compiled state (if any) and its artifact paths into the
/// stable `adam info --json` contract, mirroring eve's `buildApplicationInfoJson` split so the
/// projection is testable without a real compile or process spawn.
fn build_application_info_json(
    project: &ResolvedDiscoveryProject,
    compiled: &Option<CompiledState>,
    paths: &CompilerArtifactPaths,
    executable: Option<&Path>,
) -> Value {
    match compiled {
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
                "binary": executable.map(|path| path.display().to_string()),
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
    }
}

/// Renders the human-readable `adam info` report, mirroring eve's `renderApplicationInfo` split
/// so the report is testable without a real compile or process spawn.
fn render_application_info(
    theme: &Theme,
    project: &ResolvedDiscoveryProject,
    compiled: &Option<CompiledState>,
    paths: &CompilerArtifactPaths,
    executable: Option<&Path>,
) -> String {
    let mut application = vec![Row::new("App Root", project.app_root.clone())];
    let mut artifacts = Vec::new();
    let mut instructions = Vec::new();
    match compiled {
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
    if let Some(executable) = executable {
        artifacts.push(Row::new("Binary", executable.display().to_string()));
    }
    let mut sections = vec![render_section(theme, "Application", &application)];
    sections.push(String::new());
    sections.push(render_section(theme, "Artifacts", &artifacts));
    if compiled.is_some() {
        sections.push(String::new());
        sections.push(render_section(theme, "Instructions", &instructions));
    }
    sections.push(String::new());
    sections.push(render_section(
        theme,
        "Messaging",
        &[
            Row::new("Create", format!("POST {EVE_SESSION_ROUTE_PATH}")).tone(Tone::Info),
            Row::new("Messages", format!("POST {EVE_SESSION_ROUTE_PATTERN}")).tone(Tone::Info),
            Row::new("Stream", format!("GET {EVE_SESSION_STREAM_ROUTE_PATTERN}")).tone(Tone::Info),
        ],
    ));
    sections.join("\n")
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
        let value = build_application_info_json(&project, &compiled, &paths, executable.as_deref());
        println!("{}", serde_json::to_string_pretty(&value)?);
        return Ok(0);
    }
    println!(
        "{}",
        render_application_info(&theme, &project, &compiled, &paths, executable.as_deref())
    );
    Ok(0)
}

#[cfg(test)]
mod tests {
    //! Ports eve `cli/commands/info.test.ts`.

    use std::sync::Arc;

    use adam_compiler::artifacts::{
        COMPILE_METADATA_KIND, COMPILE_METADATA_VERSION, CompileArtifactDigest,
        CompileMetadataCompile, CompileMetadataDiscovery, CompileMetadataGenerator, CompileStatus,
    };
    use adam_compiler::compile_from_memory::{CompileFromMemoryInput, compile_from_memory};
    use adam_compiler::source_graph::ProgrammaticAgentModule;
    use adam_compiler::testing::TestEnvironment;
    use adam_definitions::Export;
    use adam_definitions::instructions::InstructionsDefinition;
    use adam_definitions::schedule::ScheduleDefinition;
    use adam_discover::diagnostics::DiscoverDiagnosticsSummary;
    use adam_discover::project::DiscoveryProjectLayout;

    use super::*;

    fn digest(path: &str, c: char) -> CompileArtifactDigest {
        CompileArtifactDigest {
            path: path.to_string(),
            sha256: c.to_string().repeat(64),
        }
    }

    fn metadata_fixture() -> CompileMetadata {
        CompileMetadata {
            compile: CompileMetadataCompile {
                manifest: digest("compiled-agent-manifest.json", 'a'),
                module_map: digest("module-map.json", 'b'),
            },
            discovery: CompileMetadataDiscovery {
                diagnostics: digest("diagnostics.json", 'c'),
                manifest: digest("agent-discovery-manifest.json", 'd'),
                source_graph_hash: "e".repeat(64),
                summary: DiscoverDiagnosticsSummary {
                    errors: 0,
                    warnings: 0,
                },
            },
            generator: CompileMetadataGenerator {
                name: "adam".to_string(),
                version: "0.0.0-test".to_string(),
            },
            kind: COMPILE_METADATA_KIND.to_string(),
            status: CompileStatus::Ready,
            version: COMPILE_METADATA_VERSION,
        }
    }

    /// Mirrors eve's `makeCompiledState()`: a `triage-bot` agent with a system instructions
    /// prompt, a markdown schedule, and one tool.
    fn compiled_state_fixture() -> CompiledState {
        let test = TestEnvironment::eve();
        let input = CompileFromMemoryInput {
            modules: vec![
                ProgrammaticAgentModule::default_export("instructions/rules.ts", || {
                    Ok(Export::Instructions(Arc::new(
                        InstructionsDefinition::system("Standing rules."),
                    )))
                }),
                ProgrammaticAgentModule::default_export("schedules/morning-digest.ts", || {
                    Ok(Export::Schedule(Arc::new(ScheduleDefinition::markdown(
                        "0 9 * * *",
                        "Run the digest.",
                    ))))
                }),
            ],
            tools: vec![
                adam_compiler::compile_from_memory::CompileFromMemoryToolInput {
                    description: Some("Create a triage ticket.".to_string()),
                    ..adam_compiler::compile_from_memory::CompileFromMemoryToolInput::named(
                        "create_ticket",
                    )
                },
            ],
            name: Some("triage-bot".to_string()),
            ..CompileFromMemoryInput::model("openai/gpt-5.4")
        };
        let result = compile_from_memory(&test.framework, &test.catalog, input)
            .expect("compile_from_memory");
        CompiledState {
            manifest: result.manifest,
            metadata: metadata_fixture(),
        }
    }

    fn project_fixture() -> ResolvedDiscoveryProject {
        ResolvedDiscoveryProject {
            agent_root: "/virtual/app/agent".to_string(),
            app_root: "/virtual/app".to_string(),
            layout: DiscoveryProjectLayout::Nested,
        }
    }

    #[test]
    fn projects_the_effective_compiled_graph_into_the_json_contract() {
        let project = project_fixture();
        let compiled = Some(compiled_state_fixture());
        let paths = resolve_compiler_artifact_paths(&project.app_root);

        let json = build_application_info_json(&project, &compiled, &paths, None);

        assert_eq!(json["diagnostics"], json!({ "errors": 0, "warnings": 0 }));
        assert_eq!(
            json["instructions"],
            json!("instructions/rules.ts (system)")
        );
        assert_eq!(json["model"], json!("openai/gpt-5.4"));
        assert_eq!(json["schedules"], json!(["morning-digest"]));
        assert_eq!(json["status"], json!("ready"));
        assert!(
            json["tools"]
                .as_array()
                .unwrap()
                .contains(&json!("create_ticket"))
        );
        assert_eq!(json["messaging"]["create"], json!(EVE_SESSION_ROUTE_PATH));
        assert!(
            json["artifacts"]["compiledManifest"]
                .as_str()
                .unwrap()
                .contains("compiled-agent-manifest.json")
        );
    }

    #[test]
    fn reports_an_unavailable_contract_when_the_project_is_not_compiled() {
        let project = project_fixture();
        let paths = resolve_compiler_artifact_paths(&project.app_root);

        let json = build_application_info_json(&project, &None, &paths, None);

        assert_eq!(
            json,
            json!({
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
            })
        );
    }

    #[test]
    fn reports_the_effective_compiled_tool_count() {
        let project = project_fixture();
        let compiled_state = compiled_state_fixture();
        let tool_count = compiled_state.manifest.resources.tools.len();
        let compiled = Some(compiled_state);
        let paths = resolve_compiler_artifact_paths(&project.app_root);
        let theme = Theme { color: false };

        let output = render_application_info(&theme, &project, &compiled, &paths, None);

        let tools_line = output
            .lines()
            .find(|line| line.trim_start().starts_with("Tools"))
            .expect("a Tools line");
        let expected = pluralize(tool_count, "tool");
        assert!(
            tools_line.starts_with("Tools")
                && tools_line.trim_start_matches("Tools").trim() == expected,
            "expected a Tools line ending in {expected:?}, got {tools_line:?}"
        );
    }
}
