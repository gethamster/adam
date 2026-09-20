//! Classifies a subagent config export (`compiler/normalize-subagent.ts`).

use adam_definitions::Export;
use adam_definitions::agent::{AgentDefinition, BuildConfig};
use adam_definitions::dynamic::ALLOWED_DYNAMIC_SUBAGENT_EVENTS;
use adam_definitions::subagent::SubagentExport;
use adam_discover::manifest::LocalSubagentSourceRef;
use adam_protocol::JsonObject;

use crate::error::CompileResult;
use crate::normalize_helpers::{event_names, serialize_schema};

#[derive(Clone, Debug, PartialEq)]
pub struct NormalizedRemoteSubagent {
    pub description: String,
    pub output_schema: Option<JsonObject>,
    pub path: String,
    pub tool: Option<bool>,
    /// Absent when the definition's `url` is resolved at runtime.
    pub url: Option<String>,
}

#[derive(Clone, Debug)]
pub enum NormalizedSubagentConfig {
    Local {
        definition: AgentDefinition,
    },
    Dynamic {
        build: Option<BuildConfig>,
        event_names: Vec<String>,
    },
    Remote(NormalizedRemoteSubagent),
}

pub fn normalize_subagent_config(
    value: Option<&Export>,
    message: &str,
) -> CompileResult<NormalizedSubagentConfig> {
    match value {
        Some(Export::Subagent(SubagentExport::Dynamic { definition, build })) => {
            if definition
                .events
                .keys()
                .any(|event| !ALLOWED_DYNAMIC_SUBAGENT_EVENTS.contains(event))
            {
                return Err(compile_err!(
                    "{message} Dynamic subagents support only \"session.started\" and \"turn.started\" handlers."
                ));
            }
            Ok(NormalizedSubagentConfig::Dynamic {
                build: build.clone(),
                event_names: event_names(definition),
            })
        }
        Some(Export::Subagent(SubagentExport::Remote(remote))) => {
            Ok(NormalizedSubagentConfig::Remote(NormalizedRemoteSubagent {
                description: remote.description.clone(),
                output_schema: remote.output_schema.as_ref().map(serialize_schema),
                path: remote.path.clone(),
                tool: remote.tool,
                url: remote.url.static_url().map(str::to_string),
            }))
        }
        Some(Export::Agent(definition)) => Ok(NormalizedSubagentConfig::Local {
            definition: (**definition).clone(),
        }),
        _ => Err(compile_err!("{message}")),
    }
}

pub fn assert_remote_agent_definition_has_no_local_package_entries(
    source: &LocalSubagentSourceRef,
) -> CompileResult<()> {
    let manifest = &source.manifest;
    let extra_entries: Vec<&str> = [
        (!manifest.connections.is_empty()).then_some("connections/"),
        (!manifest.hooks.is_empty()).then_some("hooks/"),
        (!manifest.instructions.is_empty()).then_some("instructions"),
        (!manifest.lib.is_empty()).then_some("lib/"),
        manifest.sandbox.is_some().then_some("sandbox/"),
        (!manifest.sandbox_workspaces.is_empty()).then_some("sandbox/workspace/"),
        (!manifest.schedules.is_empty()).then_some("schedules/"),
        (!manifest.skills.is_empty()).then_some("skills/"),
        (!manifest.subagents.is_empty()).then_some("subagents/"),
        (!manifest.tools.is_empty()).then_some("tools/"),
    ]
    .into_iter()
    .flatten()
    .collect();
    if !extra_entries.is_empty() {
        return Err(compile_err!(
            "Remote subagent definition \"{}\" cannot include local package entries. Remove unsupported entries: {}.",
            source.logical_path,
            extra_entries.join(", ")
        ));
    }
    Ok(())
}
