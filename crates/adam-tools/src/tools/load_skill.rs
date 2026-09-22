//! The `load_skill` tool (`tools/provided/load-skill.ts`, `execution/tools/load-skill.ts`).

use std::collections::BTreeSet;
use std::sync::Arc;

use adam_context::{DYNAMIC_SKILL_MANIFEST_KEY, SANDBOX_KEY, get_context};
use adam_definitions::sandbox::{SandboxReadTextFileOptions, SandboxSession};
use adam_definitions::tool::{
    CompiledToolBehavior, ToolDefinition, ToolError, ToolLabel, ToolOutcome, ToolPresentation,
};
use serde::{Deserialize, Serialize};

use crate::connections::CONNECTION_REGISTRY_KEY;
use crate::schema::{described, required, schema_object, strict_object, string};
use crate::skill_paths::resolve_sandbox_skill_read_paths;
use crate::skills::AUTHORED_SKILLS_KEY;
use crate::tool_label::tool_label;
use crate::{parse_input, to_output};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoadSkillInput {
    pub skill: String,
}

pub fn skill_input_schema() -> adam_protocol::JsonObject {
    schema_object(strict_object(&[required(
        "skill",
        described(string(), "Available skill name or id."),
    )]))
}

pub fn skill_output_schema() -> adam_protocol::JsonObject {
    schema_object(string())
}

pub const LOAD_SKILL_DESCRIPTION: &str = "Load the full instructions for one available skill by name or id. Use this tool when the request clearly matches a listed skill description or when the user explicitly asks for that skill. Loading adds the skill instructions to the current turn. Choose the \"skill\" value from the Available skills block.";

fn available_dynamic_skill_names() -> Vec<String> {
    let manifest = get_context(&DYNAMIC_SKILL_MANIFEST_KEY).ok().flatten();
    let names: BTreeSet<String> = manifest
        .into_iter()
        .flat_map(|manifest| manifest.into_values())
        .flatten()
        .map(|entry| entry.name)
        .collect();
    names.into_iter().collect()
}

fn format_skill_not_found_error(skill: &str, available: &[String]) -> String {
    let hint = if available.is_empty() {
        String::new()
    } else {
        format!(" Available skills: {}.", available.join(", "))
    };
    format!("No skill named \"{skill}\".{hint}")
}

/// Loads a dynamic skill's `SKILL.md` from its sandbox mount (`loadSkillFromSandbox`).
pub async fn load_skill_from_sandbox(
    sandbox: &dyn SandboxSession,
    skill: &str,
    available: &[String],
) -> Result<String, ToolError> {
    for path in resolve_sandbox_skill_read_paths(sandbox, skill, "SKILL.md").await {
        if let Some(content) = sandbox
            .read_text_file(SandboxReadTextFileOptions {
                path,
                ..Default::default()
            })
            .await
            .map_err(ToolError::Other)?
        {
            return Ok(content);
        }
    }
    Err(ToolError::message(format_skill_not_found_error(
        skill, available,
    )))
}

/// Returns authored skill instructions directly from the resolved agent; active dynamic skills
/// take precedence and remain sandbox-backed.
pub async fn execute_load_skill_tool(input: &LoadSkillInput) -> Result<String, ToolError> {
    let skill = &input.skill;
    let authored = get_context(&AUTHORED_SKILLS_KEY)
        .map_err(|error| ToolError::message(error.to_string()))?
        .unwrap_or_default();
    let dynamic_names = available_dynamic_skill_names();
    let available: Vec<String> = {
        let mut set: BTreeSet<String> = authored.iter().map(|entry| entry.name.clone()).collect();
        set.extend(dynamic_names.iter().cloned());
        set.into_iter().collect()
    };
    let result: Result<String, ToolError> = async {
        if dynamic_names.iter().any(|name| name == skill) {
            let access = get_context(&SANDBOX_KEY)
                .map_err(|error| ToolError::message(error.to_string()))?
                .ok_or_else(|| {
                    ToolError::message(format!(
                        "The dynamic skill \"{skill}\" requires sandbox access on the runtime context."
                    ))
                })?;
            let sandbox = access
                .get()
                .await
                .map_err(ToolError::Other)?
                .ok_or_else(|| {
                    ToolError::message(format!(
                        "The dynamic skill \"{skill}\" requires sandbox access on the runtime context."
                    ))
                })?;
            return load_skill_from_sandbox(&*sandbox, skill, &available).await;
        }
        if let Some(entry) = authored.iter().find(|entry| entry.name == *skill) {
            return Ok(entry.markdown.clone());
        }
        Err(ToolError::message(format_skill_not_found_error(skill, &available)))
    }
    .await;
    match result {
        Ok(markdown) => Ok(markdown),
        Err(error) => {
            let connection_name = get_context(&CONNECTION_REGISTRY_KEY)
                .ok()
                .flatten()
                .and_then(|registry| {
                    registry
                        .connection_names()
                        .into_iter()
                        .find(|name| name.eq_ignore_ascii_case(skill))
                });
            match connection_name {
                Some(connection_name) if !available.contains(skill) => {
                    Err(ToolError::message(format!(
                        "{error} \"{connection_name}\" is an installed connection, not a skill. Use connection_search with connection \"{connection_name}\" to find its tools."
                    )))
                }
                _ => Err(error),
            }
        }
    }
}

/// The framework `load_skill` tool definition.
pub fn load_skill() -> ToolDefinition {
    let mut definition = ToolDefinition::new(
        LOAD_SKILL_DESCRIPTION,
        skill_input_schema(),
        Arc::new(|input, _ctx| {
            Box::pin(async move {
                let input: LoadSkillInput = parse_input(input)?;
                let markdown = execute_load_skill_tool(&input).await?;
                Ok(ToolOutcome::Value(to_output(&markdown)?))
            })
        }),
    );
    definition.output_schema = Some(skill_output_schema());
    definition.label = Some(ToolLabel {
        start: Some(Arc::new(|input| tool_label("Load", input.get("skill")))),
        ..Default::default()
    });
    definition.behavior = Some(CompiledToolBehavior {
        availability: vec![],
        handling: None,
        presentation: Some(ToolPresentation::LoadSkill),
        shape: None,
    });
    definition
}

#[cfg(test)]
mod tests {
    use super::*;

    // Ports eve's `execution/tools/load-skill.test.ts`'s two definition-level cases; the
    // authored-skill resolution cases ("loads an authored markdown skill from the active
    // compiled bundle", "surfaces ... names when the requested id is missing") are ported as
    // `load_skill_reads_authored_and_hints_connections` in `crates/adam-tools/tests/sandbox_tools.rs`,
    // which already exercises `execute_load_skill_tool` through the real `AUTHORED_SKILLS_KEY`
    // seam `crate::skills_provider::SkillsProvider` (adam-session) now binds every step.

    #[test]
    fn is_always_advertised() {
        let definition = load_skill();
        let behavior = definition.behavior.expect("load_skill declares behavior");
        assert!(behavior.availability.is_empty());
        assert_eq!(behavior.presentation, Some(ToolPresentation::LoadSkill));
    }

    #[test]
    fn describes_when_skill_loading_should_be_used() {
        assert!(
            LOAD_SKILL_DESCRIPTION.contains("request clearly matches a listed skill description")
        );
        assert!(
            LOAD_SKILL_DESCRIPTION
                .contains("Loading adds the skill instructions to the current turn.")
        );
        assert!(LOAD_SKILL_DESCRIPTION.contains("Available skills block"));
        assert!(!LOAD_SKILL_DESCRIPTION.contains("connection_search"));
    }
}
