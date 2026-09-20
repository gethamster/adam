//! Skill prompt section and sandbox-backed skill access (`execution/skills/instructions.ts`,
//! `runtime/skills/*`).

use std::sync::Arc;

use adam_context::SandboxAccess;
use adam_definitions::sandbox::{SandboxReadTextFileOptions, SandboxSession};
use adam_definitions::skill::{SkillFile, SkillHandle};
use adam_definitions::{BoxError, BoxFuture};
use adam_tools::{FALLBACK_SKILL_ROOT, MODEL_SKILL_ROOT, resolve_sandbox_skill_read_paths};

/// Framework-owned tool name used to load one available compiled skill.
pub const LOAD_SKILL_TOOL_NAME: &str = "load_skill";

/// Skill name + description as advertised in the prompt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AvailableSkillDescription {
    pub description: String,
    pub name: String,
}

/// Formats the "Available skills" system prompt section. Skill instructions are never inlined;
/// the model fetches them through `load_skill`.
pub fn format_available_skills_section(
    skills: &[AvailableSkillDescription],
    skill_root: Option<&str>,
) -> Option<String> {
    if skills.is_empty() {
        return None;
    }
    let location = match skill_root {
        Some(root) => format!("Skill files live under `{root}/<skill>/`."),
        None => format!(
            "Skill files live under `{MODEL_SKILL_ROOT}/<skill>/`, with `{FALLBACK_SKILL_ROOT}/<skill>/` as the fallback when `$HOME` is unavailable."
        ),
    };
    let root = skill_root.unwrap_or(MODEL_SKILL_ROOT);
    let mut lines = vec![
        "Available skills".to_string(),
        "Listed skills are available in this run. Do not claim a listed skill is inaccessible unless activation or workspace inspection actually fails.".to_string(),
        "Dynamic skill announcements replace earlier dynamic skills and override static skills with the same name. Static skills omitted from a dynamic announcement remain available.".to_string(),
        "If the user names a skill or the request clearly matches one of the descriptions below, call load_skill before proceeding.".to_string(),
        "If multiple skills match, activate the minimal set that covers the task. After activation, follow the returned instructions instead of improvising around them.".to_string(),
        "If activation fails, say so briefly and continue with the best available alternative.".to_string(),
        location,
        "When a loaded SKILL.md mentions sibling files such as `references/foo.md`, resolve them relative to the directory containing that specific SKILL.md.".to_string(),
    ];
    lines.extend(skills.iter().map(|skill| {
        format!(
            "- {}: {} (path: {root}/{}/SKILL.md)",
            skill.name, skill.description, skill.name
        )
    }));
    Some(lines.join("\n"))
}

/// Validates a skill id before it is used as one path segment under the sandbox skill root.
pub fn assert_safe_skill_id(id: &str) -> Result<(), BoxError> {
    let drive_prefix =
        id.len() >= 2 && id.as_bytes()[0].is_ascii_alphabetic() && id.as_bytes()[1] == b':';
    if id.is_empty()
        || id.trim() != id
        || id.starts_with('.')
        || id.contains('/')
        || id.contains('\\')
        || id.contains("..")
        || drive_prefix
    {
        return Err("Expected skill id to be a non-empty safe path segment without whitespace, separators, \".\" prefix, or \"..\".".into());
    }
    Ok(())
}

fn assert_safe_skill_relative_path(relative_path: &str) -> Result<(), BoxError> {
    if relative_path.is_empty()
        || relative_path.starts_with('/')
        || relative_path.contains('\\')
        || relative_path
            .split('/')
            .any(|segment| segment.is_empty() || segment == "." || segment == "..")
    {
        return Err(
            "Expected skill file path to be a relative path inside the skill directory.".into(),
        );
    }
    Ok(())
}

/// Strips a leading YAML frontmatter block.
pub fn strip_frontmatter(markdown: &str) -> String {
    let Some(rest) = markdown.strip_prefix("---") else {
        return markdown.to_string();
    };
    let rest = rest
        .strip_prefix("\r\n")
        .or_else(|| rest.strip_prefix('\n'));
    let Some(rest) = rest else {
        return markdown.to_string();
    };
    let mut search_from = 0;
    while let Some(index) = rest[search_from..].find("\n---") {
        let absolute = search_from + index;
        let after = &rest[absolute + 4..];
        let line_end = after
            .strip_prefix("\r\n")
            .or_else(|| after.strip_prefix('\n'));
        let ends_line = line_end.is_some() || after.is_empty();
        let close_line_start = absolute + 1;
        let close_prefix_ok =
            rest[..close_line_start].ends_with('\n') || rest[..close_line_start].ends_with("\r\n");
        if ends_line && close_prefix_ok {
            return line_end.unwrap_or("").to_string();
        }
        search_from = absolute + 1;
    }
    markdown.to_string()
}

async fn require_sandbox_session(
    access: &dyn SandboxAccess,
) -> Result<Arc<dyn SandboxSession>, BoxError> {
    access.get().await?.ok_or_else(|| {
        "The sandbox is not available in the current authored runtime context.".into()
    })
}

/// Reads one skill's instruction markdown from the current sandbox with any YAML frontmatter
/// stripped. `available_names` is listed in the not-found error so the model can correct a
/// wrong id.
pub async fn load_skill_from_sandbox(
    access: &dyn SandboxAccess,
    id: &str,
    available_names: &[String],
) -> Result<String, BoxError> {
    assert_safe_skill_id(id)?;
    let sandbox = require_sandbox_session(access).await?;
    let paths = resolve_sandbox_skill_read_paths(&*sandbox, id, "SKILL.md").await;
    for path in &paths {
        let content = sandbox
            .read_text_file(SandboxReadTextFileOptions {
                path: path.clone(),
                encoding: None,
                start_line: None,
                end_line: None,
                abort: None,
            })
            .await?;
        if let Some(instructions) = content {
            return Ok(strip_frontmatter(&instructions));
        }
    }
    let hint = if available_names.is_empty() {
        String::new()
    } else {
        format!(" Available skills: {}.", available_names.join(", "))
    };
    Err(format!(
        "No skill named \"{id}\" at {}.{hint}",
        paths.first().cloned().unwrap_or_default()
    )
    .into())
}

struct SandboxSkillFile {
    access: Arc<dyn SandboxAccess>,
    id: String,
    relative_path: String,
}

impl SkillFile for SandboxSkillFile {
    fn bytes(&self) -> BoxFuture<'_, Result<Vec<u8>, BoxError>> {
        Box::pin(async move {
            let sandbox = require_sandbox_session(&*self.access).await?;
            let paths =
                resolve_sandbox_skill_read_paths(&*sandbox, &self.id, &self.relative_path).await;
            for path in &paths {
                if let Some(content) = sandbox.read_binary_file(path).await? {
                    return Ok(content.to_vec());
                }
            }
            Err(format!(
                "Skill file not found: {}",
                paths.first().cloned().unwrap_or_default()
            )
            .into())
        })
    }
    fn text(&self) -> BoxFuture<'_, Result<String, BoxError>> {
        Box::pin(async move {
            let sandbox = require_sandbox_session(&*self.access).await?;
            let paths =
                resolve_sandbox_skill_read_paths(&*sandbox, &self.id, &self.relative_path).await;
            for path in &paths {
                let content = sandbox
                    .read_text_file(SandboxReadTextFileOptions {
                        path: path.clone(),
                        encoding: None,
                        start_line: None,
                        end_line: None,
                        abort: None,
                    })
                    .await?;
                if let Some(content) = content {
                    return Ok(content);
                }
            }
            Err(format!(
                "Skill file not found: {}",
                paths.first().cloned().unwrap_or_default()
            )
            .into())
        })
    }
}

struct SandboxSkillHandle {
    access: Arc<dyn SandboxAccess>,
    id: String,
}

impl SkillHandle for SandboxSkillHandle {
    fn name(&self) -> &str {
        &self.id
    }
    fn file(&self, relative_path: &str) -> Box<dyn SkillFile> {
        Box::new(SandboxSkillFile {
            access: self.access.clone(),
            id: self.id.clone(),
            relative_path: relative_path.to_string(),
        })
    }
}

/// Creates the public runtime skill handle. Existence is checked lazily by each file read.
pub fn create_sandbox_skill_handle(
    access: Arc<dyn SandboxAccess>,
    id: &str,
) -> Result<Box<dyn SkillHandle>, BoxError> {
    assert_safe_skill_id(id)?;
    Ok(Box::new(SandboxSkillHandle {
        access,
        id: id.to_string(),
    }))
}

/// Validates a relative path inside a skill directory (exposed for handle implementations).
pub fn validate_skill_relative_path(relative_path: &str) -> Result<(), BoxError> {
    assert_safe_skill_relative_path(relative_path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_frontmatter_and_validates_ids() {
        assert_eq!(
            strip_frontmatter("---\ndescription: x\n---\n# Title\n"),
            "# Title\n"
        );
        assert_eq!(strip_frontmatter("---\r\na: b\r\n---\r\nbody"), "body");
        assert_eq!(strip_frontmatter("# no frontmatter"), "# no frontmatter");
        assert!(assert_safe_skill_id("forecasting").is_ok());
        for bad in ["", " x", ".hidden", "a/b", "a\\b", "..", "C:x"] {
            assert!(assert_safe_skill_id(bad).is_err(), "{bad}");
        }
        assert!(validate_skill_relative_path("references/a.md").is_ok());
        assert!(validate_skill_relative_path("/abs").is_err());
        assert!(validate_skill_relative_path("a/../b").is_err());
    }

    #[test]
    fn formats_the_skills_section() {
        let section = format_available_skills_section(
            &[AvailableSkillDescription {
                name: "forecasting".into(),
                description: "Weather".into(),
            }],
            None,
        )
        .unwrap();
        assert!(section.starts_with("Available skills\n"));
        assert!(
            section.ends_with(
                "- forecasting: Weather (path: $HOME/.agents/skills/forecasting/SKILL.md)"
            )
        );
        assert!(format_available_skills_section(&[], None).is_none());
    }
}
