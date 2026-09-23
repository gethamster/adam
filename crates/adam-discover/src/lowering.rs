//! Lowering authored markdown into public definition shapes (`internal/helpers/markdown.ts`) and
//! the authored-definition normalizers it relies on (`internal/authored-definition/core.ts`).

use adam_definitions::instructions::{InstructionsDefinition, InstructionsRole};
use adam_definitions::schedule::MarkdownScheduleDefinition;
use adam_definitions::skill::SkillDefinition;
use indexmap::IndexMap;
use regex::Regex;
use serde_json::{Map, Value};
use std::sync::LazyLock;

use crate::error::{DiscoverError, DiscoverResult};
use crate::frontmatter::{has_frontmatter, parse_frontmatter};

static CLOSED_FRONTMATTER_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?s)^---\r?\n.*?\r?\n---(?:\r?\n|$)").expect("valid regex"));
static LEADING_MARKDOWN_DECORATION: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[#>*\-\s]+").expect("valid regex"));

/// Parsed markdown document with optional YAML frontmatter.
#[derive(Clone, Debug, PartialEq)]
pub struct ParsedMarkdownDocument {
    /// Whether the source started with a parsed frontmatter block.
    pub has_frontmatter: bool,
    /// Parsed frontmatter object. Empty when the source does not include a frontmatter block.
    pub frontmatter: Map<String, Value>,
    /// Markdown body content after stripping the frontmatter delimiters.
    pub markdown: String,
}

/// Parses markdown with optional YAML frontmatter.
pub fn parse_markdown_document(source: &str) -> DiscoverResult<ParsedMarkdownDocument> {
    if !has_frontmatter(source) {
        return Ok(ParsedMarkdownDocument {
            has_frontmatter: false,
            frontmatter: Map::new(),
            markdown: source.to_string(),
        });
    }

    let document = match parse_frontmatter(source) {
        Ok(document) => document,
        Err(error) => {
            if starts_with_frontmatter_fence(source) && !has_closed_frontmatter_fence(source) {
                return Err(DiscoverError::Markdown(
                    "Markdown frontmatter is missing a closing delimiter.".to_string(),
                ));
            }
            return Err(error);
        }
    };

    let Value::Object(frontmatter) = document.data else {
        return Err(DiscoverError::Markdown(
            "Markdown frontmatter must parse to an object.".to_string(),
        ));
    };

    Ok(ParsedMarkdownDocument {
        has_frontmatter: true,
        frontmatter,
        markdown: normalize_frontmatter_markdown_body(&document.content),
    })
}

/// Lowers authored instructions prompt markdown into the shared public definition shape.
pub fn lower_instructions_markdown(markdown: &str) -> DiscoverResult<InstructionsDefinition> {
    let mut record = Map::new();
    record.insert("content".to_string(), Value::String(markdown.to_string()));
    record.insert("role".to_string(), Value::String("system".to_string()));
    normalize_instructions_definition(
        &Value::Object(record),
        "Expected authored instructions markdown to match the public eve shape.",
    )
}

/// Optional input for [`lower_skill_markdown`].
#[derive(Clone, Debug, Default)]
pub struct LowerSkillMarkdownInput<'a> {
    pub description: Option<&'a str>,
    /// The path-derived skill identifier; used only to derive a default description for flat skills.
    pub slug: Option<&'a str>,
}

/// Lowers an authored schedule markdown file into the shared public definition shape.
pub fn lower_schedule_markdown(source: &str) -> DiscoverResult<MarkdownScheduleDefinition> {
    let document = parse_markdown_document(source)?;

    if !document.has_frontmatter {
        return Err(DiscoverError::Markdown(
            "Schedule markdown must start with YAML frontmatter declaring \"cron\".".to_string(),
        ));
    }

    if document.frontmatter.contains_key("run") {
        return Err(DiscoverError::Markdown(
            "Markdown-form schedules do not support the \"run\" frontmatter key. Use a TypeScript schedule (`<name>.ts`) to author a handler.".to_string(),
        ));
    }

    let mut raw_definition = document.frontmatter.clone();
    raw_definition.insert("markdown".to_string(), Value::String(document.markdown));

    normalize_schedule_definition(
        &Value::Object(raw_definition),
        "Expected authored schedule markdown to match the public eve shape.",
    )
}

/// Lowers authored skill markdown into the shared public definition shape.
pub fn lower_skill_markdown(
    source: &str,
    input: LowerSkillMarkdownInput<'_>,
) -> DiscoverResult<SkillDefinition> {
    let document = parse_markdown_document(source)?;
    let slug = input.slug;

    if slug.is_none() && !document.has_frontmatter {
        return Err(DiscoverError::Markdown(
            "Skill markdown must start with YAML frontmatter.".to_string(),
        ));
    }

    let frontmatter = &document.frontmatter;
    let frontmatter_description =
        to_optional_string(frontmatter.get("description"), "description")?;

    let description = match slug {
        None => require_string_frontmatter(frontmatter.get("description"), "description")?,
        Some(slug) => frontmatter_description
            .or_else(|| input.description.map(str::to_string))
            .unwrap_or_else(|| derive_flat_skill_description(&document.markdown, slug)),
    };

    let mut raw_definition = Map::new();
    raw_definition.insert("description".to_string(), Value::String(description));
    raw_definition.insert(
        "markdown".to_string(),
        Value::String(document.markdown.clone()),
    );
    apply_optional_skill_frontmatter(&mut raw_definition, frontmatter)?;

    normalize_skill_definition(
        &Value::Object(raw_definition),
        "Expected authored skill markdown to match the public eve shape.",
    )
}

fn starts_with_frontmatter_fence(source: &str) -> bool {
    source.starts_with("---\n") || source.starts_with("---\r\n")
}

fn has_closed_frontmatter_fence(source: &str) -> bool {
    CLOSED_FRONTMATTER_PATTERN.is_match(source)
}

fn normalize_frontmatter_markdown_body(markdown: &str) -> String {
    markdown
        .strip_prefix("\r\n")
        .or_else(|| markdown.strip_prefix('\n'))
        .unwrap_or(markdown)
        .to_string()
}

fn apply_optional_skill_frontmatter(
    raw_definition: &mut Map<String, Value>,
    frontmatter: &Map<String, Value>,
) -> DiscoverResult<()> {
    if let Some(license) = to_optional_string(frontmatter.get("license"), "license")? {
        raw_definition.insert("license".to_string(), Value::String(license));
    }
    if let Some(metadata) = to_optional_string_record(frontmatter.get("metadata"), "metadata")? {
        raw_definition.insert(
            "metadata".to_string(),
            Value::Object(
                metadata
                    .into_iter()
                    .map(|(k, v)| (k, Value::String(v)))
                    .collect(),
            ),
        );
    }
    Ok(())
}

fn to_optional_string(value: Option<&Value>, field_name: &str) -> DiscoverResult<Option<String>> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(DiscoverError::Markdown(format!(
            "Expected \"{field_name}\" frontmatter to be a string."
        ))),
    }
}

fn require_string_frontmatter(value: Option<&Value>, field_name: &str) -> DiscoverResult<String> {
    to_optional_string(value, field_name)?.ok_or_else(|| {
        DiscoverError::Markdown(format!("Missing required \"{field_name}\" frontmatter."))
    })
}

fn to_optional_string_record(
    value: Option<&Value>,
    field_name: &str,
) -> DiscoverResult<Option<IndexMap<String, String>>> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(object)) => {
            let mut record = IndexMap::new();
            for (key, entry_value) in object {
                match entry_value {
                    Value::String(s) => {
                        record.insert(key.clone(), s.clone());
                    }
                    _ => {
                        return Err(DiscoverError::Markdown(format!(
                            "Expected \"{field_name}.{key}\" frontmatter to be a string."
                        )));
                    }
                }
            }
            Ok(Some(record))
        }
        Some(_) => Err(DiscoverError::Markdown(format!(
            "Expected \"{field_name}\" frontmatter to be an object."
        ))),
    }
}

fn derive_flat_skill_description(markdown: &str, name: &str) -> String {
    let fallback = format!("Instructions for the {name} skill.");
    let description_line = markdown
        .split(['\n'])
        .map(|line| line.trim_end_matches('\r').trim())
        .find(|line| !line.is_empty() && !line.starts_with("```"));
    match description_line {
        None => fallback,
        Some(line) => {
            let stripped = LEADING_MARKDOWN_DECORATION
                .replace(line, "")
                .trim()
                .to_string();
            if stripped.is_empty() {
                fallback
            } else {
                stripped
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// authored-definition normalizers (`internal/authored-definition/core.ts`)
// ---------------------------------------------------------------------------------------------

fn expect_object_record<'v>(
    value: &'v Value,
    message: &str,
) -> DiscoverResult<&'v Map<String, Value>> {
    value
        .as_object()
        .ok_or_else(|| DiscoverError::Markdown(message.to_string()))
}

fn expect_string(value: Option<&Value>, message: &str) -> DiscoverResult<String> {
    match value {
        Some(Value::String(s)) => Ok(s.clone()),
        _ => Err(DiscoverError::Markdown(message.to_string())),
    }
}

fn expect_only_known_keys(
    record: &Map<String, Value>,
    known_keys: &[&str],
    message: &str,
) -> DiscoverResult<()> {
    for key in record.keys() {
        if !known_keys.contains(&key.as_str()) {
            return Err(DiscoverError::Markdown(format!(
                "{message} Unknown key \"{key}\"."
            )));
        }
    }
    Ok(())
}

fn get_optional_string_record_property(
    record: &Map<String, Value>,
    key: &str,
    message: &str,
) -> DiscoverResult<Option<IndexMap<String, String>>> {
    let Some(value) = record.get(key) else {
        return Ok(None);
    };
    let object = expect_object_record(value, message)?;
    let mut normalized = IndexMap::new();
    for (entry_key, entry_value) in object {
        normalized.insert(
            entry_key.clone(),
            expect_string(Some(entry_value), message)?,
        );
    }
    Ok(Some(normalized))
}

/// Normalizes one authored instructions definition into the canonical internal shape.
pub fn normalize_instructions_definition(
    value: &Value,
    message: &str,
) -> DiscoverResult<InstructionsDefinition> {
    let record = expect_object_record(value, message)?;
    expect_only_known_keys(record, &["content", "markdown", "role"], message)?;

    let has_content = record.contains_key("content");
    let has_markdown = record.contains_key("markdown");
    if has_content == has_markdown {
        return Err(DiscoverError::Markdown(format!(
            "{message} Provide exactly one of \"content\" or \"markdown\"."
        )));
    }

    if has_markdown {
        if record.contains_key("role") {
            return Err(DiscoverError::Markdown(format!(
                "{message} The deprecated \"markdown\" shape does not support \"role\"."
            )));
        }
        return Ok(InstructionsDefinition {
            content: expect_string(record.get("markdown"), message)?,
            role: Some(InstructionsRole::System),
        });
    }

    let role = match record.get("role") {
        None => "system".to_string(),
        Some(role) => expect_string(Some(role), message)?,
    };
    let role = match role.as_str() {
        "system" => InstructionsRole::System,
        "user" => InstructionsRole::User,
        _ => {
            return Err(DiscoverError::Markdown(format!(
                "{message} Expected \"role\" to be one of: system, user."
            )));
        }
    };
    Ok(InstructionsDefinition {
        content: expect_string(record.get("content"), message)?,
        role: Some(role),
    })
}

/// Normalizes one authored skill definition into the canonical internal shape.
pub fn normalize_skill_definition(value: &Value, message: &str) -> DiscoverResult<SkillDefinition> {
    let record = expect_object_record(value, message)?;
    expect_only_known_keys(
        record,
        &["description", "files", "license", "markdown", "metadata"],
        message,
    )?;
    let mut definition = SkillDefinition {
        description: expect_string(record.get("description"), message)?,
        markdown: expect_string(record.get("markdown"), message)?,
        ..Default::default()
    };
    let metadata = get_optional_string_record_property(record, "metadata", message)?;
    if let Some(license) = record.get("license") {
        definition.license = Some(expect_string(Some(license), message)?);
    }
    if let Some(metadata) = metadata {
        definition.metadata = Some(metadata);
    }
    if let Some(files) = record.get("files") {
        let files = expect_object_record(files, message)?;
        let mut normalized = std::collections::BTreeMap::new();
        for (file_path, content) in files {
            match content {
                Value::String(text) => {
                    normalized.insert(
                        file_path.clone(),
                        adam_definitions::skill::SkillFileContent::Text(text.clone()),
                    );
                }
                _ => {
                    return Err(DiscoverError::Markdown(format!(
                        "{message} Expected skill file \"{file_path}\" to be a string or Uint8Array."
                    )));
                }
            }
        }
        definition.files = Some(normalized);
    }
    Ok(definition)
}

/// Normalizes one authored markdown-form schedule definition into the canonical internal shape.
pub fn normalize_schedule_definition(
    value: &Value,
    message: &str,
) -> DiscoverResult<MarkdownScheduleDefinition> {
    let record = expect_object_record(value, message)?;
    expect_only_known_keys(record, &["cron", "markdown", "run"], message)?;

    let cron = expect_string(record.get("cron"), message)?;
    let has_markdown = record.contains_key("markdown");
    let has_run = record.contains_key("run");

    if has_markdown && has_run {
        return Err(DiscoverError::Markdown(format!(
            "{message} Pass either \"markdown\" (fire-and-forget) or \"run\" (handler) — not both."
        )));
    }
    if !has_markdown && !has_run {
        return Err(DiscoverError::Markdown(format!(
            "{message} Must provide either \"markdown\" (fire-and-forget) or \"run\" (handler)."
        )));
    }
    if has_run {
        // Only reachable for module-form schedules; markdown lowering rejects `run` earlier.
        return Err(DiscoverError::Markdown(message.to_string()));
    }

    Ok(MarkdownScheduleDefinition {
        cron,
        markdown: expect_string(record.get("markdown"), message)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    // --- `internal/authored-definition/core.test.ts` ---

    const INSTRUCTIONS_MESSAGE: &str = "Expected instructions to match the public eve shape.";

    /// eve: "normalizes content with a default system role".
    #[test]
    fn normalizes_content_with_a_default_system_role() {
        let definition = normalize_instructions_definition(
            &serde_json::json!({ "content": "Be concise." }),
            INSTRUCTIONS_MESSAGE,
        )
        .unwrap();
        assert_eq!(definition.content, "Be concise.");
        assert_eq!(definition.role, Some(InstructionsRole::System));
    }

    /// eve: "accepts user-role content".
    #[test]
    fn accepts_user_role_content() {
        let definition = normalize_instructions_definition(
            &serde_json::json!({ "content": "Tenant context.", "role": "user" }),
            INSTRUCTIONS_MESSAGE,
        )
        .unwrap();
        assert_eq!(definition.content, "Tenant context.");
        assert_eq!(definition.role, Some(InstructionsRole::User));
    }

    /// eve: "normalizes the deprecated markdown shape as system content".
    #[test]
    fn normalizes_the_deprecated_markdown_shape_as_system_content() {
        let definition = normalize_instructions_definition(
            &serde_json::json!({ "markdown": "Legacy." }),
            INSTRUCTIONS_MESSAGE,
        )
        .unwrap();
        assert_eq!(definition.content, "Legacy.");
        assert_eq!(definition.role, Some(InstructionsRole::System));
    }

    /// eve: "rejects invalid instructions definitions %#".
    #[test]
    fn rejects_invalid_instructions_definitions() {
        for definition in [
            serde_json::json!({ "content": "mixed", "markdown": "mixed" }),
            serde_json::json!({ "content": "invalid", "role": "assistant" }),
            serde_json::json!({ "markdown": "legacy", "role": "system" }),
            serde_json::json!({ "content": "unknown", "extra": true }),
            serde_json::json!({}),
        ] {
            let error =
                normalize_instructions_definition(&definition, INSTRUCTIONS_MESSAGE).unwrap_err();
            assert!(
                error.to_string().contains(INSTRUCTIONS_MESSAGE),
                "{definition}: {error}"
            );
        }
    }

    /// eve: "rejects the removed %s field" (`normalizeScheduleDefinition`).
    #[test]
    fn rejects_the_removed_schedule_approval_fields() {
        for field in ["approval", "needsApproval"] {
            let mut definition = serde_json::json!({
                "cron": "0 9 * * *",
                "markdown": "Send a digest.",
            });
            definition[field] = serde_json::json!("user-approval");
            let error = normalize_schedule_definition(
                &definition,
                "Expected the schedule config to match the public eve shape.",
            )
            .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains(&format!("Unknown key \"{field}\"")),
                "{error}"
            );
        }
    }

    #[test]
    fn lowers_packaged_skill_markdown() {
        let skill = lower_skill_markdown(
            "---\ndescription: Forecast\nlicense: MIT\nmetadata:\n  owner: ops\n---\n\n# Forecasting\n",
            LowerSkillMarkdownInput::default(),
        )
        .unwrap();
        assert_eq!(skill.description, "Forecast");
        assert_eq!(skill.license.as_deref(), Some("MIT"));
        assert_eq!(skill.metadata.unwrap()["owner"], "ops");
        assert_eq!(skill.markdown, "# Forecasting\n");
    }

    #[test]
    fn packaged_skill_requires_description() {
        let error = lower_skill_markdown(
            "---\nlicense: MIT\n---\nbody",
            LowerSkillMarkdownInput::default(),
        )
        .unwrap_err()
        .to_string();
        assert_eq!(error, "Missing required \"description\" frontmatter.");
        let error = lower_skill_markdown("no frontmatter", LowerSkillMarkdownInput::default())
            .unwrap_err()
            .to_string();
        assert_eq!(error, "Skill markdown must start with YAML frontmatter.");
    }

    #[test]
    fn flat_skill_derives_description() {
        let skill = lower_skill_markdown(
            "\n\n# Weather tips\nUse the tool.",
            LowerSkillMarkdownInput {
                slug: Some("weather"),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(skill.description, "Weather tips");
        let skill = lower_skill_markdown(
            "```\ncode\n```",
            LowerSkillMarkdownInput {
                slug: Some("weather"),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(skill.description, "code");
        let skill = lower_skill_markdown(
            "",
            LowerSkillMarkdownInput {
                slug: Some("weather"),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(skill.description, "Instructions for the weather skill.");
    }

    #[test]
    fn lowers_schedule_markdown() {
        let schedule =
            lower_schedule_markdown("---\ncron: \"0 9 * * 1\"\n---\nSummarize.\n").unwrap();
        assert_eq!(schedule.cron, "0 9 * * 1");
        assert_eq!(schedule.markdown, "Summarize.\n");
        let error = lower_schedule_markdown("Summarize.")
            .unwrap_err()
            .to_string();
        assert_eq!(
            error,
            "Schedule markdown must start with YAML frontmatter declaring \"cron\"."
        );
        let error = lower_schedule_markdown("---\ncron: x\nrun: y\n---\n")
            .unwrap_err()
            .to_string();
        assert!(
            error
                .starts_with("Markdown-form schedules do not support the \"run\" frontmatter key.")
        );
        let error = lower_schedule_markdown("---\ncron: x\nname: y\n---\n")
            .unwrap_err()
            .to_string();
        assert_eq!(
            error,
            "Expected authored schedule markdown to match the public eve shape. Unknown key \"name\"."
        );
        let error = lower_schedule_markdown("---\nmarkdown: y\n---\n")
            .unwrap_err()
            .to_string();
        assert_eq!(
            error,
            "Expected authored schedule markdown to match the public eve shape."
        );
    }

    #[test]
    fn reports_missing_closing_delimiter() {
        let error = lower_schedule_markdown("---\ncron: [unclosed\nbody")
            .unwrap_err()
            .to_string();
        assert_eq!(
            error,
            "Markdown frontmatter is missing a closing delimiter."
        );
    }

    #[test]
    fn frontmatter_must_be_an_object() {
        let error = lower_skill_markdown(
            "---\njust a string\n---\n",
            LowerSkillMarkdownInput::default(),
        )
        .unwrap_err()
        .to_string();
        assert_eq!(error, "Markdown frontmatter must parse to an object.");
    }

    #[test]
    fn lowers_instructions() {
        let instructions = lower_instructions_markdown("Be kind.").unwrap();
        assert_eq!(instructions.content, "Be kind.");
        assert_eq!(instructions.role, Some(InstructionsRole::System));
        assert_eq!(
            serde_json::to_string(&instructions).unwrap(),
            "{\"content\":\"Be kind.\",\"role\":\"system\"}"
        );
    }
}

#[cfg(test)]
#[path = "markdown_eve_tests.rs"]
mod markdown_eve_tests;
