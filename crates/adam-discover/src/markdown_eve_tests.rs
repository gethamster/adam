//! 1:1 port of eve's `internal/helpers/markdown.test.ts` ("markdown helpers").
//!
//! eve compares a lowered markdown file with the matching `defineSkill` / `defineSchedule`
//! module-authored value; adam's module-authored skill and schedule definitions are the plain
//! [`SkillDefinition`] / [`MarkdownScheduleDefinition`] structs, so the expected values are built
//! directly. No case is adapted.

use super::*;

fn skill(description: &str, markdown: &str) -> SkillDefinition {
    SkillDefinition {
        description: description.to_string(),
        license: None,
        markdown: markdown.to_string(),
        metadata: None,
        files: None,
    }
}

fn with_slug(slug: &str) -> LowerSkillMarkdownInput<'_> {
    LowerSkillMarkdownInput {
        slug: Some(slug),
        ..Default::default()
    }
}

fn skill_error(source: &str) -> String {
    lower_skill_markdown(source, LowerSkillMarkdownInput::default())
        .unwrap_err()
        .to_string()
}

fn schedule_error(source: &str) -> String {
    lower_schedule_markdown(source).unwrap_err().to_string()
}

/// eve: "lowers instructions markdown into the same shape as a module-authored instructions
/// definition".
#[test]
fn lowers_instructions_markdown_into_the_same_shape_as_a_module_authored_instructions_definition() {
    let markdown = "You are a weather-focused assistant.";
    assert_eq!(
        lower_instructions_markdown(markdown).unwrap(),
        InstructionsDefinition {
            content: markdown.to_string(),
            role: Some(InstructionsRole::System),
        }
    );
}

/// eve: "lowers skill markdown frontmatter into the same shape as a module-authored skill
/// definition".
#[test]
fn lowers_skill_markdown_frontmatter_into_the_same_shape_as_a_module_authored_skill_definition() {
    let markdown = "---\ndescription: Use the weather tool before answering forecast questions.\nlicense: MIT\nmetadata:\n  audience: forecast\n---\nWhen the user asks about weather, call the weather tool before answering.";
    let mut expected = skill(
        "Use the weather tool before answering forecast questions.",
        "When the user asks about weather, call the weather tool before answering.",
    );
    expected.license = Some("MIT".to_string());
    expected.metadata = Some(IndexMap::from([(
        "audience".to_string(),
        "forecast".to_string(),
    )]));
    assert_eq!(
        lower_skill_markdown(markdown, LowerSkillMarkdownInput::default()).unwrap(),
        expected
    );
}

/// eve: "lowers flat skill markdown by deriving the file-backed defaults".
#[test]
fn lowers_flat_skill_markdown_by_deriving_the_file_backed_defaults() {
    let markdown = "---\ndescription: Research complex weather questions before replying.\n---\nResearch complex weather questions before replying.";
    assert_eq!(
        lower_skill_markdown(markdown, with_slug("weather-research")).unwrap(),
        skill(
            "Research complex weather questions before replying.",
            "Research complex weather questions before replying."
        )
    );
}

/// eve: "ignores unmodeled skill frontmatter".
#[test]
fn ignores_unmodeled_skill_frontmatter() {
    let markdown = "---\nname: get-weather\ndescription: Use the weather tool before answering forecast questions.\nallowed-tools: Bash Read\nargument-hint: \"[city]\"\ncompatibility: Requires a weather API key.\ndisable-model-invocation: true\nuser-invocable: false\n---\nWhen the user asks about weather, call the weather tool before answering.";
    assert_eq!(
        lower_skill_markdown(markdown, LowerSkillMarkdownInput::default()).unwrap(),
        skill(
            "Use the weather tool before answering forecast questions.",
            "When the user asks about weather, call the weather tool before answering."
        )
    );
}

/// eve: "silently ignores authored name fields in flat skill markdown frontmatter".
#[test]
fn silently_ignores_authored_name_fields_in_flat_skill_markdown_frontmatter() {
    let markdown = "---\nname: weather-research\ndescription: Research complex weather questions before replying.\n---\nResearch complex weather questions before replying.";
    assert_eq!(
        lower_skill_markdown(markdown, with_slug("weather-research")).unwrap(),
        skill(
            "Research complex weather questions before replying.",
            "Research complex weather questions before replying."
        )
    );
}

/// eve: "treats unknown skill frontmatter as a no-op".
#[test]
fn treats_unknown_skill_frontmatter_as_a_no_op() {
    let markdown = "---\ndescription: Use the weather tool before answering forecast questions.\ncategory: routing\n---\nWhen the user asks about weather, call the weather tool before answering.";
    assert_eq!(
        lower_skill_markdown(markdown, LowerSkillMarkdownInput::default()).unwrap(),
        skill(
            "Use the weather tool before answering forecast questions.",
            "When the user asks about weather, call the weather tool before answering."
        )
    );
}

/// eve: "derives flat skill metadata from plain markdown when no frontmatter is present".
#[test]
fn derives_flat_skill_metadata_from_plain_markdown_when_no_frontmatter_is_present() {
    assert_eq!(
        lower_skill_markdown(
            "Use the weather tool before answering forecast questions.",
            with_slug("get-weather"),
        )
        .unwrap(),
        skill(
            "Use the weather tool before answering forecast questions.",
            "Use the weather tool before answering forecast questions."
        )
    );
}

/// eve: "accepts skill markdown that derives identity entirely from the filesystem".
#[test]
fn accepts_skill_markdown_that_derives_identity_entirely_from_the_filesystem() {
    let result = lower_skill_markdown(
        "---\ndescription: Use the weather tool before answering forecast questions.\n---\nWhen the user asks about weather, call the weather tool before answering.",
        LowerSkillMarkdownInput::default(),
    )
    .unwrap();
    assert_eq!(
        result.description,
        "Use the weather tool before answering forecast questions."
    );
    assert_eq!(
        result.markdown,
        "When the user asks about weather, call the weather tool before answering."
    );
}

/// eve: "requires skill markdown to declare the description field".
#[test]
fn requires_skill_markdown_to_declare_the_description_field() {
    assert!(
        skill_error("---\nlicense: MIT\n---\nWhen the user asks about weather, call the weather tool before answering.")
            .contains("Missing required \"description\" frontmatter.")
    );
}

/// eve: "lowers schedule markdown into the canonical schedule definition shape".
#[test]
fn lowers_schedule_markdown_into_the_canonical_schedule_definition_shape() {
    assert_eq!(
        lower_schedule_markdown("---\ncron: \"*/5 * * * *\"\n---\nWhat's the temp in NYC?")
            .unwrap(),
        MarkdownScheduleDefinition {
            cron: "*/5 * * * *".to_string(),
            markdown: "What's the temp in NYC?".to_string(),
        }
    );
}

/// eve: "requires schedule markdown to declare frontmatter".
#[test]
fn requires_schedule_markdown_to_declare_frontmatter() {
    assert!(
        schedule_error("just a body")
            .contains("Schedule markdown must start with YAML frontmatter declaring \"cron\".")
    );
}

/// eve: "requires schedule markdown to declare cron".
#[test]
fn requires_schedule_markdown_to_declare_cron() {
    assert!(
        schedule_error("---\ndescription: nope\n---\nbody")
            .contains("Expected authored schedule markdown to match the public eve shape.")
    );
}

/// eve: "rejects run frontmatter in schedule markdown".
#[test]
fn rejects_run_frontmatter_in_schedule_markdown() {
    assert!(
        schedule_error("---\ncron: \"*/5 * * * *\"\nrun: \"some-handler\"\n---\nbody").contains(
            "Markdown-form schedules do not support the \"run\" frontmatter key. Use a TypeScript schedule (`<name>.ts`) to author a handler."
        )
    );
}

/// eve: "rejects unsupported frontmatter fields in schedule markdown".
#[test]
fn rejects_unsupported_frontmatter_fields_in_schedule_markdown() {
    assert!(
        schedule_error("---\ncron: \"*/5 * * * *\"\nname: not-allowed\n---\nbody")
            .contains("Expected authored schedule markdown to match the public eve shape.")
    );
}

/// eve: "rejects skill markdown frontmatter without a closing delimiter".
#[test]
fn rejects_skill_markdown_frontmatter_without_a_closing_delimiter() {
    assert!(
        skill_error("---\ndescription: test\nplain markdown")
            .contains("Markdown frontmatter is missing a closing delimiter.")
    );
}

/// eve: "requires skill markdown frontmatter to parse into an object".
#[test]
fn requires_skill_markdown_frontmatter_to_parse_into_an_object() {
    assert!(
        skill_error("---\n[]\n---\nplain markdown")
            .contains("Markdown frontmatter must parse to an object.")
    );
}

/// eve: "rejects JavaScript frontmatter in skill markdown instead of evaluating it". adam never
/// evaluates frontmatter, so eve's `globalThis.__eveMarkdownRce` sentinel has nothing to observe.
#[test]
fn rejects_javascript_frontmatter_in_skill_markdown_instead_of_evaluating_it() {
    let malicious = "---javascript\nglobalThis.__eveMarkdownRce = true\n---\nWhen the user asks about weather, call the weather tool before answering.";
    assert!(skill_error(malicious).contains("JavaScript frontmatter is not supported."));
}

/// eve: "rejects JavaScript frontmatter in schedule markdown instead of evaluating it".
#[test]
fn rejects_javascript_frontmatter_in_schedule_markdown_instead_of_evaluating_it() {
    let malicious = "---js\nglobalThis.__eveScheduleRce = true\n---\nbody";
    assert!(schedule_error(malicious).contains("JavaScript frontmatter is not supported."));
}

/// Eve #1798: structured metadata from shared skills is ignored as one unmodeled field.
#[test]
fn treats_metadata_outside_eves_flat_string_map_as_a_no_op() {
    for metadata in [
        "metadata:\n  requires:\n    bins: [lark-cli]\n  enabled: true",
        "metadata:\n  audience: research\n  retries: 3",
        "metadata:\n  - research",
        "metadata: true",
        "metadata: a scalar",
    ] {
        let source =
            format!("---\ndescription: Research documents.\n{metadata}\n---\nRead the documents.");
        assert_eq!(
            lower_skill_markdown(&source, LowerSkillMarkdownInput::default()).unwrap(),
            skill("Research documents.", "Read the documents.")
        );
    }
}
