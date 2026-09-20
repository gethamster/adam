//! Transliteration of eve's `discover/skills.integration.test.ts`.

mod common;

use adam_discover::manifest::{CreateAgentSourceManifestInput, create_agent_source_manifest};
use adam_discover::skills::*;
use adam_discover::testing::MemoryAgentProjectInput;
use common::*;
use pretty_assertions::assert_eq;
use serde_json::json;

fn discover(project: &adam_discover::testing::MemoryAgentProject) -> DiscoverSkillsResult {
    discover_skills(
        project.cx(),
        DiscoverSkillsInput {
            agent_root: project.agent_root.clone(),
            ..Default::default()
        },
    )
    .unwrap()
}

#[test]
fn discovers_packaged_markdown_and_module_backed_skills() {
    let project = project(
        MemoryAgentProjectInput::default()
            .agent_directories([
                "skills/get-weather/scripts",
                "skills/get-weather/references",
                "skills/get-weather/assets",
            ])
            .agent_files([
                (
                    "skills/get-weather/skill.MD",
                    "---\ndescription: Use the weather tool before answering forecast questions.\nlicense: MIT\nmetadata:\n  audience: forecast\n---\nWhen the user asks about weather, call the weather tool before answering.",
                ),
                ("skills/handoff.mjs", "throw new Error(\"skill modules should not execute during discovery\");\n"),
                ("skills/handoff.mjs.map", "generated source map"),
                ("skills/handoff.d.ts.map", "generated declaration source map"),
                (
                    "skills/weather-research.md",
                    "---\ndescription: Research complex weather questions before replying.\n---\nResearch complex weather questions before replying.",
                ),
            ]),
    );

    let result = discover(&project);
    let packaged_skill_root = "/memory/app/agent/skills/get-weather";

    assert_eq!(result.diagnostics, vec![]);
    assert_eq!(
        json(&result.skills),
        json!([
            {
                "description": "Use the weather tool before answering forecast questions.",
                "license": "MIT",
                "logicalPath": "skills/get-weather/skill.MD",
                "markdown": "When the user asks about weather, call the weather tool before answering.",
                "metadata": {"audience": "forecast"},
                "name": "get-weather",
                "assetsPath": format!("{packaged_skill_root}/assets"),
                "referencesPath": format!("{packaged_skill_root}/references"),
                "rootPath": packaged_skill_root,
                "scriptsPath": format!("{packaged_skill_root}/scripts"),
                "skillFilePath": format!("{packaged_skill_root}/skill.MD"),
                "skillId": "get-weather",
                "sourceId": "skills/get-weather/skill.MD",
                "sourceKind": "skill-package"
            },
            {"sourceKind": "module", "logicalPath": "skills/handoff.mjs", "sourceId": "skills/handoff.mjs"},
            {
                "definition": {
                    "description": "Research complex weather questions before replying.",
                    "markdown": "Research complex weather questions before replying."
                },
                "sourceKind": "markdown",
                "logicalPath": "skills/weather-research.md",
                "sourceId": "skills/weather-research.md"
            }
        ])
    );
    // Key order of the packaged entry is eve's emission order.
    let packaged = serde_json::to_string(&result.skills[0]).unwrap();
    assert!(packaged.starts_with("{\"assetsPath\":"));
    assert!(packaged.ends_with("\"sourceKind\":\"skill-package\"}"));

    let manifest = create_agent_source_manifest(CreateAgentSourceManifestInput {
        agent_root: project.agent_root.clone(),
        app_root: project.app_root.clone(),
        skills: result.skills.clone(),
        ..Default::default()
    });
    assert_eq!(manifest.skills, result.skills);
}

#[test]
fn discovers_flat_cjs_module_backed_skills() {
    let project = project(MemoryAgentProjectInput::default().agent_files([(
        "skills/handoff.cjs",
        "module.exports = { name: \"handoff\" };\n",
    )]));
    let result = discover(&project);
    assert_eq!(result.diagnostics, vec![]);
    assert_eq!(
        json(&result.skills),
        json!([{"sourceKind": "module", "logicalPath": "skills/handoff.cjs", "sourceId": "skills/handoff.cjs"}])
    );
}

#[test]
fn accepts_flat_markdown_skills_while_reporting_unsupported_entries_and_missing_skill_md_files() {
    let project = project(
        MemoryAgentProjectInput::default()
            .agent_directories(["skills/empty-skill"])
            .agent_files([
                (
                    "skills/get-weather.md",
                    "Use the weather tool before answering forecast questions.",
                ),
                ("skills/notes.txt", "unsupported"),
            ]),
    );
    let result = discover(&project);
    assert_eq!(
        json(&result.skills),
        json!([{
            "definition": {
                "description": "Use the weather tool before answering forecast questions.",
                "markdown": "Use the weather tool before answering forecast questions."
            },
            "sourceKind": "markdown",
            "logicalPath": "skills/get-weather.md",
            "sourceId": "skills/get-weather.md"
        }])
    );
    assert_eq!(
        codes(&result.diagnostics),
        vec![
            DISCOVER_SKILL_MARKDOWN_MISSING,
            DISCOVER_SKILL_ENTRY_NOT_DIRECTORY
        ]
    );
    assert_eq!(
        result.diagnostics[0].message,
        "Expected \"/memory/app/agent/skills/empty-skill/SKILL.md\" to exist for the \"empty-skill\" skill."
    );
    assert_eq!(
        result.diagnostics[1].message,
        "Expected \"/memory/app/agent/skills/notes.txt\" to be a skill directory containing SKILL.md or a flat \".md\", \".ts\", \".cts\", \".mts\", \".js\", \".cjs\", or \".mjs\" skill file."
    );
}

#[test]
fn reports_used_frontmatter_validation_failures_while_accepting_unmodeled_frontmatter() {
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("skills/bad-skill/SKILL.md", "---\ndescription: 42\n---\nBroken frontmatter."),
        (
            "skills/named-package/SKILL.md",
            "---\nname: other-name\ndescription: Use the weather tool before answering forecast questions.\nargument-hint: '[location]'\ndisable-model-invocation: true\n---\nWhen the user asks about weather, call the weather tool before answering.",
        ),
        (
            "skills/weather-research.md",
            "---\nname: other-name\ndescription: Research complex weather questions.\nargument-hint: '[topic]'\ndisable-model-invocation: true\n---\nResearch weather patterns before replying.",
        ),
    ]));
    let result = discover(&project);
    let named_package_root = "/memory/app/agent/skills/named-package";

    assert_eq!(
        codes(&result.diagnostics),
        vec![DISCOVER_SKILL_FRONTMATTER_INVALID]
    );
    assert_eq!(
        result.diagnostics[0].message,
        "Invalid authored skill frontmatter in \"/memory/app/agent/skills/bad-skill/SKILL.md\": Expected \"description\" frontmatter to be a string."
    );
    assert_eq!(
        json(&result.skills),
        json!([
            {
                "description": "Use the weather tool before answering forecast questions.",
                "sourceKind": "skill-package",
                "logicalPath": "skills/named-package/SKILL.md",
                "markdown": "When the user asks about weather, call the weather tool before answering.",
                "name": "named-package",
                "rootPath": named_package_root,
                "skillFilePath": format!("{named_package_root}/SKILL.md"),
                "skillId": "named-package",
                "sourceId": "skills/named-package/SKILL.md"
            },
            {
                "definition": {
                    "description": "Research complex weather questions.",
                    "markdown": "Research weather patterns before replying."
                },
                "sourceKind": "markdown",
                "logicalPath": "skills/weather-research.md",
                "sourceId": "skills/weather-research.md"
            }
        ])
    );
}

#[test]
fn reports_collisions_between_packaged_and_flat_skill_entries() {
    let skill = "---\ndescription: Use the weather tool before answering forecast questions.\n---\nWhen the user asks about weather, call the weather tool before answering.";
    let project = project(MemoryAgentProjectInput::default().agent_files([
        ("skills/get-weather.md", skill),
        ("skills/get-weather/SKILL.md", skill),
        ("skills/research.mjs", "export default {};\n"),
        ("skills/research.ts", "export default {};\n"),
    ]));
    let result = discover(&project);
    assert!(result.skills.is_empty());
    assert_eq!(
        codes(&result.diagnostics),
        vec![DISCOVER_SKILL_COLLISION, DISCOVER_SKILL_COLLISION]
    );
    assert_eq!(
        result.diagnostics[0].message,
        "Found conflicting authored skill sources for \"get-weather\": \"skills/get-weather/SKILL.md\" and \"skills/get-weather.md\"."
    );
}
