//! Port of eve's `test/discover-filesystem.test.ts` ("discovery filesystem classification"),
//! run under eve's module grammar (the file names are eve's `.ts`/`.js` modules).

use adam_discover::filesystem::{
    AgentRootEntryKind, LocalSubagentEntryKind, SkillPackageEntryKind, SkillsDirectoryEntryKind,
    classify_agent_root_entry, classify_local_subagent_entry, classify_skill_package_entry,
    classify_skills_directory_entry, get_supported_module_base_name, is_project_marker_entry,
    normalize_logical_path, strip_logical_path_extension,
};
use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::project_source::DirectoryEntryType::{Directory, File};

#[test]
fn classifies_top_level_agent_entries_using_the_locked_grammar() {
    use AgentRootEntryKind as K;
    let g = ModuleGrammar::eve();
    let cases = [
        ("agent.mjs", File, K::AgentConfigModule),
        ("channels", Directory, K::ChannelsDirectory),
        ("connections", Directory, K::ConnectionsDirectory),
        ("lib", Directory, K::LibDirectory),
        ("skills", Directory, K::SkillsDirectory),
        ("instructions", Directory, K::InstructionsDirectory),
        ("context", Directory, K::Unknown),
        ("workspace", Directory, K::Unknown),
        ("instructions.md", File, K::InstructionsMarkdown),
        ("INSTRUCTIONS.MD", File, K::InstructionsMarkdown),
        ("Instructions", Directory, K::Unknown),
        ("AGENT.ts", File, K::Unknown),
        ("TOOLS", Directory, K::Unknown),
        ("instructions.js", File, K::InstructionsModule),
        ("system.js", File, K::SystemModule),
        ("system.md", File, K::SystemMarkdown),
        ("SYSTEM.MD", File, K::SystemMarkdown),
    ];
    for (name, entry_type, expected) in cases {
        assert_eq!(
            classify_agent_root_entry(&g, name, entry_type),
            expected,
            "{name}"
        );
    }
    assert!(is_project_marker_entry(&g, "package.json", File));
}

#[test]
fn classifies_local_subagent_entries_including_invalid_schedules_directories() {
    use LocalSubagentEntryKind as K;
    let g = ModuleGrammar::eve();
    assert_eq!(
        classify_local_subagent_entry(&g, "agent.js", File),
        K::AgentConfigModule
    );
    assert_eq!(
        classify_local_subagent_entry(&g, "INSTRUCTIONS.MD", File),
        K::InstructionsMarkdown
    );
    assert_eq!(
        classify_local_subagent_entry(&g, "lib", Directory),
        K::LibDirectory
    );
    assert_eq!(
        classify_local_subagent_entry(&g, "schedules", Directory),
        K::InvalidSchedulesDirectory
    );
}

#[test]
fn classifies_agent_skills_package_entries_while_preserving_extra_resources() {
    use SkillPackageEntryKind as K;
    assert_eq!(
        classify_skill_package_entry("SKILL.md", File),
        K::SkillMarkdown
    );
    assert_eq!(
        classify_skill_package_entry("skill.MD", File),
        K::SkillMarkdown
    );
    assert_eq!(
        classify_skill_package_entry("SCRIPTS", Directory),
        K::SkillResource
    );
    assert_eq!(
        classify_skill_package_entry("references", Directory),
        K::SkillReferencesDirectory
    );
    assert_eq!(
        classify_skill_package_entry("notes.md", File),
        K::SkillResource
    );
}

#[test]
fn classifies_top_level_skills_entries_for_flat_files_and_packaged_skills() {
    use SkillsDirectoryEntryKind as K;
    let g = ModuleGrammar::eve();
    assert_eq!(
        classify_skills_directory_entry(&g, "get-weather.md", File),
        K::FlatSkillMarkdown
    );
    assert_eq!(
        classify_skills_directory_entry(&g, "get-weather.ts", File),
        K::FlatSkillModule
    );
    assert_eq!(
        classify_skills_directory_entry(&g, "get-weather", Directory),
        K::SkillPackageDirectory
    );
    assert_eq!(
        classify_skills_directory_entry(&g, "notes.txt", File),
        K::Unknown
    );
}

#[test]
fn normalizes_logical_paths_with_stable_slash_and_extension_handling() {
    let g = ModuleGrammar::eve();
    assert_eq!(
        normalize_logical_path("context/my-location.md"),
        "context/my-location.md"
    );
    for name in [
        "tools/get-weather.ts",
        "tools/get-weather.js",
        "tools/get-weather.mjs",
    ] {
        assert_eq!(
            get_supported_module_base_name(&g, name).as_deref(),
            Some("tools/get-weather")
        );
    }
    assert_eq!(
        strip_logical_path_extension("subagents/researcher/agent.ts"),
        "subagents/researcher/agent"
    );
}

#[test]
fn classifies_additional_cjs_cts_and_mts_extension_variants() {
    let g = ModuleGrammar::eve();
    assert_eq!(
        classify_agent_root_entry(&g, "agent.cjs", File),
        AgentRootEntryKind::AgentConfigModule
    );
    assert_eq!(
        classify_agent_root_entry(&g, "instructions.cts", File),
        AgentRootEntryKind::InstructionsModule
    );
    assert_eq!(
        classify_agent_root_entry(&g, "system.cts", File),
        AgentRootEntryKind::SystemModule
    );
    assert_eq!(
        classify_local_subagent_entry(&g, "agent.cts", File),
        LocalSubagentEntryKind::AgentConfigModule
    );
    for name in [
        "tools/get-weather.cts",
        "tools/get-weather.mts",
        "tools/get-weather.cjs",
    ] {
        assert_eq!(
            get_supported_module_base_name(&g, name).as_deref(),
            Some("tools/get-weather")
        );
    }
}
