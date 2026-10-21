//! Entry classifiers for the authored filesystem grammar (`discover/filesystem.ts`).

use crate::module_grammar::ModuleGrammar;
use crate::project_source::{DirectoryEntryType, ProjectSourceEntry};

/// Classified root-level agent entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AgentRootEntryKind {
    AgentConfigModule,
    ChannelsDirectory,
    ConnectionsDirectory,
    ExtensionsDirectory,
    HooksDirectory,
    IgnoredDirectory,
    InstrumentationDirectory,
    InstructionsDirectory,
    InstructionsMarkdown,
    InstructionsModule,
    LibDirectory,
    MemoryDirectory,
    MemoryModule,
    SandboxDirectory,
    SchedulesDirectory,
    SkillsDirectory,
    SystemMarkdown,
    SystemModule,
    ToolsDirectory,
    Unknown,
    SubagentsDirectory,
}

/// Classified local-subagent root entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LocalSubagentEntryKind {
    AgentConfigModule,
    ConnectionsDirectory,
    ExtensionsDirectory,
    HooksDirectory,
    IgnoredDirectory,
    InstructionsDirectory,
    InstructionsMarkdown,
    InstructionsModule,
    InvalidSchedulesDirectory,
    LibDirectory,
    MemoryDirectory,
    MemoryModule,
    SandboxDirectory,
    SkillsDirectory,
    SystemMarkdown,
    SystemModule,
    ToolsDirectory,
    Unknown,
    SubagentsDirectory,
}

/// Classified Agent Skills package entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SkillPackageEntryKind {
    SkillAssetsDirectory,
    SkillMarkdown,
    SkillReferencesDirectory,
    SkillResource,
    SkillScriptsDirectory,
}

/// Classified top-level entry inside `skills/`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SkillsDirectoryEntryKind {
    FlatSkillMarkdown,
    FlatSkillModule,
    IgnoredDeclaration,
    IgnoredSourceMap,
    SkillPackageDirectory,
    Unknown,
}

/// Returns the normalized entry type for a directory entry.
pub fn get_directory_entry_type(entry: &ProjectSourceEntry) -> DirectoryEntryType {
    entry.kind
}

/// Returns whether an entry marks a directory as an app root for nested agents.
pub fn is_project_marker_entry(
    grammar: &ModuleGrammar,
    name: &str,
    entry_type: DirectoryEntryType,
) -> bool {
    entry_type == DirectoryEntryType::File && grammar.is_project_marker_file_name(name)
}

/// Whether a top-level agent-root entry makes its directory a flat agent root.
pub fn is_discoverable_agent_root_entry(
    grammar: &ModuleGrammar,
    name: &str,
    entry_type: DirectoryEntryType,
) -> bool {
    let kind = classify_agent_root_entry(grammar, name, entry_type);
    !matches!(
        kind,
        AgentRootEntryKind::Unknown
            | AgentRootEntryKind::IgnoredDirectory
            | AgentRootEntryKind::LibDirectory
            | AgentRootEntryKind::MemoryDirectory
    )
}

/// Classifies a top-level agent-root entry according to the spec-legal grammar.
pub fn classify_agent_root_entry(
    grammar: &ModuleGrammar,
    name: &str,
    entry_type: DirectoryEntryType,
) -> AgentRootEntryKind {
    match entry_type {
        DirectoryEntryType::File => {
            if matches_supported_module_base_name(grammar, name, "agent") {
                AgentRootEntryKind::AgentConfigModule
            } else if name.to_lowercase() == "instructions.md" {
                AgentRootEntryKind::InstructionsMarkdown
            } else if matches_supported_module_base_name(grammar, name, "instructions") {
                AgentRootEntryKind::InstructionsModule
            } else if matches_supported_module_base_name(grammar, name, "memory") {
                AgentRootEntryKind::MemoryModule
            } else if name.to_lowercase() == "system.md" {
                AgentRootEntryKind::SystemMarkdown
            } else if matches_supported_module_base_name(grammar, name, "system") {
                AgentRootEntryKind::SystemModule
            } else {
                AgentRootEntryKind::Unknown
            }
        }
        DirectoryEntryType::Directory => {
            if grammar.is_generated_directory_name(name) {
                return AgentRootEntryKind::IgnoredDirectory;
            }
            match name {
                "channels" => AgentRootEntryKind::ChannelsDirectory,
                "connections" => AgentRootEntryKind::ConnectionsDirectory,
                "extensions" => AgentRootEntryKind::ExtensionsDirectory,
                "hooks" => AgentRootEntryKind::HooksDirectory,
                "instructions" => AgentRootEntryKind::InstructionsDirectory,
                "instrumentation" => AgentRootEntryKind::InstrumentationDirectory,
                "lib" => AgentRootEntryKind::LibDirectory,
                "memory" => AgentRootEntryKind::MemoryDirectory,
                "skills" => AgentRootEntryKind::SkillsDirectory,
                "sandbox" => AgentRootEntryKind::SandboxDirectory,
                "tools" => AgentRootEntryKind::ToolsDirectory,
                "schedules" => AgentRootEntryKind::SchedulesDirectory,
                "subagents" => AgentRootEntryKind::SubagentsDirectory,
                _ => AgentRootEntryKind::Unknown,
            }
        }
        DirectoryEntryType::Other => AgentRootEntryKind::Unknown,
    }
}

/// Classifies a local-subagent package root entry according to the spec-legal grammar.
pub fn classify_local_subagent_entry(
    grammar: &ModuleGrammar,
    name: &str,
    entry_type: DirectoryEntryType,
) -> LocalSubagentEntryKind {
    match entry_type {
        DirectoryEntryType::File => {
            if matches_supported_module_base_name(grammar, name, "agent") {
                LocalSubagentEntryKind::AgentConfigModule
            } else if name.to_lowercase() == "instructions.md" {
                LocalSubagentEntryKind::InstructionsMarkdown
            } else if matches_supported_module_base_name(grammar, name, "instructions") {
                LocalSubagentEntryKind::InstructionsModule
            } else if matches_supported_module_base_name(grammar, name, "memory") {
                LocalSubagentEntryKind::MemoryModule
            } else if name.to_lowercase() == "system.md" {
                LocalSubagentEntryKind::SystemMarkdown
            } else if matches_supported_module_base_name(grammar, name, "system") {
                LocalSubagentEntryKind::SystemModule
            } else {
                LocalSubagentEntryKind::Unknown
            }
        }
        DirectoryEntryType::Directory => {
            if grammar.is_generated_directory_name(name) {
                return LocalSubagentEntryKind::IgnoredDirectory;
            }
            match name {
                "connections" => LocalSubagentEntryKind::ConnectionsDirectory,
                "extensions" => LocalSubagentEntryKind::ExtensionsDirectory,
                "hooks" => LocalSubagentEntryKind::HooksDirectory,
                "instructions" => LocalSubagentEntryKind::InstructionsDirectory,
                "lib" => LocalSubagentEntryKind::LibDirectory,
                "memory" => LocalSubagentEntryKind::MemoryDirectory,
                "sandbox" => LocalSubagentEntryKind::SandboxDirectory,
                "skills" => LocalSubagentEntryKind::SkillsDirectory,
                "tools" => LocalSubagentEntryKind::ToolsDirectory,
                "subagents" => LocalSubagentEntryKind::SubagentsDirectory,
                "schedules" => LocalSubagentEntryKind::InvalidSchedulesDirectory,
                _ => LocalSubagentEntryKind::Unknown,
            }
        }
        DirectoryEntryType::Other => LocalSubagentEntryKind::Unknown,
    }
}

/// Classifies a file or directory inside an Agent Skills package.
pub fn classify_skill_package_entry(
    name: &str,
    entry_type: DirectoryEntryType,
) -> SkillPackageEntryKind {
    match entry_type {
        DirectoryEntryType::File => {
            if name.to_lowercase() == "skill.md" {
                SkillPackageEntryKind::SkillMarkdown
            } else {
                SkillPackageEntryKind::SkillResource
            }
        }
        DirectoryEntryType::Directory => match name {
            "scripts" => SkillPackageEntryKind::SkillScriptsDirectory,
            "references" => SkillPackageEntryKind::SkillReferencesDirectory,
            "assets" => SkillPackageEntryKind::SkillAssetsDirectory,
            _ => SkillPackageEntryKind::SkillResource,
        },
        DirectoryEntryType::Other => SkillPackageEntryKind::SkillResource,
    }
}

/// Classifies one top-level entry inside the authored `skills/` directory.
pub fn classify_skills_directory_entry(
    grammar: &ModuleGrammar,
    name: &str,
    entry_type: DirectoryEntryType,
) -> SkillsDirectoryEntryKind {
    match entry_type {
        DirectoryEntryType::Directory => SkillsDirectoryEntryKind::SkillPackageDirectory,
        DirectoryEntryType::File => {
            if is_typescript_declaration_file_name(grammar, name) {
                SkillsDirectoryEntryKind::IgnoredDeclaration
            } else if is_generated_source_map_file_name(grammar, name) {
                SkillsDirectoryEntryKind::IgnoredSourceMap
            } else if name.to_lowercase().ends_with(".md") {
                SkillsDirectoryEntryKind::FlatSkillMarkdown
            } else if get_supported_module_base_name(grammar, name).is_some() {
                SkillsDirectoryEntryKind::FlatSkillModule
            } else {
                SkillsDirectoryEntryKind::Unknown
            }
        }
        DirectoryEntryType::Other => SkillsDirectoryEntryKind::Unknown,
    }
}

/// Normalizes an agent-root-relative logical path to forward slashes.
pub fn normalize_logical_path(input: &str) -> String {
    let with_slashes = if std::path::MAIN_SEPARATOR == '/' {
        input.to_string()
    } else {
        input.replace(std::path::MAIN_SEPARATOR, "/")
    };
    let without_dot = with_slashes.strip_prefix("./").unwrap_or(&with_slashes);
    without_dot.trim_start_matches('/').to_string()
}

/// Returns the authored module basename when the file uses a supported module extension.
pub fn get_supported_module_base_name(grammar: &ModuleGrammar, name: &str) -> Option<String> {
    if is_typescript_declaration_file_name(grammar, name) {
        return None;
    }
    for extension in grammar.module_extensions {
        if name.ends_with(extension) && name.len() > extension.len() {
            return Some(name[..name.len() - extension.len()].to_string());
        }
    }
    None
}

/// Identifies colocated tests omitted from automatic source discovery (Eve #3733).
/// Rust's `.rs` modules follow the same suffix convention as upstream JavaScript modules.
/// Exact `__tests__` path segments are reserved; ordinary `tests` resources remain available.
pub fn is_authored_test_path(path: &str) -> bool {
    if path
        .split(['/', '\\'])
        .any(|segment| segment == "__tests__")
    {
        return true;
    }
    let Some((base, extension)) = path.rsplit_once('.') else {
        return false;
    };
    matches!(
        extension,
        "ts" | "cts" | "mts" | "js" | "cjs" | "mjs" | "rs"
    ) && (base.ends_with(".test") || base.ends_with(".spec"))
}

/// Returns whether a filename is an authored test module in the selected module grammar.
pub fn is_authored_test_module_file_name(grammar: &ModuleGrammar, name: &str) -> bool {
    let Some(base_name) = get_supported_module_base_name(grammar, name) else {
        return false;
    };
    base_name.ends_with(".test") || base_name.ends_with(".spec")
}

/// Returns whether a filename is a TypeScript declaration module (never, under the Rust grammar).
pub fn is_typescript_declaration_file_name(grammar: &ModuleGrammar, name: &str) -> bool {
    if !grammar.ignores_declaration_files {
        return false;
    }
    name.ends_with(".d.cts") || name.ends_with(".d.mts") || name.ends_with(".d.ts")
}

/// Returns whether a filename is a source map for a generated module or declaration.
pub fn is_generated_source_map_file_name(grammar: &ModuleGrammar, name: &str) -> bool {
    if !grammar.ignores_declaration_files {
        return false;
    }
    let Some(source_file_name) = name.strip_suffix(".map") else {
        return false;
    };
    is_typescript_declaration_file_name(grammar, source_file_name)
        || get_supported_module_base_name(grammar, source_file_name).is_some()
}

/// Returns whether the file name matches one supported authored module basename.
pub fn matches_supported_module_base_name(
    grammar: &ModuleGrammar,
    name: &str,
    base_name: &str,
) -> bool {
    get_supported_module_base_name(grammar, name).as_deref() == Some(base_name)
}

/// Removes a final file extension from a logical path when present.
pub fn strip_logical_path_extension(input: &str) -> String {
    let normalized_path = normalize_logical_path(input);
    let last_slash_index = normalized_path.rfind('/');
    match normalized_path.rfind('.') {
        None => normalized_path,
        Some(dot) if last_slash_index.is_some_and(|slash| dot < slash) => normalized_path,
        Some(dot) => normalized_path[..dot].to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn authored_test_paths_reserve_exact_directories_and_module_suffixes() {
        for extension in ["ts", "cts", "mts", "js", "cjs", "mjs", "rs"] {
            assert!(is_authored_test_path(&format!(
                "tools/weather.test.{extension}"
            )));
            assert!(is_authored_test_path(&format!(
                "tools/weather.spec.{extension}"
            )));
            assert!(!is_authored_test_path(&format!(
                "tools/weather.{extension}"
            )));
        }
        for path in [
            "__tests__",
            "tools/__tests__/fixture.json",
            r"tools\__tests__\weather.rs",
        ] {
            assert!(is_authored_test_path(path), "{path}");
        }
        for path in [
            "tools/tests/weather.rs",
            "tools/test-weather.rs",
            "skills/test.md",
            "skills/weather.test.md",
            "tools/__tests__extra/weather.rs",
        ] {
            assert!(!is_authored_test_path(path), "{path}");
        }
    }

    #[test]
    fn does_not_discover_declaration_files_as_modules() {
        let grammar = ModuleGrammar::eve();
        assert_eq!(get_supported_module_base_name(&grammar, "echo.d.ts"), None);
        assert_eq!(get_supported_module_base_name(&grammar, "echo.d.mts"), None);
        assert_eq!(get_supported_module_base_name(&grammar, "echo.d.cts"), None);
        assert!(is_typescript_declaration_file_name(&grammar, "echo.d.ts"));
        assert!(!is_typescript_declaration_file_name(&grammar, "echo.ts"));
    }

    #[test]
    fn ignores_generated_declarations_and_source_maps_in_skills() {
        let grammar = ModuleGrammar::eve();
        assert_eq!(
            classify_skills_directory_entry(&grammar, "notes.d.ts", DirectoryEntryType::File),
            SkillsDirectoryEntryKind::IgnoredDeclaration
        );
        assert_eq!(
            classify_skills_directory_entry(&grammar, "notes.d.ts.map", DirectoryEntryType::File),
            SkillsDirectoryEntryKind::IgnoredSourceMap
        );
        assert_eq!(
            classify_skills_directory_entry(&grammar, "notes.mjs.map", DirectoryEntryType::File),
            SkillsDirectoryEntryKind::IgnoredSourceMap
        );
        assert_eq!(
            classify_skills_directory_entry(&grammar, "notes.mjs", DirectoryEntryType::File),
            SkillsDirectoryEntryKind::FlatSkillModule
        );
        assert!(is_generated_source_map_file_name(&grammar, "notes.js.map"));
        assert!(!is_generated_source_map_file_name(&grammar, "notes.md.map"));
    }

    #[test]
    fn rust_grammar_recognizes_rs_modules_only() {
        let grammar = ModuleGrammar::rust();
        assert_eq!(
            get_supported_module_base_name(&grammar, "get_weather.rs").as_deref(),
            Some("get_weather")
        );
        assert_eq!(
            get_supported_module_base_name(&grammar, "get_weather.ts"),
            None
        );
        assert_eq!(
            classify_agent_root_entry(&grammar, "target", DirectoryEntryType::Directory),
            AgentRootEntryKind::IgnoredDirectory
        );
    }

    #[test]
    fn strips_logical_path_extensions() {
        assert_eq!(
            strip_logical_path_extension("memory/notes.ts"),
            "memory/notes"
        );
        assert_eq!(strip_logical_path_extension("a.b/c"), "a.b/c");
        assert_eq!(strip_logical_path_extension("./tools/x.rs"), "tools/x");
    }
}
