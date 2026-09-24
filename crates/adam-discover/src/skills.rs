//! Skill discovery (`discover/skills.ts`): flat `skills/<name>.md|<ext>` entries or Agent Skills
//! packages rooted at `skills/<name>/SKILL.md`.

use adam_definitions::source_ref::MarkdownSourceRef;

use crate::context::DiscoverContext;
use crate::diagnostics::{DiscoverDiagnostic, create_discover_error_diagnostic};
use crate::error::{DiscoverError, DiscoverResult};
use crate::filesystem::{
    SkillPackageEntryKind, SkillsDirectoryEntryKind, classify_skill_package_entry,
    classify_skills_directory_entry, get_directory_entry_type, get_supported_module_base_name,
    normalize_logical_path,
};
use crate::grammar::read_sorted_directory_entries;
use crate::lowering::{LowerSkillMarkdownInput, lower_skill_markdown};
use crate::manifest::{
    CreateSkillPackageSourceRefInput, SkillSourceRef, create_module_source_ref,
    create_path_derived_source_id, create_skill_package_source_ref,
};
use crate::path;
use crate::project_source::{DirectoryEntryType, ProjectSourceEntryKind};

pub const DISCOVER_SKILLS_DIRECTORY_INVALID: &str = "discover/skills-directory-invalid";
pub const DISCOVER_SKILL_COLLISION: &str = "discover/skill-collision";
pub const DISCOVER_SKILL_ENTRY_NOT_DIRECTORY: &str = "discover/skill-entry-not-directory";
pub const DISCOVER_SKILL_FRONTMATTER_INVALID: &str = "discover/skill-frontmatter-invalid";
pub const DISCOVER_SKILL_MARKDOWN_MISSING: &str = "discover/skill-markdown-missing";

/// Input for discovering authored skills.
#[derive(Clone, Debug, Default)]
pub struct DiscoverSkillsInput {
    pub agent_root: String,
    pub skills_directory_path: Option<String>,
    pub skills_logical_path: Option<String>,
}

/// Result of discovering authored skills.
#[derive(Clone, Debug, Default)]
pub struct DiscoverSkillsResult {
    pub diagnostics: Vec<DiscoverDiagnostic>,
    pub skills: Vec<SkillSourceRef>,
}

/// Discovers authored skills.
pub fn discover_skills(
    cx: DiscoverContext<'_>,
    input: DiscoverSkillsInput,
) -> DiscoverResult<DiscoverSkillsResult> {
    let agent_root = path::resolve(&input.agent_root);
    let skills_directory_path = path::resolve(
        &input
            .skills_directory_path
            .clone()
            .unwrap_or_else(|| path::join2(&agent_root, "skills")),
    );
    let skills_logical_path = normalize_logical_path(
        &input
            .skills_logical_path
            .clone()
            .unwrap_or_else(|| path::relative(&agent_root, &skills_directory_path)),
    );

    match cx.source.stat(&skills_directory_path) {
        ProjectSourceEntryKind::Missing => return Ok(DiscoverSkillsResult::default()),
        ProjectSourceEntryKind::Directory => {}
        _ => {
            return Ok(DiscoverSkillsResult {
                diagnostics: vec![create_discover_error_diagnostic(
                    DISCOVER_SKILLS_DIRECTORY_INVALID,
                    format!(
                        "Expected \"{skills_directory_path}\" to be a directory of authored skills."
                    ),
                    skills_directory_path,
                )],
                skills: vec![],
            });
        }
    }

    let mut diagnostics = Vec::new();
    let mut collided_skill_ids: Vec<String> = Vec::new();
    // Insertion-ordered: (skill id, logical path, skill).
    let mut skills_by_id: Vec<(String, String, SkillSourceRef)> = Vec::new();
    let entries = read_sorted_directory_entries(cx.source, &skills_directory_path)?;

    for entry in &entries {
        let discovered = discover_one_skill(
            cx,
            &entry.name,
            get_directory_entry_type(entry),
            &skills_directory_path,
            &skills_logical_path,
        )?;
        diagnostics.extend(discovered.diagnostics);

        let (Some(skill), Some(skill_id)) = (discovered.skill, discovered.skill_id) else {
            continue;
        };

        if collided_skill_ids.contains(&skill_id) {
            continue;
        }

        if let Some(index) = skills_by_id.iter().position(|(id, _, _)| *id == skill_id) {
            let existing_logical_path = skills_by_id[index].1.clone();
            diagnostics.push(create_discover_error_diagnostic(
                DISCOVER_SKILL_COLLISION,
                format!(
                    "Found conflicting authored skill sources for \"{skill_id}\": \"{existing_logical_path}\" and \"{}\".",
                    discovered.logical_path
                ),
                path::join2(&skills_directory_path, &skill_id),
            ));
            collided_skill_ids.push(skill_id);
            skills_by_id.remove(index);
            continue;
        }

        skills_by_id.push((skill_id, discovered.logical_path, skill));
    }

    Ok(DiscoverSkillsResult {
        diagnostics,
        skills: skills_by_id
            .into_iter()
            .map(|(_, _, skill)| skill)
            .collect(),
    })
}

struct DiscoveredSkill {
    diagnostics: Vec<DiscoverDiagnostic>,
    logical_path: String,
    skill: Option<SkillSourceRef>,
    skill_id: Option<String>,
}

fn discover_one_skill(
    cx: DiscoverContext<'_>,
    entry_name: &str,
    entry_type: DirectoryEntryType,
    skills_directory_path: &str,
    skills_logical_path: &str,
) -> DiscoverResult<DiscoveredSkill> {
    let entry_path = path::join2(skills_directory_path, entry_name);
    match classify_skills_directory_entry(cx.grammar, entry_name, entry_type) {
        SkillsDirectoryEntryKind::SkillPackageDirectory => {
            discover_packaged_skill(cx, skills_logical_path, entry_name, &entry_path)
        }
        SkillsDirectoryEntryKind::FlatSkillMarkdown => {
            discover_flat_markdown_skill(cx, skills_logical_path, entry_name, &entry_path)
        }
        SkillsDirectoryEntryKind::FlatSkillModule => Ok(discover_flat_module_skill(
            cx,
            skills_logical_path,
            entry_name,
        )),
        SkillsDirectoryEntryKind::IgnoredDeclaration
        | SkillsDirectoryEntryKind::IgnoredSourceMap => Ok(DiscoveredSkill {
            diagnostics: vec![],
            logical_path: normalize_logical_path(&path::join2(skills_logical_path, entry_name)),
            skill: None,
            skill_id: None,
        }),
        SkillsDirectoryEntryKind::Unknown => Ok(DiscoveredSkill {
            diagnostics: vec![create_discover_error_diagnostic(
                DISCOVER_SKILL_ENTRY_NOT_DIRECTORY,
                format!(
                    "Expected \"{entry_path}\" to be a skill directory containing SKILL.md or a flat {} skill file.",
                    cx.grammar.quoted_extension_alternatives(&[".md"])
                ),
                entry_path.clone(),
            )],
            logical_path: normalize_logical_path(&path::join2(skills_logical_path, entry_name)),
            skill: None,
            skill_id: None,
        }),
    }
}

fn discover_packaged_skill(
    cx: DiscoverContext<'_>,
    logical_skills_path: &str,
    skill_id: &str,
    skill_root_path: &str,
) -> DiscoverResult<DiscoveredSkill> {
    let entries = read_sorted_directory_entries(cx.source, skill_root_path)?;
    let skill_file_name = entries
        .iter()
        .find(|entry| entry.is_file() && entry.name.to_lowercase() == "skill.md")
        .map(|entry| entry.name.clone());
    let skill_file_path = path::join2(
        skill_root_path,
        skill_file_name.as_deref().unwrap_or("SKILL.md"),
    );
    let logical_path = normalize_logical_path(&path::join(&[
        logical_skills_path,
        skill_id,
        skill_file_name.as_deref().unwrap_or("SKILL.md"),
    ]));

    if skill_file_name.is_none() {
        return Ok(DiscoveredSkill {
            diagnostics: vec![create_discover_error_diagnostic(
                DISCOVER_SKILL_MARKDOWN_MISSING,
                format!("Expected \"{skill_file_path}\" to exist for the \"{skill_id}\" skill."),
                skill_root_path,
            )],
            logical_path,
            skill: None,
            skill_id: None,
        });
    }

    let definition = match cx
        .source
        .read_text_file(&skill_file_path)
        .and_then(|text| lower_skill_markdown(&text, LowerSkillMarkdownInput::default()))
    {
        Ok(definition) => definition,
        Err(error) => {
            return Ok(DiscoveredSkill {
                diagnostics: vec![create_discover_error_diagnostic(
                    DISCOVER_SKILL_FRONTMATTER_INVALID,
                    format_skill_discovery_error(&skill_file_path, &error),
                    skill_file_path.clone(),
                )],
                logical_path,
                skill: None,
                skill_id: None,
            });
        }
    };

    let package_paths = discover_skill_package_paths(cx, skill_root_path)?;
    let skill = create_skill_package_source_ref(CreateSkillPackageSourceRefInput {
        assets_path: package_paths.assets_path,
        description: definition.description,
        license: definition.license,
        logical_path: logical_path.clone(),
        markdown: definition.markdown,
        metadata: definition.metadata,
        name: skill_id.to_string(),
        references_path: package_paths.references_path,
        root_path: skill_root_path.to_string(),
        scripts_path: package_paths.scripts_path,
        skill_file_path,
        skill_id: skill_id.to_string(),
        source_id: create_path_derived_source_id(&logical_path),
    });

    Ok(DiscoveredSkill {
        diagnostics: vec![],
        logical_path,
        skill: Some(SkillSourceRef::Package(skill)),
        skill_id: Some(skill_id.to_string()),
    })
}

fn discover_flat_markdown_skill(
    cx: DiscoverContext<'_>,
    logical_skills_path: &str,
    skill_file_name: &str,
    skill_file_path: &str,
) -> DiscoverResult<DiscoveredSkill> {
    let skill_id = strip_markdown_extension(skill_file_name);
    let logical_path = normalize_logical_path(&path::join2(logical_skills_path, skill_file_name));

    let definition = match cx.source.read_text_file(skill_file_path).and_then(|text| {
        lower_skill_markdown(
            &text,
            LowerSkillMarkdownInput {
                slug: Some(&skill_id),
                description: None,
            },
        )
    }) {
        Ok(definition) => definition,
        Err(error) => {
            return Ok(DiscoveredSkill {
                diagnostics: vec![create_discover_error_diagnostic(
                    DISCOVER_SKILL_FRONTMATTER_INVALID,
                    format_skill_discovery_error(skill_file_path, &error),
                    skill_file_path,
                )],
                logical_path,
                skill: None,
                skill_id: None,
            });
        }
    };

    Ok(DiscoveredSkill {
        diagnostics: vec![],
        logical_path: logical_path.clone(),
        skill: Some(SkillSourceRef::Markdown(MarkdownSourceRef {
            definition,
            source_kind: Default::default(),
            source_id: create_path_derived_source_id(&logical_path),
            logical_path,
        })),
        skill_id: Some(skill_id),
    })
}

fn discover_flat_module_skill(
    cx: DiscoverContext<'_>,
    logical_skills_path: &str,
    skill_file_name: &str,
) -> DiscoveredSkill {
    let skill_id = get_supported_module_base_name(cx.grammar, skill_file_name);
    let logical_path = normalize_logical_path(&path::join2(logical_skills_path, skill_file_name));
    let Some(skill_id) = skill_id else {
        return DiscoveredSkill {
            diagnostics: vec![],
            logical_path,
            skill: None,
            skill_id: None,
        };
    };
    DiscoveredSkill {
        diagnostics: vec![],
        logical_path: logical_path.clone(),
        skill: Some(SkillSourceRef::Module(create_module_source_ref(
            &logical_path,
        ))),
        skill_id: Some(skill_id),
    }
}

#[derive(Default)]
struct SkillPackagePaths {
    assets_path: Option<String>,
    references_path: Option<String>,
    scripts_path: Option<String>,
}

fn discover_skill_package_paths(
    cx: DiscoverContext<'_>,
    skill_root_path: &str,
) -> DiscoverResult<SkillPackagePaths> {
    let entries = cx.source.read_directory(skill_root_path)?;
    let mut package_paths = SkillPackagePaths::default();
    for entry in &entries {
        if !entry.is_directory() {
            continue;
        }
        match classify_skill_package_entry(&entry.name, get_directory_entry_type(entry)) {
            SkillPackageEntryKind::SkillAssetsDirectory => {
                package_paths.assets_path = Some(path::join2(skill_root_path, &entry.name));
            }
            SkillPackageEntryKind::SkillReferencesDirectory => {
                package_paths.references_path = Some(path::join2(skill_root_path, &entry.name));
            }
            SkillPackageEntryKind::SkillScriptsDirectory => {
                package_paths.scripts_path = Some(path::join2(skill_root_path, &entry.name));
            }
            _ => {}
        }
    }
    Ok(package_paths)
}

fn format_skill_discovery_error(skill_file_path: &str, error: &DiscoverError) -> String {
    format!(
        "Invalid authored skill frontmatter in \"{skill_file_path}\": {}",
        error.message()
    )
}

fn strip_markdown_extension(input: &str) -> String {
    if input.to_lowercase().ends_with(".md") {
        input[..input.len() - ".md".len()].to_string()
    } else {
        input.to_string()
    }
}

/// Test-only port of `internal/testing/mocks/mock-skill.ts`: materializes a skill package
/// (`SKILL.md` plus an optional `references/` subtree) under a real temp directory so
/// filesystem-backed discovery tests can exercise it, with idempotent cleanup.
#[cfg(test)]
mod mock_skill {
    use std::fs;

    use crate::manifest::{
        CreateSkillPackageSourceRefInput, SkillPackageSourceEntry, create_skill_package_source_ref,
    };

    pub struct MockSkillInput {
        pub name: &'static str,
        pub description: &'static str,
        pub references: &'static [(&'static str, &'static str)],
    }

    pub struct MockSkill {
        pub source: SkillPackageSourceEntry,
        root_path: std::path::PathBuf,
        cleaned_up: bool,
    }

    impl MockSkill {
        /// Removes the materialized directory. Safe to call more than once.
        pub fn cleanup(&mut self) {
            if self.cleaned_up {
                return;
            }
            self.cleaned_up = true;
            let _ = fs::remove_dir_all(&self.root_path);
        }
    }

    impl Drop for MockSkill {
        fn drop(&mut self) {
            self.cleanup();
        }
    }

    pub fn mock_skill(input: MockSkillInput) -> MockSkill {
        let root_path = tempfile::Builder::new()
            .prefix(&format!("adam-mock-skill-{}-", input.name))
            .tempdir()
            .expect("create mock skill root")
            .keep();
        let skill_file_path = root_path.join("SKILL.md");
        fs::write(&skill_file_path, input.description).expect("write SKILL.md");

        let references_path = if input.references.is_empty() {
            None
        } else {
            let path = root_path.join("references");
            fs::create_dir_all(&path).expect("create references directory");
            for (name, content) in input.references {
                fs::write(path.join(name), content).expect("write reference file");
            }
            Some(path.to_string_lossy().into_owned())
        };

        let root_path_str = root_path.to_string_lossy().into_owned();
        let source = create_skill_package_source_ref(CreateSkillPackageSourceRefInput {
            description: input.description.to_string(),
            logical_path: format!("skills/{}/SKILL.md", input.name),
            markdown: input.description.to_string(),
            name: input.name.to_string(),
            references_path,
            root_path: root_path_str.clone(),
            skill_file_path: skill_file_path.to_string_lossy().into_owned(),
            skill_id: input.name.to_string(),
            source_id: format!("skills/{}/SKILL.md", input.name),
            ..Default::default()
        });

        MockSkill {
            source,
            root_path,
            cleaned_up: false,
        }
    }
}

#[cfg(test)]
mod mock_skill_eve_port_tests {
    //! Port of `internal/testing/mocks/mock-skill.integration.test.ts`.

    use std::fs;

    use super::mock_skill::{MockSkillInput, mock_skill};

    #[test]
    fn materializes_skill_package_files_and_cleans_them_after_the_test() {
        let mut skill = mock_skill(MockSkillInput {
            name: "weather",
            description: "Weather guidance.",
            references: &[("forecast.md", "Use the latest forecast.")],
        });

        let root_path = std::path::PathBuf::from(&skill.source.root_path);
        let references_path = skill
            .source
            .references_path
            .clone()
            .expect("mock skill should materialize references");

        assert!(fs::metadata(&root_path).is_ok());
        assert!(fs::metadata(&skill.source.skill_file_path).is_ok());
        assert!(fs::metadata(&references_path).is_ok());

        skill.cleanup();

        assert!(fs::metadata(&root_path).is_err());
    }

    #[test]
    fn allows_explicit_cleanup_to_run_more_than_once() {
        let mut skill = mock_skill(MockSkillInput {
            name: "weather",
            description: "Weather guidance.",
            references: &[],
        });

        let root_path = std::path::PathBuf::from(&skill.source.root_path);
        assert!(fs::metadata(&root_path).is_ok());

        skill.cleanup();
        skill.cleanup();

        assert!(fs::metadata(&root_path).is_err());
    }
}
