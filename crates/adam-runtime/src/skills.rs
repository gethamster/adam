//! Skill prompt section and sandbox-backed skill access (`execution/skills/instructions.ts`,
//! `runtime/skills/sandbox-access.ts`).
//!
//! eve deleted `runtime/skills/sandbox-access.ts` and its test in `da906b62`
//! ("feat(eve)!: skills - serve dynamic skills without a sandbox and remove getSkill (#3669)",
//! 2026-09-23) in favor of a no-sandbox dynamic-skill mechanism (`hasFiles`, `defineDynamic`, an
//! always-symbolic skill root). adam has not migrated to that model yet; this module still ports
//! the deleted sandbox-backed functions and their tests. Migrating away from the sandbox-backed
//! design is tracked as a follow-up, out of scope here.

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
    /// `Some(false)` when the skill has no sandbox files; its path is omitted from the prompt
    /// line. `None`/`Some(true)` render the path as before.
    pub has_files: Option<bool>,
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
        if skill.has_files == Some(false) {
            format!("- {}: {}", skill.name, skill.description)
        } else {
            format!(
                "- {}: {} (path: {root}/{}/SKILL.md)",
                skill.name, skill.description, skill.name
            )
        }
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
    use std::collections::BTreeMap;

    use adam_definitions::BoxStream;
    use adam_definitions::sandbox::{
        SandboxBackendSessionState, SandboxCommandResult, SandboxDeleteOptions,
        SandboxNetworkPolicy, SandboxProcess, SandboxRemovePathOptions, SandboxRunOptions,
        SandboxSpawnOptions,
    };
    use bytes::Bytes;
    use parking_lot::Mutex;

    const HOME_PROBE_COMMAND: &str = "printf '%s\\n' \"$HOME\"";

    /// An in-memory sandbox that only answers the `$HOME` probe and file reads, ported from
    /// eve's `#internal/testing/mocks/mock-sandbox.js`.
    struct FakeSandbox {
        id: String,
        files: Mutex<BTreeMap<String, String>>,
        home: Option<String>,
    }

    impl FakeSandbox {
        fn new(id: &str, home: Option<&str>) -> Arc<Self> {
            Arc::new(Self {
                id: id.to_string(),
                files: Mutex::new(BTreeMap::new()),
                home: home.map(str::to_string),
            })
        }
        fn with_file(self: Arc<Self>, path: &str, content: &str) -> Arc<Self> {
            self.files
                .lock()
                .insert(path.to_string(), content.to_string());
            self
        }
    }

    impl SandboxSession for FakeSandbox {
        fn id(&self) -> &str {
            &self.id
        }
        fn resolve_path(&self, path: &str) -> String {
            path.to_string()
        }
        fn run(
            &self,
            options: SandboxRunOptions,
        ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
            let command = options.shell_command().unwrap_or("").to_string();
            Box::pin(async move {
                if command == HOME_PROBE_COMMAND {
                    return Ok(match &self.home {
                        Some(home) => SandboxCommandResult {
                            exit_code: 0,
                            stdout: format!("{home}\n"),
                            stderr: String::new(),
                        },
                        None => SandboxCommandResult {
                            exit_code: 1,
                            stdout: String::new(),
                            stderr: String::new(),
                        },
                    });
                }
                Ok(SandboxCommandResult {
                    exit_code: 127,
                    stdout: String::new(),
                    stderr: format!("fake sandbox: unknown command {command}"),
                })
            })
        }
        fn spawn(
            &self,
            _options: SandboxSpawnOptions,
        ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
            Box::pin(async { Err("spawn unsupported".into()) })
        }
        fn read_file(
            &self,
            _path: &str,
        ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>>
        {
            Box::pin(async { Ok(None) })
        }
        fn read_binary_file(&self, path: &str) -> BoxFuture<'_, Result<Option<Bytes>, BoxError>> {
            let path = path.to_string();
            Box::pin(
                async move { Ok(self.files.lock().get(&path).map(|c| Bytes::from(c.clone()))) },
            )
        }
        fn read_text_file(
            &self,
            options: SandboxReadTextFileOptions,
        ) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
            Box::pin(async move { Ok(self.files.lock().get(&options.path).cloned()) })
        }
        fn write_file(
            &self,
            _path: &str,
            _data: BoxStream<'static, Result<Bytes, BoxError>>,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Err("write_file unsupported".into()) })
        }
        fn write_binary_file(
            &self,
            _path: &str,
            _data: Bytes,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Err("write_binary_file unsupported".into()) })
        }
        fn write_text_file(
            &self,
            _path: &str,
            _text: String,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Err("write_text_file unsupported".into()) })
        }
        fn remove_path(
            &self,
            _options: SandboxRemovePathOptions,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Err("remove_path unsupported".into()) })
        }
        fn set_network_policy(
            &self,
            _policy: SandboxNetworkPolicy,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
    }

    struct FakeSkillHandle(String);
    impl SkillHandle for FakeSkillHandle {
        fn name(&self) -> &str {
            &self.0
        }
        fn file(&self, _relative_path: &str) -> Box<dyn SkillFile> {
            struct Missing;
            impl SkillFile for Missing {
                fn bytes(&self) -> BoxFuture<'_, Result<Vec<u8>, BoxError>> {
                    Box::pin(async { Err("missing".into()) })
                }
                fn text(&self) -> BoxFuture<'_, Result<String, BoxError>> {
                    Box::pin(async { Err("missing".into()) })
                }
            }
            Box::new(Missing)
        }
    }

    struct FakeSandboxAccess(Arc<FakeSandbox>);

    impl SandboxAccess for FakeSandboxAccess {
        fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
            Box::pin(async {
                Ok(SandboxBackendSessionState {
                    backend_name: "fake".into(),
                    metadata: Default::default(),
                    session_key: "fake".into(),
                })
            })
        }
        fn get(&self) -> BoxFuture<'_, Result<Option<Arc<dyn SandboxSession>>, BoxError>> {
            Box::pin(async { Ok(Some(self.0.clone() as Arc<dyn SandboxSession>)) })
        }
        fn delete(&self, _options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn skill_handle(&self, identifier: &str) -> Box<dyn SkillHandle> {
            Box::new(FakeSkillHandle(identifier.to_string()))
        }
    }

    #[tokio::test]
    async fn reads_skill_md_from_the_sandbox_and_strips_frontmatter() {
        let sandbox = FakeSandbox::new("sandbox-reads-skill-md", Some("/home/agent")).with_file(
            "/home/agent/.agents/skills/research/SKILL.md",
            "---\nname: research\ndescription: x\n---\n# Research\n",
        );
        let access = FakeSandboxAccess(sandbox);

        let instructions = load_skill_from_sandbox(&access, "research", &[])
            .await
            .expect("skill instructions");
        assert_eq!(instructions, "# Research\n");
    }

    #[tokio::test]
    async fn does_not_read_an_ordinary_workspace_skills_subtree_when_home_is_usable() {
        let sandbox = FakeSandbox::new("sandbox-ignores-workspace-fallback", Some("/home/agent"))
            .with_file("/workspace/skills/research/SKILL.md", "# Research\n");
        let access = FakeSandboxAccess(sandbox);

        let error = load_skill_from_sandbox(&access, "research", &[])
            .await
            .expect_err("no SKILL.md under the HOME skill root");
        assert_eq!(
            error.to_string(),
            "No skill named \"research\" at /home/agent/.agents/skills/research/SKILL.md."
        );
    }

    #[tokio::test]
    async fn reads_the_legacy_workspace_skill_path_when_home_is_unavailable() {
        let sandbox = FakeSandbox::new("sandbox-legacy-workspace-path", None)
            .with_file("/workspace/skills/research/SKILL.md", "# Research\n");
        let access = FakeSandboxAccess(sandbox);

        let instructions = load_skill_from_sandbox(&access, "research", &[])
            .await
            .expect("skill instructions");
        assert_eq!(instructions, "# Research\n");
    }

    #[tokio::test]
    async fn throws_when_the_skill_is_missing() {
        let sandbox = FakeSandbox::new("sandbox-missing-skill", Some("/home/agent"));
        let access = FakeSandboxAccess(sandbox);

        let error = load_skill_from_sandbox(&access, "missing", &[])
            .await
            .expect_err("no such skill");
        assert!(
            error.to_string().starts_with("No skill named \"missing\""),
            "{error}"
        );
    }

    #[tokio::test]
    async fn lists_available_skill_names_when_the_requested_id_is_missing() {
        let sandbox = FakeSandbox::new("sandbox-available-names-hint", Some("/home/agent"));
        let access = FakeSandboxAccess(sandbox);
        let available = vec![
            "custom__talk-like-a-dog".to_string(),
            "research".to_string(),
        ];

        let error = load_skill_from_sandbox(&access, "talk-like-a-dog", &available)
            .await
            .expect_err("no such skill");
        assert!(
            error
                .to_string()
                .ends_with("Available skills: custom__talk-like-a-dog, research."),
            "{error}"
        );
    }

    #[tokio::test]
    async fn reads_text_and_bytes_relative_to_the_skill_root() {
        let sandbox = FakeSandbox::new("sandbox-skill-handle-reads", Some("/home/agent"))
            .with_file(
                "/home/agent/.agents/skills/research/references/catalog.yml",
                "entities: []\n",
            );
        let access: Arc<dyn SandboxAccess> = Arc::new(FakeSandboxAccess(sandbox));
        let handle = create_sandbox_skill_handle(access, "research").expect("skill handle");

        assert_eq!(handle.name(), "research");
        let file = handle.file("references/catalog.yml");
        assert_eq!(file.text().await.expect("text"), "entities: []\n");
        assert_eq!(
            file.bytes().await.expect("bytes"),
            "entities: []\n".as_bytes()
        );
    }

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
                has_files: None,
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

/// 1:1 ports of eve's `execution/skills/instructions.test.ts`.
#[cfg(test)]
mod eve_ports {
    use super::*;

    fn skill(name: &str) -> AvailableSkillDescription {
        AvailableSkillDescription {
            description: "A test skill".into(),
            name: name.into(),
            has_files: None,
        }
    }

    /// eve: "omits the path for skills without sandbox files"
    #[test]
    fn omits_the_path_for_skills_without_sandbox_files() {
        let result = format_available_skills_section(
            &[AvailableSkillDescription {
                description: "Inline only".into(),
                name: "inline".into(),
                has_files: Some(false),
            }],
            None,
        )
        .unwrap();
        assert_eq!(result.lines().last().unwrap(), "- inline: Inline only");
    }

    #[test]
    fn returns_null_when_there_are_no_skills() {
        assert!(format_available_skills_section(&[], None).is_none());
    }

    #[test]
    fn produces_available_skills_menu_listing_all_skills() {
        let result = format_available_skills_section(&[skill("test-skill")], None).unwrap();
        assert!(result.contains("Available skills"));
        assert!(result.contains(
            "If the user names a skill or the request clearly matches one of the descriptions below, call load_skill before proceeding."
        ));
        assert!(
            result.contains(
                "If multiple skills match, activate the minimal set that covers the task."
            )
        );
        assert!(result.contains("Skill files live under `$HOME/.agents/skills/<skill>/`"));
        assert!(
            result.contains(
                "`/workspace/skills/<skill>/` as the fallback when `$HOME` is unavailable"
            )
        );
        assert!(
            result.contains(
                "resolve them relative to the directory containing that specific SKILL.md"
            )
        );
        assert!(result.contains(
            "- test-skill: A test skill (path: $HOME/.agents/skills/test-skill/SKILL.md)"
        ));
    }

    #[test]
    fn always_lists_all_skills_in_the_menu_regardless_of_activation_state() {
        let result =
            format_available_skills_section(&[skill("skill-one"), skill("skill-two")], None)
                .unwrap();
        assert!(result.contains("Available skills"));
        assert!(result.contains("- skill-one: A test skill"));
        assert!(result.contains("- skill-two: A test skill"));
    }

    #[test]
    fn never_includes_active_skill_markdown_content() {
        let result = format_available_skills_section(&[skill("test-skill")], None).unwrap();
        assert!(result.contains("Available skills"));
        assert!(result.contains("- test-skill: A test skill"));
        assert!(!result.contains("Skill (test-skill)"));
        assert!(!result.contains("# Full Instructions"));
    }
}
