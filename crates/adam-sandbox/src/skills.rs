//! Skill materialization and the runtime `SkillHandle`/`SkillFile` a sandbox session hands out
//! through `ctx.get_skill()` (`shared/skill-paths.ts`'s sandbox-facing half).
//!
//! `adam-tools::skill_paths` already ports the model-facing `$HOME` resolution eve's tools use
//! when a model passes a literal `$HOME/...` path to `read_file`/`write_file`; `adam-sandbox`
//! cannot depend on `adam-tools` (the dependency edge runs the other way), so the small `$HOME`
//! probe this module needs for its own two independent jobs — writing `SKILL.md` files into a
//! freshly bootstrapped sandbox, and reading them back for `ctx.get_skill()` — is kept local
//! rather than shared.

use std::sync::Arc;

use adam_definitions::BoxError;
use adam_definitions::sandbox::{SandboxRunOptions, SandboxSession};
use adam_definitions::skill::{NamedSkillDefinition, SkillFile, SkillHandle};

/// Where skills are mounted in the sandbox, as the model sees it.
pub const SKILL_ROOT_MODEL_PATH: &str = "$HOME/.agents/skills";
/// Fallback root used when the sandbox has no usable `$HOME` (matches
/// `adam_tools::skill_paths::FALLBACK_SKILL_ROOT`).
pub const SKILL_ROOT_FALLBACK: &str = "/workspace/skills";

const HOME_PROBE_COMMAND: &str = "printf '%s\\n' \"$HOME\"";

/// Resolves the real, absolute directory skills live under in `session` (probes `$HOME`, falls
/// back to [`SKILL_ROOT_FALLBACK`]).
pub async fn resolve_skill_root(session: &dyn SandboxSession) -> String {
    match probe_home(session).await {
        Some(home) if home == "/" => "/.agents/skills".to_string(),
        Some(home) => format!("{home}/.agents/skills"),
        None => SKILL_ROOT_FALLBACK.to_string(),
    }
}

async fn probe_home(session: &dyn SandboxSession) -> Option<String> {
    let result = session
        .run(SandboxRunOptions::shell(HOME_PROBE_COMMAND))
        .await
        .ok()?;
    if result.exit_code != 0 {
        return None;
    }
    let home = result.stdout.trim();
    let usable = !home.is_empty()
        && home.starts_with('/')
        && !home.contains('\0')
        && !home.contains('\n')
        && !home.contains('\r');
    if !usable {
        return None;
    }
    Some(if home == "/" {
        home.to_string()
    } else {
        home.trim_end_matches('/').to_string()
    })
}

/// Writes every authored skill's `SKILL.md` (and any sibling package files) into the sandbox,
/// under the resolved skill root. Called from a sandbox's `bootstrap` hook (so it lands in the
/// prewarmed template) or `on_session` hook (per-session skills).
pub async fn materialize_skills(
    session: &dyn SandboxSession,
    skills: &[NamedSkillDefinition],
) -> Result<(), BoxError> {
    let root = resolve_skill_root(session).await;
    for skill in skills {
        let skill_dir = format!("{root}/{}", skill.name);
        session
            .write_text_file(
                &format!("{skill_dir}/SKILL.md"),
                render_skill_markdown(skill),
            )
            .await?;
        if let Some(files) = &skill.skill.files {
            for (relative_path, content) in files {
                session
                    .write_binary_file(
                        &format!("{skill_dir}/{relative_path}"),
                        bytes::Bytes::copy_from_slice(content.as_bytes()),
                    )
                    .await?;
            }
        }
    }
    Ok(())
}

/// Writes one skill package into an already-resolved skill root
/// (`shared/skill-package.ts` `writeSkillPackageToSandbox`).
///
/// Split out of [`materialize_skills`] so the dynamic skill lifecycle can materialize one
/// resolver's output without re-probing `$HOME` for every skill.
pub async fn write_skill_package(
    session: &dyn SandboxSession,
    root: &str,
    skill: &NamedSkillDefinition,
) -> Result<(), BoxError> {
    let skill_dir = format!("{root}/{}", skill.name);
    session
        .write_text_file(
            &format!("{skill_dir}/SKILL.md"),
            render_skill_markdown(skill),
        )
        .await?;
    if let Some(files) = &skill.skill.files {
        for (relative_path, content) in files {
            session
                .write_binary_file(
                    &format!("{skill_dir}/{relative_path}"),
                    bytes::Bytes::copy_from_slice(content.as_bytes()),
                )
                .await?;
        }
    }
    Ok(())
}

/// Removes one skill package directory (`shared/skill-package.ts`
/// `removeSkillPackageFromSandbox`). Missing directories are not an error.
pub async fn remove_skill_package(
    session: &dyn SandboxSession,
    root: &str,
    name: &str,
) -> Result<(), BoxError> {
    assert_safe_skill_package_name(name)?;
    session
        .remove_path(adam_definitions::sandbox::SandboxRemovePathOptions {
            path: format!("{root}/{name}"),
            force: true,
            recursive: true,
            abort: None,
        })
        .await
}

/// Validates a runtime-contributed skill name before it becomes one path segment under the
/// sandbox skill root, mirroring eve's `assertSafeSkillPackageName` call inside
/// `removeSkillPackageFromSandbox`. `adam-compiler::workspace_resources` carries the same check
/// for the compile-time half; kept local here rather than shared (see the module doc comment).
fn assert_safe_skill_package_name(name: &str) -> Result<(), BoxError> {
    let first_ok = name
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphanumeric());
    let rest_ok = name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '_' || c == '-');
    let drive =
        name.len() >= 2 && name.as_bytes()[0].is_ascii_alphabetic() && name.as_bytes()[1] == b':';
    if name.is_empty()
        || name.starts_with('.')
        || name.contains('/')
        || name.contains('\\')
        || name.contains("..")
        || !first_ok
        || !rest_ok
        || drive
    {
        return Err(
            "Expected skill name to be a non-empty shell-safe path segment starting with an alphanumeric character and containing only alphanumerics, \".\", \"_\", or \"-\"."
                .into(),
        );
    }
    Ok(())
}

/// Renders a skill's `SKILL.md`: YAML frontmatter (`description`, optional `license`, optional
/// metadata) followed by the authored markdown body.
fn render_skill_markdown(skill: &NamedSkillDefinition) -> String {
    let mut frontmatter = format!(
        "name: {}\ndescription: {}\n",
        skill.name, skill.skill.description
    );
    if let Some(license) = &skill.skill.license {
        frontmatter.push_str(&format!("license: {license}\n"));
    }
    if let Some(metadata) = &skill.skill.metadata
        && !metadata.is_empty()
    {
        frontmatter.push_str("metadata:\n");
        for (key, value) in metadata {
            frontmatter.push_str(&format!("  {key}: {value}\n"));
        }
    }
    format!(
        "---\n{frontmatter}---\n\n{}\n",
        skill.skill.markdown.trim_end()
    )
}

/// The [`SkillHandle`] handed out by `InstalledSandboxAccess`'s
/// [`SandboxAccess::skill_handle`](adam_context::SandboxAccess::skill_handle) implementation.
pub struct SandboxSkillHandle {
    pub name: String,
    pub get_session: SkillSessionGetter,
}

/// Lazily resolves the live sandbox session a skill file read runs against.
pub type SkillSessionGetter = Arc<
    dyn Fn() -> adam_definitions::BoxFuture<'static, Result<Arc<dyn SandboxSession>, BoxError>>
        + Send
        + Sync,
>;

impl SkillHandle for SandboxSkillHandle {
    fn name(&self) -> &str {
        &self.name
    }
    fn file(&self, relative_path: &str) -> Box<dyn SkillFile> {
        Box::new(SandboxSkillFile {
            skill_name: self.name.clone(),
            relative_path: relative_path.to_string(),
            get_session: self.get_session.clone(),
        })
    }
}

struct SandboxSkillFile {
    skill_name: String,
    relative_path: String,
    get_session: SkillSessionGetter,
}

impl SandboxSkillFile {
    async fn resolve_path(&self) -> Result<(Arc<dyn SandboxSession>, String), BoxError> {
        let session = (self.get_session)().await?;
        let root = resolve_skill_root(session.as_ref()).await;
        let path = format!("{root}/{}/{}", self.skill_name, self.relative_path);
        Ok((session, path))
    }
}

impl SkillFile for SandboxSkillFile {
    fn bytes(&self) -> adam_definitions::BoxFuture<'_, Result<Vec<u8>, BoxError>> {
        Box::pin(async move {
            let (session, path) = self.resolve_path().await?;
            let bytes = session
                .read_binary_file(&path)
                .await?
                .ok_or_else(|| format!("skill file not found: {path}"))?;
            Ok(bytes.to_vec())
        })
    }
    fn text(&self) -> adam_definitions::BoxFuture<'_, Result<String, BoxError>> {
        Box::pin(async move {
            let (session, path) = self.resolve_path().await?;
            session
                .read_text_file(adam_definitions::sandbox::SandboxReadTextFileOptions {
                    path: path.clone(),
                    ..Default::default()
                })
                .await?
                .ok_or_else(|| format!("skill file not found: {path}").into())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use adam_definitions::sandbox::{
        SandboxCommandResult, SandboxProcess, SandboxRemovePathOptions, SandboxSpawnOptions,
    };
    use adam_definitions::{BoxFuture, BoxStream};
    use bytes::Bytes;
    use indexmap::IndexMap;
    use parking_lot::Mutex;

    use super::*;

    /// An in-memory sandbox that only answers the `$HOME` probe and file writes/removes, ported
    /// from eve's `#internal/testing/mocks/mock-sandbox.js`.
    struct FakeSandboxSession {
        home: Option<String>,
        files: Mutex<BTreeMap<String, Vec<u8>>>,
        removed_paths: Mutex<Vec<String>>,
    }

    impl FakeSandboxSession {
        fn new(home: Option<&str>) -> Self {
            Self {
                home: home.map(str::to_string),
                files: Mutex::new(BTreeMap::new()),
                removed_paths: Mutex::new(Vec::new()),
            }
        }
        fn with_file(self, path: &str, content: &str) -> Self {
            self.files
                .lock()
                .insert(path.to_string(), content.as_bytes().to_vec());
            self
        }
        fn file(&self, path: &str) -> Option<String> {
            self.files
                .lock()
                .get(path)
                .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
        }
    }

    impl SandboxSession for FakeSandboxSession {
        fn id(&self) -> &str {
            "fake"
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
            Box::pin(async move { Ok(self.files.lock().get(&path).cloned().map(Bytes::from)) })
        }
        fn read_text_file(
            &self,
            options: adam_definitions::sandbox::SandboxReadTextFileOptions,
        ) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
            let content = self.file(&options.path);
            Box::pin(async move { Ok(content) })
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
            path: &str,
            data: Bytes,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            let path = path.to_string();
            Box::pin(async move {
                self.files.lock().insert(path, data.to_vec());
                Ok(())
            })
        }
        fn write_text_file(&self, path: &str, text: String) -> BoxFuture<'_, Result<(), BoxError>> {
            let path = path.to_string();
            Box::pin(async move {
                self.files.lock().insert(path, text.into_bytes());
                Ok(())
            })
        }
        fn remove_path(
            &self,
            options: SandboxRemovePathOptions,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async move {
                self.removed_paths.lock().push(options.path.clone());
                let prefix = format!("{}/", options.path);
                self.files
                    .lock()
                    .retain(|key, _| *key != options.path && !key.starts_with(&prefix));
                Ok(())
            })
        }
        fn set_network_policy(
            &self,
            _policy: adam_definitions::sandbox::SandboxNetworkPolicy,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
    }

    #[tokio::test]
    async fn writes_generated_and_sibling_files_into_the_live_skill_package_directory() {
        let session = FakeSandboxSession::new(Some("/home/agent"));
        let skill = NamedSkillDefinition {
            name: "tenant".into(),
            skill: adam_definitions::skill::SkillDefinition {
                description: "Tenant-specific procedures.".into(),
                license: None,
                markdown: "Follow tenant policy.".into(),
                metadata: None,
                files: Some(BTreeMap::from([(
                    "references/policy.md".to_string(),
                    adam_definitions::skill::SkillFileContent::Text("Policy body".to_string()),
                )])),
            },
        };
        let root = resolve_skill_root(&session).await;

        write_skill_package(&session, &root, &skill)
            .await
            .expect("write skill package");

        assert_eq!(
            session.file("/home/agent/.agents/skills/tenant/SKILL.md"),
            Some("---\nname: tenant\ndescription: Tenant-specific procedures.\n---\n\nFollow tenant policy.\n".to_string())
        );
        assert_eq!(
            session.file("/home/agent/.agents/skills/tenant/references/policy.md"),
            Some("Policy body".to_string())
        );
    }

    #[tokio::test]
    async fn falls_back_to_the_legacy_workspace_skill_directory_when_home_is_unavailable() {
        let session = FakeSandboxSession::new(None);
        let skill = NamedSkillDefinition {
            name: "tenant".into(),
            skill: adam_definitions::skill::SkillDefinition {
                description: "Tenant-specific procedures.".into(),
                license: None,
                markdown: "Follow tenant policy.".into(),
                metadata: None,
                files: None,
            },
        };
        let root = resolve_skill_root(&session).await;

        write_skill_package(&session, &root, &skill)
            .await
            .expect("write skill package");

        assert!(
            session
                .file("/workspace/skills/tenant/SKILL.md")
                .unwrap()
                .contains("Follow tenant policy.")
        );
    }

    #[tokio::test]
    async fn removes_only_the_resolved_home_package_directory() {
        let session = FakeSandboxSession::new(Some("/home/agent"))
            .with_file(
                "/home/agent/.agents/skills/tenant_policy-1/SKILL.md",
                "Tenant policy",
            )
            .with_file(
                "/home/agent/.agents/skills/tenant_policy-1/references/policy.md",
                "Policy",
            )
            .with_file(
                "/workspace/skills/tenant_policy-1/SKILL.md",
                "Tenant policy",
            )
            .with_file(
                "/workspace/skills/tenant_policy-1/references/policy.md",
                "Policy",
            );
        let root = resolve_skill_root(&session).await;

        remove_skill_package(&session, &root, "tenant_policy-1")
            .await
            .expect("remove skill package");

        assert_eq!(
            *session.removed_paths.lock(),
            vec!["/home/agent/.agents/skills/tenant_policy-1".to_string()]
        );
        assert!(
            session
                .file("/home/agent/.agents/skills/tenant_policy-1/SKILL.md")
                .is_none()
        );
        assert!(
            session
                .file("/home/agent/.agents/skills/tenant_policy-1/references/policy.md")
                .is_none()
        );
        assert_eq!(
            session.file("/workspace/skills/tenant_policy-1/SKILL.md"),
            Some("Tenant policy".to_string())
        );
        assert_eq!(
            session.file("/workspace/skills/tenant_policy-1/references/policy.md"),
            Some("Policy".to_string())
        );
    }

    #[tokio::test]
    async fn removes_workspace_skills_only_when_home_is_unavailable() {
        let session = FakeSandboxSession::new(None)
            .with_file(
                "/workspace/skills/tenant_policy-1/SKILL.md",
                "Tenant policy",
            )
            .with_file(
                "/workspace/skills/tenant_policy-1/references/policy.md",
                "Policy",
            );
        let root = resolve_skill_root(&session).await;

        remove_skill_package(&session, &root, "tenant_policy-1")
            .await
            .expect("remove skill package");

        assert_eq!(
            *session.removed_paths.lock(),
            vec!["/workspace/skills/tenant_policy-1".to_string()]
        );
        assert!(
            session
                .file("/workspace/skills/tenant_policy-1/SKILL.md")
                .is_none()
        );
        assert!(
            session
                .file("/workspace/skills/tenant_policy-1/references/policy.md")
                .is_none()
        );
    }

    #[tokio::test]
    async fn rejects_names_that_are_unsafe_as_skill_package_path_segments() {
        let session = FakeSandboxSession::new(Some("/home/agent"));
        let root = resolve_skill_root(&session).await;

        let error = remove_skill_package(&session, &root, "tenant;touch-x")
            .await
            .expect_err("an unsafe skill name must be rejected");

        assert!(error.to_string().contains("Expected skill name"), "{error}");
        assert!(session.removed_paths.lock().is_empty());
    }

    #[test]
    fn renders_frontmatter_and_body() {
        let skill = NamedSkillDefinition {
            name: "greeter".into(),
            skill: adam_definitions::skill::SkillDefinition {
                description: "Says hello".into(),
                license: Some("MIT".into()),
                markdown: "# Greeter\n\nSays hello.".into(),
                metadata: Some(IndexMap::from([("author".to_string(), "adam".to_string())])),
                files: None,
            },
        };
        let markdown = render_skill_markdown(&skill);
        assert!(markdown.starts_with("---\nname: greeter\ndescription: Says hello\n"));
        assert!(markdown.contains("license: MIT\n"));
        assert!(markdown.contains("  author: adam\n"));
        assert!(markdown.ends_with("# Greeter\n\nSays hello.\n"));
    }
}
