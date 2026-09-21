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
    session
        .remove_path(adam_definitions::sandbox::SandboxRemovePathOptions {
            path: format!("{root}/{name}"),
            force: true,
            recursive: true,
            abort: None,
        })
        .await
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
    use indexmap::IndexMap;

    use super::*;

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
