//! Dynamic skill dispatch and sandbox materialization (`context/dynamic-skill-lifecycle.ts`).
//!
//! `PENDING_SKILL_ANNOUNCEMENT_KEY` lives in `adam_context::lifecycles` (the tool loop reads it);
//! everything resolver-driven lives here.

use std::collections::BTreeSet;

use adam_compiler::workspace_resources::{
    assert_safe_skill_package_file_path, assert_safe_skill_package_name,
};
use adam_context::keys::{DYNAMIC_SKILL_MANIFEST_KEY, DurableDynamicSkillMetadata, SANDBOX_KEY};
use adam_context::lifecycles::PENDING_SKILL_ANNOUNCEMENT_KEY;
use adam_context::{ContextReaderExt, SandboxAccess, SharedContext};
use adam_definitions::sandbox::SandboxSession;
use adam_definitions::skill::{DynamicSkillResult, NamedSkillDefinition, SkillDefinition};
use adam_harness::HarnessError;
use adam_protocol::ModelMessage;
use adam_sandbox::skills::{remove_skill_package, resolve_skill_root, write_skill_package};
use futures::future::join_all;
use indexmap::IndexMap;

use crate::BoxError;
use crate::lifecycles::resolve_context::{check_dynamic_evaluation_abort, evaluate_dynamic};
use crate::skills::{AvailableSkillDescription, format_available_skills_section};
use crate::types::ResolvedDynamicSkillResolver;

/// eve's single-entry map key for a resolver that returned one `define_skill()` value.
pub const SINGLE_ENTRY_KEY: &str = "_single";

fn qualify_dynamic_skill_names(
    resolver: &ResolvedDynamicSkillResolver,
    result: &DynamicSkillResult,
) -> Vec<(String, SkillDefinition)> {
    match result {
        DynamicSkillResult::None => Vec::new(),
        // A single returned define_skill is named after the file slug (already namespaced for an
        // extension). A map names each entry by its bare key.
        DynamicSkillResult::Single(entry) => vec![(resolver.slug.clone(), entry.clone())],
        DynamicSkillResult::Map(entries) => {
            // Map entries from an extension resolver are prefixed with the mount namespace so
            // extension-produced skills are namespaced like the extension's static skills; a
            // non-extension resolver's keys stay bare.
            let prefix = match resolver.extension_namespace.as_deref() {
                None => String::new(),
                Some(namespace) => format!("{namespace}__"),
            };
            entries
                .iter()
                .map(|(key, entry)| (format!("{prefix}{key}"), entry.clone()))
                .collect()
        }
    }
}

/// Validates a resolved dynamic skill's name and file paths before it is written to (or removed
/// from) the sandbox, mirroring eve's `normalizeSkillPackage({ ...entry, name })` call over each
/// resolved entry (`context/dynamic-skill-lifecycle.ts`). Compiled skills go through
/// `adam_compiler::workspace_resources::normalize_skill_package` for the same checks; a dynamic
/// resolver's output never becomes a `CompiledSkillDefinition`, so the checks are applied directly
/// here instead.
fn validate_dynamic_skill_package(name: &str, skill: &SkillDefinition) -> Result<(), BoxError> {
    assert_safe_skill_package_name(name).map_err(|error| BoxError::from(error.to_string()))?;
    for relative_path in skill.files.iter().flatten().map(|(path, _)| path) {
        assert_safe_skill_package_file_path(relative_path)
            .map_err(|error| BoxError::from(error.to_string()))?;
    }
    Ok(())
}

async fn sandbox_session(
    ctx: &SharedContext,
) -> Result<Option<std::sync::Arc<dyn SandboxSession>>, BoxError> {
    let access: Option<std::sync::Arc<dyn SandboxAccess>> = ctx.lock().get(&SANDBOX_KEY).cloned();
    let Some(access) = access else {
        return Err("Dynamic skill resolution requires the framework sandbox context.".into());
    };
    access.get().await
}

/// `formatDynamicSkillAnnouncement`: renders the "Available skills" section for the whole
/// dynamic manifest, resolving the sandbox skill root when a sandbox is attached.
pub async fn format_dynamic_skill_announcement(
    ctx: &SharedContext,
    manifest: &IndexMap<String, Vec<DurableDynamicSkillMetadata>>,
) -> Result<String, BoxError> {
    let skill_root = match sandbox_session(ctx).await? {
        None => None,
        Some(session) => Some(resolve_skill_root(&*session).await),
    };
    let skills: Vec<AvailableSkillDescription> = manifest
        .values()
        .flatten()
        .map(|skill| AvailableSkillDescription {
            description: skill.description.clone(),
            name: skill.name.clone(),
            has_files: None,
        })
        .collect();
    Ok(
        format_available_skills_section(&skills, skill_root.as_deref())
            .unwrap_or_else(|| "Available skills: none".to_string()),
    )
}

struct DynamicSkillUpdate {
    resolver_slug: String,
    skills: Vec<NamedSkillDefinition>,
}

/// Inputs to [`evaluate_dynamic_skills`].
pub struct EvaluateDynamicSkillsInput<'a> {
    pub ctx: &'a SharedContext,
    pub resolvers: &'a [ResolvedDynamicSkillResolver],
    pub messages: &'a [ModelMessage],
    pub channel_kind: Option<String>,
}

/// Brings the sandbox's skill packages to `next` and describes them for the model.
async fn write_skill_packages(
    ctx: &SharedContext,
    previous: &IndexMap<String, Vec<DurableDynamicSkillMetadata>>,
    next: &IndexMap<String, Vec<DurableDynamicSkillMetadata>>,
    updates: &[DynamicSkillUpdate],
) -> Result<String, BoxError> {
    check_dynamic_evaluation_abort(ctx)?;
    if let Some(session) = sandbox_session(ctx).await? {
        check_dynamic_evaluation_abort(ctx)?;
        let root = resolve_skill_root(&*session).await;
        let kept: BTreeSet<&str> = next
            .values()
            .flatten()
            .map(|skill| skill.name.as_str())
            .collect();
        let removed: BTreeSet<&str> = updates
            .iter()
            .flat_map(|update| previous.get(&update.resolver_slug).into_iter().flatten())
            .map(|skill| skill.name.as_str())
            .filter(|name| !kept.contains(name))
            .collect();
        for name in removed {
            check_dynamic_evaluation_abort(ctx)?;
            remove_skill_package(&*session, &root, name).await?;
        }
        for skill in updates.iter().flat_map(|update| &update.skills) {
            check_dynamic_evaluation_abort(ctx)?;
            write_skill_package(&*session, &root, skill).await?;
        }
    }
    format_dynamic_skill_announcement(ctx, next).await
}

/// Evaluates skills for the current model call and materializes their validated packages.
pub async fn evaluate_dynamic_skills(
    input: EvaluateDynamicSkillsInput<'_>,
) -> Result<(), BoxError> {
    let manifest = input
        .ctx
        .lock()
        .get(&DYNAMIC_SKILL_MANIFEST_KEY)
        .cloned()
        .unwrap_or_default();

    let outcomes = join_all(input.resolvers.iter().map(|resolver| {
        let input = &input;
        async move {
            let scope = format!("skills:{}", resolver.slug);
            let evaluation = evaluate_dynamic(
                input.ctx,
                &resolver.source,
                &scope,
                &resolver.definition,
                input.messages.to_vec(),
                input.channel_kind.clone(),
            )
            .await?;
            let (result, commit) = evaluation.into_parts();
            let named = qualify_dynamic_skill_names(resolver, &result);
            Ok::<_, BoxError>((resolver, named, commit))
        }
    }))
    .await;
    check_dynamic_evaluation_abort(input.ctx)?;
    let mut commits = Vec::new();

    // Removed definitions withdraw their packages even when no remaining resolver runs.
    let active: BTreeSet<&str> = input.resolvers.iter().map(|r| r.slug.as_str()).collect();
    let mut updates: Vec<DynamicSkillUpdate> = manifest
        .keys()
        .filter(|slug| !active.contains(slug.as_str()))
        .map(|slug| DynamicSkillUpdate {
            resolver_slug: slug.clone(),
            skills: Vec::new(),
        })
        .collect();
    for outcome in outcomes {
        match outcome {
            Err(error) => {
                tracing::error!(
                    %error,
                    "Dynamic skill resolver threw — skipping."
                );
            }
            Ok((resolver, named, commit)) => {
                commits.push(commit);
                let mut skills = Vec::with_capacity(named.len());
                for (name, skill) in named {
                    validate_dynamic_skill_package(&name, &skill)?;
                    skills.push(NamedSkillDefinition { name, skill });
                }
                updates.push(DynamicSkillUpdate {
                    resolver_slug: resolver.slug.clone(),
                    skills,
                });
            }
        }
    }
    if updates.is_empty() {
        return Ok(());
    }

    let mut new_manifest = manifest.clone();
    for update in &updates {
        if update.skills.is_empty() {
            new_manifest.shift_remove(&update.resolver_slug);
        } else {
            new_manifest.insert(
                update.resolver_slug.clone(),
                update
                    .skills
                    .iter()
                    .map(|skill| DurableDynamicSkillMetadata {
                        description: skill.skill.description.clone(),
                        name: skill.name.clone(),
                    })
                    .collect(),
            );
        }
    }

    // A dynamic skill whose name matches an authored skill overrides it: the dynamic write
    // overwrites the authored file at the same sandbox path, so load_skill returns the dynamic
    // body. Two dynamic resolvers emitting the same name is a genuine ambiguity and still fails.
    let mut dynamic_skill_owners: IndexMap<String, String> = IndexMap::new();
    for (resolver_slug, skills) in &new_manifest {
        for skill in skills {
            if let Some(previous_owner) = dynamic_skill_owners.get(&skill.name) {
                return Err(format!(
                    "Dynamic skill \"{}\" from resolver \"{resolver_slug}\" collides with dynamic resolver \"{previous_owner}\". Namespace the map key manually, e.g. \"{resolver_slug}__{}\".",
                    skill.name, skill.name
                )
                .into());
            }
            dynamic_skill_owners.insert(skill.name.clone(), resolver_slug.clone());
        }
    }

    let announcement = write_skill_packages(input.ctx, &manifest, &new_manifest, &updates)
        .await
        .map_err(HarnessError::sandbox_files)?;
    check_dynamic_evaluation_abort(input.ctx)?;
    for commit in commits {
        commit.commit()?;
    }
    input
        .ctx
        .lock()
        .set(&DYNAMIC_SKILL_MANIFEST_KEY, new_manifest.clone());
    input
        .ctx
        .lock()
        .set_virtual_context(&PENDING_SKILL_ANNOUNCEMENT_KEY, announcement);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lifecycles::test_support::*;
    use adam_definitions::sandbox::{SandboxBackendSessionState, SandboxDeleteOptions};
    use adam_definitions::skill::SkillHandle;
    use adam_definitions::{BoxError, BoxFuture};
    use std::sync::Arc;

    /// Sandbox access for an agent without a sandbox: skills are announced but never written.
    struct NoSandboxAccess;

    impl SandboxAccess for NoSandboxAccess {
        fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
            Box::pin(async { Err("no sandbox".into()) })
        }
        fn get(&self) -> BoxFuture<'_, Result<Option<Arc<dyn SandboxSession>>, BoxError>> {
            Box::pin(async { Ok(None) })
        }
        fn delete(&self, _options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn skill_handle(&self, _identifier: &str) -> Box<dyn SkillHandle> {
            unreachable!("tests without a sandbox never take a skill handle")
        }
    }

    fn skill_context() -> SharedContext {
        let ctx = test_context();
        ctx.lock().set(
            &SANDBOX_KEY,
            Arc::new(NoSandboxAccess) as Arc<dyn SandboxAccess>,
        );
        ctx
    }

    fn skill(description: &str) -> SkillDefinition {
        SkillDefinition {
            description: description.to_string(),
            license: None,
            markdown: format!("# {description}"),
            metadata: None,
            files: None,
        }
    }

    fn skill_map(entries: &[(&str, &str)]) -> DynamicSkillResult {
        DynamicSkillResult::Map(
            entries
                .iter()
                .map(|(key, description)| ((*key).to_string(), skill(description)))
                .collect(),
        )
    }

    async fn dispatch(
        ctx: &SharedContext,
        resolvers: &[ResolvedDynamicSkillResolver],
    ) -> Result<(), BoxError> {
        evaluate_dynamic_skills(EvaluateDynamicSkillsInput {
            ctx,
            resolvers,
            messages: &[],
            channel_kind: None,
        })
        .await
    }

    fn manifest_names(ctx: &SharedContext) -> Vec<String> {
        ctx.lock()
            .get(&DYNAMIC_SKILL_MANIFEST_KEY)
            .cloned()
            .unwrap_or_default()
            .values()
            .flatten()
            .map(|skill| skill.name.clone())
            .collect()
    }

    fn announcement(ctx: &SharedContext) -> String {
        ctx.lock()
            .get(&PENDING_SKILL_ANNOUNCEMENT_KEY)
            .cloned()
            .unwrap_or_default()
    }

    #[tokio::test]
    async fn names_map_entries_by_their_bare_key() {
        let ctx = skill_context();
        let resolver = skill_resolver("pack", |_| Ok(skill_map(&[("forecasting", "Weather")])));
        dispatch(&ctx, std::slice::from_ref(&resolver))
            .await
            .unwrap();
        assert_eq!(manifest_names(&ctx), ["forecasting"]);
        assert!(announcement(&ctx).contains("- forecasting: Weather"));
    }

    #[tokio::test]
    async fn prefixes_map_entries_with_the_mount_namespace_for_an_extension_resolver() {
        let ctx = skill_context();
        let mut resolver = skill_resolver("pack", |_| Ok(skill_map(&[("forecasting", "Weather")])));
        resolver.extension_namespace = Some("ext".into());
        dispatch(&ctx, std::slice::from_ref(&resolver))
            .await
            .unwrap();
        assert_eq!(manifest_names(&ctx), ["ext__forecasting"]);
    }

    /// "lets a dynamic skill override a same-named authored skill instead of throwing". Authored
    /// skills are never consulted for collisions, so the dispatch succeeds and the dynamic skill
    /// owns the name; with a sandbox, `write_skill_package` writes it to the same
    /// `<skill root>/<name>/SKILL.md` path the authored skill was mounted at.
    #[tokio::test]
    async fn lets_a_dynamic_skill_override_a_same_named_authored_skill_instead_of_throwing() {
        let ctx = skill_context();
        let resolver = skill_resolver("custom", |_| {
            Ok(skill_map(&[("talk-like-a-dog", "Dynamic override")]))
        });
        dispatch(&ctx, std::slice::from_ref(&resolver))
            .await
            .expect("a dynamic skill may shadow an authored one");
        let manifest = ctx
            .lock()
            .get(&DYNAMIC_SKILL_MANIFEST_KEY)
            .cloned()
            .unwrap_or_default();
        assert_eq!(
            manifest.get("custom").map(|skills| skills
                .iter()
                .map(|skill| (skill.name.as_str(), skill.description.as_str()))
                .collect::<Vec<_>>()),
            Some(vec![("talk-like-a-dog", "Dynamic override")])
        );
    }

    #[tokio::test]
    async fn collapses_a_directly_returned_single_define_skill_to_the_bare_slug() {
        let ctx = skill_context();
        let resolver = skill_resolver("forecasting", |_| {
            Ok(DynamicSkillResult::Single(skill("Weather")))
        });
        dispatch(&ctx, std::slice::from_ref(&resolver))
            .await
            .unwrap();
        assert_eq!(manifest_names(&ctx), ["forecasting"]);
    }

    #[tokio::test]
    async fn announces_when_all_dynamic_skills_are_withdrawn() {
        let ctx = skill_context();
        let present = skill_resolver("pack", |_| Ok(skill_map(&[("forecasting", "Weather")])));
        dispatch(&ctx, &[present]).await.unwrap();
        assert!(announcement(&ctx).contains("forecasting"));
        let withdrawn = skill_resolver("pack", |_| Ok(DynamicSkillResult::None));
        dispatch(&ctx, &[withdrawn]).await.unwrap();
        assert!(manifest_names(&ctx).is_empty());
        assert_eq!(announcement(&ctx), "Available skills: none");
    }

    #[tokio::test]
    async fn keeps_remaining_dynamic_skills_in_the_announcement_when_one_resolver_removes_its_skill()
     {
        let ctx = skill_context();
        let keep = skill_resolver("keep", |_| Ok(skill_map(&[("kept", "Kept")])));
        let drop = skill_resolver("drop", |_| Ok(skill_map(&[("dropped", "Dropped")])));
        dispatch(&ctx, &[keep.clone(), drop]).await.unwrap();
        assert_eq!(manifest_names(&ctx), ["kept", "dropped"]);
        let dropped = skill_resolver("drop", |_| Ok(DynamicSkillResult::None));
        dispatch(&ctx, &[keep, dropped]).await.unwrap();
        assert_eq!(manifest_names(&ctx), ["kept"]);
        assert!(announcement(&ctx).contains("- kept: Kept"));
    }

    #[tokio::test]
    async fn rejects_a_resolved_dynamic_skill_with_an_unsafe_name() {
        let ctx = skill_context();
        let resolver = skill_resolver("pack", |_| Ok(skill_map(&[("tenant;touch-x", "Bad")])));
        let error = dispatch(&ctx, std::slice::from_ref(&resolver))
            .await
            .expect_err("an unsafe dynamic skill name must not be written");
        assert!(error.to_string().contains("Expected skill name"), "{error}");
        assert!(manifest_names(&ctx).is_empty());
    }

    #[tokio::test]
    async fn rejects_a_resolved_dynamic_skill_with_an_unsafe_file_path() {
        let ctx = skill_context();
        let mut escaping_skill = skill("Bad");
        escaping_skill.files = Some(std::collections::BTreeMap::from([(
            "../escape.md".to_string(),
            adam_definitions::skill::SkillFileContent::Text("nope".to_string()),
        )]));
        let resolver = skill_resolver("pack", move |_| {
            Ok(DynamicSkillResult::Map(std::collections::BTreeMap::from([
                ("forecasting".to_string(), escaping_skill.clone()),
            ])))
        });
        let error = dispatch(&ctx, std::slice::from_ref(&resolver))
            .await
            .expect_err("an unsafe dynamic skill file path must not be written");
        assert!(
            error.to_string().contains("relative POSIX paths"),
            "{error}"
        );
        assert!(manifest_names(&ctx).is_empty());
    }

    #[tokio::test]
    async fn throws_and_recommends_manual_namespacing_when_two_resolvers_emit_the_same_name() {
        let ctx = skill_context();
        let first = skill_resolver("a", |_| Ok(skill_map(&[("shared", "A")])));
        let second = skill_resolver("b", |_| Ok(skill_map(&[("shared", "B")])));
        let error = dispatch(&ctx, &[first, second])
            .await
            .expect_err("colliding dynamic skill names are fatal");
        assert!(error.to_string().contains("Namespace the map key manually"));
    }

    #[tokio::test]
    async fn rebuilds_the_announcement_from_the_durable_manifest_after_a_step_boundary() {
        let ctx = skill_context();
        let resolver = skill_resolver("pack", |_| Ok(skill_map(&[("forecasting", "Weather")])));
        dispatch(&ctx, std::slice::from_ref(&resolver))
            .await
            .unwrap();
        ctx.lock().clear_virtual_context();
        ctx.lock().set(
            &SANDBOX_KEY,
            Arc::new(NoSandboxAccess) as Arc<dyn SandboxAccess>,
        );
        assert!(announcement(&ctx).is_empty());
        dispatch(&ctx, &[resolver]).await.unwrap();
        assert!(announcement(&ctx).contains("- forecasting: Weather"));
    }

    #[tokio::test]
    async fn logs_and_skips_throwing_resolvers() {
        let ctx = skill_context();
        let failing = skill_resolver("bad", |_| Err("boom".into()));
        let working = skill_resolver("good", |_| Ok(skill_map(&[("ok", "Ok")])));
        dispatch(&ctx, &[failing, working]).await.unwrap();
        assert_eq!(manifest_names(&ctx), ["ok"]);
    }
    #[tokio::test]
    async fn removed_definitions_withdraw_their_skill_packages_and_announcement() {
        let ctx = skill_context();
        let resolver = skill_resolver("pack", |_| Ok(skill_map(&[("forecasting", "Weather")])));
        dispatch(&ctx, &[resolver]).await.unwrap();
        dispatch(&ctx, &[]).await.unwrap();
        assert!(manifest_names(&ctx).is_empty());
        assert_eq!(announcement(&ctx), "Available skills: none");
    }
}
