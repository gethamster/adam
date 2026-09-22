//! Binding the resolved agent's authored (static) skills into `load_skill`'s context seam
//! every step (`execution/tools/load-skill.ts`'s `ctx.require(BundleKey).resolvedAgent.skills`).
//!
//! eve reads `resolvedAgent.skills` straight off the bundle at call time; `adam-tools` (where
//! `load_skill` lives) sits below `adam-runtime` in the dependency DAG and must never import it,
//! so `AUTHORED_SKILLS_KEY` (`adam_tools::skills`) is the seam eve doesn't need: this provider is
//! the piece that actually binds it, converting `bundle.resolved_agent().skills` into
//! `AuthoredSkill`s and installing them on the context every step the same way
//! [`crate::connection_provider::ConnectionProvider`] installs the connections tier's registry.

use std::sync::Arc;

use adam_context::provider::{FrameworkContextProvider, ProviderResult};
use adam_context::{ContextReaderExt, SharedContext};
use adam_definitions::{BoxError, BoxFuture};
use adam_harness::types::{HarnessSession, StepResult};
use adam_runtime::runtime_context_keys::BUNDLE_KEY;
use adam_runtime::types::ResolvedSkillDefinition;
use adam_tools::skills::{AUTHORED_SKILLS_KEY, AuthoredSkill};

/// Converts the resolved agent's compiled skills into the `load_skill`-facing shape
/// (`execution/tools/load-skill.ts`'s inline `resolvedAgent.skills` read, minus the fields
/// `load_skill` never needs: `logicalPath`, `sourceId`, `sourceKind`).
fn authored_skills_from_resolved(skills: &[ResolvedSkillDefinition]) -> Vec<AuthoredSkill> {
    skills
        .iter()
        .map(|skill| AuthoredSkill {
            name: skill.name.clone(),
            description: skill.description.clone(),
            markdown: skill.markdown.clone(),
        })
        .collect()
}

/// The framework skills provider: no eve equivalent by name (eve reads the bundle inline), but
/// the same dependency-order slot as [`crate::connection_provider::ConnectionProvider`] in
/// `session/turn_step.rs`'s `frameworkProviders` list.
#[derive(Clone, Copy, Debug, Default)]
pub struct SkillsProvider;

impl FrameworkContextProvider<HarnessSession, StepResult> for SkillsProvider {
    fn key_name(&self) -> &str {
        AUTHORED_SKILLS_KEY.name()
    }

    fn create<'a>(
        &'a self,
        ctx: &'a SharedContext,
        _session: &'a HarnessSession,
    ) -> BoxFuture<'a, Result<Option<ProviderResult<HarnessSession>>, BoxError>> {
        Box::pin(async move {
            let mut guard = ctx.lock();
            let Some(bundle) = guard.get(&BUNDLE_KEY).cloned() else {
                return Ok(None);
            };
            let skills = authored_skills_from_resolved(&bundle.resolved_agent().skills);
            guard.set_virtual_context(&AUTHORED_SKILLS_KEY, Arc::new(skills));
            Ok(Some(ProviderResult::created()))
        })
    }
}

#[cfg(test)]
mod tests {
    use adam_compiler::manifest::CompiledSkillSourceKind;
    use adam_compiler::source_graph::AgentSourceOwner;

    use super::*;

    fn resolved_skill(name: &str, description: &str, markdown: &str) -> ResolvedSkillDefinition {
        ResolvedSkillDefinition {
            name: name.to_string(),
            description: description.to_string(),
            markdown: markdown.to_string(),
            license: None,
            metadata: None,
            owner: AgentSourceOwner::Application,
            logical_path: format!("skills/{name}.md"),
            source_id: format!("skills/{name}.md"),
            source_kind: CompiledSkillSourceKind::Markdown,
            skill_id: None,
            skill_file_path: None,
            root_path: None,
        }
    }

    #[test]
    fn key_name_matches_authored_skills_key() {
        assert_eq!(SkillsProvider.key_name(), AUTHORED_SKILLS_KEY.name());
    }

    // Ports eve's `execution/tools/load-skill.test.ts` "loads an authored markdown skill from
    // the active compiled bundle": the resolved agent's skill list, name/description/markdown
    // only, is exactly what `load_skill` sees through `AUTHORED_SKILLS_KEY`.
    #[test]
    fn maps_resolved_skills_to_the_authored_skill_shape_load_skill_reads() {
        let resolved = vec![
            resolved_skill(
                "research",
                "Research a topic systematically",
                "# Research\n\nFollow the evidence.\n",
            ),
            resolved_skill("summarize", "Write a concise summary", "# Summarize\n"),
        ];
        let mapped = authored_skills_from_resolved(&resolved);
        assert_eq!(
            mapped,
            vec![
                AuthoredSkill {
                    name: "research".to_string(),
                    description: "Research a topic systematically".to_string(),
                    markdown: "# Research\n\nFollow the evidence.\n".to_string(),
                },
                AuthoredSkill {
                    name: "summarize".to_string(),
                    description: "Write a concise summary".to_string(),
                    markdown: "# Summarize\n".to_string(),
                },
            ]
        );
    }

    #[test]
    fn maps_an_empty_skill_list_to_an_empty_authored_list() {
        assert!(authored_skills_from_resolved(&[]).is_empty());
    }
}
