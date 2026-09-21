//! Mirrors eve's `agent/skills/dynamic-multi.ts`: a `session.started` resolver returning a
//! multi-skill map. `DynamicSkillResult::Map` names each entry by its bare key (`alpha`, `beta`),
//! not the file slug, so `load_skill` resolves them as `alpha`/`beta` regardless of this file's
//! name.

use std::collections::BTreeMap;

pub const DYNAMIC_MULTI_ALPHA_TOKEN: &str = "dynamic-multi-alpha-Q8V3";
pub const DYNAMIC_MULTI_BETA_TOKEN: &str = "dynamic-multi-beta-J5W1";

adam::dynamic!(skills {
    "session.started": |_event, _ctx: adam::DynamicResolveContext| async move {
        let alpha_markdown = [
            "# Alpha Skill",
            "",
            "When this skill is loaded, reply with exactly:",
            "",
            DYNAMIC_MULTI_ALPHA_TOKEN,
        ]
        .join("\n");
        let beta_markdown = [
            "# Beta Skill",
            "",
            "When this skill is loaded, reply with exactly:",
            "",
            DYNAMIC_MULTI_BETA_TOKEN,
        ]
        .join("\n");
        let mut out = BTreeMap::new();
        out.insert(
            "alpha".to_string(),
            adam::SkillDefinition {
                description: "Smoke-test fixture: alpha skill from a multi-skill resolver. Only load when the user explicitly asks for \"dynamic multi alpha\".".to_string(),
                license: None,
                markdown: alpha_markdown,
                metadata: None,
                files: None,
            },
        );
        out.insert(
            "beta".to_string(),
            adam::SkillDefinition {
                description: "Smoke-test fixture: beta skill from a multi-skill resolver. Only load when the user explicitly asks for \"dynamic multi beta\".".to_string(),
                license: None,
                markdown: beta_markdown,
                metadata: None,
                files: None,
            },
        );
        Ok::<_, anyhow::Error>(adam::DynamicSkillResult::Map(out))
    },
});
