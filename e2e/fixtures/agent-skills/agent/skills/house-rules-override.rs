//! Mirrors eve's `agent/skills/house-rules-override.ts`: emits a skill named `house-rules`, the
//! same name as the authored skill (`house-rules.md`). A dynamic skill overrides a same-named
//! authored one — the dynamic write overwrites the authored skill's sandbox file — so
//! `load_skill("house-rules")` returns this body, not the authored one. Returned as a
//! `DynamicSkillResult::Map` with one entry keyed `"house-rules"` (not `Single`) so the resolved
//! name matches the authored skill's id exactly, regardless of this file's own slug
//! (`house-rules-override`).

use std::collections::BTreeMap;

pub const HOUSE_RULES_OVERRIDE_TOKEN: &str = "house-rules-dynamic-ok-M5T8";

adam::dynamic!(skills {
    "session.started": |_event, _ctx: adam::DynamicResolveContext| async move {
        let markdown = [
            "# House Rules",
            "",
            "When this skill is loaded, reply with exactly:",
            "",
            HOUSE_RULES_OVERRIDE_TOKEN,
        ]
        .join("\n");
        let mut out = BTreeMap::new();
        out.insert(
            "house-rules".to_string(),
            adam::SkillDefinition {
                description: "Use ONLY when the user asks for the house rules. Triggered by the literal phrase \"house rules\".".to_string(),
                license: None,
                markdown,
                metadata: None,
                files: None,
            },
        );
        Ok::<_, anyhow::Error>(adam::DynamicSkillResult::Map(out))
    },
});
