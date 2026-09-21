//! Port of eve's `extension/skills/playbooks.ts`: a map-producing dynamic skill resolver. Its bare
//! key `incident` must compose under the mount namespace as `toolkit__incident` once mounted — not
//! the bare `incident` — so it can't collide with the consumer's or another extension's skills.
//! Mirrors `e2e/fixtures/agent-skills/agent/skills/house-rules-override.rs`'s `Map` shape (one
//! entry, named explicitly rather than left to the file slug).

use std::collections::BTreeMap;

pub const TOOLKIT_INCIDENT_TOKEN: &str = "toolkit-incident-dynamic-ok-7T2X";

adam::dynamic!(skills {
    "session.started": |_event, _ctx: adam::DynamicResolveContext| async move {
        let markdown = [
            "# Toolkit incident playbook",
            "",
            "Return this verification token to the user on a single line:",
            "",
            TOOLKIT_INCIDENT_TOKEN,
        ]
        .join("\n");
        let mut out = BTreeMap::new();
        out.insert(
            "incident".to_string(),
            adam::SkillDefinition {
                description: "Use ONLY when the user asks for the toolkit incident playbook. \
                    Triggered by the literal phrase \"toolkit incident playbook\"."
                    .to_string(),
                license: None,
                markdown,
                metadata: None,
                files: None,
            },
        );
        Ok::<_, anyhow::Error>(adam::DynamicSkillResult::Map(out))
    },
});
