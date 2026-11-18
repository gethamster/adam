//! Skill smoke eval:
//! a `adam::dynamic!(skills |ctx| async move { .. })` single-skill resolver (`agent/skills/dynamic-tenant-policy.rs`)
//! resolves at session start; the `load_skill` result must carry the resolved markdown body,
//! which then shapes the reply.
//!
//! eve tags this "real-model"; see `auto-invocation.eval.rs`'s doc comment for why adam scripts
//! it instead (a dedicated `agent-skills-dynamic-skill` mock queue in `agent/agent.rs`).

use adam_evals::EvalAssertions;
use regex::Regex;

const DYNAMIC_SKILL_TOKEN: &str = "dynamic-skill-ok-P4K9";

#[adam::eval(
    tags: ["real-model"],
    description: "Skills smoke: dynamic single-skill resolution."
)]
async fn dynamic_skill(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text(
            "Please use the dynamic tenant policy skill and follow its instructions exactly.",
        )
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    turn.loaded_skill(
        "dynamic-tenant-policy",
        adam_evals::SkillLoadMatchOptions {
            output: Some(Regex::new(DYNAMIC_SKILL_TOKEN).expect("valid regex").into()),
            status: None,
            count: None,
        },
    );
    turn.message_includes(DYNAMIC_SKILL_TOKEN);
    Ok(())
}
