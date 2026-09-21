//! Skill conflict eval:
//! a dynamic resolver (`agent/skills/house-rules-override.rs`) emits a skill named
//! `house-rules`, the same name as the authored `house-rules.md`. The dynamic skill must win —
//! loading `house-rules` returns the dynamic body, never the authored one.
//!
//! eve tags this "real-model"; see `auto-invocation.eval.rs`'s doc comment for why adam scripts
//! it instead (a dedicated `agent-skills-house-rules` mock queue in `agent/agent.rs`).

use adam_evals::EvalAssertions;
use regex::Regex;

const HOUSE_RULES_OVERRIDE_TOKEN: &str = "house-rules-dynamic-ok-M5T8";

#[adam::eval(
    tags: ["real-model"],
    description: "Skills smoke: a dynamic skill overrides a same-named authored skill."
)]
async fn skill_override(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text("Please use the house rules skill and follow its instructions exactly.")
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    turn.loaded_skill(
        "house-rules",
        adam_evals::SkillLoadMatchOptions {
            output: Some(
                Regex::new(HOUSE_RULES_OVERRIDE_TOKEN)
                    .expect("valid regex")
                    .into(),
            ),
            status: None,
            count: None,
        },
    );
    turn.message_includes(HOUSE_RULES_OVERRIDE_TOKEN);
    Ok(())
}
