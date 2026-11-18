//! Skill smoke eval:
//! a `adam::dynamic!(skills |ctx| async move { .. })` multi-skill resolver (`agent/skills/dynamic-multi.rs`)
//! exposes map entries under derived ids (`alpha`); the alpha body must land in the `load_skill`
//! result and the reply.
//!
//! eve tags this "real-model"; see `auto-invocation.eval.rs`'s doc comment for why adam scripts
//! it instead (a dedicated `agent-skills-dynamic-multi` mock queue in `agent/agent.rs`).

use adam_evals::EvalAssertions;
use regex::Regex;

const DYNAMIC_MULTI_ALPHA_TOKEN: &str = "dynamic-multi-alpha-Q8V3";

#[adam::eval(
    tags: ["real-model"],
    description: "Skills smoke: dynamic skill-map resolution."
)]
async fn dynamic_skill_map(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text("Please use the dynamic multi alpha skill and follow its instructions exactly.")
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    turn.loaded_skill(
        "alpha",
        adam_evals::SkillLoadMatchOptions {
            output: Some(
                Regex::new(DYNAMIC_MULTI_ALPHA_TOKEN)
                    .expect("valid regex")
                    .into(),
            ),
            status: None,
            count: None,
        },
    );
    turn.message_includes(DYNAMIC_MULTI_ALPHA_TOKEN);
    Ok(())
}
