//! `evals/skill-script-resource.eval.ts`: a dist-only extension preserves JavaScript (here:
//! shell) files inside packaged skills.

use adam_evals::{EvalAssertions, SkillLoadMatchOptions};

const TOOLKIT_SKILL_SCRIPT_TOKEN: &str = "toolkit-skill-script-ok-8M3P";

#[adam::eval(
    description: "A dist-only extension preserves JavaScript files inside packaged skills."
)]
async fn skill_script_resource(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text(
            "Use the toolkit guide skill to perform its packaged skill resource smoke test. \
             Read the referenced script and report its token exactly.",
        )
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    t.loaded_skill("toolkit__toolkit-guide", SkillLoadMatchOptions::default());
    t.message_includes(TOOLKIT_SKILL_SCRIPT_TOKEN);
    Ok(())
}
