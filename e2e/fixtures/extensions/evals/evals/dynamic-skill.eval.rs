//! `evals/dynamic-skill.eval.ts`: a map-produced dynamic skill authored in an extension must be
//! namespaced by the mount (`toolkit__incident`), not exposed under its bare map key
//! (`incident`). Loading it by the namespaced name proves the mount prefix reaches map entries
//! the way it already does for the extension's static and dynamic tools.

use adam_evals::{EvalAssertions, SkillLoadMatchOptions};

const TOOLKIT_INCIDENT_TOKEN: &str = "toolkit-incident-dynamic-ok-7T2X";

#[adam::eval(
    description: "Map-produced dynamic skill from an extension is namespaced (toolkit__incident)."
)]
async fn dynamic_skill(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text(
            "Call `load_skill` exactly once with the skill `toolkit__incident`. \
             After it succeeds, reply with the verification token from the loaded skill. \
             Do not ask any follow-up questions or call any other tools.",
        )
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    t.loaded_skill("toolkit__incident", SkillLoadMatchOptions::default());
    t.message_includes(TOOLKIT_INCIDENT_TOKEN);
    Ok(())
}
