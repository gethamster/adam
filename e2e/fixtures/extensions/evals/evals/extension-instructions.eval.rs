//! `evals/extension-instructions.eval.ts`: flat instructions from multiple extensions coexist on
//! one agent.

use adam_evals::EvalAssertions;

const GIZMO_INSTRUCTIONS_TOKEN: &str = "gizmo-instructions-ok-7K2M";
const JAVASCRIPT_INSTRUCTIONS_TOKEN: &str = "javascript-instructions-ok-9P4R";

#[adam::eval(description: "Flat instructions from multiple extensions coexist on one agent.")]
async fn extension_instructions(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text(
            "Report both extension instruction tokens exactly. Do not call tools or add other text.",
        )
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    t.message_includes(GIZMO_INSTRUCTIONS_TOKEN);
    t.message_includes(JAVASCRIPT_INSTRUCTIONS_TOKEN);
    Ok(())
}
