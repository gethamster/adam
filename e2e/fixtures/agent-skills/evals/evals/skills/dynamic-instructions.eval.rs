//! Skill smoke eval:
//! `adam::dynamic!(instructions { .. })` (`agent/instructions/dynamic-context.rs`) resolves at
//! session start and appends a durable user message; the reply honors its exact-token directive,
//! proving delivery.

use adam_evals::EvalAssertions;

const DYNAMIC_INSTRUCTIONS_TOKEN: &str = "dynamic-instructions-ok-M3K8";

#[adam::eval(description: "Skills smoke: dynamic user instructions append at session start.")]
async fn dynamic_instructions(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t.send_text("Acknowledge this message.").await?;
    turn.expect_ok()?;

    t.succeeded();
    turn.message_includes(DYNAMIC_INSTRUCTIONS_TOKEN);
    Ok(())
}
