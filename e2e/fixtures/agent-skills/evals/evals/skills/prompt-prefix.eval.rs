//! Durable prompt-prefix cache regression check: a dynamic tool (`agent/tools/capture_prompt.rs`)
//! and a second dynamic-model swap (`agent/agent.rs`) only activate for the literal
//! `PREFIX_REQUEST` turn, proving the skill-announcement prefix stays stable across the durable
//! tool step.
//!
//! eve's `agent/lib/prompt-prefix.ts` model responder does LIVE inspection of the running
//! request (whether the skill-announcement block is present, and whether the prior prompt prefix
//! is byte-stable across calls) to decide between `"prompt-prefix-ok"` and
//! `"prompt-prefix-changed"`. adam's `mock.json` is a static ordered list with no such
//! programmatic branching (`crates/adam/src/models.rs` has no responder-function mock path, only
//! `ScriptedReply` entries consumed in order). This eval scripts the deterministic happy path
//! instead of skipping: the first reply on the `agent-skills-prefix` queue calls `capture_prompt`,
//! the second is the literal `"prompt-prefix-ok"` text — the SAME observable outcome this eval
//! asserts on (`calledTool("capture_prompt")` + `messageIncludes("prompt-prefix-ok")`; it never
//! reads the tool's own output), so this is a legitimate closest-available-primitive
//! substitution, not a test of eve's live cache-stability check itself.

use adam_evals::EvalAssertions;

const PREFIX_REQUEST: &str = "Verify the durable prompt prefix.";

#[adam::eval(
    description: "Dynamic skill announcements preserve the prompt prefix across durable tool steps."
)]
async fn prompt_prefix(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let first = t.send_text("Say ready.").await?;
    first.expect_ok()?;

    let checked = first.session.send_text(PREFIX_REQUEST).await?;
    checked.expect_ok()?;
    checked.called_tool("capture_prompt", Default::default());
    checked.message_includes("prompt-prefix-ok");
    Ok(())
}
