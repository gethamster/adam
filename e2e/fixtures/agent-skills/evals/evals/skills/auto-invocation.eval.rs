//! Skill smoke eval:
//! a flat markdown skill (`skills/echo-marker.md`) is advertised, loaded on demand through the
//! framework-owned `load_skill` tool, and its body shapes the reply: the skill instructs an
//! exact-token response.
//!
//! eve tags this "real-model" (it proves a real model chooses to call `load_skill` from the
//! skill's description alone). adam's scripted mock model has no live branching
//! (`crates/adam/src/models.rs::mock`), so the agent's dynamic model resolver
//! (`agent/agent.rs`) picks a dedicated `agent-skills-echo-marker` mock queue for this exact
//! phrase instead; see that file's doc comment. The scripted tool-call-then-text sequence still
//! exercises the same `load_skill` dispatch and skill-body injection this eval asserts on.

use adam_evals::EvalAssertions;

const ECHO_MARKER_TOKEN: &str = "skill-echo-marker-ok-V8Y2";

#[adam::eval(
    tags: ["real-model"],
    description: "Skills smoke: markdown skill auto-invocation via load_skill."
)]
async fn auto_invocation(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text("Please use the echo marker skill and follow its instructions exactly.")
        .await?;
    turn.expect_ok()?;

    t.succeeded();
    turn.loaded_skill("echo-marker", Default::default());
    t.no_failed_actions();
    turn.message_includes(ECHO_MARKER_TOKEN);
    crate::golden::assert_conforms("agent-skills", "skills/auto-invocation", &turn.events);
    Ok(())
}
