//! Mirrors eve's `evals/envelope-growth.eval.ts`.
use adam_evals::{EvalAssertions, EventMatch};

#[adam::eval(
    description: "Growing instructions and tool schemas trigger compaction above prior provider usage."
)]
async fn envelope_growth(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let session = t.session(Default::default()).await?;
    for index in 0..6 {
        let seed = session
            .send_text(&format!(
                "Seed {index}: {}",
                "Preserve this repository evidence. ".repeat(40)
            ))
            .await?;
        seed.expect_ok()?;
        seed.event(EventMatch::new("compaction.completed").count(0));
    }

    let expanded = session
        .send_text("[expand-envelope] Verify that the expanded request was compacted.")
        .await?;
    expanded.expect_ok()?;
    expanded.event(EventMatch::new("compaction.completed").count(1));
    expanded.message_includes("DYNAMIC_ENVELOPE_COMPACTED");

    crate::golden::assert_conforms("agent-compaction-envelope", "envelope-growth", &expanded.events);
    Ok(())
}
