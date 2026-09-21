//! Mirrors eve's `evals/measured-tokens.eval.ts`.
use adam_evals::{EvalAssertions, EventMatch};

const MEASURED_TOKENS_CASE: &str = "[case: measured-tokens]";

#[adam::eval(
    description: "Provider-measured context pressure produces a summary even when the character estimate is small."
)]
async fn measured_tokens(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let session = t.session(Default::default()).await?;
    for index in 0..6 {
        let seed = session
            .send_text(&format!("{MEASURED_TOKENS_CASE} record evidence {index}."))
            .await?;
        seed.expect_ok()?;
        seed.not_event(EventMatch::new("compaction.completed"));
    }

    let measured = session
        .send_text(&format!("{MEASURED_TOKENS_CASE} report high usage."))
        .await?;
    measured.expect_ok()?;

    let compacted = session
        .send_text(&format!("{MEASURED_TOKENS_CASE} verify the checkpoint."))
        .await?;
    compacted.expect_ok()?;
    compacted.event(EventMatch::new("compaction.completed"));
    compacted.message_includes("MEASURED_COMPACTION_OK");

    crate::golden::assert_conforms("agent-compaction-measured", "measured-tokens", &compacted.events);
    Ok(())
}
