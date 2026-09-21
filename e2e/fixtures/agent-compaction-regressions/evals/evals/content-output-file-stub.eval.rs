//! Mirrors eve's `evals/content-output-file-stub.eval.ts`.
#[adam::eval(
    description: "Compaction stubs a large inline file content part without losing its sibling text."
)]
async fn content_output_file_stub(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "eve tags this eval real-model: agent.rs's compaction.model is the live matrix model, and only a real provider's summarization exercises the regression this eval pins (a mock compaction summarizer cannot reproduce it). This sandbox's e2e harness only has adam::models::mock, so there is no live provider to run it against.",
    ))
}
