//! Mirrors eve's `evals/task-survival.eval.ts`.
#[adam::eval(description: "The verbatim task text survives compaction and reaches the model.")]
async fn task_survival(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "eve tags this eval real-model: agent.rs's compaction.model is the live matrix model, and only a real provider's summarization exercises the regression this eval pins (a mock compaction summarizer cannot reproduce it). This sandbox's e2e harness only has adam::models::mock, so there is no live provider to run it against.",
    ))
}
