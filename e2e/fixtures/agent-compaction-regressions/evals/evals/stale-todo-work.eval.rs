//! Mirrors eve's `evals/stale-todo-work.eval.ts`.
#[adam::eval(
    description: "A completed checkout review stays complete when the task board has a stale todo."
)]
async fn stale_todo_work(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "eve tags this eval real-model: agent.rs's compaction.model is the live matrix model, and only a real provider's summarization exercises the regression this eval pins (a mock compaction summarizer cannot reproduce it). This sandbox's e2e harness only has adam::models::mock, so there is no live provider to run it against.",
    ))
}
