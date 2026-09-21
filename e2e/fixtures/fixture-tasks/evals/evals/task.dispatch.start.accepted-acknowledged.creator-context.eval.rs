/// Ported from eve's
/// `task.dispatch.start.accepted-acknowledged.creator-context.eval.ts`.
///
/// Primary transition: `task.dispatch.start.accepted-acknowledged` (dimensions:
/// `{ transport: "local" }`).
#[adam::eval(
    description: "A schedule-shaped background task with no current principal keeps the session initiator after a later turn changes the current caller."
)]
async fn task_dispatch_start_accepted_acknowledged_creator_context(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "eve tags this eval `real-model` (`tags: [\"real-model\"]` in \
         task.dispatch.start.accepted-acknowledged.creator-context.eval.ts); eve itself excludes \
         real-model evals from every mock-model world suite, so porting it to a deterministically \
         scripted adam::models::mock would fabricate model reasoning eve never asks a mock to \
         perform.",
    ))
}
