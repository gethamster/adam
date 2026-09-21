//! Port of `parallel-children.eval.ts` — skipped, see `t.skip` reason below.

#[adam::eval(
    description: "Parallel child agents select models from their own prompts and isolated state."
)]
async fn parallel_children(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "same root cause as routing.eval.rs: this eval's pass condition is the literal text \
         `child-result:openai/large:1` / `child-result:openai/small:1` in each worker subagent's \
         reply, which eve's programmatic mock closure computes live from that child's own \
         `routing` state. adam's mock catalog (adam::models::mock(name)/mock.json) is a static, \
         pre-authored reply queue — it cannot embed a value computed by the dynamic model \
         resolver moments earlier. The `worker` subagent itself (agent/subagents/worker/agent.rs) \
         is still fully authored and shares the same real evaluation-model-routed dynamic model \
         as the root agent (src/routing.rs).",
    ))
}
