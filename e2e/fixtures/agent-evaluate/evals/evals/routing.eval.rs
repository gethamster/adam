//! Port of `routing.eval.ts` — skipped, see `t.skip` reason below.

#[adam::eval(description: "An evaluation model routes each turn once without model tool calls.")]
async fn routing(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "this eval asserts the chat model's reply literally embeds the just-computed routing \
         state as live JSON (`\"model\":\"openai/small\"`, `\"reasoning\":\"low\"`, a per-turn \
         `\"requests\"` counter). eve gets this from a single programmatic mock-model closure \
         (`mockModel(respond)`) that reads mutable `routing` state at generation time. adam's \
         `AgentModel` has only `Static(StaticModel)` and `Dynamic(resolver -> StaticModel \
         selection)` (crates/adam-definitions/src/agent.rs) — a dynamic resolver can choose WHICH \
         named entry in the file-scripted `adam::models::mock(name)`/mock.json catalog answers \
         next, but that catalog is a static, pre-authored reply queue with no way to embed a \
         live per-turn counter computed by the resolver a moment earlier. See src/routing.rs's \
         doc comment for the full analysis.",
    ))
}
