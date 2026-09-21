#[adam::eval(
    description: "Session runtime smoke: output schema.",
    tags: ["real-model"]
)]
async fn output_schema_turn(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    return Err(t.skip(
        "tagged real-model in eve: the assertion requires the model to freely author \
         schema-conforming structured output (arbitrary `count`/`title` values), which needs \
         genuine reasoning, not a fixed scripted reply. adam's mock.json is a strict ordered \
         queue of fixed replies (see crates/adam/src/models.rs `ScriptedReply`) and no real-model \
         e2e target is wired for this fixture, so this eval cannot be driven deterministically.",
    ));
}
