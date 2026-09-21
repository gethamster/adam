#[adam::eval(
    description: "Session runtime smoke: client context stays turn-local.",
    tags: ["real-model"]
)]
async fn client_context(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    return Err(t.skip(
        "tagged real-model in eve: the assertion requires the model to enumerate exactly the \
         client-context token visible in ITS OWN input, which depends on genuine content-aware \
         reasoning over injected client context. adam's mock.json is a strict ordered queue of \
         fixed replies (see crates/adam/src/models.rs `ScriptedReply`), not eve's programmatic \
         per-request responder, and adam has no real-model e2e target wired for this fixture \
         (ADAM_MOCK_SCRIPT is the only model source `xtask e2e`/`xtask conformance` configure \
         here), so this eval cannot be driven deterministically.",
    ));
}
