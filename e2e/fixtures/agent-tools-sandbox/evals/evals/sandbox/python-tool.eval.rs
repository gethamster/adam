#[adam::eval(description: "Sandbox: an authored tool runs real Python via ctx.get_sandbox().")]
async fn python_tool(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    return Err(t.skip(
        "eve's own agent/lib/mock-responder.ts does not pattern-match this eval's prompt (\"Use \
         the `run_python` tool to compute...\"); it is real-model-only in eve too (tagged \
         real-model) and is never actually driven by eve's own mock world. adam has no \
         real-model e2e target wired for this fixture, so it cannot be driven deterministically \
         here. `agent/tools/run_python.rs` is still fully authored for surface parity.",
    ));
}
