#[adam::eval(description: "Sandbox: setNetworkPolicy('deny-all') blocks sandbox egress mid-turn.")]
async fn network_policy(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    return Err(t.skip(
        "eve's own agent/lib/mock-responder.ts does not pattern-match this eval's prompt (\"Use \
         the `network-probe` tool...\"); it is real-model-only in eve too (tagged real-model) and \
         is never actually driven by eve's own mock world. adam has no real-model e2e target \
         wired for this fixture, so it cannot be driven deterministically here. \
         `agent/tools/network-probe.rs` is still fully authored for surface parity.",
    ));
}
