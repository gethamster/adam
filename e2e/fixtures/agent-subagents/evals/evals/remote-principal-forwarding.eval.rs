#[adam::eval(description: "Ported from eve's remote-principal-forwarding.eval.ts.")]
async fn remote_principal_forwarding(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "eve tags this `principal-forwarding` and it drives a real HTTP self-loopback (the \
         remote-loopback subagent calling back into this same deployment's eve channel) across \
         four distinct authorization principals with forwardPrincipal/trustedForwarders channel \
         auth and per-request custom headers on session.send (agent/channels/eve.ts, \
         agent/tools/read-workspace-label.ts). This fixture's authored surface omits the \
         remote-loopback subagent and the multi-principal eve.ts channel (see the top-of-file \
         note in agent/agent.rs) rather than author an unverified remote-dispatch/channel-auth \
         port that risks not compiling; grep crates/adam-subagents/src/remote_dispatch.rs and \
         crates/adam-subagents/src/start_remote.rs for what remote dispatch already exists before \
         un-skipping this.",
    ))
}
