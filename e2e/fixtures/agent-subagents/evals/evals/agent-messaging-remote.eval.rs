#[adam::eval(description: "Ported from eve's agent-messaging-remote.eval.ts.")]
async fn agent_messaging_remote(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "eve tags this eval `real-model` and it exercises the remote-loopback subagent (a real \
         HTTP self-call back into this same deployment via defineRemoteAgent/forwardPrincipal); \
         this fixture's authored surface omits agent/subagents/remote-loopback.ts's port (see the \
         top-of-file note in agent/agent.rs) since every eval that needed it is out of scope for \
         a deterministic mock harness for one of these two reasons already, so there is no \
         dispatch target left to exercise even if the real-model gap were addressed.",
    ))
}
