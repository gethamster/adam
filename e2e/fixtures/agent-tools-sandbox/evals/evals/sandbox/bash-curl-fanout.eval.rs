#[adam::eval(description: "Sandbox Bash: at least ten curls reach a concurrency barrier.")]
async fn bash_curl_fanout(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    return Err(t.skip(
        "not ported: eve's `agent/sandbox/sandbox.ts` onSession starts a generated Python \
         threaded-HTTP \"fanout barrier\" server inside the sandbox (releasing after ten \
         concurrent curl requests) that this eval drives via ten parallel bash tool calls in one \
         step; this fixture's `agent/sandbox/sandbox.rs` intentionally left the fanout server out \
         (see the fixture's final report) as a large amount of authored surface (a generated \
         Python HTTP server plus a concurrency-barrier protocol) for one eval. The underlying \
         adam sandbox primitives (`SandboxSession::run`) are available and this could be ported \
         in a follow-up.",
    ));
}
