#[adam::eval(
    description: "A frontend stream reconnect uses the latest send's authorization header.",
)]
async fn frontend_stream_credential_refresh(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    return Err(t.skip(
        "eve drives this by monkey-patching `globalThis.fetch` around an `EveAgentStore` to \
         intercept and terminate a live SSE reconnect mid-flight, then inspects the \
         Authorization header the reconnect used. adam_client::eve_agent_store (crates/adam-client\
         /src/eve_agent_store.rs) is a comparable Rust port, but adam-evals' `EvalContext`/\
         `EvalTargetHandle` (crates/adam-evals/src/context.rs, target.rs) expose no equivalent \
         transport-interception seam to swap out a live reconnect's headers from an eval body — \
         only a plain authenticated `fetch(path, method, body)` and the higher-level session \
         helpers, which do not surface the underlying streaming transport for monkeypatching.",
    ));
}
