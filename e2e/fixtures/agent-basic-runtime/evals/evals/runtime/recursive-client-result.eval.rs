#[adam::eval(
    description: "An adam tool receives structured output from a recursive client call.",
)]
async fn recursive_client_result(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    return Err(t.skip(
        "adam's `ToolContext` trait (crates/adam-definitions/src/tool.rs) exposes no way for a \
         running tool to discover the base URL/port of the server it is currently executing \
         inside, unlike eve's tool which reads Vercel-deployment env vars \
         (`VERCEL_URL`/`WORKFLOW_LOCAL_BASE_URL`) with no adam analog wired by the dev server or \
         by adam-evals' spawned eval target. `agent/tools/call_child.rs` is still authored as a \
         best-effort dynamic tool (reads an `ADAM_LOCAL_BASE_URL` env var, unset today, falling \
         back to a dev default) for authored-surface parity, but it cannot reliably recurse into \
         this same running session's server, so the live nested-session assertions here cannot \
         pass.",
    ));
}
