#[adam::eval(
    description: "Ported from eve's descendant-session-limit.eval.ts.",
    timeout_ms: 90_000
)]
async fn descendant_session_limit(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "eve tags this eval `real-model` (e2e/fixtures/agent-subagents/evals/<this file>.eval.ts, `tags: [\"real-model\"]`); eve itself excludes real-model evals from every mock-model world suite, so porting it to a deterministically-scripted adam::models::mock would fabricate model reasoning eve never asks a mock to perform.",
    ))
}
