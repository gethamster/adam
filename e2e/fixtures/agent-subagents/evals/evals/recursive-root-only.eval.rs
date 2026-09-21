#[adam::eval(description: "Ported from eve's recursive-root-only.eval.ts.")]
async fn recursive_root_only(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "eve tags this eval `real-model` (e2e/fixtures/agent-subagents/evals/<this file>.eval.ts, `tags: [\"real-model\"]`); eve itself excludes real-model evals from every mock-model world suite, so porting it to a deterministically-scripted adam::models::mock would fabricate model reasoning eve never asks a mock to perform.",
    ))
}
