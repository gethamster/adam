//! Port of `judge.eval.ts` — skipped, see `t.skip` reason below.

#[adam::eval(
    description: "Single and batched judges score a fixture response through an evaluation model."
)]
async fn judge(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "blocked twice over. First (decisive on its own): this eval's premise is \
         `turn.messageIncludes(\"openai/small\")` — the same live-routing-state-in-reply-text gap \
         as routing.eval.rs/parallel-children.eval.rs (see src/routing.rs's doc comment); there is \
         no reply to judge without it. Second: even granting that text, `t.judge(...)` needs a \
         judge model distinct from the agent under test (crates/adam-evals/src/judge.rs's \
         JudgeContext/JudgeOpts), and this environment runs with no live judge-model credentials; \
         whether adam-evals's own mock model (crates/adam-evals/src/mock_model.rs) can serve as \
         that judge is a real, separate question this fixture does not need to resolve while the \
         first blocker already forecloses it.",
    ))
}
