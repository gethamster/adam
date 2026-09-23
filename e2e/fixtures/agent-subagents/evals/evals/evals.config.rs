// Mirrors eve's `evals.config.ts` (`maxConcurrency: 1, timeoutMs: 120_000`; the judge binding is
// left out because no eval here calls `t.judge(..)`). Deterministic model turns reach nested
// workflow waits immediately, so evals run one at a time; the timeout turns a scripted-reply
// mismatch that would otherwise wait forever into a failure for that one eval.
adam::eval_config! {
    max_concurrency: 1,
    timeout_ms: 120_000,
}
