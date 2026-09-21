// This fixture's one eval never calls `t.judge(...)`, so no judge model is configured (unlike
// eve's `evals.config.ts`, which wires one unconditionally). `max_concurrency: 1` matches the
// other fixtures' convention: the mock model queue (mock.json) is one ordered FIFO.
adam::eval_config! {
    max_concurrency: 1,
}
