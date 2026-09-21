// None of this fixture's evals call `t.judge(...)` (unlike eve's `evals.config.ts`, which wires
// a judge model unconditionally), so no judge model is configured. `max_concurrency: 1` matches
// the other fixtures' convention: the mock model's per-session script (`mock.json`) is derived
// deterministically from each session's opening user message, but running one session at a time
// keeps the fixture's own server log easy to read.
adam::eval_config! {
    max_concurrency: 1,
}
