// eve's evals.config.ts sets a judge model (`e2eJudgeModel()`), but neither authored eval in
// this fixture uses `t.judge(..)`, so it is left unset here (see the common brief's guidance).
//
// `max_concurrency: 1`: this fixture's single mock model (`adam::models::mock("agent-session-limits")`)
// is one strictly-ordered reply queue shared by both evals in one run (see `../mock.json`).
// Running them concurrently would interleave their model calls and desynchronize the queue.
adam::eval_config! {
    max_concurrency: 1,
}
