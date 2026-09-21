// eve's evals.config.ts sets a judge model (`e2eJudgeModel()`), but neither authored eval in
// this fixture uses `t.judge(..)`, so it is left unset here (see the common brief's guidance).
//
// `max_concurrency: 1`: this fixture's evals share one strictly-ordered mock reply queue per
// mock model name (see `../mock.json`); running them concurrently would desynchronize it.
adam::eval_config! {
    max_concurrency: 1,
}
