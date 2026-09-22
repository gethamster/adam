// eve's evals.config.ts sets a judge model (`e2eJudgeModel()`), but neither authored eval in
// this fixture uses `t.judge(..)`, so it is left unset here (see the common brief's guidance).
//
// `max_concurrency: 1`: both evals share this fixture's mock model; `../mock.json` scopes each
// eval's replies with `whenUserMessageIncludes` markers, and running serially keeps the
// hold-open race in `session-token-limit-approve` free of cross-eval load.
adam::eval_config! {
    max_concurrency: 1,
}
