// eve's evals.config.ts sets a judge model (`e2eJudgeModel()`), but no authored eval in this
// fixture uses `t.judge(..)`, so it is left unset here (see the common brief's guidance to skip
// `judge` when unsure).
//
// `max_concurrency: 1` is required, not cosmetic: this fixture's single mock model
// (`adam::models::mock("agent-cancellation")`) is one strictly-ordered reply queue shared by
// every eval in one run (see `../mock.json`). eve's own scripted mock is a single programmatic
// responder shared the same way. Running evals concurrently would interleave their model calls
// and desynchronize the queue, so this pins the run to eve's effective sequential-mock behavior;
// eval execution order is then the alphabetical file order `adam_evals` discovers (see
// `crates/adam-evals/src/runner/discover.rs`), which `mock.json`'s ordering matches.
adam::eval_config! {
    max_concurrency: 1,
}
