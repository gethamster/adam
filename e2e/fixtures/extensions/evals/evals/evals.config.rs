// Sequential execution: this fixture's mock model queue (mock.json) is one global FIFO array
// shared by every eval. Discovery sorts eval files alphabetically by path
// (crates/adam-evals/src/runner/discover.rs), so `max_concurrency: 1` makes that alphabetical
// order the exact order mock.json's entries are consumed in.
adam::eval_config! {
    max_concurrency: 1,
}
