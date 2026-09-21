// Sequential execution: the fixture's mock model queue (mock.json) is one global FIFO array
// shared by every fully-wired eval (see the common brief's mock-scripting guidance). Discovery
// sorts eval files alphabetically by path (crates/adam-evals/src/runner/discover.rs), so
// `max_concurrency: 1` makes that alphabetical order the exact order mock.json's entries are
// consumed in, which is what lets one shared queue serve 22 different evals deterministically.
adam::eval_config! {
    max_concurrency: 1,
}
