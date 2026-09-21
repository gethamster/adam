// This fixture's single agent has one static mock model (`adam::models::mock("agent-memory")`),
// so every eval's turns share one process-wide scripted reply queue (see `mock.json`), and each
// session's own reply index restarts at 0 (see `agent/memory/file.rs`'s sibling eval
// `memory/file-provider.eval.rs` for why that made it unrepresentable and `t.skip`-ed). Pinning
// `max_concurrency: 1` keeps eval execution serialized and deterministic against that one shared
// queue regardless of how many evals in this fixture end up fully wired.
adam::eval_config! {
    max_concurrency: 1,
}
