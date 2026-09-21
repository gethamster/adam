// This fixture's single agent has ONE static mock model (`adam::models::mock("agent-schedules")`,
// no dynamic per-eval model selection like `agent-model`'s fixture uses), so every eval's turns
// share one process-wide scripted reply queue. The eval runner's default concurrency (8, see
// `crates/adam-evals/src/runner/run_evals.rs::DEFAULT_MAX_CONCURRENCY`) would interleave those
// turns unpredictably across evals; pinning `max_concurrency: 1` makes eval execution (and so
// mock-queue consumption) follow the deterministic, sorted eval-discovery order, which
// `mock.json`'s queue is laid out to match exactly (quiet-delivery, schedule-dispatch,
// stream-resume).
adam::eval_config! {
    max_concurrency: 1,
}
