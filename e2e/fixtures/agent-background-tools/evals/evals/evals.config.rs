// Mirrors eve's `evals.config.ts`: background tools dispatch durable task runs, so runs are
// serialized to keep this fixture's single shared `mock.json` queue (see ../../mock.json)
// deterministic across evals, and to avoid starving children past the per-eval timeout.
adam::eval_config! {
    max_concurrency: 1,
    timeout_ms: 120_000,
}
