// Task evals dispatch durable child workflows. Serialize evals so they do not starve each
// other's children past the per-eval timeout (ported from eve's evals.config.ts, same rationale
// as agent-subagents).
adam::eval_config! {
    max_concurrency: 1,
    timeout_ms: 120_000,
}
