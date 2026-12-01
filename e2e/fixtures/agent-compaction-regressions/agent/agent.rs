// Adapted from eve's `agent-compaction-regressions/agent/agent.ts`: pins specific compaction
// regressions (a capped oversized tool result, a stale task-board todo, a verbatim task
// surviving compaction, redundant tool re-invocation). The chat loop runs on the scripted task
// model (registered from `src/main.rs`; see that file), but `compaction.model` below is the
// live matrix model — eve tags every eval in this fixture `real-model` because only a real
// provider's summarization exercises these regressions. All four evals are `t.skip`-ped
// accordingly (see `evals/evals/*.eval.rs`).
adam::agent! {
    description: "Storefront release assistant: reviews and prepares release handoffs.",
    model: e2e_config::e2e_model("compaction-regression-task"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 32_000,
    compaction: {
        // eve's `e2eModel()`: the live matrix model, distinct from the scripted task model
        // above. A stand-in reference only — every eval that would exercise it is skipped.
        model: adam::models::anthropic::default(),
        model_context_window_tokens: 32_000,
        threshold_percent: crate::task_model::compaction_threshold_percent(),
    },
    limits: {
        session_usage: adam::SessionUsageLimit::new(|usage| Ok(usage.window.input_tokens >= 100_000)),
    },
}
