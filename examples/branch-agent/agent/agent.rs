adam::agent! {
    description: "Discusses a Brief and its branch-based Run, feedback, preview, and release readiness.",
    model: adam::models::anthropic("claude-sonnet-5"),
    reasoning: "medium",
    limits: { session_timeout_ms: 3_600_000, max_input_tokens_per_session: false },
    experimental: { workflow: { model_calls_per_step: 1, retention: "default" } },
}
