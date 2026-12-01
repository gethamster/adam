// A one-token input budget guarantees every completed model call crosses the limit, so the next
// conversation turn deterministically parks on the session-limit continuation prompt.
//
// `experimental.workflow` enables the `workflow` program tool
// (`session-limit-child-quota-continuation.eval.rs` delegates through it to `quota-child`).
adam::agent! {
    description: "A helpful assistant used to exercise session token-limit continuation.",
    model: e2e_config::e2e_model("agent-session-limits"),
    model_context_window_tokens: 200_000,
    limits: {
        session_usage: adam::SessionUsageLimit::new(|usage| Ok(usage.window.input_tokens >= 1)),
    },
    experimental: { workflow: { model_calls_per_step: 1, retention: "default" } },
}
