// A one-token input budget guarantees every completed model call crosses the limit, so the next
// conversation turn deterministically parks on the session-limit continuation prompt.
adam::agent! {
    description: "A helpful assistant used to exercise session token-limit continuation.",
    model: e2e_config::e2e_model("agent-session-limits"),
    model_context_window_tokens: 200_000,
    limits: { max_input_tokens_per_session: 1 },
}
