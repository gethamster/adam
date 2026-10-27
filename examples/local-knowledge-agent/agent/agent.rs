adam::agent! {
    description: "Local filesystem knowledge qualification agent.",
    model: "anthropic/claude-sonnet-5",
    default_tools: false,
    limits: { session_timeout_ms: 300_000, max_input_tokens_per_session: 32_000, max_output_tokens_per_session: 4_000 },
}
