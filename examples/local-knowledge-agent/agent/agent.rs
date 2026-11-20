adam::agent! {
    description: "Local filesystem knowledge qualification agent.",
    model: "anthropic/claude-sonnet-5",
    default_tools: false,
    limits: {
        session_timeout_ms: 300_000,
        session_usage: adam::SessionUsageLimit::new(|usage| {
            Ok(usage.window.input_tokens.saturating_sub(usage.window.cache_read_tokens) >= 32_000
                || usage.window.output_tokens >= 4_000)
        }),
    },
}
