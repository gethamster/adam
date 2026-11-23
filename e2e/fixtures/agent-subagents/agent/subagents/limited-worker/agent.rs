adam::agent! {
    description: "Test-only child for session-limit propagation. Call it exactly when the user asks for the limited-worker subagent.",
    model: adam::models::mock("agent-subagents-limited-worker"),
    model_context_window_tokens: 1_000_000,
    limits: { session_usage: adam::SessionUsageLimit::new(|usage| Ok(usage.window.input_tokens >= 1)) },
    reasoning: "high",
}
