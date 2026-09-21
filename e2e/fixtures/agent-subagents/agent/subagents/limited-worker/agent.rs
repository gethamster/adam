adam::agent! {
    description: "Test-only child for session-limit propagation. Call it exactly when the user asks for the limited-worker subagent.",
    model: adam::models::mock("agent-subagents-limited-worker"),
    model_context_window_tokens: 1_000_000,
    limits: { max_input_tokens_per_session: 1 },
    reasoning: "high",
}
