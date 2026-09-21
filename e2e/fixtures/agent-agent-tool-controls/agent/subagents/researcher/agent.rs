// Hidden from the model (`tool: false`); see `agent/subagents/operator/agent.rs`.
adam::agent! {
    description: "Investigate, analyze, and explain questions without changing systems.",
    model: adam::models::mock("agent-tool-controls-researcher"),
    model_context_window_tokens: 1_000_000,
    tool: false,
}
