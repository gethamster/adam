adam::agent! {
    description: "Internal specialist hidden by its agent definition.",
    model: adam::models::mock("agent-subagents-tool-hidden"),
    model_context_window_tokens: 1_000_000,
    tool: false,
}
