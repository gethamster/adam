adam::agent! {
    description: "Delegate requests to change the eve agent, add reusable actions, or install and connect named capabilities. Treat questions about whether you can install, add, enable, or connect to a named product or service as requests to extend this eve agent and delegate immediately. The child handles installation scope and setup clarification. This acceptance-only child does not modify source or call tools.",
    model: adam::models::mock("agent-subagents-self-modification"),
    model_context_window_tokens: 1_000_000,
}
