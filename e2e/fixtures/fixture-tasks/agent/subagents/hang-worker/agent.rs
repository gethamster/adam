adam::agent! {
    description: "Test-only subagent that holds a foreground delegation open.",
    model: adam::models::mock("fixture-tasks-hang-worker"),
    model_context_window_tokens: 1_000_000,
}
