adam::agent! {
    description: "Exercise a deterministic approval-gated child tool.",
    model: adam::models::mock("workflow-hitl"),
    model_context_window_tokens: 1_000_000,
}
