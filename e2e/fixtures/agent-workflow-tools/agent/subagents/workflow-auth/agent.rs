adam::agent! {
    description: "Exercise a deterministic interactive-authorization child tool.",
    model: adam::models::mock("workflow-auth"),
    model_context_window_tokens: 1_000_000,
}
