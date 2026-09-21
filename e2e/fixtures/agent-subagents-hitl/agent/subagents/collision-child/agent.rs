adam::agent! {
    description: "Return the marker from the request without calling any tools.",
    model: adam::models::mock("hitl-collision-child"),
    model_context_window_tokens: 1_000_000,
}
