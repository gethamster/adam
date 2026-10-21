adam::agent! {
    description: "Reads the same authored dependency as the root's two tools.",
    model: adam::models::mock("shared-helper"),
    model_context_window_tokens: 1_000_000,
}
