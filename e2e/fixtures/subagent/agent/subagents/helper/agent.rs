// A local subagent: `description` is required for a local subagent (unlike the root agent, where
// it is optional).
adam::agent! {
    description: "Writes a short greeting when asked.",
    model: adam::models::mock("helper"),
    model_context_window_tokens: 200_000,
}
