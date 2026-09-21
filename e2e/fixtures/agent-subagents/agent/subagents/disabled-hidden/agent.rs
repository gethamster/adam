adam::agent! {
    description: "Internal specialist hidden by a same-named disabled tool.",
    model: adam::models::mock("agent-subagents-disabled-hidden"),
    model_context_window_tokens: 1_000_000,
}
