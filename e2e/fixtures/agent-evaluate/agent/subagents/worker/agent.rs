// Port of `agent/subagents/worker/agent.ts`. Shares the routed dynamic model with the root agent
// (see `src/routing.rs`) so both get independent, isolated routing decisions per session.
adam::agent! {
    description: "Complete one assigned investigation.",
    model: crate::routing::dynamic_model(),
    model_context_window_tokens: 1_000_000,
}
