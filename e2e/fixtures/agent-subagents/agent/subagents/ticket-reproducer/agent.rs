adam::agent! {
    description: "Software-factory reproduction planner. Give this agent completed triage and review results to produce a concrete reproduction artifact.",
    model: adam::models::mock("agent-subagents-ticket-reproducer"),
    model_context_window_tokens: 1_000_000,
    reasoning: "high",
}
