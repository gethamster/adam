adam::agent! {
    description: "Software-factory backlog reviewer. Give this agent a synthetic ticket batch to produce an independent review summary before reproduction planning.",
    model: adam::models::mock("agent-subagents-ticket-review"),
    model_context_window_tokens: 1_000_000,
    reasoning: "high",
}
