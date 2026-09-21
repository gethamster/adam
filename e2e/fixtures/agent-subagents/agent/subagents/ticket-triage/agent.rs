adam::agent! {
    description: "Software-factory ticket triage specialist. Give this agent a synthetic ticket batch to classify before review or reproduction planning.",
    model: adam::models::mock("agent-subagents-ticket-triage"),
    model_context_window_tokens: 1_000_000,
    reasoning: "high",
}
