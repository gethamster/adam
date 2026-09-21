// Adapted from eve's `agent-prompt-cache/agent/subagents/reviewer/agent.ts`.
adam::agent! {
    description: "Review one purchasing sheet. The review_sheet tool provides the sheet and its review question; the assignment only needs a sheet number.",
    model: adam::models::anthropic::default(),
    reasoning: "low",
}
