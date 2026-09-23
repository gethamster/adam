//! `agent/subagents/researcher/agent.ts` of eve's prewarm scenario app.
adam::agent! {
    description: "Research one topic.",
    model: adam::models::mock("prewarm-scenario-researcher"),
    model_context_window_tokens: 200_000,
}
