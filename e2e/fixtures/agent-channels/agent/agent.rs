// The agent-channels e2e fixture: exercises the custom-channel cross-channel handoff surface
// (`ctx.to(channel, target).send(...)`) against one scripted mock model.
//
// eve's `agent/agent.ts` builds its mock reply programmatically (`e2eAgentConfig({ mock })`,
// echoing `lastUserMessage`). adam's mock model has no per-request branching (`mock.json` is
// one ordered, name-scoped queue — see `crates/adam/src/models.rs`), so this fixture's
// `mock.json` instead scripts the two literal replies its one eval drives, in request order.
adam::agent! {
    description: "Exercises custom-channel cross-channel handoff: ctx.to(channel, target).send(...).",
    model: adam::models::mock("agent-channels"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 200_000,
    limits: { session_timeout_ms: 3_600_000 },
    reasoning: "high",
}
