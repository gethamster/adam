// A local subagent (`crates/adam-discover/src/discover_subagent.rs`): discovered from
// `agent/subagents/helper/{agent.rs,instructions.md}` and, being static (no `dynamic`
// definition), always model-visible on the root as the `helper` tool.
adam::agent! {
    description: "Says hello.",
    model: adam::models::mock("helper"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 200_000,
}
