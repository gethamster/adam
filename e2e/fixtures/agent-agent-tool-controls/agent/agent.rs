// The agent-agent-tool-controls e2e fixture: the root's built-in `agent` tool is disabled
// (`tool: false`) while an authored `#[adam::workflow_tool]` can still recurse into a copy of the
// root agent through `ctx.agent("agent", ..)` (eve reserves the name "agent" for exactly this
// built-in root-copy target), and a second workflow tool reads `ctx.agents()` to inspect the
// declared specialists' metadata, including subagents hidden from the model by their own
// `tool: false`.
adam::agent! {
    description: "Coordinate specialist work and delegate focused subtasks.",
    model: e2e_config::e2e_model("root-agent-tool-disabled"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 1_000_000,
    tool: false,
}
