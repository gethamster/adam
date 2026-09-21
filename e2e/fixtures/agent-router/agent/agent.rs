// The agent-router e2e fixture: a root-only `agent_router` workflow tool (`tools/agent.rs`) plus
// a `defineWorkflowTool`-equivalent (`tools/inspect_agents.rs`) that reads `ctx.agents()`, and a
// recursive subagent call to a root-copy of this SAME agent.
//
// eve's fixture authors no explicit `agent/subagents/*` directory (see the discovery manifest:
// `"subagents": []`); the sole delegation target is eve's reserved built-in "agent" name, a
// verbatim copy of the root agent definition that the framework spawns on demand for
// `agentRouter()`/`ctx.agent("agent", ..)`. `tool: false` here matches eve's `defineAgent({ ...,
// tool: false })`: it applies to the root copy exactly as authored, which is how the child
// invocation ends up running under the same `tool: false` setting as the parent (see the report's
// hand-traced call sequence for why this matters: it keeps the root-copy child from being treated
// as a further callable "tool" of its own).
adam::agent! {
    description: "Handle general tasks that do not belong to a specialist.",
    model: e2e_config::e2e_model("agent-router"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 1_000_000,
    limits: { session_timeout_ms: 3_600_000 },
    tool: false,
}
