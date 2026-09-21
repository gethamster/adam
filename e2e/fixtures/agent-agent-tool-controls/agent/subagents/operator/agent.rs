// Hidden from the model (`tool: false`), but still callable by name and advertised through
// workflow-tool metadata (`WorkflowToolContext::agents()`; the fixture's
// `workflow-agent-metadata` eval).
adam::agent! {
    description: "Execute operational changes to systems and deployments.",
    model: adam::models::mock("agent-tool-controls-operator"),
    model_context_window_tokens: 1_000_000,
    tool: false,
}
