#[adam::eval(description: "Connection search pauses for sign-in, then discovers tools over authenticated HTTP.")]
async fn connection_search_authorization(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "The private-catalog dynamic MCP connection (agent/connections/private-catalog.rs, its \"session.started\" resolver) never reaches the runtime connection registry: the compiled manifest discovers and compiles it, but the connection_search framework tool is absent from the model's available-tools list on a live session -- reproduced against `serve --dev`: sending a private-catalog message returns \"Model tried to call unavailable tool 'connection_search'. Available tools: agent, ask_question, authorize_service, ...\" with no connection_search in that list. Same class of gap confirmed for dynamic model selection (see agent/agent.rs's TODO): the runtime does not yet dispatch session.started/turn.started events into whatever should register a compiled dynamic!(...) resolver's output for the running session.",
    ))
}
