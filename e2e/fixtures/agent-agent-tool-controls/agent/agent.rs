// The agent-agent-tool-controls e2e fixture: the root's built-in `agent` tool is disabled
// (`tool: false`) while an authored `#[adam::workflow_tool]` can still recurse into a copy of the
// root agent through `ctx.agent("agent", ..)` (eve reserves the name "agent" for exactly this
// built-in root-copy target), and a second workflow tool reads `ctx.agents()` to inspect the
// declared specialists' metadata, including subagents hidden from the model by their own
// `tool: false`.
//
// Like eve's `agent/agent.ts`, the root always runs on a programmatic mock model
// (`mockModel({ modelId: "root-agent-tool-disabled", respond })`), independent of the e2e model
// matrix.
adam::agent! {
    description: "Coordinate specialist work and delegate focused subtasks.",
    model: adam::models::mock_fn("root-agent-tool-disabled", respond),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 1_000_000,
    tool: false,
}

/// Port of eve's `respond(request)`: the internal root copy answers immediately; otherwise the
/// root calls `invoke-self` (or `inspect-agents` for `E2E_INSPECT_WORKFLOW_AGENTS`) once and then
/// replies with that tool's JSON output. Exposing any agent tool to the model is an error.
fn respond(
    request: &adam::models::MockModelRequest,
) -> Result<adam::models::MockModelResponse, String> {
    let internal_copy = request
        .user_messages
        .iter()
        .any(|message| message.contains("E2E_INTERNAL_ROOT_COPY"));
    if internal_copy {
        return Ok("INTERNAL-ROOT-COPY-OK".into());
    }
    if request
        .tools
        .iter()
        .any(|tool| ["agent", "operator", "researcher"].contains(&tool.name.as_str()))
    {
        return Err("A hidden agent tool was exposed to the model.".to_string());
    }
    let inspect_agents = request
        .user_messages
        .iter()
        .any(|message| message.contains("E2E_INSPECT_WORKFLOW_AGENTS"));
    let tool_name = if inspect_agents {
        "inspect-agents"
    } else {
        "invoke-self"
    };
    Ok(
        match request
            .tool_results
            .iter()
            .find(|entry| entry.name == tool_name)
        {
            None => adam::models::MockModelResponse {
                tool_calls: vec![adam::models::MockModelToolCall::new(
                    tool_name,
                    adam::serde_json::json!({}),
                )],
                ..Default::default()
            },
            Some(result) => result.output.to_string().into(),
        },
    )
}
