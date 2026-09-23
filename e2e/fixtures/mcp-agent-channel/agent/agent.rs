// eve's `mcp-agent-channel` scenario app (`internal/invocation/mcp-agent-channel.scenario.test.ts`):
// a programmatic mock model that asks one question through the framework `ask_question` tool,
// completes with `MCP-LIFECYCLE-COMPLETE` once it is answered, and rejects any prompt carrying
// the failure probe marker.

use adam::models::{MockModelRequest, MockModelResponse, MockModelToolCall};

/// The marker a prompt carries to make the provider call fail.
const FAILURE_PROBE: &str = "MCP-FAILURE-PROBE";

adam::agent! {
    description: "Exercises the durable MCP invocation lifecycle.",
    model: adam::models::mock_fn("mcp-agent-channel", respond),
    model_context_window_tokens: 32_000,
}

/// Port of eve's `mockModel((request) => ...)` responder.
fn respond(request: &MockModelRequest) -> Result<MockModelResponse, String> {
    if request
        .messages
        .iter()
        .any(|message| message.text.contains(FAILURE_PROBE))
    {
        return Err(format!("{FAILURE_PROBE}: provider rejected the request."));
    }
    let answered = request
        .tool_results
        .iter()
        .any(|result| result.name == "ask_question");
    if answered {
        return Ok("MCP-LIFECYCLE-COMPLETE".into());
    }
    Ok(MockModelResponse {
        tool_calls: vec![MockModelToolCall {
            id: Some("question-1".to_string()),
            ..MockModelToolCall::new(
                "ask_question",
                adam::serde_json::json!({
                    "options": [
                        { "id": "yes", "label": "Yes" },
                        { "id": "no", "label": "No" },
                    ],
                    "prompt": "Proceed with the delegated work?",
                }),
            )
        }],
        ..Default::default()
    })
}
