// The agent-memory e2e fixture: one agent, two memory slots (`memory/file.rs`'s
// `fileMemory()`-equivalent and `memory/profile.rs`'s hand-authored custom provider), and eve's
// programmatic mock responder (`e2eAgentConfig({ mock: ({ lastUserMessage, messages,
// toolResults, tools }) => .. })`), ported 1:1 below. Proves both `adam-memory` dispatch shapes
// end to end: the file provider's advertised `file__save_memory` tool persisting and recalling
// across brand-new sessions, and a custom provider's `turn.started` recall plus its own
// advertised `profile__save` tool.
adam::agent! {
    description: "Tests eve's first-class memory lifecycle with a file provider and a custom provider.",
    model: model(),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 200_000,
    limits: { session_timeout_ms: 3_600_000 },
}

use super::memory::file::{FILE_MEMORY_FACT, FILE_MEMORY_PHRASE};
use adam::models::{MockModelRequest, MockModelResponse, MockModelToolCall};

/// `e2eAgentConfig({ mock: respond })`: the mock-matrix model answers with [`respond`]; a real
/// `ADAM_E2E_MODEL` bypasses it.
fn model() -> adam::AgentModel {
    adam::models::mock_fn("agent-memory", respond);
    e2e_config::e2e_model("agent-memory")
}

/// Port of eve's `agent/agent.ts` mock responder.
fn respond(request: &MockModelRequest) -> MockModelResponse {
    let last = request.last_user_message.as_deref().unwrap_or_default();
    let has_tool = |name: &str| request.tools.iter().any(|tool| tool.name == name);
    let has_result = |name: &str| {
        request
            .tool_results
            .iter()
            .any(|result| result.name == name)
    };

    if last.starts_with("What is the verification phrase") {
        let recalls = request
            .messages
            .iter()
            .filter(|message| message.text.contains(FILE_MEMORY_FACT))
            .count();
        return match recalls {
            1 => FILE_MEMORY_PHRASE.into(),
            0 => "FILE_MEMORY_NOT_FOUND".into(),
            _ => "FILE_MEMORY_DUPLICATED".into(),
        };
    }
    if has_result("file__save_memory") {
        return "FILE_MEMORY_SAVED".into();
    }
    if last.contains("file__save_memory")
        && last.contains(FILE_MEMORY_FACT)
        && has_tool("file__save_memory")
    {
        return tool_call(
            "file-memory-save-call",
            "file__save_memory",
            adam::serde_json::json!({ "text": FILE_MEMORY_FACT }),
        );
    }
    if last.contains("Report the current profile memory") {
        let visible = request
            .messages
            .iter()
            .map(|message| message.text.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        return if visible.contains("PROFILE_VALUE=NEW_PROFILE_VALUE")
            && !visible.contains("PROFILE_VALUE=OLD_PROFILE_VALUE")
        {
            "MEMORY_RECALL:NEW_PROFILE_VALUE".into()
        } else {
            "MEMORY_RECALL:STALE_OR_MISSING".into()
        };
    }
    if has_result("profile__save") {
        return "MEMORY_TOOL_UPDATED".into();
    }
    if last.contains("Update the profile memory") && has_tool("profile__save") {
        return tool_call(
            "memory-save-call",
            "profile__save",
            adam::serde_json::json!({ "value": "NEW_PROFILE_VALUE" }),
        );
    }
    "MEMORY_FIXTURE_UNEXPECTED_REQUEST".into()
}

fn tool_call(id: &str, name: &str, input: adam::JsonValue) -> MockModelResponse {
    MockModelResponse {
        tool_calls: vec![MockModelToolCall {
            name: name.to_string(),
            input: Some(input),
            id: Some(id.to_string()),
        }],
        ..Default::default()
    }
}
