// The OpenAI leg of the HITL fixture (eve issue #236): the same `guarded-echo` approval shape as
// `agent-tools-hitl`, but `always()`-gated and exercised through a plain-text "approve" reply
// instead of a structured `respond()`. See `agent-tools-hitl/agent/agent.rs` for the full
// rationale behind registering a content-aware mock responder directly with
// `adam::model::resolve` instead of the position-only `mock.json` catalog.
use std::sync::Once;

use adam::model::mock::{MockModelRequest, MockModelResponse, MockModelToolCall};
use adam::model::resolve::register_mock_model;
use adam::DynamicResolveContext;
use regex::Regex;

const MODEL_NAME: &str = "agent-tools-hitl-openai";

static REGISTER: Once = Once::new();

fn ensure_mock_registered() {
    REGISTER.call_once(|| {
        register_mock_model(
            MODEL_NAME,
            adam::model::mock::MockModel::respond(mock_respond).with_model_id(MODEL_NAME),
        );
    });
}

adam::agent! {
    description: "HITL fixture whose OpenAI matrix leg covers the Responses provider path (eve issue #236).",
    model: adam::dynamic!(model {
        "session.started": |_event, _ctx: DynamicResolveContext| async move {
            ensure_mock_registered();
            Ok::<_, anyhow::Error>(e2e_config::e2e_model_selection(MODEL_NAME))
        },
    }),
    // `e2e_model_selection` returns the mock's context window from the resolver selection (a
    // dynamic model rejects a sibling `model_context_window_tokens`, as eve's normalizer does).
    limits: { session_timeout_ms: 3_600_000 },
}

fn results_after_last_user(request: &MockModelRequest) -> usize {
    let last_user = request.messages.iter().rposition(|m| m.role == "user");
    match last_user {
        Some(index) => request.messages[index + 1..]
            .iter()
            // A tool-approval response rides in its own `tool` message with no result text.
            .filter(|m| m.role == "tool" && !m.text.is_empty())
            .count(),
        None => 0,
    }
}

fn note_directive(message: &str) -> Option<String> {
    static RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(r#"(?i)call the guarded-echo tool with note "([^"]+)""#).expect("valid regex")
    });
    re.captures(message).map(|c| c[1].to_string())
}

fn reply_directive(message: &str) -> Option<String> {
    static RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(r"(?i)reply with exactly ([A-Za-z0-9-]+)").expect("valid regex")
    });
    re.captures(message).map(|c| c[1].to_string())
}

fn mock_respond(request: MockModelRequest) -> MockModelResponse {
    let message = request.last_user_message.clone().unwrap_or_default();

    if let Some(note) = note_directive(&message)
        && results_after_last_user(&request) == 0
    {
        let mut input = adam::serde_json::Map::new();
        input.insert("note".to_string(), adam::JsonValue::String(note));
        return MockModelResponse {
            text: None,
            tool_calls: vec![MockModelToolCall {
                name: "guarded-echo".to_string(),
                input: Some(adam::JsonValue::Object(input)),
                id: None,
            }],
            usage: None,
        };
    }

    if let Some(reply) = reply_directive(&message) {
        return MockModelResponse::from(reply);
    }

    MockModelResponse::from(format!("Mock reply: {message}"))
}
