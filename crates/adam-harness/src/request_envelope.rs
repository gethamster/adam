//! Request-envelope token accounting (`harness/request-envelope.ts`).

use adam_model::{SystemMessage, ToolSpec};
use adam_protocol::{JsonValue, ModelMessage};
use serde_json::json;

use crate::token_estimate::estimate_tokens;
use crate::types::{HarnessSession, state_entry};

/// Counts only request content outside the durable model-visible history.
pub fn estimate_request_envelope(
    history: &[ModelMessage],
    instructions: Option<&SystemMessage>,
    messages: &[ModelMessage],
    tools: &[ToolSpec],
) -> f64 {
    let tools: Vec<JsonValue> = tools
        .iter()
        .map(|tool| match tool {
            ToolSpec::Function {
                name,
                description,
                input_schema,
                ..
            } => json!({
                "name": name,
                "description": description,
                "inputSchema": input_schema,
            }),
            ToolSpec::Provider { name, id, args, .. } => json!({
                "name": name,
                "id": id,
                "args": args,
            }),
        })
        .collect();
    let envelope = json!({
        "instructions": instructions,
        "messages": messages,
        "tools": tools,
    });
    (estimate_tokens(&envelope) - estimate_tokens(history)).max(0.0)
}

pub const REQUEST_ENVELOPE_STATE_KEY: &str = "eve.harness.requestEnvelopeTokens";

pub fn get_request_envelope_tokens(session: &HarnessSession) -> Option<f64> {
    let value = state_entry(session.state.as_ref(), REQUEST_ENVELOPE_STATE_KEY)?.as_f64()?;
    (value.is_finite() && value >= 0.0).then_some(value)
}

pub fn set_request_envelope_tokens(
    session: &HarnessSession,
    tokens: Option<f64>,
) -> HarnessSession {
    match tokens {
        None => {
            if session.state_value(REQUEST_ENVELOPE_STATE_KEY).is_none() {
                return session.clone();
            }
            let mut state = session.state.clone().unwrap_or_default();
            state.remove(REQUEST_ENVELOPE_STATE_KEY);
            HarnessSession {
                state: Some(state),
                ..session.clone()
            }
        }
        Some(tokens) => session.with_state_entry(REQUEST_ENVELOPE_STATE_KEY, json!(tokens)),
    }
}
