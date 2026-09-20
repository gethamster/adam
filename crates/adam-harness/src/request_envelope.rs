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

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::JsonObject;

    fn history() -> Vec<ModelMessage> {
        vec![ModelMessage::user_text("Continue.")]
    }

    fn object(value: JsonValue) -> JsonObject {
        value.as_object().cloned().expect("an object")
    }

    fn estimate(tools: &[ToolSpec]) -> f64 {
        let history = history();
        estimate_request_envelope(
            &history,
            Some(&SystemMessage::new("System policy.")),
            &history,
            tools,
        )
    }

    fn function_tool(description: &str) -> ToolSpec {
        ToolSpec::function(
            "search",
            Some("Search.".into()),
            object(json!({
                "type": "object",
                "properties": {"query": {"type": "string", "description": description}},
            })),
        )
    }

    #[test]
    fn includes_authored_schema_descriptions_without_traversing_schema_internals() {
        let small = estimate(&[function_tool("query")]);
        let large = estimate(&[function_tool(&"catalog policy ".repeat(1_000))]);
        assert!(large - small > 3_000.0, "{large} - {small}");
    }

    #[test]
    fn includes_provider_identifiers_and_configured_arguments() {
        let provider = |domain: &str| ToolSpec::Provider {
            name: "search".into(),
            id: "test.search".into(),
            args: object(json!({ "domain": domain })),
            provider_options: None,
        };
        let small = estimate(&[provider("example.com")]);
        let large = estimate(&[provider(&"example.com ".repeat(1_000))]);
        assert!(large - small > 2_000.0, "{large} - {small}");
    }

    #[test]
    fn counts_only_request_only_additions_beyond_the_projected_history() {
        let history = history();
        let instructions = SystemMessage::new("System policy.");
        let base = estimate_request_envelope(&history, Some(&instructions), &history, &[]);

        let mut repeated = history.clone();
        repeated.push(ModelMessage::user_text("history ".repeat(1_000)));
        let stable = estimate_request_envelope(&repeated, Some(&instructions), &repeated, &[]);
        assert_eq!(stable, base);

        let mut with_retry = history.clone();
        with_retry.push(ModelMessage::user_text("Retry note ".repeat(1_000)));
        let retried = estimate_request_envelope(&history, Some(&instructions), &with_retry, &[]);
        assert!(retried - base > 2_000.0, "{retried} - {base}");
    }

    #[test]
    fn round_trips_the_measured_envelope_through_session_state() {
        let session = HarnessSession::default();
        assert_eq!(get_request_envelope_tokens(&session), None);

        let measured = set_request_envelope_tokens(&session, Some(1_234.5));
        assert_eq!(get_request_envelope_tokens(&measured), Some(1_234.5));

        let cleared = set_request_envelope_tokens(&measured, None);
        assert_eq!(get_request_envelope_tokens(&cleared), None);
    }
}
