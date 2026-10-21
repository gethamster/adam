//! Ports eve's `public/channels/linear/hitl.ts`.

use adam_protocol::{InputRequest, JsonObject, JsonValue};

use crate::api::LinearAgentActivitySignal;

/// Renders eve input requests as one user-visible Linear elicitation body.
pub fn render_linear_input_requests(requests: &[InputRequest]) -> String {
    requests
        .iter()
        .map(render_linear_input_request)
        .collect::<Vec<_>>()
        .join("\n\n")
}

/// Native Linear select metadata for a single input request with options.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct LinearInputRequestSignal {
    pub signal: Option<LinearAgentActivitySignal>,
    pub signal_metadata: Option<JsonObject>,
}

/// Builds native Linear select metadata for a single input request with options.
pub fn linear_input_request_signal(requests: &[InputRequest]) -> LinearInputRequestSignal {
    let request = match requests {
        [only] => only,
        _ => return LinearInputRequestSignal::default(),
    };
    let Some(options) = request
        .options
        .as_ref()
        .filter(|options| !options.is_empty())
    else {
        return LinearInputRequestSignal::default();
    };

    let options = options
        .iter()
        .map(|option| {
            JsonValue::Object(
                [
                    ("label".to_string(), JsonValue::String(option.label.clone())),
                    ("value".to_string(), JsonValue::String(option.id.clone())),
                ]
                .into_iter()
                .collect(),
            )
        })
        .collect();
    let mut signal_metadata = JsonObject::new();
    signal_metadata.insert("options".to_string(), JsonValue::Array(options));

    LinearInputRequestSignal {
        signal: Some(LinearAgentActivitySignal::Select),
        signal_metadata: Some(signal_metadata),
    }
}

fn render_linear_input_request(request: &InputRequest) -> String {
    let mut lines = vec![request.prompt.clone()];
    if let Some(options) = request
        .options
        .as_ref()
        .filter(|options| !options.is_empty())
    {
        lines.push(String::new());
        for (index, option) in options.iter().enumerate() {
            let description = option
                .description
                .as_ref()
                .map(|description| format!(" - {description}"))
                .unwrap_or_default();
            lines.push(format!("{}. {}{description}", index + 1, option.label));
        }
    }
    if request.allow_freeform == Some(true) {
        lines.push(String::new());
        lines.push("You can also reply with a custom answer.".to_string());
    }
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::{InputOption, InputRequestKind, ToolCallActionRequest, ToolCallKind};

    fn make_request(
        options: Option<Vec<InputOption>>,
        allow_freeform: Option<bool>,
    ) -> InputRequest {
        InputRequest {
            action: ToolCallActionRequest {
                parent_call_id: None,
                call_id: "call_1".to_string(),
                input: JsonObject::new(),
                kind: ToolCallKind,
                tool_name: "ask_question".to_string(),
            },
            allow_freeform,
            display: None,
            kind: InputRequestKind::Question,
            options,
            prompt: "Approve deployment?".to_string(),
            request_id: "call_1".to_string(),
        }
    }

    #[test]
    fn renders_only_user_visible_input_request_text() {
        let request = make_request(
            Some(vec![
                InputOption {
                    description: None,
                    id: "approve".to_string(),
                    label: "Approve".to_string(),
                    style: None,
                },
                InputOption {
                    description: Some("Stop the deployment".to_string()),
                    id: "cancel".to_string(),
                    label: "Cancel".to_string(),
                    style: None,
                },
            ]),
            None,
        );
        let rendered = render_linear_input_requests(&[request]);
        assert!(rendered.contains("Approve deployment?"));
        assert!(rendered.contains("1. Approve"));
        assert!(rendered.contains("2. Cancel - Stop the deployment"));
        assert!(!rendered.contains("eve-input"));
        assert!(!rendered.contains("<!--"));
    }

    #[test]
    fn uses_user_facing_option_ids_as_native_linear_select_values() {
        let request = make_request(
            Some(vec![
                InputOption {
                    description: None,
                    id: "approve".to_string(),
                    label: "Approve".to_string(),
                    style: None,
                },
                InputOption {
                    description: None,
                    id: "cancel".to_string(),
                    label: "Cancel".to_string(),
                    style: None,
                },
            ]),
            Some(true),
        );
        let signal = linear_input_request_signal(&[request]);
        assert_eq!(signal.signal, Some(LinearAgentActivitySignal::Select));
        assert_eq!(
            signal.signal_metadata.unwrap(),
            serde_json::json!({
                "options": [
                    { "label": "Approve", "value": "approve" },
                    { "label": "Cancel", "value": "cancel" },
                ]
            })
            .as_object()
            .unwrap()
            .clone()
        );
    }

    #[test]
    fn does_not_emit_a_select_signal_for_requests_without_options() {
        let request = make_request(None, Some(true));
        let signal = linear_input_request_signal(&[request]);
        assert_eq!(signal, LinearInputRequestSignal::default());
    }
}
