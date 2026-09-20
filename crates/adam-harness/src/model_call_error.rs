//! Model-call error classification and diagnostics (`harness/model-call-error.ts`).

use adam_protocol::{JsonObject, JsonValue};
use regex::Regex;
use std::sync::LazyLock;

use crate::error::HarnessError;
use crate::semantic_errors::{SemanticErrorTag, summarize_known_error};
use crate::turn_cancellation::is_turn_cancellation;

const RESPONSE_BODY_SNIPPET_LIMIT: usize = 1_000;
const API_ERROR_SUMMARY_LIMIT: usize = 800;
const GATEWAY_MODEL_REQUEST_REJECTED_MESSAGE: &str =
    "AI Gateway rejected the model request before the agent produced a response.";

static UNSUPPORTED_TOOL_TYPE_REGEX: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"(?i)tool type ['"]([\w.-]+)['"] is not supported"#).unwrap());

/// The most informative human-readable rejection a model-call error carries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpstreamRejectionSummary {
    pub name: String,
    pub message: String,
}

#[derive(Clone, Debug, Default, PartialEq)]
struct ModelCallErrorSignals {
    api_call_error: bool,
    api_error_message: Option<String>,
    gateway_name: Option<String>,
    gateway_type: Option<String>,
    generation_id: Option<String>,
    response_body_snippet: Option<String>,
    status_code: Option<u16>,
    upstream_message: Option<String>,
    upstream_status_code: Option<u16>,
    upstream_type: Option<String>,
}

/// The recovery policy for a model-call failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModelCallErrorClass {
    Retry,
    Recoverable,
    Terminal,
}

pub fn extract_upstream_rejection_message(
    error: &HarnessError,
) -> Option<UpstreamRejectionSummary> {
    let signals = read_model_call_error_signals(error);
    if is_transient_http_status(signals.status_code.or(signals.upstream_status_code)) {
        return None;
    }
    if let Some(message) = &signals.api_error_message {
        return Some(UpstreamRejectionSummary {
            name: upstream_rejection_name(&signals),
            message: message.clone(),
        });
    }
    if signals.status_code == Some(400) && is_gateway_error_signal(&signals) {
        return Some(UpstreamRejectionSummary {
            name: "AI Gateway model request rejected".into(),
            message: GATEWAY_MODEL_REQUEST_REJECTED_MESSAGE.into(),
        });
    }
    format_api_call_error_fallback(&signals).map(|message| UpstreamRejectionSummary {
        name: upstream_rejection_name(&signals),
        message,
    })
}

fn upstream_rejection_name(signals: &ModelCallErrorSignals) -> String {
    if is_gateway_error_signal(signals) {
        "AI Gateway model request rejected".into()
    } else {
        "Model provider API error".into()
    }
}

fn is_transient_http_status(status: Option<u16>) -> bool {
    matches!(status, Some(408) | Some(429)) || status.is_some_and(|s| s >= 500)
}

/// The distinct upstream tool types referenced by any "tool type 'X' is not supported"
/// rejection in the error's provider attempt list.
pub fn extract_unsupported_provider_tool_types(error: &HarnessError) -> Vec<String> {
    let mut found: Vec<String> = Vec::new();
    for candidate in error.chain() {
        if let Some(data) = candidate.response_data() {
            collect_unsupported_tool_types(&data, &mut found);
        }
        if let Some(body) = candidate.response_body() {
            match serde_json::from_str::<JsonValue>(&body) {
                Ok(value) => collect_unsupported_tool_types(&value, &mut found),
                Err(_) => {
                    if let Some(captures) = UNSUPPORTED_TOOL_TYPE_REGEX.captures(&body)
                        && let Some(kind) = captures.get(1)
                        && !found.iter().any(|f| f == kind.as_str())
                    {
                        found.push(kind.as_str().to_string());
                    }
                }
            }
        }
    }
    found
}

fn collect_unsupported_tool_types(value: &JsonValue, out: &mut Vec<String>) {
    match value {
        JsonValue::String(text) => {
            if let Some(captures) = UNSUPPORTED_TOOL_TYPE_REGEX.captures(text)
                && let Some(kind) = captures.get(1)
                && !out.iter().any(|f| f == kind.as_str())
            {
                out.push(kind.as_str().to_string());
            }
        }
        JsonValue::Array(items) => items
            .iter()
            .for_each(|item| collect_unsupported_tool_types(item, out)),
        JsonValue::Object(object) => object
            .values()
            .for_each(|item| collect_unsupported_tool_types(item, out)),
        _ => {}
    }
}

/// Compact, structured diagnostics lifted into `step.failed.details`.
pub fn extract_model_call_error_details(error: &HarnessError) -> JsonObject {
    let signals = read_model_call_error_signals(error);
    let mut details = JsonObject::new();
    if let HarnessError::ContentFiltered { generation_id } = error {
        details.insert(
            "finishReason".into(),
            JsonValue::String("content-filter".into()),
        );
        append_string(&mut details, "generationId", generation_id.as_deref());
    }
    append_string(
        &mut details,
        "apiErrorMessage",
        signals.api_error_message.as_deref(),
    );
    append_string(&mut details, "gatewayName", signals.gateway_name.as_deref());
    append_string(&mut details, "gatewayType", signals.gateway_type.as_deref());
    if let Some(status) = signals.status_code {
        details.insert("statusCode".into(), JsonValue::from(status));
    }
    append_string(
        &mut details,
        "generationId",
        signals.generation_id.as_deref(),
    );
    if let Some(status) = signals.upstream_status_code {
        details.insert("upstreamStatusCode".into(), JsonValue::from(status));
    }
    append_string(
        &mut details,
        "upstreamType",
        signals.upstream_type.as_deref(),
    );
    append_string(
        &mut details,
        "upstreamMessage",
        signals.upstream_message.as_deref(),
    );
    append_string(
        &mut details,
        "responseBodySnippet",
        signals.response_body_snippet.as_deref(),
    );
    details
}

fn append_string(target: &mut JsonObject, key: &str, value: Option<&str>) {
    if let Some(value) = value
        && !value.is_empty()
    {
        target.insert(key.to_string(), JsonValue::String(value.to_string()));
    }
}

/// True when the error (or any cause) is the model client's "no output generated" rejection.
pub fn is_no_output_generated_error(error: &HarnessError) -> bool {
    error
        .links()
        .iter()
        .any(|link| link.name.as_deref() == Some("AI_NoOutputGeneratedError"))
}

/// Classifies a model-call failure into the runtime's recovery policy.
pub fn classify_model_call_error(error: &HarnessError) -> ModelCallErrorClass {
    if is_turn_cancellation(error) {
        return ModelCallErrorClass::Terminal;
    }
    if error.is_empty_model_response() {
        return ModelCallErrorClass::Recoverable;
    }
    if has_retryable_flag(error) {
        return ModelCallErrorClass::Retry;
    }
    if let Some(summary) = summarize_known_error(error) {
        if summary.has_tag(SemanticErrorTag::Recoverable) {
            return ModelCallErrorClass::Recoverable;
        }
        if summary.has_tag(SemanticErrorTag::Config) {
            return ModelCallErrorClass::Terminal;
        }
        if summary.has_tag(SemanticErrorTag::Transient) {
            return ModelCallErrorClass::Retry;
        }
    }
    let signals = read_model_call_error_signals(error);
    if signals.status_code == Some(402) {
        return ModelCallErrorClass::Recoverable;
    }
    if is_retryable_gateway_type(signals.upstream_type.as_deref()) {
        return ModelCallErrorClass::Retry;
    }
    if is_terminal_gateway_type(signals.upstream_type.as_deref())
        || signals.gateway_type.as_deref() == Some("invalid_request_error")
        || signals.gateway_name.as_deref() == Some("GatewayInvalidRequestError")
    {
        return ModelCallErrorClass::Terminal;
    }
    if let Some(status) = signals.status_code {
        if status == 408 || status == 409 || status == 429 || status >= 500 {
            return ModelCallErrorClass::Retry;
        }
        if is_ambiguous_gateway_internal_bad_request(&signals) {
            return ModelCallErrorClass::Recoverable;
        }
        if (400..500).contains(&status) {
            return ModelCallErrorClass::Terminal;
        }
    }
    ModelCallErrorClass::Recoverable
}

fn has_retryable_flag(error: &HarnessError) -> bool {
    error.chain().any(|candidate| match candidate {
        HarnessError::Model(model) => model.is_retryable(),
        _ => false,
    })
}

fn read_model_call_error_signals(error: &HarnessError) -> ModelCallErrorSignals {
    let links = error.links();
    let gateway = links.iter().find(|link| {
        link.name
            .as_deref()
            .is_some_and(|name| name.starts_with("Gateway"))
            || link
                .error_type
                .as_deref()
                .is_some_and(|t| t.ends_with("_error"))
            || link.error_type.as_deref() == Some("rate_limit_exceeded")
    });
    let upstream = error.chain().find(|candidate| {
        candidate.link().name.as_deref() == Some("AI_APICallError")
            || candidate.response_body().is_some()
            || candidate.response_data().is_some()
    });
    let upstream_link = upstream.map(HarnessError::link);
    let response_body = upstream.and_then(HarnessError::response_body);
    let upstream_body = upstream.and_then(read_gateway_error_body);
    ModelCallErrorSignals {
        api_call_error: upstream.is_some(),
        api_error_message: upstream_body
            .as_ref()
            .and_then(|body| body.api_error_message.clone())
            .or_else(|| {
                first_informative_api_message(&[upstream_link.as_ref().map(|l| l.message.clone())])
            }),
        gateway_name: gateway.and_then(|g| g.name.clone()),
        gateway_type: gateway.and_then(|g| g.error_type.clone()),
        generation_id: upstream_body
            .as_ref()
            .and_then(|body| body.generation_id.clone()),
        response_body_snippet: response_body
            .as_deref()
            .map(|body| truncate_snippet(body, RESPONSE_BODY_SNIPPET_LIMIT)),
        status_code: gateway
            .and_then(|g| g.status_code)
            .or(upstream_link.as_ref().and_then(|l| l.status_code))
            .or_else(|| links.iter().find_map(|l| l.status_code)),
        upstream_message: upstream_body.as_ref().and_then(|body| body.message.clone()),
        upstream_status_code: upstream_link.as_ref().and_then(|l| l.status_code),
        upstream_type: upstream_body
            .as_ref()
            .and_then(|body| body.error_type.clone()),
    }
}

#[derive(Clone, Debug, Default)]
struct GatewayErrorBody {
    api_error_message: Option<String>,
    generation_id: Option<String>,
    message: Option<String>,
    error_type: Option<String>,
}

fn read_gateway_error_body(error: &HarnessError) -> Option<GatewayErrorBody> {
    if let Some(data) = error.response_data()
        && let Some(body) = read_gateway_error_body_from_value(&data)
    {
        return Some(body);
    }
    let body = error.response_body()?;
    let value = serde_json::from_str::<JsonValue>(&body).ok()?;
    read_gateway_error_body_from_value(&value)
}

fn read_gateway_error_body_from_value(value: &JsonValue) -> Option<GatewayErrorBody> {
    let object = value.as_object()?;
    let error = object.get("error").and_then(JsonValue::as_object);
    let generation_id = read_string(object, "generationId");
    let message = error
        .and_then(|e| read_string(e, "message"))
        .or_else(|| read_string(object, "message"));
    let error_type = error
        .and_then(|e| read_string(e, "type"))
        .or_else(|| read_string(object, "type"));
    let mut candidates = vec![message.clone()];
    candidates.extend(
        read_nested_api_error_messages(error.map(|e| JsonValue::Object(e.clone())).as_ref())
            .into_iter()
            .map(Some),
    );
    candidates.extend(
        read_nested_api_error_messages(Some(value))
            .into_iter()
            .map(Some),
    );
    let api_error_message = first_informative_api_message(&candidates);
    if message.is_none()
        && error_type.is_none()
        && generation_id.is_none()
        && api_error_message.is_none()
    {
        return None;
    }
    Some(GatewayErrorBody {
        api_error_message,
        generation_id,
        message,
        error_type,
    })
}

fn read_string(object: &JsonObject, key: &str) -> Option<String> {
    object
        .get(key)
        .and_then(JsonValue::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn read_nested_api_error_messages(value: Option<&JsonValue>) -> Vec<String> {
    let Some(object) = value.and_then(JsonValue::as_object) else {
        return Vec::new();
    };
    let mut messages = Vec::new();
    messages.extend(read_string(object, "message"));
    messages.extend(read_string(object, "error_description"));
    append_nested_api_field_messages(&mut messages, object.get("error"));
    append_nested_api_field_messages(&mut messages, object.get("code"));
    messages
}

fn append_nested_api_field_messages(out: &mut Vec<String>, value: Option<&JsonValue>) {
    match value {
        Some(JsonValue::String(text)) => out.push(text.clone()),
        Some(JsonValue::Object(object)) => {
            out.extend(read_string(object, "message"));
            out.extend(read_string(object, "error"));
            out.extend(read_string(object, "description"));
            out.extend(read_string(object, "error_description"));
            append_nested_api_field_messages(out, object.get("error"));
        }
        _ => {}
    }
}

fn first_informative_api_message(messages: &[Option<String>]) -> Option<String> {
    messages
        .iter()
        .flatten()
        .find(|message| is_informative_api_message(message))
        .map(|message| truncate_snippet(message, API_ERROR_SUMMARY_LIMIT))
}

fn is_informative_api_message(message: &str) -> bool {
    let normalized = message.trim();
    !normalized.is_empty()
        && normalized != "[object Object]"
        && normalized != "AI_APICallError"
        && normalized != "Bad Request"
        && normalized != "Internal Server Error"
}

fn format_api_call_error_fallback(signals: &ModelCallErrorSignals) -> Option<String> {
    if !signals.api_call_error {
        return None;
    }
    let status = signals.status_code.or(signals.upstream_status_code);
    let body = signals.response_body_snippet.as_deref();
    let kind = signals
        .upstream_type
        .as_deref()
        .filter(|t| is_informative_api_message(t));
    if status.is_none() && body.is_none() && kind.is_none() {
        return None;
    }
    let qualifiers: Vec<String> = [
        status.map(|s| format!("HTTP {s}")),
        kind.map(str::to_string),
    ]
    .into_iter()
    .flatten()
    .collect();
    let prefix = if qualifiers.is_empty() {
        "Model provider API request failed".to_string()
    } else {
        format!(
            "Model provider API request failed ({})",
            qualifiers.join(", ")
        )
    };
    Some(match body {
        None => format!("{prefix}."),
        Some(body) => format!("{prefix}: {body}"),
    })
}

fn is_retryable_gateway_type(kind: Option<&str>) -> bool {
    matches!(
        kind,
        Some("overloaded_error") | Some("rate_limit_exceeded") | Some("timeout_error")
    )
}

fn is_terminal_gateway_type(kind: Option<&str>) -> bool {
    matches!(
        kind,
        Some("authentication_error") | Some("invalid_request_error") | Some("model_not_found")
    )
}

fn is_gateway_error_signal(signals: &ModelCallErrorSignals) -> bool {
    signals.gateway_name.is_some() || signals.gateway_type.is_some()
}

fn is_ambiguous_gateway_internal_bad_request(signals: &ModelCallErrorSignals) -> bool {
    signals.status_code == Some(400)
        && (signals.gateway_name.as_deref() == Some("GatewayInternalServerError")
            || signals.gateway_type.as_deref() == Some("internal_server_error"))
        && (signals.upstream_type.is_none()
            || signals.upstream_type.as_deref() == Some("internal_server_error"))
}

fn truncate_snippet(value: &str, max_length: usize) -> String {
    if value.chars().count() <= max_length {
        return value.to_string();
    }
    format!(
        "{}...<truncated>",
        value.chars().take(max_length).collect::<String>()
    )
}
