//! OpenAI early-stream classification, including the frozen #21348 helper semantics.
use adam_protocol::JsonValue;

use crate::error::ModelError;

struct StreamError<'a> {
    message: &'a str,
    code: Option<&'a JsonValue>,
    kind: Option<&'a str>,
}

pub(super) fn before_output(provider: &str, frame: &JsonValue) -> ModelError {
    let error = parse(frame);
    let status = error.as_ref().map(status).unwrap_or(500);
    let retryable = error
        .as_ref()
        .is_none_or(|error| is_retryable(error, status));
    ModelError::ApiCall {
        retryable: Some(retryable),
        provider: provider.to_string(),
        status,
        message: error
            .map(|error| error.message)
            .unwrap_or("OpenAI stream failed before any output was generated")
            .to_string(),
        body: frame.to_string().chars().take(1000).collect(),
        data: Some(frame.clone()),
    }
}

/// Classify the same normalized error used to project the native helper status.
fn is_retryable(error: &StreamError<'_>, status: u16) -> bool {
    error.code.and_then(JsonValue::as_str) != Some("insufficient_quota")
        && error.kind != Some("insufficient_quota")
        && (matches!(status, 408 | 409 | 429) || status >= 500)
}

fn parse(frame: &JsonValue) -> Option<StreamError<'_>> {
    let object = frame.as_object()?;
    let failed = frame["type"] == "response.failed";
    // JavaScript's asRecord accepts arrays. A nested array shadows the parent
    // error object but cannot carry a JSON message property, so parsing fails.
    if !failed && object.get("error").is_some_and(JsonValue::is_array) {
        return None;
    }
    let nested = if failed {
        frame["response"]["error"].as_object()
    } else {
        object.get("error").and_then(JsonValue::as_object)
    };
    let error = if failed {
        nested?
    } else {
        nested.unwrap_or(object)
    };
    let message = error.get("message")?.as_str()?;
    let kind = if failed {
        Some("response.failed")
    } else {
        error.get("type").and_then(JsonValue::as_str)
    };
    if !failed
        && nested.is_none()
        && kind.is_none()
        && !error.contains_key("code")
        && !error.contains_key("param")
    {
        return None;
    }
    Some(StreamError {
        message,
        code: error
            .get("code")
            .filter(|code| code.is_string() || code.is_number()),
        kind,
    })
}

fn status(error: &StreamError<'_>) -> u16 {
    let explicit = error.code.and_then(|code| {
        if let Some(text) = code.as_str() {
            (text.len() == 3 && text.bytes().all(|byte| byte.is_ascii_digit()))
                .then(|| text.parse::<u16>().ok())
                .flatten()
        } else {
            code.as_f64()
                .filter(|value| value.fract() == 0.0 && (400.0..=599.0).contains(value))
                .map(|value| value as u16)
        }
    });
    if let Some(value) = explicit.filter(|value| (400..=599).contains(value)) {
        return value;
    }
    let discriminator = format!(
        "{} {}",
        error.code.and_then(JsonValue::as_str).unwrap_or(""),
        error.kind.unwrap_or("")
    )
    .to_ascii_lowercase();
    for (needles, status) in [
        (&["insufficient_quota", "rate_limit"][..], 429),
        (&["authentication"][..], 401),
        (&["permission"][..], 403),
        (&["not_found"][..], 404),
        (&["invalid", "bad_request", "context_length"][..], 400),
        (&["overload"][..], 503),
        (&["timeout"][..], 504),
    ] {
        if needles.iter().any(|needle| discriminator.contains(needle)) {
            return status;
        }
    }
    500
}
