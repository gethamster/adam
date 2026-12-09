//! Serializable error normalization for durable payloads (`execution/workflow-errors.ts`).

use adam_protocol::{JsonObject, JsonValue};

/// Normalizes any error into the serializable `{name, message, stack?}` shape eve persists.
pub fn normalize_serializable_error(error: &dyn std::fmt::Display) -> JsonValue {
    let mut object = JsonObject::new();
    object.insert("name".into(), JsonValue::String("Error".into()));
    object.insert("message".into(), JsonValue::String(error.to_string()));
    JsonValue::Object(object)
}

/// `normalizeSerializableError` for a session failure: the error's own fields plus its cause
/// chain (`cause`), so the terminal step can still classify it after the step boundary.
///
/// A wrapped [`adam_harness::error::HarnessError`] contributes every link it knows (name, code,
/// status, gateway type, hint); any other error contributes its message and `source()` chain.
pub fn normalize_serializable_session_error(error: &crate::error::SessionError) -> JsonValue {
    if let crate::error::SessionError::Other(inner) = error {
        if let Some(harness) = inner.downcast_ref::<adam_harness::error::HarnessError>() {
            return normalize_harness_links(&harness.links());
        }
        return normalize_std_error(inner.as_ref());
    }
    normalize_std_error(error)
}

fn normalize_std_error(error: &(dyn std::error::Error + 'static)) -> JsonValue {
    if let Some(error) = error.downcast_ref::<adam_workflow::WorkflowError>() {
        return serde_json::to_value(error.to_structured())
            .expect("native structured error serializes");
    }
    let mut object = JsonObject::new();
    object.insert("name".into(), JsonValue::String("Error".into()));
    object.insert("message".into(), JsonValue::String(error.to_string()));
    if let Some(cause) = error.source() {
        let cause = match cause.downcast_ref::<adam_harness::error::HarnessError>() {
            Some(harness) => normalize_harness_links(&harness.links()),
            None => normalize_std_error(cause),
        };
        object.insert("cause".into(), cause);
    }
    JsonValue::Object(object)
}

fn normalize_harness_links(links: &[adam_harness::semantic_errors::ErrorLink]) -> JsonValue {
    let mut cause: Option<JsonValue> = None;
    for link in links.iter().rev() {
        let mut object = JsonObject::new();
        object.insert(
            "name".into(),
            JsonValue::String(link.name.clone().unwrap_or_else(|| "Error".into())),
        );
        object.insert("message".into(), JsonValue::String(link.message.clone()));
        if let Some(code) = &link.code {
            object.insert("code".into(), JsonValue::String(code.clone()));
        }
        if let Some(status) = link.status_code {
            object.insert("statusCode".into(), JsonValue::from(status));
        }
        if let Some(error_type) = &link.error_type {
            object.insert("type".into(), JsonValue::String(error_type.clone()));
        }
        if let Some(hint) = &link.hint {
            object.insert("hint".into(), JsonValue::String(hint.clone()));
        }
        if let Some(cause) = cause.take() {
            object.insert("cause".into(), cause);
        }
        cause = Some(JsonValue::Object(object));
    }
    cause.unwrap_or(JsonValue::Null)
}

/// Rebuilds a classifiable error from a normalized payload (`rebuildSerializableError`), so the
/// semantic catalog sees the same structural signals the original throwable carried.
pub fn rebuild_serializable_error(value: &JsonValue) -> adam_harness::error::HarnessError {
    use adam_harness::error::{ErrorShape, HarnessError};
    let Some(object) = value.as_object() else {
        return HarnessError::Shape(ErrorShape {
            message: match value {
                JsonValue::String(text) => text.clone(),
                other => other.to_string(),
            },
            ..Default::default()
        });
    };
    let text = |key: &str| {
        object
            .get(key)
            .and_then(JsonValue::as_str)
            .map(str::to_string)
    };
    HarnessError::Shape(ErrorShape {
        name: text("name"),
        message: text("message").unwrap_or_else(|| value.to_string()),
        code: text("code"),
        status_code: object
            .get("statusCode")
            .and_then(JsonValue::as_u64)
            .and_then(|status| u16::try_from(status).ok()),
        error_type: text("type"),
        hint: text("hint"),
        data: object.get("data").cloned(),
        response_body: text("responseBody"),
        cause: object
            .get("cause")
            .filter(|cause| !cause.is_null())
            .map(|cause| Box::new(rebuild_serializable_error(cause))),
    })
}

/// `formatError` over a payload that crossed a step boundary: `errorId`, the displayable
/// `message`, a `name` other than the default `"Error"`, and a `detail` dump of the whole value.
pub fn format_serialized_error(value: &JsonValue, error_id: &str) -> JsonObject {
    let mut details = JsonObject::new();
    details.insert("errorId".into(), JsonValue::String(error_id.to_string()));
    let message = match value {
        JsonValue::Object(object) => match object.get("message") {
            Some(JsonValue::String(message)) => message.clone(),
            _ => value.to_string(),
        },
        JsonValue::String(text) => text.clone(),
        JsonValue::Null => "unknown error".to_string(),
        other => other.to_string(),
    };
    details.insert("message".into(), JsonValue::String(message));
    if let Some(name) = value
        .get("name")
        .and_then(JsonValue::as_str)
        .filter(|name| !name.is_empty() && *name != "Error")
    {
        details.insert("name".into(), JsonValue::String(name.to_string()));
    }
    let detail = match value {
        JsonValue::String(text) => text.clone(),
        other => other.to_string(),
    };
    details.insert("detail".into(), JsonValue::String(detail));
    details
}

/// A non-`Error` value a workflow body threw (`throw result.output` in `invoke-agent.ts`).
///
/// eve's `normalizeSerializableError` passes anything that is not an `Error` instance through
/// unchanged, so a delegated child's `{ code, message }` failure reaches the task outcome as that
/// object rather than as an `Error` wrapping its JSON text. Carried inside
/// `ToolError::Other` so the body can recover it with [`normalize_tool_error`].
#[derive(Debug, Clone)]
pub struct ThrownValue(pub JsonValue);

/// Displays the thrown value as JSON, so a caller that only sees the error text (an authored
/// tool body's `anyhow` chain) still reads both the code and the message eve's callers inspect
/// structurally (`error.code === "SUBAGENT_EXECUTION_FAILED"`).
impl std::fmt::Display for ThrownValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            JsonValue::String(text) => f.write_str(text),
            other => f.write_str(&other.to_string()),
        }
    }
}

impl std::error::Error for ThrownValue {}

/// `normalizeSerializableError` for a tool body's error: a [`ThrownValue`] passes through as
/// the value itself; every other error becomes the `{ name, message }` object.
pub fn normalize_tool_error(error: &adam_definitions::tool::ToolError) -> JsonValue {
    if let adam_definitions::tool::ToolError::Other(inner) = error
        && let Some(thrown) = inner.downcast_ref::<ThrownValue>()
    {
        return thrown.0.clone();
    }
    normalize_serializable_error(error)
}

/// Reads the message out of a normalized error payload, falling back to its JSON text.
pub fn serializable_error_message(value: &JsonValue) -> String {
    value
        .get("message")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| value.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_thrown_value_passes_through_unchanged() {
        let value = serde_json::json!({ "code": "SUBAGENT_EXECUTION_FAILED", "message": "boom" });
        let error = adam_definitions::tool::ToolError::Other(Box::new(ThrownValue(value.clone())));
        assert_eq!(normalize_tool_error(&error), value);
        let plain = adam_definitions::tool::ToolError::message("boom");
        assert_eq!(
            normalize_tool_error(&plain),
            serde_json::json!({ "name": "Error", "message": "boom" })
        );
    }

    #[test]
    fn a_session_error_keeps_its_harness_cause_chain_for_classification() {
        use adam_harness::error::{ErrorShape, HarnessError};
        let harness = HarnessError::Shape(ErrorShape {
            name: Some("TypeError".into()),
            message: "fetch failed".into(),
            cause: Some(Box::new(HarnessError::Shape(ErrorShape {
                message: "connect ECONNREFUSED 127.0.0.1:443".into(),
                code: Some("ECONNREFUSED".into()),
                ..Default::default()
            }))),
            ..Default::default()
        });
        let error = crate::error::SessionError::Other(Box::new(harness));
        let payload = normalize_serializable_session_error(&error);
        assert_eq!(
            payload,
            serde_json::json!({
                "name": "TypeError",
                "message": "fetch failed",
                "cause": {
                    "name": "Error",
                    "message": "connect ECONNREFUSED 127.0.0.1:443",
                    "code": "ECONNREFUSED",
                },
            })
        );
        let rebuilt = rebuild_serializable_error(&payload);
        assert_eq!(
            adam_harness::semantic_errors::summarize_known_error(&rebuilt).map(|s| s.id),
            Some("network-request-failed".to_string())
        );
        assert_eq!(
            normalize_serializable_session_error(&crate::error::SessionError::message("boom")),
            serde_json::json!({ "name": "Error", "message": "boom" })
        );
    }

    #[test]
    fn normalizes_errors_into_serializable_objects() {
        let value = normalize_serializable_error(&"boom");
        assert_eq!(value.get("message").unwrap(), "boom");
        assert_eq!(serializable_error_message(&value), "boom");
    }
}
