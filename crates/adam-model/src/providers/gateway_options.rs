//! Vercel Chat REST routing options, deliberately separate from generic gateways.
use adam_protocol::{JsonObject, JsonValue};
use serde_json::json;

use crate::{ModelError, ModelRequest, ModelResult, ModelStreamPart};

fn invalid(message: &'static str) -> ModelError {
    ModelError::config(message)
}
fn valid_capability(value: &JsonValue) -> bool {
    let Some(value) = value.as_str() else {
        return false;
    };
    if [
        "implicit-caching",
        "reasoning",
        "structured-output",
        "tool-use",
        "vision",
    ]
    .contains(&value)
    {
        return true;
    }
    value
        .strip_prefix("quantization:")
        .or_else(|| value.strip_prefix("!quantization:"))
        .is_some_and(|format| {
            (1..=32).contains(&format.len())
                && format
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
        })
}
fn validate(gateway: &JsonObject) -> ModelResult<()> {
    if let Some(has) = gateway.get("has")
        && !has
            .as_array()
            .is_some_and(|values| values.iter().all(valid_capability))
    {
        return Err(invalid(
            "Invalid native Vercel Gateway has capability filter.",
        ));
    }
    if let Some(byok) = gateway.get("byok")
        && !byok.as_object().is_some_and(|providers| {
            providers.values().all(|credentials| {
                credentials
                    .as_array()
                    .is_some_and(|values| values.iter().all(JsonValue::is_object))
            })
        })
    {
        return Err(invalid(
            "Invalid Vercel Gateway request-scoped credentials.",
        ));
    }
    Ok(())
}

/// Returns a new owned request and whether untrusted error payloads must be suppressed.
/// Body controls retain their historical native location; only these routing fields move.
pub(super) fn prepare(mut request: ModelRequest) -> ModelResult<(ModelRequest, bool)> {
    let Some(authored) = request
        .provider_options
        .as_ref()
        .and_then(|o| o.get("gateway"))
    else {
        return Ok((request, false));
    };
    let mut options = authored
        .as_object()
        .cloned()
        .ok_or_else(|| invalid("Vercel Gateway options must be an object."))?;
    let authored_wire = options.remove("providerOptions");
    let mut wire = match &authored_wire {
        Some(value) => value
            .as_object()
            .cloned()
            .ok_or_else(|| invalid("Vercel Gateway providerOptions must be an object."))?,
        None => JsonObject::new(),
    };
    let mut gateway = match wire.get("gateway") {
        Some(value) => value
            .as_object()
            .cloned()
            .ok_or_else(|| invalid("Nested Vercel Gateway options must be an object."))?,
        None => JsonObject::new(),
    };
    let mut projected = false;
    for key in ["has", "byok"] {
        if let Some(value) = options.remove(key) {
            if gateway.get(key).is_some_and(|prior| prior != &value) {
                return Err(invalid("Conflicting Vercel Gateway routing options."));
            }
            gateway.insert(key.into(), value);
            projected = true;
        }
    }
    validate(&gateway)?;
    let byok = gateway.contains_key("byok");
    if wire.contains_key("gateway") || !gateway.is_empty() {
        wire.insert("gateway".into(), json!(gateway));
    }
    if authored_wire.is_some() || projected {
        options.insert("providerOptions".into(), json!(wire));
    }
    if let Some(namespaces) = request.provider_options.as_mut() {
        namespaces.insert("gateway".into(), json!(options));
    }
    Ok((request, byok))
}

const PRIVATE_ERROR: &str = "Vercel Gateway request using request-scoped credentials failed; provider diagnostics withheld.";

fn known_error_type(value: &str) -> bool {
    matches!(
        value,
        "error"
            | "response.failed"
            | "insufficient_quota"
            | "overloaded_error"
            | "rate_limit_error"
            | "authentication_error"
            | "invalid_request_error"
            | "rate_limit_exceeded"
            | "model_not_found"
            | "not_found"
            | "internal_server_error"
            | "failed_dependency"
            | "forbidden"
    )
}
// Only fixed public discriminators survive. Never copy messages, params, generation IDs,
// provider attempt arrays, request echoes, or arbitrary classifier strings.
fn classification(value: &JsonValue, depth: usize) -> Option<JsonValue> {
    let object = value.as_object()?;
    let mut safe = JsonObject::new();
    if let Some(kind) = object.get("type").and_then(JsonValue::as_str)
        && known_error_type(kind)
    {
        safe.insert("type".into(), json!(kind));
    }
    if object.get("code").and_then(JsonValue::as_str) == Some("insufficient_quota") {
        safe.insert("code".into(), json!("insufficient_quota"));
    }
    if depth < 2 {
        for key in ["error", "response"] {
            if let Some(child) = object
                .get(key)
                .and_then(|value| classification(value, depth + 1))
            {
                safe.insert(key.into(), child);
            }
        }
    }
    (!safe.is_empty()).then(|| json!(safe))
}

/// A remote error can reflect arbitrary credential material, including escaped/nested values.
/// Preserve public failure classes/status/retry semantics, never diagnostic payloads, under BYOK.
pub(super) fn private_error(error: ModelError) -> ModelError {
    match error {
        error @ ModelError::AdmissionRefused { .. } => error,
        ModelError::ApiCall {
            provider,
            status,
            data,
            retryable,
            ..
        } => ModelError::ApiCall {
            retryable,
            provider,
            status,
            message: PRIVATE_ERROR.into(),
            body: String::new(),
            data: data.as_ref().and_then(|value| classification(value, 0)),
        },
        ModelError::Network { provider, .. } => ModelError::Network {
            provider,
            message: PRIVATE_ERROR.into(),
        },
        ModelError::Parse { provider, .. } => ModelError::Parse {
            provider,
            message: PRIVATE_ERROR.into(),
        },
        ModelError::CallFailed {
            effect,
            retryable,
            retry_after_ms,
            ..
        } => ModelError::CallFailed {
            message: PRIVATE_ERROR.into(),
            effect,
            retryable,
            retry_after_ms,
        },
        ModelError::Config(_) => invalid(PRIVATE_ERROR),
        ModelError::Other(_) => ModelError::other(PRIVATE_ERROR),
        ModelError::Aborted => ModelError::Aborted,
    }
}
pub(super) fn private_part(part: ModelResult<ModelStreamPart>) -> ModelResult<ModelStreamPart> {
    match part {
        Ok(ModelStreamPart::Error { error_type, .. }) => Ok(ModelStreamPart::Error {
            message: PRIVATE_ERROR.into(),
            error_type: error_type.filter(|kind| known_error_type(kind)),
        }),
        Ok(part) => Ok(part),
        Err(error) => Err(private_error(error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn privacy_projection_preserves_explicit_origin_retryability() {
        for (status, retryable) in [(429, false), (400, true)] {
            let error = private_error(ModelError::ApiCall {
                provider: "gateway".into(),
                status,
                message: "private fixture".into(),
                body: "private fixture".into(),
                data: Some(json!({"message":"private fixture"})),
                retryable: Some(retryable),
            });
            assert_eq!(error.is_retryable(), retryable);
            assert!(
                matches!(&error, ModelError::ApiCall { retryable: Some(value), .. } if *value == retryable)
            );
            assert!(!format!("{error:?}").contains("private fixture"));
        }
    }
}
