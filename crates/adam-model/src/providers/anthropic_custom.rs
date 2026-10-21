//! Explicit projection of Anthropic custom kinds; opaque history is never arbitrary wire JSON.
use crate::{ModelError, ModelResult};
use adam_protocol::{AssistantContentPart, JsonValue};
use serde_json::json;

pub(super) const FALLBACK_BETA: &str = "server-side-fallback-2026-06-01";

pub(super) fn fallback(value: &JsonValue) -> ModelResult<JsonValue> {
    let invalid = || {
        ModelError::config(
            "Anthropic fallback metadata requires type fallback, from.model, and to.model strings.",
        )
    };
    if value["type"] != "fallback" {
        return Err(invalid());
    }
    let from = value["from"]["model"].as_str().ok_or_else(invalid)?;
    let to = value["to"]["model"].as_str().ok_or_else(invalid)?;
    Ok(json!({"type":"fallback","from":{"model":from},"to":{"model":to}}))
}

pub(super) fn project(part: &AssistantContentPart) -> ModelResult<Option<JsonValue>> {
    let AssistantContentPart::Custom {
        kind,
        provider_options,
    } = part
    else {
        return Ok(None);
    };
    if kind != "anthropic.fallback" {
        return Ok(None);
    }
    let value = provider_options
        .as_ref()
        .and_then(|options| options.get("anthropic"))
        .unwrap_or(&JsonValue::Null);
    fallback(value).map(Some)
}
