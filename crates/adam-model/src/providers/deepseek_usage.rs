//! Unified current/legacy DeepSeek cache projection; invalid counters remain unverified.
use crate::ModelUsage;
use adam_protocol::{JsonObject, JsonValue};
use serde_json::json;

pub(super) fn read(provider: &str, raw: &JsonValue) -> (ModelUsage, bool, JsonObject) {
    let native = raw
        .get("prompt_cache_hit_tokens")
        .filter(|value| !value.is_null());
    let compatible = raw["prompt_tokens_details"]
        .get("cached_tokens")
        .filter(|value| !value.is_null());
    let cache = native.or(compatible);
    let normalized = json!({"prompt_tokens":raw["prompt_tokens"],"completion_tokens":raw["completion_tokens"],"prompt_tokens_details":{"cached_tokens":cache},"completion_tokens_details":raw["completion_tokens_details"]});
    let usage = super::openai_chat::read_usage(&normalized);
    let valid = raw["prompt_tokens"]
        .as_u64()
        .zip(raw["completion_tokens"].as_u64())
        .is_some_and(|(input, output)| {
            input.checked_add(output).is_some()
                && counter(native, input)
                && counter(compatible, input)
                && counter(raw.get("prompt_cache_miss_tokens"), input)
                && counter(
                    raw["completion_tokens_details"].get("reasoning_tokens"),
                    output,
                )
                && container(raw.get("prompt_tokens_details"))
                && container(raw.get("completion_tokens_details"))
                && cache
                    .and_then(JsonValue::as_u64)
                    .zip(raw["prompt_cache_miss_tokens"].as_u64())
                    .is_none_or(|(hit, miss)| hit.checked_add(miss) == Some(input))
        });
    let namespace = if provider == "azure.deepseek" {
        "azure"
    } else {
        "deepseek"
    };
    // The V5 branch exposes the normalized counter as metadata as well as usage.
    // Preserve that portable observation in the single native provider implementation.
    let metadata=json!({(namespace):{"promptCacheHitTokens":cache,"promptCacheMissTokens":raw.get("prompt_cache_miss_tokens")}}).as_object().unwrap().clone();
    (usage, valid, metadata)
}
fn counter(value: Option<&JsonValue>, ceiling: u64) -> bool {
    value.is_none_or(|value| value.is_null() || value.as_u64().is_some_and(|n| n <= ceiling))
}
fn container(value: Option<&JsonValue>) -> bool {
    value.is_none_or(|value| value.is_null() || value.is_object())
}
