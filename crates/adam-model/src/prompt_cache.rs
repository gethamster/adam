//! Prompt caching strategy per model (`harness/prompt-cache.ts`).

use adam_protocol::{JsonObject, JsonValue, ModelMessage};
use serde_json::json;

use crate::model::{LanguageModel, is_gateway_provider};
use crate::types::{SystemMessage, ToolSpec};

/// The caching strategy to apply for one harness step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PromptCachePath {
    GatewayAuto,
    AnthropicDirect,
    None,
}

/// The shared cache marker injected on the Anthropic-direct path. Carries both provider
/// namespaces because Anthropic models are reachable through providers that read different
/// provider-option keys.
pub fn anthropic_cache_marker() -> JsonObject {
    let marker = json!({
        "anthropic": { "cacheControl": { "type": "ephemeral" } },
        "bedrock": { "cachePoint": { "type": "default" } }
    });
    match marker {
        JsonValue::Object(object) => object,
        _ => unreachable!(),
    }
}

/// Detects which prompt caching path applies to a resolved model.
pub fn detect_prompt_cache_path(model: &dyn LanguageModel) -> PromptCachePath {
    let provider = model.provider().to_ascii_lowercase();
    if is_gateway_provider(&provider) {
        return PromptCachePath::GatewayAuto;
    }
    if provider.contains("anthropic") {
        return PromptCachePath::AnthropicDirect;
    }
    let model_id = model.model_id().to_ascii_lowercase();
    if provider.contains("bedrock") && model_id.contains("anthropic") {
        return PromptCachePath::AnthropicDirect;
    }
    PromptCachePath::None
}

/// Merges `gateway.caching = "auto"` into provider options, preserving author overrides.
pub fn merge_gateway_auto_caching(base: Option<&JsonObject>) -> JsonObject {
    let mut result = base.cloned().unwrap_or_default();
    let mut gateway = result
        .get("gateway")
        .and_then(JsonValue::as_object)
        .cloned()
        .unwrap_or_default();
    if !gateway.contains_key("caching") {
        gateway.insert("caching".into(), json!("auto"));
    }
    result.insert("gateway".into(), JsonValue::Object(gateway));
    result
}

fn merge_marker(options: &mut Option<JsonObject>, marker: &JsonObject) {
    let mut merged = options.take().unwrap_or_default();
    for (key, value) in marker {
        merged.insert(key.clone(), value.clone());
    }
    *options = Some(merged);
}

/// Marks the last tool with the cache marker, caching the whole tools block.
pub fn apply_last_tool_cache_breakpoint(tools: &mut [ToolSpec], marker: &JsonObject) {
    if let Some(last) = tools.last_mut() {
        merge_marker(last.provider_options_mut(), marker);
    }
}

/// Marks the last system message with the cache marker.
pub fn apply_system_cache_breakpoint(instructions: &mut [SystemMessage], marker: &JsonObject) {
    if let Some(last) = instructions.last_mut() {
        merge_marker(&mut last.provider_options, marker);
    }
}

/// Marks the last message and the most recent assistant message before it.
pub fn apply_conversation_cache_control(messages: &mut [ModelMessage], marker: &JsonObject) {
    let len = messages.len();
    if len == 0 {
        return;
    }
    merge_marker(message_options(&mut messages[len - 1]), marker);
    for index in (0..len - 1).rev() {
        if matches!(messages[index], ModelMessage::Assistant { .. }) {
            merge_marker(message_options(&mut messages[index]), marker);
            break;
        }
    }
}

fn message_options(message: &mut ModelMessage) -> &mut Option<JsonObject> {
    match message {
        ModelMessage::System {
            provider_options, ..
        }
        | ModelMessage::User {
            provider_options, ..
        }
        | ModelMessage::Assistant {
            provider_options, ..
        }
        | ModelMessage::Tool {
            provider_options, ..
        } => provider_options,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merges_gateway_caching() {
        let base = json!({"gateway": {"order": ["anthropic"]}});
        let merged = merge_gateway_auto_caching(base.as_object());
        assert_eq!(merged["gateway"]["order"], json!(["anthropic"]));
        assert_eq!(merged["gateway"]["caching"], json!("auto"));
        let explicit = json!({"gateway": {"caching": false}});
        let merged = merge_gateway_auto_caching(explicit.as_object());
        assert_eq!(merged["gateway"]["caching"], json!(false));
    }

    #[test]
    fn marks_conversation() {
        let mut messages = vec![
            ModelMessage::user_text("a"),
            ModelMessage::assistant_text("b"),
            ModelMessage::user_text("c"),
            ModelMessage::assistant_text("d"),
            ModelMessage::user_text("e"),
        ];
        apply_conversation_cache_control(&mut messages, &anthropic_cache_marker());
        let marked: Vec<bool> = messages
            .iter_mut()
            .map(|m| message_options(m).is_some())
            .collect();
        assert_eq!(marked, vec![false, false, false, true, true]);
    }
}
