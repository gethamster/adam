//! Prompt caching strategy per model (`harness/prompt-cache.ts`).

use adam_definitions::agent::PromptCacheTtl;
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
    anthropic_cache_marker_with_ttl(None)
}

/// [`anthropic_cache_marker`] with an authored cache lifetime. `1h` adds `ttl: "1h"` to the
/// Anthropic `cacheControl`; `5m` or unset keep the provider default and emit no `ttl`, so the
/// request bytes match the plain marker. Every breakpoint in a request carries the same marker,
/// which satisfies Anthropic's rule that longer-lived entries precede shorter-lived ones.
pub fn anthropic_cache_marker_with_ttl(ttl: Option<PromptCacheTtl>) -> JsonObject {
    let cache_control = match ttl {
        Some(PromptCacheTtl::OneHour) => json!({ "type": "ephemeral", "ttl": "1h" }),
        Some(PromptCacheTtl::FiveMinutes) | None => json!({ "type": "ephemeral" }),
    };
    let marker = json!({
        "anthropic": { "cacheControl": cache_control },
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

#[cfg(test)]
mod eve_port_tests {
    //! Port of `harness/prompt-cache.test.ts`. adam's helpers mutate owned values in place, so
    //! eve's "does not mutate the input" / "returns a fresh array" / "deeply frozen" cases are
    //! guaranteed by ownership (`merge_gateway_auto_caching` takes `&JsonObject`; the marker is
    //! rebuilt on every call) and are asserted here as "the source value is unchanged".

    use super::*;
    use crate::model::{LanguageModel, ModelStream};
    use crate::providers::gateway::GatewayModel;
    use crate::types::ModelRequest;
    use adam_definitions::BoxFuture;

    struct ObjectModel {
        provider: &'static str,
        model_id: &'static str,
    }

    impl LanguageModel for ObjectModel {
        fn provider(&self) -> &str {
            self.provider
        }
        fn model_id(&self) -> &str {
            self.model_id
        }
        fn stream(&self, _request: ModelRequest) -> BoxFuture<'_, crate::ModelResult<ModelStream>> {
            unimplemented!("prompt-cache detection never calls the model")
        }
    }

    fn path(provider: &'static str) -> PromptCachePath {
        path_for(provider, "test-model")
    }

    fn path_for(provider: &'static str, model_id: &'static str) -> PromptCachePath {
        detect_prompt_cache_path(&ObjectModel { provider, model_id })
    }

    fn object(value: JsonValue) -> JsonObject {
        match value {
            JsonValue::Object(object) => object,
            other => panic!("expected an object, got {other}"),
        }
    }

    fn marker() -> JsonObject {
        anthropic_cache_marker()
    }

    #[test]
    fn keeps_automatic_caching_for_gateway_provider_objects_used_by_local_auth() {
        let model = GatewayModel::vercel("anthropic/claude-opus-5", "test-key");
        assert_eq!(
            detect_prompt_cache_path(&model),
            PromptCachePath::GatewayAuto
        );
    }

    #[test]
    fn recognizes_namespaced_gateway_providers() {
        assert_eq!(path("gateway.language-model"), PromptCachePath::GatewayAuto);
    }

    /// eve accepts a bare string id; adam resolves every bare id to a gateway model first.
    #[test]
    fn returns_gateway_auto_for_any_string_model_id() {
        for id in [
            "anthropic/claude-sonnet-4-5",
            "bedrock/anthropic.claude-3-5-sonnet-20241022-v2:0",
            "vertex/claude-sonnet-4-5",
            "openai/gpt-5",
        ] {
            let model = GatewayModel::vercel(id, "test-key");
            assert_eq!(
                detect_prompt_cache_path(&model),
                PromptCachePath::GatewayAuto,
                "{id}"
            );
        }
    }

    #[test]
    fn returns_anthropic_direct_for_a_direct_anthropic_provider_instance() {
        assert_eq!(path("anthropic.messages"), PromptCachePath::AnthropicDirect);
    }

    #[test]
    fn returns_anthropic_direct_for_the_bedrock_anthropic_subpath() {
        assert_eq!(path("bedrock.anthropic"), PromptCachePath::AnthropicDirect);
    }

    #[test]
    fn returns_anthropic_direct_for_the_vertex_anthropic_subpath() {
        assert_eq!(path("vertex.anthropic"), PromptCachePath::AnthropicDirect);
    }

    #[test]
    fn returns_anthropic_direct_regardless_of_case() {
        assert_eq!(path("Anthropic.Messages"), PromptCachePath::AnthropicDirect);
    }

    #[test]
    fn returns_none_for_a_direct_openai_provider_instance() {
        assert_eq!(path("openai.chat"), PromptCachePath::None);
    }

    #[test]
    fn returns_none_for_a_direct_google_gemini_provider_instance() {
        assert_eq!(path("google.generative-ai"), PromptCachePath::None);
    }

    #[test]
    fn returns_none_for_generic_bedrock_converse_no_anthropic_subpath() {
        assert_eq!(path("bedrock"), PromptCachePath::None);
    }

    #[test]
    fn returns_anthropic_direct_for_a_bedrock_converse_model_whose_id_is_anthropic() {
        assert_eq!(
            path_for(
                "amazon-bedrock",
                "anthropic.claude-3-5-sonnet-20241022-v2:0"
            ),
            PromptCachePath::AnthropicDirect
        );
    }

    #[test]
    fn matches_the_bedrock_anthropic_model_id_regardless_of_case() {
        assert_eq!(
            path_for("amazon-bedrock", "ANTHROPIC.CLAUDE-3-5-SONNET"),
            PromptCachePath::AnthropicDirect
        );
    }

    #[test]
    fn returns_none_for_a_non_anthropic_bedrock_converse_model_id() {
        assert_eq!(
            path_for("amazon-bedrock", "amazon.nova-pro-v1:0"),
            PromptCachePath::None
        );
    }

    #[test]
    fn returns_the_anthropic_cache_marker_shape() {
        assert_eq!(
            JsonValue::Object(marker()),
            json!({
                "anthropic": { "cacheControl": { "type": "ephemeral" } },
                "bedrock": { "cachePoint": { "type": "default" } },
            })
        );
    }

    /// eve freezes the shared marker; adam hands out a fresh owned copy, so mutating one cannot
    /// leak into the next.
    #[test]
    fn a_one_hour_ttl_marks_anthropic_cache_control() {
        assert_eq!(
            JsonValue::Object(anthropic_cache_marker_with_ttl(Some(
                PromptCacheTtl::OneHour
            ))),
            json!({
                "anthropic": { "cacheControl": { "type": "ephemeral", "ttl": "1h" } },
                "bedrock": { "cachePoint": { "type": "default" } },
            })
        );
    }

    #[test]
    fn a_five_minute_ttl_keeps_the_default_marker_bytes() {
        assert_eq!(
            anthropic_cache_marker_with_ttl(Some(PromptCacheTtl::FiveMinutes)),
            marker()
        );
        assert_eq!(anthropic_cache_marker_with_ttl(None), marker());
    }

    #[test]
    fn returns_a_deeply_frozen_object() {
        let mut first = marker();
        first.insert("anthropic".into(), json!("mutated"));
        assert_eq!(
            marker()["anthropic"]["cacheControl"]["type"],
            json!("ephemeral")
        );
    }

    #[test]
    fn creates_a_fresh_gateway_block_when_base_is_undefined() {
        assert_eq!(
            JsonValue::Object(merge_gateway_auto_caching(None)),
            json!({ "gateway": { "caching": "auto" } })
        );
    }

    #[test]
    fn creates_a_fresh_gateway_block_when_base_has_no_gateway_key() {
        let base = object(json!({ "someOtherProvider": { "foo": "bar" } }));
        assert_eq!(
            JsonValue::Object(merge_gateway_auto_caching(Some(&base))),
            json!({ "someOtherProvider": { "foo": "bar" }, "gateway": { "caching": "auto" } })
        );
    }

    #[test]
    fn preserves_existing_gateway_order_and_adds_caching() {
        let base = object(json!({ "gateway": { "order": ["anthropic", "bedrock"] } }));
        assert_eq!(
            JsonValue::Object(merge_gateway_auto_caching(Some(&base))),
            json!({ "gateway": { "order": ["anthropic", "bedrock"], "caching": "auto" } })
        );
    }

    #[test]
    fn respects_an_explicit_author_override_of_gateway_caching() {
        let base = object(json!({ "gateway": { "caching": false } }));
        assert_eq!(
            JsonValue::Object(merge_gateway_auto_caching(Some(&base))),
            json!({ "gateway": { "caching": false } })
        );
    }

    #[test]
    fn does_not_mutate_the_input_object() {
        let base = object(json!({ "gateway": { "order": ["anthropic", "bedrock"] } }));
        let snapshot = base.clone();
        merge_gateway_auto_caching(Some(&base));
        assert_eq!(base, snapshot);
    }

    fn tool(name: &str, description: &str) -> ToolSpec {
        ToolSpec::function(name, Some(description.into()), JsonObject::new())
    }

    #[test]
    fn is_a_no_op_for_an_empty_tool_set() {
        let mut tools: Vec<ToolSpec> = Vec::new();
        apply_last_tool_cache_breakpoint(&mut tools, &marker());
        assert!(tools.is_empty());
    }

    #[test]
    fn attaches_the_marker_only_to_the_last_tool() {
        let mut tools = vec![
            tool("alpha", "first"),
            tool("beta", "second"),
            tool("gamma", "third"),
        ];
        apply_last_tool_cache_breakpoint(&mut tools, &marker());

        assert_eq!(tools[0], tool("alpha", "first"));
        assert_eq!(tools[1], tool("beta", "second"));
        assert_eq!(tools[2].provider_options(), Some(&marker()));
    }

    #[test]
    fn merges_existing_provider_options_on_the_last_tool() {
        let mut only = tool("only", "one");
        *only.provider_options_mut() = Some(object(
            json!({ "anthropic": { "other": 1 }, "openai": { "something": 2 } }),
        ));
        let mut tools = vec![only];
        apply_last_tool_cache_breakpoint(&mut tools, &marker());

        let mut expected = marker();
        expected.insert("openai".into(), json!({ "something": 2 }));
        assert_eq!(tools[0].provider_options(), Some(&expected));
    }

    #[test]
    fn does_not_mutate_the_input_tool_set_or_its_tools() {
        let tools = vec![tool("one", "first"), tool("two", "second")];
        let snapshot = tools.clone();
        let mut marked = tools.clone();
        apply_last_tool_cache_breakpoint(&mut marked, &marker());
        assert_eq!(tools, snapshot);
        assert_ne!(marked, snapshot);
    }

    fn options(message: &ModelMessage) -> Option<JsonObject> {
        serde_json::to_value(message).unwrap()["providerOptions"]
            .as_object()
            .cloned()
    }

    #[test]
    fn returns_a_fresh_empty_array_for_empty_input() {
        let mut messages: Vec<ModelMessage> = Vec::new();
        apply_conversation_cache_control(&mut messages, &marker());
        assert!(messages.is_empty());
    }

    #[test]
    fn marks_a_sole_user_message() {
        let mut messages = vec![ModelMessage::user_text("hi")];
        apply_conversation_cache_control(&mut messages, &marker());
        assert_eq!(options(&messages[0]), Some(marker()));
    }

    #[test]
    fn marks_the_last_message_and_the_most_recent_assistant_before_it() {
        let mut messages = vec![
            ModelMessage::user_text("hi"),
            ModelMessage::assistant_text("yo"),
            ModelMessage::user_text("hi2"),
            ModelMessage::assistant_text("yo2"),
        ];
        apply_conversation_cache_control(&mut messages, &marker());

        assert_eq!(messages[0], ModelMessage::user_text("hi"));
        assert_eq!(options(&messages[1]), Some(marker()));
        assert_eq!(messages[2], ModelMessage::user_text("hi2"));
        assert_eq!(options(&messages[3]), Some(marker()));
    }

    #[test]
    fn marks_a_trailing_tool_result_message_so_fresh_tool_results_enter_the_cache() {
        let mut messages: Vec<ModelMessage> = serde_json::from_value(json!([
            { "role": "user", "content": "do the thing" },
            {
                "role": "assistant",
                "content": [{ "type": "tool-call", "toolCallId": "1", "toolName": "t", "input": {} }],
            },
            {
                "role": "tool",
                "content": [{
                    "type": "tool-result",
                    "toolCallId": "1",
                    "toolName": "t",
                    "output": { "type": "text", "value": "done" },
                }],
            },
        ]))
        .unwrap();
        let user = messages[0].clone();
        apply_conversation_cache_control(&mut messages, &marker());

        assert_eq!(options(&messages[2]), Some(marker()));
        assert_eq!(options(&messages[1]), Some(marker()));
        assert_eq!(messages[0], user);
    }

    #[test]
    fn preserves_existing_provider_options_on_marked_messages() {
        let mut messages: Vec<ModelMessage> = serde_json::from_value(json!([{
            "role": "user",
            "content": "hi",
            "providerOptions": { "openai": { "someKey": "someValue" } },
        }]))
        .unwrap();
        apply_conversation_cache_control(&mut messages, &marker());

        let mut expected = object(json!({ "openai": { "someKey": "someValue" } }));
        expected.extend(marker());
        assert_eq!(options(&messages[0]), Some(expected));
    }

    #[test]
    fn does_not_mutate_the_input_array_or_the_input_message_objects() {
        let messages = vec![
            ModelMessage::user_text("hi"),
            ModelMessage::assistant_text("yo"),
        ];
        let snapshot = messages.clone();
        let mut out = messages.clone();
        apply_conversation_cache_control(&mut out, &marker());

        assert_eq!(messages, snapshot);
        // The last message is marked; the earlier user message is untouched.
        assert_eq!(out[0], messages[0]);
        assert_ne!(out[1], messages[1]);
    }
}
