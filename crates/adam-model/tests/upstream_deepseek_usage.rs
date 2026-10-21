//! DeepSeek #21811/#21812/#21815/#21817 cache reporting across native identities.
#![allow(clippy::result_large_err)]
use adam_model::{LanguageModel, ModelRequest, providers::DeepSeekModel};
use adam_protocol::ModelMessage;
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};
#[tokio::test]
async fn native_cache_counter_wins_and_compatible_counter_is_shared_fallback_for_stream_and_json() {
    let server = MockServer::start().await;
    for azure in [false, true] {
        for nonstream in [false, true] {
            for (native, fallback, expected) in [
                (Some(json!(60)), Some(80), 60),
                (None, Some(80), 80),
                (Some(json!(0)), Some(80), 0),
                (Some(json!(null)), Some(80), 80),
                (None, None, 0),
            ] {
                server.reset().await;
                let mut usage = json!({"prompt_tokens":100,"completion_tokens":10,"completion_tokens_details":{"reasoning_tokens":2}});
                if let Some(native) = native {
                    usage["prompt_cache_hit_tokens"] = native;
                }
                if let Some(fallback) = fallback {
                    usage["prompt_tokens_details"] = json!({"cached_tokens":fallback});
                }
                let template = if nonstream {
                    ResponseTemplate::new(200).set_body_json(json!({"choices":[{"message":{"role":"assistant","content":"Hello"},"finish_reason":"stop"}],"usage":usage}))
                } else {
                    ResponseTemplate::new(200).set_body_raw(format!("data: {}\n\ndata: [DONE]\n\n",json!({"choices":[{"delta":{"content":"Hello"},"finish_reason":"stop"}],"usage":usage})),"text/event-stream")
                };
                Mock::given(method("POST"))
                    .respond_with(template)
                    .mount(&server)
                    .await;
                let model = if azure {
                    DeepSeekModel::azure("custom-deployment", "fixture", server.uri())
                } else {
                    DeepSeekModel::new("deepseek-next", "fixture").with_base_url(server.uri())
                };
                let req = ModelRequest::new(vec![ModelMessage::user_text("Hello")]);
                let result = if nonstream {
                    model.generate_nonstream(req).await.unwrap()
                } else {
                    model.generate(req).await.unwrap()
                };
                assert_eq!(
                    result.usage.cache_read_tokens, expected,
                    "azure={azure} json={nonstream}"
                );
                assert_eq!(result.usage.input_tokens, 100 - expected);
                assert_eq!(result.usage.output_tokens, 10);
                assert_eq!(result.usage.reasoning_tokens, 2);
                let namespace = if azure { "azure" } else { "deepseek" };
                let metadata = result.provider_metadata.as_ref().unwrap();
                let expected_metadata = if native_is_missing(&usage) && fallback.is_none() {
                    Value::Null
                } else {
                    json!(expected)
                };
                assert_eq!(
                    metadata[namespace]["promptCacheHitTokens"],
                    expected_metadata
                );
                assert_eq!(
                    metadata.get("adam.verifiedTerminalUsage"),
                    Some(&json!(true))
                );
            }
        }
    }
}
fn native_is_missing(usage: &Value) -> bool {
    usage
        .get("prompt_cache_hit_tokens")
        .is_none_or(Value::is_null)
}

#[tokio::test]
async fn malformed_or_inconsistent_native_cache_receipts_never_certify_terminal_usage() {
    let server = MockServer::start().await;
    for extra in [
        json!({"prompt_cache_hit_tokens":101}),
        json!({"prompt_cache_hit_tokens":-1}),
        json!({"prompt_cache_hit_tokens":0.5}),
        json!({"prompt_cache_hit_tokens":"60"}),
        json!({"prompt_cache_hit_tokens":{}}),
        json!({"prompt_tokens_details":true}),
        json!({"prompt_cache_hit_tokens":60,"prompt_cache_miss_tokens":90}),
    ] {
        server.reset().await;
        let mut usage = json!({"prompt_tokens":100,"completion_tokens":10});
        usage
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(
                format!(
                    "data: {}\n\ndata: [DONE]\n\n",
                    json!({"choices":[{"delta":{},"finish_reason":"stop"}],"usage":usage})
                ),
                "text/event-stream",
            ))
            .mount(&server)
            .await;
        let model = DeepSeekModel::new("deepseek-next", "fixture").with_base_url(server.uri());
        let result = model
            .generate(ModelRequest::new(vec![ModelMessage::user_text("Hello")]))
            .await
            .unwrap();
        assert_ne!(
            result
                .provider_metadata
                .as_ref()
                .and_then(|m| m.get("adam.verifiedTerminalUsage")),
            Some(&json!(true)),
            "{extra}"
        );
    }
}

#[tokio::test]
async fn generic_chat_ignores_deepseek_only_counter_and_invalid_receipts_cannot_be_repaired_later()
{
    use adam_model::providers::OpenAiChatModel;
    let server = MockServer::start().await;
    let usage = json!({"prompt_tokens":100,"completion_tokens":10,"prompt_cache_hit_tokens":60,"prompt_tokens_details":{"cached_tokens":80}});
    let frame = json!({"choices":[{"delta":{},"finish_reason":"stop"}],"usage":usage});
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            format!("data: {frame}\n\ndata: [DONE]\n\n"),
            "text/event-stream",
        ))
        .mount(&server)
        .await;
    let request = || ModelRequest::new(vec![ModelMessage::user_text("Hello")]);
    let result = OpenAiChatModel::new("model", "fixture")
        .with_base_url(server.uri())
        .generate(request())
        .await
        .unwrap();
    assert_eq!(result.usage.cache_read_tokens, 80);
    assert!(
        result
            .provider_metadata
            .as_ref()
            .unwrap()
            .get("deepseek")
            .is_none()
    );
    server.reset().await;
    let invalid = json!({"choices":[],"usage":{"prompt_tokens":100,"completion_tokens":10,"prompt_cache_hit_tokens":101}});
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            format!("data: {invalid}\n\ndata: {frame}\n\ndata: [DONE]\n\n"),
            "text/event-stream",
        ))
        .mount(&server)
        .await;
    let result = DeepSeekModel::new("deepseek-next", "fixture")
        .with_base_url(server.uri())
        .generate(request())
        .await
        .unwrap();
    assert_eq!(result.usage.cache_read_tokens, 60);
    assert_ne!(
        result
            .provider_metadata
            .as_ref()
            .unwrap()
            .get("adam.verifiedTerminalUsage"),
        Some(&json!(true))
    );
}
