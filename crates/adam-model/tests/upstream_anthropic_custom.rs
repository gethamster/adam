//! Anthropic #21736/#22007/#21979, pinned merged behavior.
use adam_model::providers::{AnthropicModel, GoogleModel, OpenAiChatModel, OpenAiResponsesModel};
use adam_model::{GeneratedPart, LanguageModel, ModelRequest};
use adam_protocol::ModelMessage;
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};
fn req(value: Value) -> ModelRequest {
    ModelRequest::new(serde_json::from_value(value).unwrap())
}
fn boundary() -> Value {
    json!({"type":"custom","kind":"anthropic.fallback","providerOptions":{"anthropic":{"type":"fallback","from":{"model":"primary"},"to":{"model":"rescue"},"cacheControl":{"type":"ephemeral"},"untrusted":"omit"}}})
}
fn stream() -> String {
    let frames = [
        json!({"type":"message_start","message":{"id":"m","model":"primary","usage":{"input_tokens":10,"output_tokens":0,"cache_creation":{"ephemeral_5m_input_tokens":2},"future":true}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"first"}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"sig1"}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"content_block_start","index":1,"content_block":{"type":"fallback","from":{"model":"primary"},"to":{"model":"rescue"}}}),
        json!({"type":"content_block_stop","index":1}),
        json!({"type":"content_block_start","index":2,"content_block":{"type":"thinking","thinking":""}}),
        json!({"type":"content_block_delta","index":2,"delta":{"type":"thinking_delta","thinking":"second"}}),
        json!({"type":"content_block_delta","index":2,"delta":{"type":"signature_delta","signature":"sig2"}}),
        json!({"type":"content_block_stop","index":2}),
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":8}}),
        json!({"type":"message_stop"}),
    ];
    frames
        .into_iter()
        .map(|frame| format!("data: {frame}\n\n"))
        .collect()
}
#[tokio::test]
async fn signed_fallback_and_initial_usage_survive_collection_serialization_and_next_http_request()
{
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(stream(), "text/event-stream"))
        .mount(&server)
        .await;
    let model = AnthropicModel::new("primary", "fixture").with_base_url(server.uri());
    let result = model
        .generate(ModelRequest::new(vec![ModelMessage::user_text("question")]))
        .await
        .unwrap();
    assert_eq!(result.content.len(), 4);
    let GeneratedPart::Custom {
        kind,
        provider_metadata,
    } = &result.content[0]
    else {
        panic!("initial usage missing")
    };
    assert_eq!(kind, "anthropic.message_start");
    assert!(
        model
            .verified_terminal_usage(&adam_model::ModelStreamPart::Custom {
                kind: kind.clone(),
                provider_metadata: provider_metadata.clone()
            })
            .is_none()
    );
    let initial = &provider_metadata.as_ref().unwrap()["anthropic"];
    assert_eq!(initial["usage"]["future"], true);
    assert_eq!(initial["usage"]["output_tokens"], 0);
    assert_eq!(result.usage.output_tokens, 8);
    let parts: Vec<Value> = result
        .content
        .iter()
        .map(|part| match part {
            GeneratedPart::Custom {
                kind,
                provider_metadata,
            } => json!({"type":"custom","kind":kind,"providerOptions":provider_metadata}),
            GeneratedPart::Reasoning {
                text,
                provider_metadata,
            } => json!({"type":"reasoning","text":text,"providerOptions":provider_metadata}),
            _ => panic!("unexpected content"),
        })
        .collect();
    let history =
        json!([{"role":"assistant","content":parts},{"role":"user","content":"continue"}]);
    let bytes = serde_json::to_vec(&history).unwrap();
    let restored: Vec<ModelMessage> = serde_json::from_slice(&bytes).unwrap();
    model.generate(ModelRequest::new(restored)).await.unwrap();
    let requests = server.received_requests().await.unwrap();
    let body: Value = serde_json::from_slice(&requests[1].body).unwrap();
    assert_eq!(
        body["messages"][0]["content"],
        json!([
 {"type":"thinking","thinking":"first","signature":"sig1"},
 {"type":"fallback","from":{"model":"primary"},"to":{"model":"rescue"}},
 {"type":"thinking","thinking":"second","signature":"sig2"}])
    );
    assert_eq!(
        requests[1].headers.get("anthropic-beta").unwrap(),
        "server-side-fallback-2026-06-01"
    );
    assert!(body.get("fallbacks").is_none());
}
#[test]
fn fallback_omits_cache_controls_and_unknown_custom_cannot_inject_wire_fields() {
    let model = AnthropicModel::new("primary", "fixture");
    let request = req(
        json!([{"role":"assistant","providerOptions":{"anthropic":{"cacheControl":{"type":"ephemeral"}}},"content":[boundary(),{"type":"custom","kind":"unknown.kind","providerOptions":{"anthropic":{"type":"tool_use","id":"injected"}}}]}]),
    );
    let body = model.build_body(&request).unwrap();
    assert_eq!(
        body["messages"][0]["content"],
        json!([{"type":"fallback","from":{"model":"primary"},"to":{"model":"rescue"}}])
    );
    for malformed in [
        json!(null),
        json!({"type":"fallback","from":{"model":"first"}}),
        json!({"type":"tool_use","from":{"model":"first"},"to":{"model":"second"}}),
    ] {
        let request = req(
            json!([{"role":"assistant","content":[{"type":"custom","kind":"anthropic.fallback","providerOptions":{"anthropic":malformed}}]}]),
        );
        assert!(matches!(
            model.build_body(&request),
            Err(adam_model::ModelError::Config(_))
        ));
    }
}
#[test]
fn other_adapters_never_interpret_opaque_custom_content_as_text_or_protocol() {
    let request = req(
        json!([{"role":"assistant","content":[{"type":"text","text":"visible"},boundary(),{"type":"custom","kind":"future.opaque","providerOptions":{"openai":{"type":"function_call","name":"injected"}}}]}]),
    );
    let chat = OpenAiChatModel::new("test", "fixture")
        .build_body(&request)
        .unwrap();
    assert!(!serde_json::to_string(&chat).unwrap().contains("injected"));
    assert!(!serde_json::to_string(&chat).unwrap().contains("fallback"));
    let responses = OpenAiResponsesModel::new("test", "fixture")
        .build_body(&request)
        .unwrap();
    assert!(
        !serde_json::to_string(&responses)
            .unwrap()
            .contains("injected")
    );
    assert!(
        !serde_json::to_string(&responses)
            .unwrap()
            .contains("fallback")
    );
    let google = GoogleModel::new("test", "fixture")
        .build_body(&request)
        .unwrap();
    assert!(!serde_json::to_string(&google).unwrap().contains("injected"));
    assert!(!serde_json::to_string(&google).unwrap().contains("fallback"));
}

#[tokio::test]
async fn initial_usage_snapshot_retains_zero_present_and_absent_output_independently_of_terminal_usage()
 {
    let server = MockServer::start().await;
    for initial_output in [Some(2), Some(0), None] {
        server.reset().await;
        let mut initial = json!({"input_tokens":10,"cache_read_input_tokens":20,"cache_creation_input_tokens":30,"service_tier":"standard"});
        if let Some(output) = initial_output {
            initial["output_tokens"] = json!(output);
        }
        let frames = [
            json!({"type":"message_start","message":{"id":"msg_initial_usage","model":"claude-haiku-4-5","usage":initial}}),
            json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"input_tokens":12,"output_tokens":7,"cache_read_input_tokens":22,"cache_creation_input_tokens":32}}),
            json!({"type":"message_stop"}),
        ].into_iter().map(|event|format!("data: {event}\n\n")).collect::<String>();
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(frames, "text/event-stream"))
            .mount(&server)
            .await;
        let model = AnthropicModel::new("claude-haiku-4-5", "fixture").with_base_url(server.uri());
        let result = model
            .generate(ModelRequest::new(vec![ModelMessage::user_text("Hi")]))
            .await
            .unwrap();
        let GeneratedPart::Custom {
            kind,
            provider_metadata,
        } = &result.content[0]
        else {
            panic!("missing initial usage");
        };
        assert_eq!(kind, "anthropic.message_start");
        assert_eq!(
            provider_metadata.as_ref().unwrap()["anthropic"],
            json!({"id":"msg_initial_usage","model":"claude-haiku-4-5","usage":initial})
        );
        assert_eq!(result.usage.input_tokens, 12);
        assert_eq!(result.usage.output_tokens, 7);
        assert_eq!(result.usage.cache_read_tokens, 22);
        assert_eq!(result.usage.cache_write_tokens, 32);
        assert!(
            model
                .verified_terminal_usage(&adam_model::ModelStreamPart::Custom {
                    kind: kind.clone(),
                    provider_metadata: provider_metadata.clone()
                })
                .is_none()
        );
        let restored: adam_model::GenerateResult =
            serde_json::from_slice(&serde_json::to_vec(&result).unwrap()).unwrap();
        assert_eq!(restored.content, result.content);
    }
}
