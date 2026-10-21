//! AI #21338: actual JSON Chat audio transcript fallback, retaining tool calls.
#![allow(clippy::result_large_err)]
use adam_model::providers::OpenAiChatModel;
use adam_model::{GeneratedPart, LanguageModel, ModelRequest};
use adam_protocol::{JsonObject, ModelMessage};
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};
fn request() -> ModelRequest {
    let mut request = ModelRequest::new(vec![ModelMessage::user_text("Speak")]);
    request.provider_options = Some(JsonObject::from_iter([(
        "openai".into(),
        json!({"stream":false,"stream_options":{"include_usage":true}}),
    )]));
    request
}
fn response(content: Value, audio: Value) -> Value {
    json!({"id":"chatcmpl-audio","model":"gpt-audio-1.5","created":1711115037,"choices":[{"message":{"role":"assistant","content":content,"audio":audio,"tool_calls":[{"id":"call-1","type":"function","function":{"name":"lookup","arguments":"{\"value\":\"Spark\"}"},"extra_content":{"google":{"thought_signature":"opaque"}}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":9,"completion_tokens":3}})
}
#[tokio::test]
async fn actual_audio_transcript_falls_back_for_null_or_empty_content_and_keeps_tools() {
    let server = MockServer::start().await;
    for (content, expected) in [
        (json!(null), "Spoken words"),
        (json!(""), "Spoken words"),
        (json!("Written words"), "Written words"),
    ] {
        server.reset().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(response(
                content,
                json!({"transcript":"Spoken words","id":"audio","data":"ignored-audio-payload"}),
            )))
            .mount(&server)
            .await;
        let model = OpenAiChatModel::new("gpt-audio-1.5", "fixture").with_base_url(server.uri());
        let result = model.generate(request()).await.unwrap();
        assert_eq!(result.text(), expected);
        assert_eq!(result.content.len(), 2);
        let GeneratedPart::ToolCall {
            tool_call_id,
            tool_name,
            input,
            provider_metadata,
            ..
        } = &result.content[1]
        else {
            panic!("tool call missing")
        };
        assert_eq!(tool_call_id, "call-1");
        assert_eq!(tool_name, "lookup");
        assert_eq!(input, &json!({"value":"Spark"}));
        assert_eq!(
            provider_metadata.as_ref().unwrap()["openaiChat"]["extraContent"],
            json!({"google":{"thought_signature":"opaque"}})
        );
        assert_eq!(result.usage.input_tokens, 9);
        assert_eq!(result.usage.output_tokens, 3);
        let calls = server.received_requests().await.unwrap();
        let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
        assert_eq!(body["stream"], false);
        assert!(body.get("stream_options").is_none());
    }
}
#[tokio::test]
async fn malformed_json_completion_choices_and_audio_transcripts_fail_explicitly() {
    let server = MockServer::start().await;
    for body in [
        json!({"choices":[]}),
        json!({"choices":[{"message":{"content":null,"audio":{"transcript":42}}}]}),
        json!({"choices":[{"message":{"content":[]}}]}),
    ] {
        server.reset().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(&server)
            .await;
        let model = OpenAiChatModel::new("gpt-audio-1.5", "fixture").with_base_url(server.uri());
        assert!(model.generate(request()).await.is_err());
    }
}

#[tokio::test]
async fn explicit_json_generation_uses_hardened_transport_and_preserves_preflight_cancellation() {
    let origin = MockServer::start().await;
    let foreign = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(307).insert_header("location", foreign.uri()))
        .mount(&origin)
        .await;
    let model = OpenAiChatModel::new("gpt-audio-1.5", "fixture")
        .with_base_url(origin.uri())
        .with_header("api-key", "fixture-custom");
    let error = model.generate_nonstream(request()).await.unwrap_err();
    assert_eq!(error.status_code(), Some(307));
    assert!(foreign.received_requests().await.unwrap().is_empty());
    let abort = adam_definitions::context::CancelToken::new();
    abort.cancel();
    let mut request = request();
    request.abort = Some(abort);
    assert!(matches!(
        model.generate_nonstream(request).await,
        Err(adam_model::ModelError::Aborted)
    ));
    assert_eq!(origin.received_requests().await.unwrap().len(), 1);
}
