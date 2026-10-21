//! vercel/ai#21264 signed compaction and #21254 empty-block replay regressions.
#![allow(clippy::result_large_err)]
use adam_model::providers::AnthropicModel;
use adam_model::{FinishReason, LanguageModel, ModelRequest};
use adam_protocol::ModelMessage;
use serde_json::json;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{header, method},
};

const EVENTS: &str = concat!(
    "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_compaction\",\"model\":\"claude-opus-5\",\"usage\":{\"input_tokens\":0,\"output_tokens\":0}}}\n\n",
    "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"compaction\",\"content\":\"Summary.\",\"signature\":\"opaque-signature\"}}\n\n",
    "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
    "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"compaction\"},\"usage\":{\"output_tokens\":0,\"iterations\":[{\"type\":\"compaction\",\"input_tokens\":120,\"output_tokens\":30}]}}\n\n",
    "data: {\"type\":\"message_stop\"}\n\n",
);

fn request() -> ModelRequest {
    ModelRequest::new(vec![ModelMessage::user_text("Summarize history")])
}

#[test]
fn compaction_conflicts_with_both_context_management_spellings() {
    for key in ["contextManagement", "context_management"] {
        let mut request = request();
        request.provider_options =
            json!({"anthropic":{"compaction":{"type":"summarize"},key:{"edits":[]}}})
                .as_object()
                .cloned();
        assert!(
            AnthropicModel::new("claude-opus-5", "fixture")
                .build_body(&request)
                .is_err()
        );
    }
}

#[test]
fn compaction_options_are_validated_before_the_model_call() {
    for config in [
        json!({"type":"unknown"}),
        json!({"type":"summarize","instructions":42}),
        json!(true),
    ] {
        let mut request = request();
        request.provider_options = json!({"anthropic":{"compaction":config}})
            .as_object()
            .cloned();
        assert!(
            AnthropicModel::new("claude-opus-5", "fixture")
                .build_body(&request)
                .is_err()
        );
    }
}

#[test]
fn signed_compaction_replays_its_opaque_content_and_signature() {
    let message:ModelMessage=serde_json::from_value(json!({"role":"assistant","content":[{"type":"text","text":"Summary.","providerOptions":{"anthropic":{"type":"compaction","signature":"opaque-signature"}}}]})).unwrap();
    let request = ModelRequest::new(vec![message, ModelMessage::user_text("Continue")]);
    let body = AnthropicModel::new("claude-opus-5", "fixture")
        .build_body(&request)
        .unwrap();
    assert_eq!(
        body["messages"][0]["content"][0],
        json!({"type":"compaction","content":"Summary.","signature":"opaque-signature"})
    );
    assert_eq!(
        serde_json::to_value(&request.messages[0]).unwrap()["content"][0]["text"],
        "Summary."
    );
}

#[tokio::test]
async fn complete_signed_blocks_survive_generation_and_beta_headers_are_merged() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(EVENTS, "text/event-stream"))
        .expect(1)
        .mount(&server)
        .await;
    let mut request = request();
    request.provider_options =
        json!({"anthropic":{"compaction":{"type":"summarize","instructions":"Keep decisions"}}})
            .as_object()
            .cloned();
    let model = AnthropicModel::new("claude-opus-5", "fixture")
        .with_base_url(server.uri())
        .with_header("Anthropic-Beta", "existing-beta");
    let response = model.generate(request).await.unwrap();
    let sent = server.received_requests().await.unwrap();
    assert_eq!(
        sent[0].headers["anthropic-beta"],
        "existing-beta,compact-2026-09-04"
    );
    assert_eq!(response.text(), "Summary.");
    assert_eq!(response.finish_reason, Some(FinishReason::Other));
    assert_eq!(response.usage.input_tokens, 120);
    assert_eq!(response.usage.output_tokens, 30);
    assert_eq!(
        response.provider_metadata.as_ref().unwrap()["anthropic"]["iterations"][0],
        json!({"type":"compaction","inputTokens":120,"outputTokens":30})
    );
    assert_eq!(
        serde_json::to_value(&response.content)
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .find(|part| part["type"] == "text")
            .unwrap()["provider_metadata"],
        json!({"anthropic":{"type":"compaction","signature":"opaque-signature"}})
    );
}

#[tokio::test]
async fn signed_replay_alone_adds_the_required_beta() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(header("anthropic-beta", "compact-2026-09-04"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(EVENTS, "text/event-stream"))
        .expect(1)
        .mount(&server)
        .await;
    let message:ModelMessage=serde_json::from_value(json!({"role":"assistant","content":[{"type":"text","text":"Summary.","providerOptions":{"anthropic":{"type":"compaction","signature":"opaque-signature"}}}]})).unwrap();
    let model = AnthropicModel::new("claude-opus-5", "fixture").with_base_url(server.uri());
    model
        .generate(ModelRequest::new(vec![
            message,
            ModelMessage::user_text("Continue"),
        ]))
        .await
        .unwrap();
}

#[test]
fn empty_compaction_blocks_are_omitted_from_replay() {
    let message:ModelMessage=serde_json::from_value(json!({"role":"assistant","content":[{"type":"text","text":"","providerOptions":{"anthropic":{"type":"compaction","signature":"opaque-signature"}}}]})).unwrap();
    let body = AnthropicModel::new("claude-opus-5", "fixture")
        .build_body(&ModelRequest::new(vec![
            message,
            ModelMessage::user_text("Continue"),
        ]))
        .unwrap();
    assert_eq!(body["messages"].as_array().unwrap().len(), 1);
    assert_eq!(body["messages"][0]["role"], "user");
}

#[test]
fn ordinary_generated_text_remains_compatible_with_existing_serialized_results() {
    let legacy = json!({"type":"text","text":"ordinary text"});
    let part: adam_model::GeneratedPart = serde_json::from_value(legacy.clone()).unwrap();
    assert_eq!(serde_json::to_value(part).unwrap(), legacy);
}

#[tokio::test]
async fn empty_and_null_compaction_results_are_omitted_from_generated_content() {
    for content in [json!(null), json!("")] {
        let events = [
            json!({"type":"content_block_start","index":0,"content_block":{"type":"compaction","content":content}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_stop"}),
        ].into_iter().map(|value|Ok(adam_model::sse::SseEvent{data:value.to_string(),..Default::default()}));
        let stream =
            adam_model::providers::anthropic::parse_stream(futures::stream::iter(events), None);
        let result = adam_model::model::collect_stream(stream).await.unwrap();
        assert!(result.content.is_empty());
    }
}

#[tokio::test]
async fn empty_text_from_other_providers_keeps_its_metadata() {
    let metadata = json!({"openai":{"itemId":"message"}}).as_object().cloned();
    let stream: adam_model::ModelStream = Box::pin(futures::stream::iter([
        Ok(adam_model::ModelStreamPart::TextStart {
            id: "text".into(),
            provider_metadata: metadata.clone(),
        }),
        Ok(adam_model::ModelStreamPart::TextEnd {
            id: "text".into(),
            provider_metadata: None,
        }),
    ]));
    let result = adam_model::model::collect_stream(stream).await.unwrap();
    assert_eq!(result.content.len(), 1);
    assert_eq!(
        serde_json::to_value(&result.content).unwrap()[0]["provider_metadata"],
        json!(metadata)
    );
}
