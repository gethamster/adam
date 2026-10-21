//! Native transport regression: custom x-api-key must never follow redirects.
#![allow(clippy::result_large_err)]
use adam_model::providers::AnthropicModel;
use adam_model::{LanguageModel, ModelRequest};
use adam_protocol::ModelMessage;
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

#[tokio::test]
async fn redirects_cannot_forward_anthropic_credentials_or_conversation() {
    let origin = MockServer::start().await;
    let foreign = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw("data: {\"type\":\"message_stop\"}\n\n", "text/event-stream"),
        )
        .mount(&foreign)
        .await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(307)
                .insert_header("location", format!("{}/steal", foreign.uri())),
        )
        .mount(&origin)
        .await;
    let result = AnthropicModel::new("claude-opus-5-5", "fixture-secret")
        .with_base_url(origin.uri())
        .stream(ModelRequest::new(vec![ModelMessage::user_text(
            "private conversation",
        )]))
        .await;
    let received = foreign.received_requests().await.unwrap();
    let key_leaked = received.iter().any(|r| r.headers.contains_key("x-api-key"));
    let prompt_leaked = received
        .iter()
        .any(|r| String::from_utf8_lossy(&r.body).contains("private conversation"));
    assert!(
        received.is_empty(),
        "redirect forwarded API key={key_leaked}, private prompt={prompt_leaked}"
    );
    assert_eq!(
        result.err().and_then(|error| error.status_code()),
        Some(307)
    );
}

#[tokio::test]
async fn bearer_and_azure_style_api_key_model_routes_also_refuse_cross_origin_redirects() {
    use adam_model::providers::{OpenAiChatModel, OpenAiResponsesModel};
    for responses in [false, true] {
        let origin = MockServer::start().await;
        let foreign = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200).set_body_raw("data: [DONE]\n\n", "text/event-stream"),
            )
            .mount(&foreign)
            .await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(307)
                    .insert_header("location", format!("{}/steal", foreign.uri())),
            )
            .mount(&origin)
            .await;
        let model: Box<dyn LanguageModel> = if responses {
            Box::new(
                OpenAiResponsesModel::new("gpt-5.6", "fixture-bearer")
                    .with_base_url(origin.uri())
                    .with_header("api-key", "fixture-azure"),
            )
        } else {
            Box::new(
                OpenAiChatModel::new("compatible", "fixture-bearer")
                    .with_base_url(origin.uri())
                    .with_header("api-key", "fixture-azure"),
            )
        };
        let result = model
            .stream(ModelRequest::new(vec![ModelMessage::user_text(
                "private conversation",
            )]))
            .await;
        assert!(foreign.received_requests().await.unwrap().is_empty());
        assert_eq!(
            result.err().and_then(|error| error.status_code()),
            Some(307)
        );
        let first = origin.received_requests().await.unwrap();
        assert_eq!(first[0].headers["authorization"], "Bearer fixture-bearer");
        assert_eq!(first[0].headers["api-key"], "fixture-azure");
    }
}
