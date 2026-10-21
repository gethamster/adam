//! vercel/ai#21178: avoid silently sending a Responses-only option to Chat Completions.
#![allow(clippy::result_large_err)]
use adam_model::providers::OpenAiChatModel;
use adam_model::{LanguageModel, ModelRequest, ModelStreamPart};
use adam_protocol::ModelMessage;
use futures::StreamExt;
use serde_json::json;
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

#[tokio::test]
async fn chat_reports_and_omits_the_responses_only_reasoning_summary_option() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw("data: [DONE]\n\n", "text/event-stream"),
        )
        .mount(&server)
        .await;
    for summary in [json!("auto"), json!(null)] {
        let mut request = ModelRequest::new(vec![ModelMessage::user_text("hello")]);
        request.provider_options = json!({"openai":{"reasoningSummary":summary}})
            .as_object()
            .cloned();
        let parts = OpenAiChatModel::new("gpt-5.6", "fixture")
            .with_base_url(server.uri())
            .stream(request)
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await;
        let warnings = match &parts[0] {
            Ok(ModelStreamPart::StreamStart { warnings }) => warnings,
            _ => panic!("missing stream start"),
        };
        assert_eq!(
            warnings.iter().any(
                |warning| warning.contains("reasoningSummary") && warning.contains("Responses")
            ),
            !summary.is_null()
        );
    }
    for sent in server.received_requests().await.unwrap() {
        assert!(
            serde_json::from_slice::<serde_json::Value>(&sent.body)
                .unwrap()
                .get("reasoningSummary")
                .is_none()
        );
    }
}
