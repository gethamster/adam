//! Provider-reference tool-result regression from vercel/ai#23335.
#![allow(clippy::result_large_err)]
use adam_model::providers::AnthropicModel;
use adam_model::{LanguageModel, ModelRequest};
use serde_json::json;
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};
fn request(reference: serde_json::Value, mime: &str) -> ModelRequest {
    ModelRequest::new(serde_json::from_value(json!([{"role":"tool","content":[{"type":"tool-result","toolCallId":"file-call","toolName":"get-file","output":{"type":"content","value":[{"type":"file","data":{"type":"reference","reference":reference},"mediaType":mime}]}}]}])).unwrap())
}
#[tokio::test]
async fn referenced_documents_and_images_are_sent_with_files_beta() {
    let server = MockServer::start().await;
    Mock::given(method("POST")).respond_with(ResponseTemplate::new(200).set_body_raw("data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":1}}}\n\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":0}}\n\ndata: {\"type\":\"message_stop\"}\n\n","text/event-stream")).mount(&server).await;
    for (mime, kind, reference) in [
        ("text/plain", "document", json!({"anthropic":"file-text"})),
        ("image/png", "image", json!("file-image")),
    ] {
        let req = request(reference, mime);
        let model = AnthropicModel::new("claude-opus-5-5", "fixture")
            .with_base_url(server.uri())
            .with_header("anthropic-beta", "existing-beta");
        let body = model.build_body(&req).unwrap();
        assert_eq!(
            body["messages"][0]["content"][0]["content"][0]["type"],
            kind
        );
        assert_eq!(
            body["messages"][0]["content"][0]["content"][0]["source"],
            json!({"type":"file","file_id":if kind=="image"{"file-image"}else{"file-text"}})
        );
        let result = model.generate(req).await.unwrap();
        assert!(result.warnings.is_empty());
    }
    for req in server.received_requests().await.unwrap() {
        assert_eq!(
            req.headers["anthropic-beta"],
            "existing-beta,files-api-2025-04-14"
        );
    }
}
#[test]
fn missing_provider_reference_is_rejected_without_echoing_private_values() {
    for reference in [
        json!({"openai":"private-file"}),
        json!({"anthropic":42}),
        json!({"anthropic":""}),
    ] {
        let err = AnthropicModel::new("claude-opus-5-5", "fixture")
            .build_body(&request(reference, "application/pdf"))
            .unwrap_err();
        assert!(!err.to_string().contains("private-file"));
    }
}

#[test]
fn tagged_files_fail_closed_on_string_only_and_legacy_adapters() {
    let request = request(json!("file-123"), "application/pdf");
    assert!(
        adam_model::providers::OpenAiChatModel::new("test", "fixture")
            .build_body(&request)
            .is_err()
    );
    assert!(
        adam_model::providers::OpenAiResponsesModel::new("test", "fixture")
            .build_body(&request)
            .is_err()
    );
    assert!(
        adam_model::providers::GoogleModel::new("gemini-2.5-pro", "fixture")
            .build_body(&request)
            .is_err()
    );
}

#[test]
fn google_resolves_its_own_modern_reference_and_old_inline_wire_is_unchanged() {
    let req = request(json!({"google":"files/123"}), "application/pdf");
    let body = adam_model::providers::GoogleModel::new("gemini-4-argon", "fixture")
        .build_body(&req)
        .unwrap();
    assert_eq!(
        body["contents"][0]["parts"][0]["functionResponse"]["parts"][0],
        json!({"fileData":{"mimeType":"application/pdf","fileUri":"files/123"}})
    );
    let old = json!({"type":"content","value":[{"type":"file-data","data":"aGVsbG8=","mediaType":"text/plain","filename":"old.txt"}]});
    let output: adam_protocol::ToolResultOutput = serde_json::from_value(old.clone()).unwrap();
    assert_eq!(serde_json::to_value(output).unwrap(), old);
}
