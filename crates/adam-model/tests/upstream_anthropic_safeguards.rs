//! vercel/ai#21247 server-side safety classifier request and response regressions.
#![allow(clippy::result_large_err)]
use adam_model::providers::AnthropicModel;
use adam_model::{LanguageModel, ModelRequest};
use adam_protocol::ModelMessage;
use serde_json::json;
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

#[test]
fn safeguards_map_classifier_context_and_reject_malformed_configuration() {
    let model = AnthropicModel::new("claude-sonnet-4-5", "fixture");
    let mut request = ModelRequest::new(vec![ModelMessage::user_text("hello")]);
    request.provider_options=json!({"anthropic":{"safeguards":[{"type":"dangerous_tool_use","classifierContext":{"v":1,"permission_mode":"auto"}}]}}).as_object().cloned();
    let body = model.build_body(&request).unwrap();
    assert_eq!(
        body["safeguards"],
        json!([{"type":"dangerous_tool_use","classifier_context":{"v":1,"permission_mode":"auto"}}])
    );
    for safeguards in [
        json!(true),
        json!([{"type":"unknown"}]),
        json!([{"type":"dangerous_tool_use","classifierContext":"invalid"}]),
    ] {
        request.provider_options = json!({"anthropic":{"safeguards":safeguards}})
            .as_object()
            .cloned();
        assert!(model.build_body(&request).is_err());
    }
}

#[tokio::test]
async fn classifier_beta_and_last_non_null_verdict_reach_the_native_result() {
    let server = MockServer::start().await;
    let verdict = json!([{"type":"dangerous_tool_use","status":{"type":"available","tool_uses":{"call_1":{"type":"evaluated","outcome":"flagged","explanation":"extra wire field"}}}}]);
    let events=[
        json!({"type":"message_start","message":{"id":"msg","model":"claude-sonnet-4-5","usage":{"input_tokens":5,"output_tokens":0}}}),
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn","safeguard_results":verdict},"usage":{"output_tokens":2}}),
        json!({"type":"message_delta","delta":{"safeguard_results":null},"usage":{"output_tokens":2}}),
        json!({"type":"message_stop"})
    ].iter().map(|event|format!("data: {event}\n\n")).collect::<String>();
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(events, "text/event-stream"))
        .mount(&server)
        .await;
    let mut request = ModelRequest::new(vec![ModelMessage::user_text("hello")]);
    request.provider_options = json!({"anthropic":{"safeguards":[{"type":"dangerous_tool_use"}],"anthropicBeta":["explicit-beta","initial-beta"]}})
        .as_object()
        .cloned();
    request
        .headers
        .insert("Anthropic-Beta".into(), "request-beta".into());
    let result = AnthropicModel::new("claude-sonnet-4-5", "fixture")
        .with_base_url(server.uri())
        .with_header("anthropic-beta", "initial-beta")
        .generate(request)
        .await
        .unwrap();
    assert_eq!(
        result.provider_metadata.unwrap()["anthropic"]["safeguardResults"],
        verdict
    );
    let sent = server.received_requests().await.unwrap();
    assert_eq!(
        sent[0].headers["anthropic-beta"],
        "initial-beta,request-beta,explicit-beta,dangerous-tool-use-2026-09-03"
    );
    assert!(
        serde_json::from_slice::<serde_json::Value>(&sent[0].body)
            .unwrap()
            .get("anthropicBeta")
            .is_none()
    );
}

#[tokio::test]
async fn empty_safeguards_do_not_add_a_classifier_beta_or_verdict() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw("data: {\"type\":\"message_stop\"}\n\n", "text/event-stream"),
        )
        .mount(&server)
        .await;
    let mut request = ModelRequest::new(vec![ModelMessage::user_text("hello")]);
    request.provider_options = json!({"anthropic":{"safeguards":[]}}).as_object().cloned();
    let result = AnthropicModel::new("claude-sonnet-4-5", "fixture")
        .with_base_url(server.uri())
        .generate(request)
        .await
        .unwrap();
    assert!(
        result
            .provider_metadata
            .as_ref()
            .is_none_or(|m| m["anthropic"].get("safeguardResults").is_none())
    );
    let sent = server.received_requests().await.unwrap();
    assert!(!sent[0].headers.contains_key("anthropic-beta"));
    assert!(
        serde_json::from_slice::<serde_json::Value>(&sent[0].body)
            .unwrap()
            .get("safeguards")
            .is_none()
    );
}
