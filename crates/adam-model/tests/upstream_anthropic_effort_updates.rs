//! vercel/ai#21484 preserves ordered effort-only controls, including initial controls.
#![allow(clippy::result_large_err)]
use adam_model::providers::AnthropicModel;
use adam_model::{LanguageModel, ModelRequest};
use adam_protocol::ModelMessage;
use serde_json::json;
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

fn effort(value: &str) -> ModelMessage {
    serde_json::from_value(
        json!({"role":"system","content":"","providerOptions":{"anthropic":{"effort":value}}}),
    )
    .unwrap()
}

#[test]
fn initial_effort_only_controls_preserve_order_around_initial_instructions() {
    let initial = ModelMessage::system("initial");
    for (mut messages, expected_text, efforts) in [
        (vec![effort("low")], json!([]), vec!["low"]),
        (
            vec![initial.clone(), effort("low")],
            json!([{"type":"text","text":"initial"}]),
            vec!["low"],
        ),
        (
            vec![effort("low"), initial.clone()],
            json!([{"type":"text","text":"initial"}]),
            vec!["low"],
        ),
        (
            vec![effort("low"), effort("high")],
            json!([]),
            vec!["low", "high"],
        ),
        (
            vec![effort("low"), initial, effort("high")],
            json!([{"type":"text","text":"initial"}]),
            vec!["low", "high"],
        ),
    ] {
        messages.push(ModelMessage::user_text("hi"));
        let mut request = ModelRequest::new(messages);
        request.provider_options = json!({"anthropic":{"effort":"medium"}})
            .as_object()
            .cloned();
        let body = AnthropicModel::new("claude-opus-5-5", "fixture")
            .build_body(&request)
            .unwrap();
        assert_eq!(body["system"], expected_text);
        assert_eq!(body["output_config"]["effort"], "medium");
        for (index, effort) in efforts.iter().enumerate() {
            assert_eq!(
                body["messages"][index],
                json!({"role":"system","content":[],"output_config":{"effort":effort}})
            );
        }
        assert_eq!(body["messages"][efforts.len()]["role"], "user");
    }
}

#[tokio::test]
async fn controls_keep_their_positions_and_add_the_documented_beta() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw("data: {\"type\":\"message_stop\"}\n\n", "text/event-stream"),
        )
        .mount(&server)
        .await;
    let request = ModelRequest::new(vec![
        ModelMessage::system("initial"),
        ModelMessage::user_text("hi"),
        effort("low"),
        effort("high"),
        ModelMessage::system("later"),
    ]);
    let model = AnthropicModel::new("claude-opus-5-5", "fixture").with_base_url(server.uri());
    let body = model.build_body(&request).unwrap();
    assert_eq!(body["messages"][0]["role"], "user");
    assert_eq!(body["messages"][1]["output_config"]["effort"], "low");
    assert_eq!(body["messages"][2]["output_config"]["effort"], "high");
    assert_eq!(
        body["messages"][3],
        json!({"role":"system","content":[{"type":"text","text":"later"}]})
    );
    model.generate(request).await.unwrap();
    assert_eq!(
        server.received_requests().await.unwrap()[0].headers["anthropic-beta"],
        "mid-conversation-system-2026-04-07,mid-conversation-output-config-2026-07-01"
    );
}

#[tokio::test]
async fn unsupported_initial_controls_warn_without_changing_initial_instructions() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw("data: {\"type\":\"message_stop\"}\n\n", "text/event-stream"),
        )
        .mount(&server)
        .await;
    for (text, options) in [
        ("initial", json!({"effort":"low"})),
        ("", json!({"clearAt":"next_user_message"})),
        ("", json!({"clearAt":"next_user_message","effort":"low"})),
    ] {
        let message: ModelMessage = serde_json::from_value(
            json!({"role":"system","content":text,"providerOptions":{"anthropic":options}}),
        )
        .unwrap();
        let request = ModelRequest::new(vec![message, ModelMessage::user_text("hi")]);
        let model = AnthropicModel::new("claude-opus-5-5", "fixture").with_base_url(server.uri());
        let body = model.build_body(&request).unwrap();
        assert!(body.get("output_config").is_none());
        assert_eq!(body["messages"].as_array().unwrap().len(), 1);
        if !text.is_empty() {
            assert_eq!(body["system"][0]["text"], text);
        }
        let result = model.generate(request).await.unwrap();
        assert!(result.warnings.iter().any(|w| w.contains("ignored")));
    }
}
