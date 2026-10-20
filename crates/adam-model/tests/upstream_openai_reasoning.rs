//! Positioned updates and sampling regressions from vercel/ai#21418, #21518 and #22304.
#![allow(clippy::result_large_err)]
use adam_definitions::agent::Reasoning;
use adam_model::providers::OpenAiResponsesModel;
use adam_model::{LanguageModel, ModelRequest, ModelStreamPart};
use adam_protocol::ModelMessage;
use futures::StreamExt;
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

fn update(effort: Value, content: &str) -> ModelMessage {
    ModelMessage::System {
        content: content.into(),
        provider_options: json!({"openai":{"reasoningEffortUpdate":effort}})
            .as_object()
            .cloned(),
    }
}

#[test]
fn sampling_uses_the_last_positioned_effort_without_mutating_initial_effort() {
    for id in ["gpt-6-sol", "gpt-6-luna"] {
        let mut request = ModelRequest::new(vec![
            ModelMessage::user_text("one"),
            update(json!("high"), ""),
            ModelMessage::user_text("two"),
            update(json!("none"), ""),
            ModelMessage::user_text("three"),
        ]);
        request.reasoning = Some(Reasoning::Low);
        request.temperature = Some(0.0);
        request.provider_options = json!({"openai":{"top_p":0.9}}).as_object().cloned();
        let before = serde_json::to_value(&request.messages).unwrap();
        let body = OpenAiResponsesModel::new(id, "fixture")
            .build_body(&request)
            .unwrap();
        assert_eq!(body["reasoning"]["effort"], "low");
        assert_eq!(
            body["input"][1],
            json!({"type":"configuration_update","reasoning":{"effort":"high"}})
        );
        assert_eq!(
            body["input"][3],
            json!({"type":"configuration_update","reasoning":{"effort":"none"}})
        );
        assert_eq!(body["temperature"], 0.0);
        assert_eq!(body["top_p"], 0.9);
        assert_eq!(serde_json::to_value(&request.messages).unwrap(), before);
    }
}

#[test]
fn request_updates_prepend_once_and_change_sampling_compatibility() {
    let mut request = ModelRequest::new(vec![
        update(json!("none"), ""),
        ModelMessage::user_text("hello"),
    ]);
    request.reasoning = Some(Reasoning::Low);
    request.temperature = Some(0.0);
    request.provider_options = json!({"openai":{"reasoningEffortUpdate":"none"}})
        .as_object()
        .cloned();
    let body = OpenAiResponsesModel::new("gpt-6-sol", "fixture")
        .build_body(&request)
        .unwrap();
    assert_eq!(body["input"].as_array().unwrap().len(), 2);
    assert_eq!(body["temperature"], 0.0);
    assert!(!body.contains_key("reasoningEffortUpdate"));
    request.provider_options = json!({"openai":{"reasoningEffortUpdate":"high"}})
        .as_object()
        .cloned();
    assert!(
        OpenAiResponsesModel::new("gpt-6-sol", "fixture")
            .build_body(&request)
            .is_err()
    );
}

#[test]
fn positioned_updates_reject_unrepresentable_controls() {
    for (id, messages, options) in [
        ("gpt-5.6", vec![update(json!("high"), "")], json!({})),
        ("gpt-6-astra", vec![update(json!("none"), "")], json!({})),
        (
            "gpt-6-sol",
            vec![update(json!("high"), "not empty")],
            json!({}),
        ),
        (
            "gpt-6-sol",
            vec![update(json!("high"), ""), update(json!("none"), "")],
            json!({}),
        ),
        ("gpt-6-sol", vec![update(json!(false), "")], json!({})),
        (
            "gpt-6-sol",
            vec![update(json!("high"), "")],
            json!({"truncation":"auto"}),
        ),
        (
            "gpt-6-sol",
            vec![update(json!("high"), "")],
            json!({"reasoningMode":"pro"}),
        ),
    ] {
        let mut request = ModelRequest::new(messages);
        request.provider_options = json!({"openai":options}).as_object().cloned();
        assert!(
            OpenAiResponsesModel::new(id, "fixture")
                .build_body(&request)
                .is_err(),
            "{id}"
        );
    }
}

#[tokio::test]
async fn unsupported_request_updates_warn_and_are_omitted() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            "data: {\"type\":\"response.completed\",\"response\":{}}\n\n",
            "text/event-stream",
        ))
        .mount(&server)
        .await;
    let mut request = ModelRequest::new(vec![ModelMessage::user_text("hello")]);
    request.provider_options = json!({"openai":{"reasoningEffortUpdate":"none"}})
        .as_object()
        .cloned();
    let model = OpenAiResponsesModel::new("gpt-6-astra", "fixture").with_base_url(server.uri());
    let body = model.build_body(&request).unwrap();
    assert_ne!(body["input"][0]["type"], "configuration_update");
    assert!(!body.contains_key("reasoningEffortUpdate"));
    let parts = model
        .stream(request)
        .await
        .unwrap()
        .collect::<Vec<_>>()
        .await;
    assert!(
        matches!(&parts[0],Ok(ModelStreamPart::StreamStart { warnings }) if warnings.iter().any(|w|w.contains("reasoningEffortUpdate")))
    );
}

#[test]
fn sampling_is_removed_when_a_positioned_update_enables_reasoning() {
    let mut request = ModelRequest::new(vec![
        ModelMessage::user_text("one"),
        update(json!("high"), ""),
        ModelMessage::user_text("two"),
    ]);
    request.reasoning = Some(Reasoning::None);
    request.temperature = Some(0.0);
    request.provider_options = json!({"openai":{"top_p":0.9,"top_logprobs":2,"include":["message.output_text.logprobs","reasoning.encrypted_content"]}}).as_object().cloned();
    let body = OpenAiResponsesModel::new("gpt-6-luna", "fixture")
        .build_body(&request)
        .unwrap();
    for key in ["temperature", "top_p", "top_logprobs"] {
        assert!(!body.contains_key(key), "{key}");
    }
    assert_eq!(body["include"], json!(["reasoning.encrypted_content"]));
}

#[test]
fn malformed_reasoning_options_fail_before_provider_dispatch() {
    for options in [
        json!({"reasoningEffort":false}),
        json!({"reasoningEffort":"unlimited"}),
        json!({"reasoningMode":"super"}),
        json!({"reasoningSummary":42}),
        json!({"reasoning":"bad","reasoningEffort":"high"}),
    ] {
        let mut request = ModelRequest::new(vec![ModelMessage::user_text("hello")]);
        request.provider_options = json!({"openai":options}).as_object().cloned();
        assert!(
            OpenAiResponsesModel::new("gpt-6-sol", "fixture")
                .build_body(&request)
                .is_err()
        );
    }
}
