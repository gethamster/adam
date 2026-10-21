//! AI #23332: the internal JSON response tool is generated text, not an executable call.
#![allow(clippy::result_large_err)]
use adam_model::providers::AnthropicModel;
use adam_model::{
    FinishReason, GeneratedPart, LanguageModel, ModelRequest, ModelStreamPart, ResponseFormat,
    ToolChoice, ToolSpec,
};
use adam_protocol::ModelMessage;
use futures::StreamExt;
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};
fn fixture(seed: Value, fragments: &[&str], stop: &str) -> String {
    let mut events = vec![
        json!({"type":"message_start","message":{"id":"msg","model":"claude-sonnet-4-5","usage":{"input_tokens":5,"output_tokens":0}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"This prelude is not the structured answer"}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"json-call","name":"json","input":seed}}),
    ];
    events.extend(fragments.iter().map(|part|json!({"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":part}})));
    events.extend([
        json!({"type":"content_block_stop","index":1}),
        json!({"type":"message_delta","delta":{"stop_reason":stop},"usage":{"output_tokens":7}}),
        json!({"type":"message_stop"}),
    ]);
    events
        .into_iter()
        .map(|e| format!("data: {e}\n\n"))
        .collect()
}
fn request() -> ModelRequest {
    let mut req = ModelRequest::new(vec![ModelMessage::user_text("Return JSON")]);
    req.response_format = Some(ResponseFormat::Json {
        schema: Some(json!({"type":"object"}).as_object().unwrap().clone()),
        name: None,
        description: None,
    });
    req.provider_options=json!({"anthropic":{"structuredOutputMode":"jsonTool","thinking":{"type":"enabled","budgetTokens":5000}}}).as_object().cloned();
    req
}
#[tokio::test]
async fn generated_json_response_tool_returns_only_json_text_and_stop() {
    let server = MockServer::start().await;
    for (seed, fragments, expected) in [
        (
            json!({}),
            vec!["{\"elements\":", "[1,2]}"],
            "{\"elements\":[1,2]}",
        ),
        (json!({"elements":[1,2]}), vec![], "{\"elements\":[1,2]}"),
        (json!({}), vec![], "{}"),
    ] {
        server.reset().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_raw(fixture(seed, &fragments, "tool_use"), "text/event-stream"),
            )
            .mount(&server)
            .await;
        let result = AnthropicModel::new("claude-sonnet-4-5", "fixture")
            .with_base_url(server.uri())
            .generate(request())
            .await
            .unwrap();
        assert_eq!(result.text(), expected);
        assert_eq!(result.tool_calls().count(), 0);
        assert_eq!(result.finish_reason, Some(FinishReason::Stop));
        assert_eq!(result.usage.input_tokens, 5);
        assert_eq!(result.usage.output_tokens, 7);
        let calls = server.received_requests().await.unwrap();
        let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
        assert!(body.get("structuredOutputMode").is_none());
        assert_eq!(body["tool_choice"]["type"], "auto");
        assert!(
            result
                .warnings
                .iter()
                .any(|warning| warning.contains("toolChoice"))
        );
    }
}
#[tokio::test]
async fn streamed_json_tool_has_progressive_text_parts_and_retains_truncation() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            fixture(json!({}), &["{\"elements\":", "[1"], "max_tokens"),
            "text/event-stream",
        ))
        .mount(&server)
        .await;
    let mut auto = request();
    auto.provider_options.as_mut().unwrap()["anthropic"]["structuredOutputMode"] = json!("auto");
    let parts: Vec<_> = AnthropicModel::new("claude-sonnet-4-20250514", "fixture")
        .with_base_url(server.uri())
        .stream(auto)
        .await
        .unwrap()
        .collect()
        .await;
    assert!(parts.iter().all(Result::is_ok));
    let parts: Vec<_> = parts.into_iter().map(Result::unwrap).collect();
    let deltas: Vec<_> = parts
        .iter()
        .filter_map(|part| {
            if let ModelStreamPart::TextDelta { delta, .. } = part {
                Some(delta.as_str())
            } else {
                None
            }
        })
        .collect();
    assert_eq!(deltas, vec!["{\"elements\":", "[1"]);
    assert!(!parts.iter().any(|p| matches!(
        p,
        ModelStreamPart::ToolInputStart { .. }
            | ModelStreamPart::ToolInputDelta { .. }
            | ModelStreamPart::ToolInputEnd { .. }
            | ModelStreamPart::ToolCall { .. }
    )));
    assert!(matches!(
        parts.last(),
        Some(ModelStreamPart::Finish {
            finish_reason: FinishReason::Length,
            ..
        })
    ));
}
#[tokio::test]
async fn ordinary_client_tool_named_json_remains_a_call_and_evaluator_accepts_projected_text() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            fixture(json!({}), &["{\"ok\":{\"value\":true}}"], "tool_use"),
            "text/event-stream",
        ))
        .mount(&server)
        .await;
    let model = AnthropicModel::new("claude-haiku-4-5", "fixture").with_base_url(server.uri());
    let mut ordinary = ModelRequest::new(vec![ModelMessage::user_text("Use json")]);
    ordinary.tools = vec![ToolSpec::function(
        "json",
        None,
        json!({"type":"object"}).as_object().unwrap().clone(),
    )];
    let result = model.generate(ordinary).await.unwrap();
    assert!(
        result
            .content
            .iter()
            .any(|p| matches!(p,GeneratedPart::ToolCall{tool_name,..} if tool_name=="json"))
    );
    assert_eq!(result.finish_reason, Some(FinishReason::ToolCalls));
    let input = adam_model::EvaluateInput::new(
        json!({"ready":true}),
        indexmap::IndexMap::from([(
            "ok".into(),
            adam_model::EvaluationQuestion::Boolean {
                instructions: "Is it ready?".into(),
            },
        )]),
    );
    let result = adam_model::evaluate_with(&model, &input).await.unwrap();
    assert_eq!(result.answers["ok"].boolean(), Some(true));
}

#[tokio::test]
async fn structured_mode_is_validated_and_native_output_keeps_text() {
    let server = MockServer::start().await;
    let events = [
        json!({"type":"message_start","message":{"usage":{"input_tokens":5,"output_tokens":0}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"{\"native\":true}"}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":7}}),
        json!({"type":"message_stop"}),
    ].into_iter().map(|event| format!("data: {event}\n\n")).collect::<String>();
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(events, "text/event-stream"))
        .mount(&server)
        .await;
    let model = AnthropicModel::new("claude-sonnet-4-5", "fixture").with_base_url(server.uri());
    let mut native = request();
    native.provider_options = json!({"anthropic":{"structuredOutputMode":"outputFormat"}})
        .as_object()
        .cloned();
    let result = model.generate(native).await.unwrap();
    assert_eq!(result.text(), "{\"native\":true}");
    let calls = server.received_requests().await.unwrap();
    let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
    assert_eq!(body["output_config"]["format"]["type"], "json_schema");
    assert!(body.get("tools").is_none());
    assert!(body.get("structuredOutputMode").is_none());
    server.reset().await;
    for invalid in [json!("unsupported"), json!(true), json!({}), json!(null)] {
        let mut invalid_request = request();
        invalid_request.provider_options = json!({"anthropic":{"structuredOutputMode":invalid}})
            .as_object()
            .cloned();
        assert!(matches!(
            model.generate(invalid_request).await,
            Err(adam_model::ModelError::Config(_))
        ));
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn malformed_internal_json_tool_data_is_an_error_not_executable_output() {
    let server = MockServer::start().await;
    let malformed_delta = fixture(json!({}), &["{}"], "tool_use")
        .replace("\"partial_json\":\"{}\"", "\"partial_json\":42");
    for events in [fixture(json!([1, 2]), &[], "tool_use"), malformed_delta] {
        server.reset().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(events, "text/event-stream"))
            .mount(&server)
            .await;
        let result = AnthropicModel::new("claude-sonnet-4-5", "fixture")
            .with_base_url(server.uri())
            .generate(request())
            .await;
        assert!(matches!(result, Err(adam_model::ModelError::Parse { .. })));
    }
}

#[tokio::test]
async fn forced_choice_fallback_covers_manual_sources_and_preserves_nonmanual_choices() {
    let server = MockServer::start().await;
    let text = fixture(json!({}), &[], "end_turn");
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(text, "text/event-stream"))
        .mount(&server)
        .await;
    for named in [false, true] {
        for (model_id, thinking, typed, fallback) in [
            ("claude-haiku-4-5", "enabled", false, true),
            ("claude-haiku-4-5", "enabled", true, true),
            ("claude-haiku-4-5", "disabled", false, false),
            ("claude-sonnet-4-6", "adaptive", false, false),
            ("claude-haiku-5-5", "enabled", false, false),
        ] {
            let mut req = ModelRequest::new(vec![ModelMessage::user_text("Use lookup")]);
            req.tools = ["lookup", "other"]
                .map(|name| {
                    ToolSpec::function(
                        name,
                        None,
                        json!({"type":"object"}).as_object().unwrap().clone(),
                    )
                })
                .into();
            req.tool_choice = Some(if named {
                ToolChoice::Tool {
                    tool_name: "lookup".into(),
                }
            } else {
                ToolChoice::Required
            });
            if typed {
                req.reasoning = Some(adam_definitions::agent::Reasoning::Low);
            } else {
                req.provider_options =
                    json!({"anthropic":{"thinking":{"type":thinking,"budgetTokens":5000}}})
                        .as_object()
                        .cloned();
            }
            let result = AnthropicModel::new(model_id, "fixture")
                .with_base_url(server.uri())
                .generate(req)
                .await
                .unwrap();
            let calls = server.received_requests().await.unwrap();
            let body: Value = serde_json::from_slice(&calls.last().unwrap().body).unwrap();
            assert_eq!(
                body["tool_choice"]["type"],
                if fallback {
                    "auto"
                } else if named {
                    "tool"
                } else {
                    "any"
                }
            );
            assert_eq!(
                body["tools"].as_array().unwrap().len(),
                if fallback && named { 1 } else { 2 }
            );
            assert_eq!(
                result
                    .warnings
                    .iter()
                    .any(|warning| warning.contains("toolChoice")),
                fallback
            );
            assert_eq!(
                body["thinking"]["type"],
                if model_id == "claude-haiku-5-5" {
                    "adaptive"
                } else {
                    thinking
                }
            );
        }
    }
}
