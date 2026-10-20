//! Native behavioral ports of vercel/ai#23332, #21286, #21631, #22239 and #22045.
#![allow(clippy::result_large_err)]
use adam_definitions::agent::Reasoning;
use adam_model::providers::AnthropicModel;
use adam_model::{
    LanguageModel, ModelRequest, ModelStreamPart, ResponseFormat, ToolChoice, ToolSpec,
};
use adam_protocol::ModelMessage;
use futures::StreamExt;
use serde_json::json;
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

fn tools_request() -> ModelRequest {
    let mut request = ModelRequest::new(vec![ModelMessage::user_text("look up")]);
    request.tools = ["lookup", "other"]
        .map(|name| {
            ToolSpec::function(
                name,
                None,
                json!({"type":"object"}).as_object().unwrap().clone(),
            )
        })
        .into();
    request
}

#[test]
fn manual_thinking_restricts_named_tools_and_uses_auto_choice() {
    let mut request = tools_request();
    request.reasoning = Some(Reasoning::Low);
    request.tool_choice = Some(ToolChoice::Tool {
        tool_name: "lookup".into(),
    });
    let body = AnthropicModel::new("claude-haiku-4-5", "fixture")
        .build_body(&request)
        .unwrap();
    assert_eq!(body["thinking"]["type"], "enabled");
    assert_eq!(body["tool_choice"]["type"], "auto");
    assert_eq!(body["tools"].as_array().unwrap().len(), 1);
    assert_eq!(body["tools"][0]["name"], "lookup");
}

#[test]
fn manual_thinking_applies_to_provider_options_and_json_response_tools() {
    let mut request = tools_request();
    request.tool_choice = Some(ToolChoice::Required);
    request.temperature = Some(0.5);
    request.response_format = Some(ResponseFormat::Json {
        schema: None,
        name: None,
        description: None,
    });
    request.provider_options =
        json!({"anthropic":{"thinking":{"type":"enabled","budgetTokens":5000}}})
            .as_object()
            .cloned();
    let body = AnthropicModel::new("claude-sonnet-4-5", "fixture")
        .build_body(&request)
        .unwrap();
    assert_eq!(
        body["thinking"],
        json!({"type":"enabled","budget_tokens":5000})
    );
    assert_eq!(body["tool_choice"]["type"], "auto");
    assert_eq!(body["tool_choice"]["disable_parallel_tool_use"], true);
    assert!(!body.contains_key("temperature"));
}

#[test]
fn five_point_five_models_use_adaptive_thinking_and_native_json() {
    for id in ["claude-opus-5-5", "claude-sonnet-5-5", "claude-haiku-5-5"] {
        let mut request = tools_request();
        request.reasoning = Some(Reasoning::High);
        request.temperature = Some(0.5);
        request.tool_choice = Some(ToolChoice::Required);
        let body = AnthropicModel::new(id, "fixture")
            .build_body(&request)
            .unwrap();
        assert_eq!(body["thinking"]["type"], "adaptive");
        assert_eq!(body["output_config"]["effort"], "high");
        assert!(!body.contains_key("temperature"));
        assert_eq!(
            body["tool_choice"]["type"],
            if id == "claude-haiku-5-5" {
                "any"
            } else {
                "auto"
            }
        );
        if id != "claude-haiku-5-5" {
            request.response_format = Some(ResponseFormat::Json {
                schema: Some(json!({"type":"object"}).as_object().unwrap().clone()),
                name: None,
                description: None,
            });
            let body = AnthropicModel::new(id, "fixture")
                .build_body(&request)
                .unwrap();
            assert_eq!(body["output_config"]["format"]["type"], "json_schema");
            assert!(
                body["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|t| t["name"] != "json")
            );
        }
    }
}

#[tokio::test]
async fn forced_tool_fallback_is_reported_in_the_stream() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw("data: {\"type\":\"message_stop\"}\n\n", "text/event-stream"),
        )
        .mount(&server)
        .await;
    let mut request = tools_request();
    request.reasoning = Some(Reasoning::Low);
    request.tool_choice = Some(ToolChoice::Required);
    let parts = AnthropicModel::new("claude-haiku-4-5", "fixture")
        .with_base_url(server.uri())
        .stream(request)
        .await
        .unwrap()
        .collect::<Vec<_>>()
        .await;
    assert!(
        matches!(&parts[0], Ok(ModelStreamPart::StreamStart { warnings })
        if warnings.iter().any(|w|w.contains("toolChoice") && w.contains("auto")))
    );
}

#[test]
fn portable_max_is_accepted_and_sent_as_a_distinct_effort() {
    let max = Reasoning::parse("max").expect("portable max reasoning");
    assert_eq!(max.as_str(), "max");
    let mut request = tools_request();
    request.reasoning = Some(max);
    let body = AnthropicModel::new("claude-sonnet-4-6", "fixture")
        .build_body(&request)
        .unwrap();
    assert_eq!(body["thinking"]["type"], "adaptive");
    assert_eq!(body["output_config"]["effort"], "max");
    let openai = adam_model::providers::OpenAiResponsesModel::new("gpt-5.6", "fixture")
        .build_body(&request)
        .unwrap();
    assert_eq!(openai["reasoning"]["effort"], "max");
    assert_eq!(serde_json::to_string(&max).unwrap(), "\"max\"");
}

#[test]
fn minimum_reasoning_respects_each_five_point_five_model() {
    for (id, thinking) in [
        ("claude-sonnet-5-5", "between_tools"),
        ("claude-opus-5-5", "adaptive"),
        ("claude-haiku-5-5", "disabled"),
    ] {
        let mut request = tools_request();
        request.reasoning = Some(Reasoning::None);
        let body = AnthropicModel::new(id, "fixture")
            .build_body(&request)
            .unwrap();
        assert_eq!(body["thinking"]["type"], thinking);
        if id == "claude-opus-5-5" {
            assert_eq!(body["output_config"]["effort"], "low");
        }
    }
}

#[test]
fn invalid_native_output_config_returns_an_error_instead_of_panicking() {
    let mut request = tools_request();
    request.provider_options = json!({"anthropic":{"output_config":"invalid","effort":"high"}})
        .as_object()
        .cloned();
    assert!(
        AnthropicModel::new("claude-opus-5-5", "fixture")
            .build_body(&request)
            .is_err()
    );
}

#[test]
fn explicit_effort_is_preserved_when_disabled_thinking_is_unsupported() {
    let mut request = tools_request();
    request.provider_options =
        json!({"anthropic":{"thinking":{"type":"disabled"},"output_config":{"effort":"max"}}})
            .as_object()
            .cloned();
    let body = AnthropicModel::new("claude-opus-5-5", "fixture")
        .build_body(&request)
        .unwrap();
    assert_eq!(body["thinking"]["type"], "adaptive");
    assert_eq!(body["output_config"]["effort"], "max");
    let body = AnthropicModel::new("claude-haiku-5-5", "fixture")
        .build_body(&request)
        .unwrap();
    assert_eq!(body["thinking"]["type"], "disabled");
    assert_eq!(body["output_config"]["effort"], "high");
    let body = AnthropicModel::new("claude-sonnet-5-5", "fixture")
        .build_body(&request)
        .unwrap();
    assert_eq!(body["thinking"]["type"], "between_tools");
    assert_eq!(body["output_config"]["effort"], "high");
    request.provider_options = json!({"anthropic":{"thinking":{"type":"disabled"},"effort":"max"}})
        .as_object()
        .cloned();
    let body = AnthropicModel::new("claude-opus-5-5", "fixture")
        .build_body(&request)
        .unwrap();
    assert_eq!(body["output_config"]["effort"], "max");
}
