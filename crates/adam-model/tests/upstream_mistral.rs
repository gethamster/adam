//! Immutable AI #21744/#21745 regressions against the additive native Chat boundary.
#![allow(clippy::result_large_err)]

use adam_model::providers::{MistralChatModel, OpenAiChatModel};
use adam_model::{FinishReason, LanguageModel, ModelRequest, ResponseFormat, SystemMessage};
use adam_protocol::ModelMessage;
use serde_json::{Value, json};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

fn model(server: &MockServer) -> MistralChatModel {
    MistralChatModel::new("mistral-large-latest", "mistral-fixture").with_base_url(server.uri())
}

async fn fixture(server: &MockServer, stream: bool, finish: Value, content: Value) {
    let usage = json!({"prompt_tokens":4,"completion_tokens":2});
    let response = if stream {
        ResponseTemplate::new(200).set_body_raw(format!(
            "data: {}\n\ndata: [DONE]\n\n",
            json!({"id":"native-mistral","model":"mistral-large-latest","choices":[{"delta":{"content":content},"finish_reason":finish}],"usage":usage})
        ), "text/event-stream")
    } else {
        ResponseTemplate::new(200).set_body_json(json!({
            "id":"native-mistral","model":"mistral-large-latest",
            "choices":[{"message":{"role":"assistant","content":content},"finish_reason":finish}],
            "usage":usage
        }))
    };
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(response)
        .mount(server)
        .await;
}

fn request(schema: Option<Value>, structured: Option<bool>) -> ModelRequest {
    let mut request = ModelRequest::new(vec![ModelMessage::user_text("Name the person.")]);
    request.max_output_tokens = Some(64);
    request.response_format = Some(ResponseFormat::Json {
        schema: schema.map(|v| v.as_object().unwrap().clone()),
        name: Some("person".into()),
        description: Some("The requested person.".into()),
    });
    if let Some(structured) = structured {
        request.provider_options = json!({"mistral":{"structuredOutputs":structured}})
            .as_object()
            .cloned();
    }
    request
}

fn schema() -> Value {
    // Exact upstream #21744 shape, compared semantically as well as in its full instruction.
    json!({"type":"object","properties":{"name":{"type":"string"}}})
}

fn instruction() -> String {
    format!(
        "JSON schema:\n{}\nYou MUST answer with a JSON object that matches the JSON schema above.",
        schema()
    )
}

async fn generate(
    server: &MockServer,
    stream: bool,
    request: ModelRequest,
) -> adam_model::GenerateResult {
    if stream {
        model(server).generate(request).await.unwrap()
    } else {
        model(server).generate_nonstream(request).await.unwrap()
    }
}

async fn body(server: &MockServer) -> Value {
    let requests = server.received_requests().await.unwrap();
    let sent = requests.last().unwrap();
    assert_eq!(
        sent.headers.get("authorization").unwrap(),
        "Bearer mistral-fixture"
    );
    serde_json::from_slice(&sent.body).unwrap()
}

#[tokio::test]
async fn disabled_structured_outputs_retain_schema_guidance_on_json_and_sse() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        for system_source in [0, 1, 2] {
            server.reset().await;
            fixture(&server, stream, json!("stop"), json!("{\"name\":\"Ada\"}")).await;
            let mut request = request(Some(schema()), Some(false));
            if system_source == 1 {
                request.system.push(SystemMessage::new("Policy"));
            }
            if system_source == 2 {
                request.messages.insert(0, ModelMessage::system("Policy"));
            }
            let original = serde_json::to_value(&request.messages).unwrap();
            let original_system = serde_json::to_value(&request.system).unwrap();
            // Reusing the original request must not inject again or mutate durable input.
            for _ in 0..2 {
                let result = generate(&server, stream, request.clone()).await;
                assert_eq!(result.text(), "{\"name\":\"Ada\"}");
                let sent = body(&server).await;
                assert_eq!(sent["response_format"], json!({"type":"json_object"}));
                let prefix = if system_source == 0 { "" } else { "Policy\n\n" };
                assert_eq!(
                    sent["messages"][0],
                    json!({"role":"system","content":format!("{prefix}{}", instruction())})
                );
                assert_eq!(
                    sent["messages"][1],
                    json!({"role":"user","content":[{"type":"text","text":"Name the person."}]})
                );
                assert_eq!(sent["max_tokens"], 64);
                assert!(sent.get("max_completion_tokens").is_none());
                assert!(sent.get("stream_options").is_none());
                assert!(sent.get("structuredOutputs").is_none());
                assert_eq!(serde_json::to_value(&request.messages).unwrap(), original);
                assert_eq!(
                    serde_json::to_value(&request.system).unwrap(),
                    original_system
                );
            }
        }
    }
}

#[tokio::test]
async fn schema_mode_and_schema_less_mode_remain_distinct() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        for structured in [None, Some(true), Some(false)] {
            for with_schema in [false, true] {
                server.reset().await;
                fixture(&server, stream, json!("stop"), json!("{}")).await;
                let request = request(with_schema.then(schema), structured);
                generate(&server, stream, request).await;
                let sent = body(&server).await;
                let native_schema = with_schema && structured != Some(false);
                if native_schema {
                    assert_eq!(
                        sent["response_format"],
                        json!({"type":"json_schema","json_schema":{"schema":schema(),"name":"person","description":"The requested person.","strict":false}})
                    );
                    assert_eq!(sent["messages"][0]["role"], "user");
                } else {
                    assert_eq!(sent["response_format"], json!({"type":"json_object"}));
                    assert_eq!(
                        sent["messages"][0]["content"],
                        if with_schema {
                            instruction()
                        } else {
                            "You MUST answer with JSON.".into()
                        }
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn strict_schema_options_are_validated_and_cannot_replace_model_or_messages() {
    let server = MockServer::start().await;
    fixture(&server, false, json!("stop"), json!("{}")).await;
    let mut request = request(Some(schema()), None);
    request.provider_options = json!({"mistral":{"strictJsonSchema":true,"model":"untrusted-model","messages":[],"stream":false}}).as_object().cloned();
    model(&server).generate(request).await.unwrap();
    let sent = body(&server).await;
    assert_eq!(sent["model"], "mistral-large-latest");
    assert_eq!(
        sent["messages"][0]["content"],
        json!([{"type":"text","text":"Name the person."}])
    );
    assert_eq!(sent["response_format"]["json_schema"]["strict"], true);
    assert_eq!(sent["stream"], false);
    assert!(sent.get("strictJsonSchema").is_none());
    server.reset().await;
    for key in ["structuredOutputs", "strictJsonSchema"] {
        for value in [json!("false"), json!(0), json!([]), Value::Null] {
            let mut request = request_for_invalid_option();
            request.provider_options =
                Some(serde_json::from_value(json!({"mistral":{(key):value}})).unwrap());
            assert_eq!(
                model(&server).generate(request).await.unwrap_err().tag(),
                "config"
            );
        }
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

fn request_for_invalid_option() -> ModelRequest {
    request(Some(schema()), None)
}

#[tokio::test]
async fn native_error_finish_is_error_without_becoming_an_api_failure_or_stop() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        server.reset().await;
        fixture(&server, stream, json!("error"), json!("partial answer")).await;
        let result = generate(
            &server,
            stream,
            ModelRequest::new(vec![ModelMessage::user_text("Hi")]),
        )
        .await;
        assert_eq!(result.finish_reason, Some(FinishReason::Error));
        assert_eq!(result.text(), "partial answer");
        assert_eq!(
            (result.usage.input_tokens, result.usage.output_tokens),
            (4, 2)
        );
        let recovered: adam_model::GenerateResult =
            serde_json::from_slice(&serde_json::to_vec(&result).unwrap()).unwrap();
        assert_eq!(recovered.finish_reason, Some(FinishReason::Error));
    }
}

#[tokio::test]
async fn native_finish_mapping_retains_length_tools_unknown_and_null_semantics() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        for (raw, expected) in [
            (json!("stop"), FinishReason::Stop),
            (json!("length"), FinishReason::Length),
            (json!("model_length"), FinishReason::Length),
            (json!("tool_calls"), FinishReason::ToolCalls),
            (json!("unknown"), FinishReason::Other),
            (Value::Null, FinishReason::Other),
        ] {
            server.reset().await;
            fixture(&server, stream, raw, json!("answer")).await;
            let result = generate(&server, stream, ModelRequest::new(vec![])).await;
            assert_eq!(result.finish_reason, Some(expected));
        }
    }
}

#[tokio::test]
async fn generic_openai_mistral_and_tuara_profiles_keep_their_existing_finish_semantics() {
    let server = MockServer::start().await;
    for provider in ["openai.chat", "mistral.chat", "tuara.chat", "gateway"] {
        for stream in [false, true] {
            server.reset().await;
            fixture(&server, stream, json!("error"), json!("partial answer")).await;
            let model = OpenAiChatModel::new("google/gemini-4-argon", "mistral-fixture")
                .with_provider(provider, "compat")
                .with_base_url(server.uri());
            let request = ModelRequest::new(vec![]);
            let result = if stream {
                model.generate(request).await.unwrap()
            } else {
                model.generate_nonstream(request).await.unwrap()
            };
            assert_eq!(result.finish_reason, Some(FinishReason::Other));
            assert_eq!(body(&server).await["model"], "google/gemini-4-argon");
        }
    }
}

#[tokio::test]
async fn unsupported_native_content_arrays_fail_explicitly_on_json_and_sse() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        server.reset().await;
        fixture(
            &server,
            stream,
            json!("stop"),
            json!([{"type":"text","text":"must not disappear"}]),
        )
        .await;
        let request = ModelRequest::new(vec![]);
        let result = if stream {
            model(&server).generate(request).await
        } else {
            model(&server).generate_nonstream(request).await
        };
        assert!(
            matches!(result, Err(adam_model::ModelError::Parse{provider,..}) if provider == "mistral.chat")
        );
    }
}

#[test]
fn native_text_history_keeps_parts_empty_system_and_final_assistant_prefix() {
    let model =
        MistralChatModel::new("model", "secret-fixture").with_header("api-key", "header-secret");
    assert_eq!(model.base_url(), "https://api.mistral.ai/v1");
    assert!(!format!("{model:?}").contains("secret"));
    let mut request = ModelRequest::new(
        serde_json::from_value(json!([
            {"role":"system","content":""},
            {"role":"user","content":[{"type":"text","text":"One"},{"type":"text","text":"Two"}]},
            {"role":"assistant","content":""}
        ]))
        .unwrap(),
    );
    request.response_format = Some(ResponseFormat::Json {
        schema: None,
        name: None,
        description: None,
    });
    let body = model.build_body(&request).unwrap();
    assert_eq!(
        body["messages"],
        json!([
            {"role":"system","content":"You MUST answer with JSON."},
            {"role":"user","content":[{"type":"text","text":"One"},{"type":"text","text":"Two"}]},
            {"role":"assistant","content":"","prefix":true}
        ])
    );
    request.response_format = Some(ResponseFormat::Text);
    let body = model.build_body(&request).unwrap();
    assert!(body.get("response_format").is_none());
    assert_eq!(body["messages"][0]["content"], "");
}

#[tokio::test]
async fn unimplemented_native_content_and_options_fail_before_any_send() {
    let server = MockServer::start().await;
    for message in [
        json!({"role":"user","content":[{"type":"image","image":"https://example.invalid/image"}]}),
        json!({"role":"assistant","content":[{"type":"reasoning","text":"private history"}]}),
        json!({"role":"assistant","content":[{"type":"tool-call","toolCallId":"call","toolName":"lookup","input":{}}]}),
        json!({"role":"tool","content":[{"type":"tool-result","toolCallId":"call","toolName":"lookup","output":{"type":"text","value":"private history"}}]}),
    ] {
        let request = ModelRequest::new(vec![serde_json::from_value(message).unwrap()]);
        assert_eq!(
            model(&server).generate(request).await.unwrap_err().tag(),
            "config"
        );
    }
    let mut tools = ModelRequest::new(vec![]);
    tools.tools.push(adam_model::ToolSpec::function(
        "lookup",
        None,
        Default::default(),
    ));
    assert_eq!(
        model(&server).generate(tools).await.unwrap_err().tag(),
        "config"
    );
    let mut reasoning = ModelRequest::new(vec![]);
    reasoning.reasoning = Some(adam_definitions::agent::Reasoning::High);
    assert_eq!(
        model(&server).generate(reasoning).await.unwrap_err().tag(),
        "config"
    );
    for options in [
        json!(false),
        json!({"safePrompt":true}),
        json!({"reasoningEffort":"high"}),
    ] {
        let mut request = ModelRequest::new(vec![]);
        request.provider_options = json!({"mistral":options}).as_object().cloned();
        assert_eq!(
            model(&server).generate(request).await.unwrap_err().tag(),
            "config"
        );
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}
