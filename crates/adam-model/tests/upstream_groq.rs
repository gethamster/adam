//! Frozen AI #21186 and Groq facets of #21989, using actual HTTP requests.
#![allow(clippy::result_large_err)]
use adam_model::providers::GroqModel;
use adam_model::{
    FinishReason, GeneratedPart, LanguageModel, ModelError, ModelRequest, ModelStreamPart,
    ResponseFormat, ToolChoice, ToolSpec,
};
use adam_protocol::ModelMessage;
use futures::StreamExt;
use serde_json::{Value, json};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

fn model(server: &MockServer, id: &str) -> GroqModel {
    GroqModel::new(id, "groq-fixture").with_base_url(server.uri())
}
fn request() -> ModelRequest {
    let mut req = ModelRequest::new(vec![ModelMessage::user_text("Find the date.")]);
    req.max_output_tokens = Some(64);
    req.response_format = Some(ResponseFormat::Json {
        schema: json!({"type":"object","properties":{"date":{"type":"string"}},"required":["date"],"additionalProperties":false}).as_object().cloned(),
        name: Some("date".into()), description: Some("Return the date.".into()),
    });
    req.tools = vec![ToolSpec::function(
        "resolveDate",
        None,
        json!({"type":"object","properties":{}})
            .as_object()
            .unwrap()
            .clone(),
    )];
    req
}
fn call(name: &str, id: &str) -> Value {
    json!({"id":id,"type":"function","function":{"name":name,"arguments":"{\"date\":\"2031-06-17\"}"},"extra_content":{"opaque":{"signature":"retained"}}})
}
async fn response(server: &MockServer, stream: bool, calls: Vec<Value>, reason: &str) {
    let message = json!({"role":"assistant","content":"Here is the answer.","reasoning":"Thinking.","tool_calls":calls});
    let usage = json!({"prompt_tokens":4,"completion_tokens":8});
    let template = if stream {
        let mut delta = message;
        for (index, call) in delta["tool_calls"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .enumerate()
        {
            call["index"] = json!(index);
        }
        ResponseTemplate::new(200).set_body_raw(format!("data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"id":"completion","model":"openai/gpt-oss-120b","choices":[{"delta":delta,"finish_reason":reason}]}),
            json!({"choices":[],"x_groq":{"usage":usage}})), "text/event-stream")
    } else {
        ResponseTemplate::new(200).set_body_json(json!({"id":"completion","choices":[{"message":message,"finish_reason":reason}],"usage":usage}))
    };
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(template)
        .mount(server)
        .await;
}
async fn generate(
    server: &MockServer,
    stream: bool,
    req: ModelRequest,
) -> adam_model::GenerateResult {
    let model = model(server, "openai/gpt-oss-120b");
    if stream {
        model.generate(req).await.unwrap()
    } else {
        model.generate_nonstream(req).await.unwrap()
    }
}
async fn body(server: &MockServer) -> Value {
    let calls = server.received_requests().await.unwrap();
    assert_eq!(
        calls.last().unwrap().headers.get("authorization").unwrap(),
        "Bearer groq-fixture"
    );
    serde_json::from_slice(&calls.last().unwrap().body).unwrap()
}
#[tokio::test]
async fn empty_json_choices_return_typed_groq_error() {
    let server = MockServer::start().await;
    Mock::given(method("POST")).respond_with(ResponseTemplate::new(200).set_body_json(json!({"id":"chatcmpl-empty","model":"gemma2-9b-it","choices":[],"usage":{"prompt_tokens":4,"completion_tokens":0}}))).mount(&server).await;
    let error = model(&server, "gemma2-9b-it")
        .generate_nonstream(ModelRequest::new(vec![ModelMessage::user_text("Hello")]))
        .await
        .unwrap_err();
    assert!(
        matches!(error, ModelError::Parse{ref provider,ref message} if provider=="groq.chat" && message=="Response did not contain any choices.")
    );
    assert_eq!(body(&server).await["stream"], false);
}
#[tokio::test]
async fn response_tool_matrix_preserves_choices_and_only_emits_json_text() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        for id in ["openai/gpt-oss-120b", "llama-3.3-70b-versatile"] {
            for choice in [
                None,
                Some(ToolChoice::Auto),
                Some(ToolChoice::Required),
                Some(ToolChoice::None),
            ] {
                server.reset().await;
                response(
                    &server,
                    stream,
                    vec![call("json", "response")],
                    "tool_calls",
                )
                .await;
                let mut req = request();
                req.tool_choice = choice.clone();
                req.provider_options =
                    json!({"groq":{"parallelToolCalls":true,"structuredOutputs":false}})
                        .as_object()
                        .cloned();
                let m = model(&server, id);
                let result = if stream {
                    m.generate(req).await.unwrap()
                } else {
                    m.generate_nonstream(req).await.unwrap()
                };
                assert_eq!(result.text(), "{\"date\":\"2031-06-17\"}");
                assert_eq!(result.finish_reason, Some(FinishReason::Stop));
                assert!(
                    !result
                        .content
                        .iter()
                        .any(|p| matches!(p, GeneratedPart::ToolCall { .. }))
                );
                assert!(
                    result.content.iter().any(
                        |p| matches!(p, GeneratedPart::Reasoning{text,..} if text=="Thinking.")
                    )
                );
                assert_eq!(
                    (result.usage.input_tokens, result.usage.output_tokens),
                    (4, 8)
                );
                let body = body(&server).await;
                assert!(body.get("response_format").is_none());
                assert!(body.get("max_completion_tokens").is_none());
                assert_eq!(body["max_tokens"], 64);
                assert_eq!(body["parallel_tool_calls"], false);
                assert_eq!(
                    body["tools"][1]["function"]["description"],
                    "Return the date."
                );
                assert_eq!(
                    body["tool_choice"],
                    if choice == Some(ToolChoice::None) {
                        json!({"type":"function","function":{"name":"json"}})
                    } else {
                        json!("required")
                    }
                );
            }
        }
    }
}
#[tokio::test]
async fn application_calls_before_or_after_json_preserve_tool_finish_and_metadata() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        for first in [false, true] {
            server.reset().await;
            let mut calls = vec![call("json", "response"), call("resolveDate", "application")];
            if first {
                calls.reverse();
            }
            response(&server, stream, calls, "tool_calls").await;
            let result = generate(&server, stream, request()).await;
            assert_eq!(result.finish_reason, Some(FinishReason::ToolCalls));
            assert_eq!(result.text(), "{\"date\":\"2031-06-17\"}");
            assert!(result.content.iter().any(|p| matches!(p,GeneratedPart::ToolCall{tool_name,provider_metadata:Some(metadata),..} if tool_name=="resolveDate" && metadata["openaiChat"]["extraContent"]==json!({"opaque":{"signature":"retained"}}))));
            let encoded = serde_json::to_vec(&result).unwrap();
            let restored: adam_model::GenerateResult = serde_json::from_slice(&encoded).unwrap();
            assert_eq!(restored.text(), result.text());
        }
    }
}
#[tokio::test]
async fn named_choice_collision_and_truncation_remain_distinct() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        for (name, reason, expected) in [
            ("resolveDate", "tool_calls", FinishReason::ToolCalls),
            ("json_2", "length", FinishReason::Length),
            ("json", "tool_calls", FinishReason::ToolCalls),
        ] {
            server.reset().await;
            response(&server, stream, vec![call(name, "call")], reason).await;
            let mut req = request();
            req.tools
                .push(ToolSpec::function("json", None, Default::default()));
            req.tools
                .push(ToolSpec::function("json_1", None, Default::default()));
            req.tool_choice = Some(ToolChoice::Tool {
                tool_name: "resolveDate".into(),
            });
            let result = generate(&server, stream, req).await;
            let body = body(&server).await;
            assert_eq!(body["tools"][3]["function"]["name"], "json_2");
            assert_eq!(
                body["tool_choice"],
                json!({"type":"function","function":{"name":"resolveDate"}})
            );
            assert_eq!(result.finish_reason, Some(expected));
            if name == "json_2" {
                assert_eq!(result.text(), "{\"date\":\"2031-06-17\"}");
            } else {
                assert!(
                    result.content.iter().any(
                        |p| matches!(p,GeneratedPart::ToolCall{tool_name,..} if tool_name==name)
                    )
                );
                assert!(result.text().is_empty());
            }
        }
    }
}
#[tokio::test]
async fn native_json_schema_without_function_tools_and_plain_json_tool_are_untouched() {
    let server = MockServer::start().await;
    response(&server, false, vec![call("json", "ordinary")], "tool_calls").await;
    let mut req = request();
    req.tools.clear();
    generate(&server, false, req).await;
    assert_eq!(
        body(&server).await["response_format"]["json_schema"]["strict"],
        true
    );
    let mut req = request();
    req.response_format = None;
    req.tools = vec![ToolSpec::function("json", None, Default::default())];
    let result = generate(&server, false, req).await;
    assert_eq!(result.text(), "Here is the answer.");
    assert!(
        result
            .content
            .iter()
            .any(|p| matches!(p,GeneratedPart::ToolCall{tool_name,..} if tool_name=="json"))
    );
}
#[tokio::test]
async fn streamed_fragments_and_empty_object_end_as_text_with_terminal_usage() {
    let server = MockServer::start().await;
    for fragments in [vec!["{\"date\":", "\"2031-06-17\"}"], vec!["", "{}"]] {
        server.reset().await;
        let mut chunks = String::new();
        for (index, delta) in fragments.iter().enumerate() {
            let call = if index == 0 {
                json!({"index":0,"id":"response","type":"function","function":{"name":"json","arguments":delta}})
            } else {
                json!({"index":0,"function":{"arguments":delta}})
            };
            chunks.push_str(&format!(
                "data: {}\n\n",
                json!({"choices":[{"delta":{"tool_calls":[call]}}]})
            ));
        }
        chunks.push_str(&format!("data: {}\n\ndata: [DONE]\n\n",json!({"choices":[{"delta":{},"finish_reason":"tool_calls"}],"x_groq":{"usage":{"prompt_tokens":4,"completion_tokens":8}}})));
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(chunks, "text/event-stream"))
            .mount(&server)
            .await;
        let model = model(&server, "openai/gpt-oss-120b");
        let parts: Vec<_> = model
            .stream(request())
            .await
            .unwrap()
            .map(|p| p.unwrap())
            .collect()
            .await;
        assert!(!parts.iter().any(|p| matches!(
            p,
            ModelStreamPart::ToolCall { .. }
                | ModelStreamPart::ToolInputStart { .. }
                | ModelStreamPart::ToolInputDelta { .. }
                | ModelStreamPart::ToolInputEnd { .. }
        )));
        let text = parts
            .iter()
            .filter_map(|p| {
                if let ModelStreamPart::TextDelta { delta, .. } = p {
                    Some(delta.as_str())
                } else {
                    None
                }
            })
            .collect::<String>();
        assert_eq!(text, fragments.join(""));
        assert!(
            parts
                .iter()
                .any(|p| matches!(p,ModelStreamPart::TextEnd{id,..}if id=="response"))
        );
        let finish = parts.last().unwrap();
        assert_eq!(
            model.verified_terminal_usage(finish).unwrap().output_tokens,
            8
        );
    }
}

#[tokio::test]
async fn native_identity_default_and_explicit_keys_never_fall_back_to_other_credentials() {
    use adam_definitions::agent::{ModelApi, ModelInstance};
    use adam_model::{DefaultModelResolver, EnvCredentials};
    let direct = GroqModel::new("openai/gpt-oss-120b", "private-fixture");
    assert_eq!(direct.provider(), "groq.chat");
    assert_eq!(direct.base_url(), "https://api.groq.com/openai/v1");
    assert!(!direct.supports_strict_token_budget());
    assert!(!format!("{direct:?}").contains("private-fixture"));
    let credentials = EnvCredentials {
        openai_api_key: Some("unrelated-openai-fixture".into()),
        extra: [
            ("GROQ_API_KEY".into(), "groq-fixture".into()),
            ("SCOPED_GROQ_KEY".into(), "override-fixture".into()),
        ]
        .into(),
        ..Default::default()
    };
    let resolver = DefaultModelResolver::new(credentials.clone());
    assert_eq!(
        resolver
            .resolve_gateway_id("groq/openai/gpt-oss-120b")
            .unwrap()
            .provider(),
        "groq.chat"
    );
    let server = MockServer::start().await;
    response(&server, true, vec![call("json", "response")], "tool_calls").await;
    for (env, expected) in [
        (None, "Bearer groq-fixture"),
        (Some("SCOPED_GROQ_KEY"), "Bearer override-fixture"),
    ] {
        let model = resolver
            .resolve_instance(&ModelInstance {
                provider: "groq.chat".into(),
                model_id: "openai/gpt-oss-120b".into(),
                base_url: Some(server.uri()),
                api_key_env: env.map(str::to_string),
                api: Some(ModelApi::ChatCompletions),
                provider_options: None,
            })
            .unwrap();
        model.generate(request()).await.unwrap();
        let calls = server.received_requests().await.unwrap();
        assert_eq!(
            calls.last().unwrap().headers.get("authorization").unwrap(),
            expected
        );
    }
    for (env, api) in [
        (Some("MISSING_OVERRIDE"), None),
        (None, Some(ModelApi::Responses)),
    ] {
        assert!(
            resolver
                .resolve_instance(&ModelInstance {
                    provider: "groq".into(),
                    model_id: "model".into(),
                    base_url: Some(server.uri()),
                    api_key_env: env.map(str::to_string),
                    api,
                    provider_options: None
                })
                .is_err()
        );
    }
    let missing = DefaultModelResolver::new(EnvCredentials {
        openai_api_key: Some("unrelated".into()),
        ..Default::default()
    });
    assert!(missing.resolve_gateway_id("groq/model").is_err());
    let gateway = DefaultModelResolver::new(EnvCredentials {
        gateway_api_key: Some("gateway-fixture".into()),
        ..credentials
    });
    assert_eq!(
        gateway.resolve_gateway_id("groq/model").unwrap().provider(),
        "gateway"
    );
}

#[tokio::test]
async fn local_transport_redirect_cancellation_and_usage_receipts_remain_fenced() {
    let origin = MockServer::start().await;
    let foreign = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(307).insert_header("location", foreign.uri()))
        .mount(&origin)
        .await;
    let model = model(&origin, "model").with_header("api-key", "custom-fixture");
    for stream in [false, true] {
        let error = if stream {
            model.stream(request()).await.err().unwrap()
        } else {
            model.generate_nonstream(request()).await.unwrap_err()
        };
        assert_eq!(error.status_code(), Some(307));
    }
    assert!(foreign.received_requests().await.unwrap().is_empty());
    let calls = origin.received_requests().await.unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].headers.get("api-key").unwrap(), "custom-fixture");
    let token = adam_definitions::context::CancelToken::new();
    token.cancel();
    let mut req = request();
    req.abort = Some(token);
    assert!(matches!(
        model.generate(req.clone()).await,
        Err(ModelError::Aborted)
    ));
    assert!(matches!(
        model.generate_nonstream(req).await,
        Err(ModelError::Aborted)
    ));
    assert_eq!(origin.received_requests().await.unwrap().len(), 2);
    origin.reset().await;
    for (usage, done, verified) in [
        (json!({"prompt_tokens":4,"completion_tokens":8}), true, true),
        (
            json!({"prompt_tokens":4,"completion_tokens":-1}),
            true,
            false,
        ),
        (
            json!({"prompt_tokens":4,"completion_tokens":8}),
            false,
            false,
        ),
    ] {
        origin.reset().await;
        Mock::given(method("POST")).respond_with(ResponseTemplate::new(200).set_body_raw(format!("data: {}\n\n{}",json!({"choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}],"x_groq":{"usage":usage}}),if done {"data: [DONE]\n\n"}else{""}),"text/event-stream")).mount(&origin).await;
        let parts: Vec<_> = model
            .stream(ModelRequest::default())
            .await
            .unwrap()
            .map(|p| p.unwrap())
            .collect()
            .await;
        assert_eq!(
            model
                .verified_terminal_usage(parts.last().unwrap())
                .is_some(),
            verified
        );
    }
}

#[tokio::test]
async fn two_post_application_then_json_journey_recovers_serialized_native_history() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        server.reset().await;
        response(
            &server,
            stream,
            vec![call("resolveDate", "application")],
            "tool_calls",
        )
        .await;
        let mut req = request();
        req.tool_choice = Some(ToolChoice::Tool {
            tool_name: "resolveDate".into(),
        });
        let result = generate(&server, stream, req.clone()).await;
        assert_eq!(result.finish_reason, Some(FinishReason::ToolCalls));
        let GeneratedPart::ToolCall {
            tool_call_id,
            tool_name,
            input,
            provider_metadata,
            ..
        } = result
            .content
            .iter()
            .find(|p| matches!(p, GeneratedPart::ToolCall { .. }))
            .unwrap()
        else {
            unreachable!()
        };
        let history:Vec<ModelMessage>=serde_json::from_value(json!([
            {"role":"user","content":"Find the date."},
            {"role":"assistant","content":[{"type":"tool-call","toolCallId":tool_call_id,"toolName":tool_name,"input":input,"providerOptions":provider_metadata}]},
            {"role":"tool","content":[{"type":"tool-result","toolCallId":tool_call_id,"toolName":tool_name,"output":{"type":"json","value":{"date":"2031-06-17"}}}]}
        ])).unwrap();
        req.messages = serde_json::from_slice(&serde_json::to_vec(&history).unwrap()).unwrap();
        req.tool_choice = Some(ToolChoice::Auto);
        server.reset().await;
        response(
            &server,
            stream,
            vec![call("json", "response")],
            "tool_calls",
        )
        .await;
        let result = generate(&server, stream, req).await;
        assert_eq!(result.text(), "{\"date\":\"2031-06-17\"}");
        assert_eq!(result.finish_reason, Some(FinishReason::Stop));
        let body = body(&server).await;
        assert_eq!(
            body["messages"][1]["tool_calls"][0]["extra_content"],
            json!({"opaque":{"signature":"retained"}})
        );
        assert_eq!(body["messages"][2]["role"], "tool");
        assert_eq!(body["messages"][2]["tool_call_id"], "application");
    }
}

#[tokio::test]
async fn typed_options_cannot_replace_identity_tools_or_usage_and_malformed_values_fail_preflight()
{
    use adam_definitions::agent::Reasoning;
    let server = MockServer::start().await;
    response(&server, true, vec![call("json", "response")], "tool_calls").await;
    let model = model(&server, "openai/gpt-oss-120b");
    let mut req = request();
    req.provider_options=json!({"groq":{"model":"other","messages":[],"tools":[],"response_format":{"type":"text"},"usage":{"prompt_tokens":999},"parallelToolCalls":true,"user":"user","reasoningFormat":"parsed","reasoningEffort":"medium","serviceTier":"flex"}}).as_object().cloned();
    let result = model.generate(req).await.unwrap();
    assert_eq!(result.text(), "{\"date\":\"2031-06-17\"}");
    assert_eq!(result.usage.input_tokens, 4);
    let wire = body(&server).await;
    assert_eq!(wire["model"], "openai/gpt-oss-120b");
    assert_eq!(wire["messages"][0]["content"], "Find the date.");
    assert!(wire.get("usage").is_none());
    assert_eq!(wire["tools"].as_array().unwrap().len(), 2);
    assert_eq!(wire["user"], "user");
    assert_eq!(wire["reasoning_effort"], "medium");
    assert_eq!(wire["service_tier"], "flex");
    for bad in [
        json!({"parallelToolCalls":"yes"}),
        json!({"structuredOutputs":42}),
        json!({"reasoningFormat":"other"}),
        json!({"reasoningEffort":"max"}),
        json!({"serviceTier":false}),
    ] {
        let mut req = request();
        req.provider_options = json!({"groq":bad}).as_object().cloned();
        assert!(matches!(
            model.generate(req).await,
            Err(ModelError::Config(_))
        ));
    }
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
    for (reasoning, effort, warning) in [
        (Reasoning::Minimal, Some("low"), true),
        (Reasoning::Medium, Some("medium"), false),
        (Reasoning::Xhigh, Some("high"), true),
        (Reasoning::None, None, true),
        (Reasoning::Max, None, true),
    ] {
        let mut req = request();
        req.reasoning = Some(reasoning);
        let result = model.generate(req).await.unwrap();
        assert_eq!(body(&server).await["reasoning_effort"].as_str(), effort);
        assert_eq!(
            result.warnings.iter().any(|w| w.contains("reasoning")),
            warning
        );
    }
}
