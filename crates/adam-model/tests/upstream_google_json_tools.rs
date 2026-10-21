//! Exact Google/provider-utils facets of frozen AI #21989 across JSON and SSE.
#![allow(clippy::result_large_err)]
use adam_model::providers::GoogleModel;
use adam_model::{
    FinishReason, GeneratedPart, LanguageModel, ModelRequest, ModelStreamPart, ResponseFormat,
    ToolChoice, ToolSpec,
};
use adam_protocol::ModelMessage;
use futures::StreamExt;
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};
fn request(stream: bool) -> ModelRequest {
    let mut req = ModelRequest::new(vec![ModelMessage::user_text("Find the date.")]);
    req.tools = vec![ToolSpec::function(
        "resolveDate",
        None,
        json!({"type":"object","properties":{}})
            .as_object()
            .unwrap()
            .clone(),
    )];
    req.response_format = Some(ResponseFormat::Json {
        schema:
            json!({"type":"object","properties":{"date":{"type":"string"}},"required":["date"]})
                .as_object()
                .cloned(),
        name: None,
        description: Some("Return the date.".into()),
    });
    req.provider_options = json!({"google":{"stream":stream}}).as_object().cloned();
    req
}
fn function(name: &str, id: &str, args: Value, signature: &str) -> Value {
    json!({"functionCall":{"id":id,"name":name,"args":args},"thoughtSignature":signature})
}
fn response(parts: Vec<Value>, reason: &str) -> Value {
    json!({"responseId":"response","modelVersion":"gemini-fixture","candidates":[{"content":{"role":"model","parts":parts},"finishReason":reason}],"usageMetadata":{"promptTokenCount":4,"candidatesTokenCount":8}})
}
async fn fixture(server: &MockServer, stream: bool, parts: Vec<Value>, reason: &str) {
    let value = response(parts, reason);
    let template = if stream {
        ResponseTemplate::new(200).set_body_raw(format!("data: {value}\n\n"), "text/event-stream")
    } else {
        ResponseTemplate::new(200).set_body_json(value)
    };
    Mock::given(method("POST"))
        .respond_with(template)
        .mount(server)
        .await;
}
async fn body(server: &MockServer, stream: bool, id: &str) -> Value {
    let requests = server.received_requests().await.unwrap();
    let req = requests.last().unwrap();
    assert_eq!(
        req.url.path(),
        format!(
            "/models/{id}:{}",
            if stream {
                "streamGenerateContent"
            } else {
                "generateContent"
            }
        )
    );
    assert_eq!(req.url.query(), if stream { Some("alt=sse") } else { None });
    assert_eq!(req.headers.get("x-goog-api-key").unwrap(), "fixture");
    serde_json::from_slice(&req.body).unwrap()
}
#[tokio::test]
async fn response_tool_suppresses_explanation_and_preserves_json_signature_and_usage() {
    let server = MockServer::start().await;
    for stream in [true, false] {
        server.reset().await;
        fixture(
            &server,
            stream,
            vec![
                json!({"text":"Thinking.","thought":true}),
                json!({"text":"Here is the answer."}),
                function("json", "call-1", json!({"date":"2031-06-17"}), "signature"),
            ],
            "STOP",
        )
        .await;
        let model =
            GoogleModel::new("gemini-2.5-flash-lite", "fixture").with_base_url(server.uri());
        let result = model.generate(request(stream)).await.unwrap();
        assert_eq!(result.text(), "{\"date\":\"2031-06-17\"}");
        assert_eq!(result.finish_reason, Some(FinishReason::Stop));
        assert_eq!(
            (result.usage.input_tokens, result.usage.output_tokens),
            (4, 8)
        );
        assert!(result.content.iter().any(|p|matches!(p,GeneratedPart::Text{provider_metadata:Some(m),..}if m["google"]["thoughtSignature"]=="signature")));
        assert!(
            result
                .content
                .iter()
                .any(|p| matches!(p,GeneratedPart::Reasoning{text,..}if text=="Thinking."))
        );
        assert!(
            !result
                .content
                .iter()
                .any(|p| matches!(p, GeneratedPart::ToolCall { .. }))
        );
        let body = body(&server, stream, "gemini-2.5-flash-lite").await;
        assert!(body["generationConfig"].get("responseMimeType").is_none());
        assert!(body["generationConfig"].get("responseJsonSchema").is_none());
        assert_eq!(body["tools"][0]["functionDeclarations"][1]["name"], "json");
        assert_eq!(body["toolConfig"]["functionCallingConfig"]["mode"], "ANY");
    }
}
#[tokio::test]
async fn source_model_and_choice_matrix_retains_native_auto_and_forced_fallback() {
    let server = MockServer::start().await;
    for stream in [true, false] {
        for id in [
            "gemini-2.5-flash-lite",
            "gemini-3.8-flash",
            "gemini-99-pro-preview",
            "custom-model",
            "prefix.gemini-2.5-flash",
        ] {
            for choice in [
                None,
                Some(ToolChoice::Auto),
                Some(ToolChoice::Required),
                Some(ToolChoice::None),
                Some(ToolChoice::Tool {
                    tool_name: "resolveDate".into(),
                }),
            ] {
                server.reset().await;
                fixture(
                    &server,
                    stream,
                    vec![function(
                        "resolveDate",
                        "application",
                        json!({}),
                        "signature",
                    )],
                    "STOP",
                )
                .await;
                let mut req = request(stream);
                req.tool_choice = choice.clone();
                let result = GoogleModel::new(id, "fixture")
                    .with_base_url(server.uri())
                    .generate(req)
                    .await
                    .unwrap();
                assert_eq!(result.finish_reason, Some(FinishReason::ToolCalls));
                let body = body(&server, stream, id).await;
                let gemini = id.starts_with("gemini-");
                let modern = gemini && !id.starts_with("gemini-2");
                let fallback = gemini
                    && (!modern
                        || matches!(choice, Some(ToolChoice::Required | ToolChoice::Tool { .. })));
                assert_eq!(
                    body["tools"][0]["functionDeclarations"]
                        .as_array()
                        .unwrap()
                        .len(),
                    if fallback { 2 } else { 1 },
                    "{id} {choice:?}"
                );
                assert_eq!(
                    body["generationConfig"].get("responseMimeType").is_none(),
                    fallback
                );
                if fallback && choice == Some(ToolChoice::None) {
                    assert_eq!(
                        body["toolConfig"]["functionCallingConfig"]["allowedFunctionNames"],
                        json!(["json"])
                    );
                }
                if matches!(choice, Some(ToolChoice::Tool { .. })) {
                    assert_eq!(
                        body["toolConfig"]["functionCallingConfig"]["allowedFunctionNames"],
                        json!(["resolveDate"])
                    );
                }
            }
        }
    }
}
#[tokio::test]
async fn mixed_application_order_collision_and_length_preserve_native_calls() {
    let server = MockServer::start().await;
    for stream in [true, false] {
        for app_first in [true, false] {
            for reason in ["STOP", "MAX_TOKENS"] {
                server.reset().await;
                let mut parts = vec![
                    function(
                        "json_2",
                        "response",
                        json!({"date":"2031-06-17"}),
                        "response-signature",
                    ),
                    function("json", "caller", json!({}), "caller-signature"),
                ];
                if app_first {
                    parts.reverse();
                }
                parts.insert(0, json!({"text":"Explanation must disappear."}));
                fixture(&server, stream, parts, reason).await;
                let mut req = request(stream);
                req.tools
                    .push(ToolSpec::function("json", None, Default::default()));
                req.tools
                    .push(ToolSpec::function("json_1", None, Default::default()));
                let result = GoogleModel::new("gemini-2.5-flash-lite", "fixture")
                    .with_base_url(server.uri())
                    .generate(req)
                    .await
                    .unwrap();
                assert_eq!(result.text(), "{\"date\":\"2031-06-17\"}");
                assert_eq!(
                    result.finish_reason,
                    Some(if reason == "STOP" {
                        FinishReason::ToolCalls
                    } else {
                        FinishReason::Length
                    })
                );
                assert!(result.content.iter().any(|p|matches!(p,GeneratedPart::ToolCall{tool_name,provider_metadata:Some(m),..}if tool_name=="json"&&m["google"]["thoughtSignature"]=="caller-signature")));
                assert_eq!(
                    body(&server, stream, "gemini-2.5-flash-lite").await["tools"][0]["functionDeclarations"]
                        [3]["name"],
                    "json_2"
                );
            }
        }
    }
}
#[tokio::test]
async fn empty_response_arguments_keep_call_identity_and_metadata_as_text_events() {
    let server = MockServer::start().await;
    fixture(
        &server,
        true,
        vec![
            json!({"text":"Explanation"}),
            json!({"functionCall":{"name":"json","id":"call-1"},"thoughtSignature":"signature"}),
        ],
        "STOP",
    )
    .await;
    let model = GoogleModel::new("gemini-2.5-flash-lite", "fixture").with_base_url(server.uri());
    let parts: Vec<_> = model
        .stream(request(true))
        .await
        .unwrap()
        .map(|p| p.unwrap())
        .collect()
        .await;
    assert!(
        parts
            .iter()
            .any(|p| matches!(p,ModelStreamPart::TextStart{id,..}if id=="call-1"))
    );
    assert!(
        parts
            .iter()
            .any(|p| matches!(p,ModelStreamPart::TextDelta{id,delta}if id=="call-1"&&delta=="{}"))
    );
    assert!(parts.iter().any(|p|matches!(p,ModelStreamPart::TextEnd{id,provider_metadata:Some(m)}if id=="call-1"&&m["google"]["thoughtSignature"]=="signature")));
    assert!(!parts.iter().any(|p| matches!(
        p,
        ModelStreamPart::ToolInputStart { .. } | ModelStreamPart::ToolCall { .. }
    )));
    assert_eq!(
        model
            .verified_terminal_usage(parts.last().unwrap())
            .unwrap()
            .output_tokens,
        8
    );
}
#[tokio::test]
async fn schema_without_functions_and_plain_json_named_tool_are_not_transformed() {
    let server = MockServer::start().await;
    for stream in [true, false] {
        server.reset().await;
        fixture(
            &server,
            stream,
            vec![
                json!({"text":"Native text."}),
                function("json", "ordinary", json!({}), "signature"),
            ],
            "STOP",
        )
        .await;
        let model =
            GoogleModel::new("gemini-2.5-flash-lite", "fixture").with_base_url(server.uri());
        let mut req = request(stream);
        req.tools.clear();
        model.generate(req).await.unwrap();
        assert_eq!(
            body(&server, stream, "gemini-2.5-flash-lite").await["generationConfig"]["responseMimeType"],
            "application/json"
        );
        let mut req = request(stream);
        req.response_format = None;
        req.tools = vec![ToolSpec::function("json", None, Default::default())];
        let result = model.generate(req).await.unwrap();
        assert_eq!(result.text(), "Native text.");
        assert_eq!(result.finish_reason, Some(FinishReason::ToolCalls));
        assert!(
            result
                .content
                .iter()
                .any(|p| matches!(p,GeneratedPart::ToolCall{tool_name,..}if tool_name=="json"))
        );
    }
}

#[tokio::test]
async fn string_array_and_hosted_calls_keep_response_text_and_only_local_calls_affect_finish() {
    let server = MockServer::start().await;
    for stream in [true, false] {
        for input in [
            json!("{\"date\":\"2031-06-17\"}"),
            json!([{"date":"2031-06-17"}]),
            json!({}),
        ] {
            server.reset().await;
            fixture(
                &server,
                stream,
                vec![
                    json!({"executableCode":{"language":"PYTHON","code":"print('ok')"}}),
                    json!({"codeExecutionResult":{"outcome":"OUTCOME_OK","output":"ok"}}),
                    function("json", "response", input.clone(), "signature"),
                ],
                "STOP",
            )
            .await;
            let model = GoogleModel::new("gemini-3.8-flash", "fixture").with_base_url(server.uri());
            let mut req = request(stream);
            req.tool_choice = Some(ToolChoice::Required);
            if input.is_array() {
                req.response_format = Some(ResponseFormat::Json { schema: json!({"type":"array","items":{"type":"object","properties":{"date":{"type":"string"}}}}).as_object().cloned(), name: None, description: None });
            }
            let result = model.generate(req).await.unwrap();
            let expected = input
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|| input.to_string());
            assert_eq!(result.text(), expected);
            assert_eq!(result.finish_reason, Some(FinishReason::Stop));
            assert!(result.content.iter().any(|part| matches!(
                part,
                GeneratedPart::ToolCall {
                    provider_executed: true,
                    ..
                }
            )));
            assert!(!result.content.iter().any(|part| matches!(
                part,
                GeneratedPart::ToolCall {
                    provider_executed: false,
                    ..
                }
            )));
        }
    }
}
#[tokio::test]
async fn json_route_keeps_foreign_origin_credentials_cancellation_and_receipt_fences() {
    let origin = MockServer::start().await;
    let foreign = MockServer::start().await;
    for vertex in [false, true] {
        origin.reset().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(307).insert_header("location", foreign.uri()))
            .mount(&origin)
            .await;
        let model = if vertex {
            GoogleModel::new("gemini-2.5-flash-lite", "fixture").with_vertex_base_url(origin.uri())
        } else {
            GoogleModel::new("gemini-2.5-flash-lite", "fixture").with_base_url(origin.uri())
        };
        let error = model.generate_nonstream(request(false)).await.unwrap_err();
        assert_eq!(error.status_code(), Some(307));
        assert!(foreign.received_requests().await.unwrap().is_empty());
        let calls = origin.received_requests().await.unwrap();
        let req = &calls[0];
        if vertex {
            assert_eq!(req.headers.get("authorization").unwrap(), "Bearer fixture");
            assert!(req.headers.get("x-goog-api-key").is_none());
        } else {
            assert_eq!(req.headers.get("x-goog-api-key").unwrap(), "fixture");
            assert!(req.headers.get("authorization").is_none());
        }
        assert_eq!(req.url.query(), None);
        let token = adam_definitions::context::CancelToken::new();
        token.cancel();
        let mut req = request(false);
        req.abort = Some(token);
        assert!(matches!(
            model.generate_nonstream(req).await,
            Err(adam_model::ModelError::Aborted)
        ));
        assert_eq!(origin.received_requests().await.unwrap().len(), 1);
    }
    let model = GoogleModel::new("gemini-2.5-flash-lite", "fixture").with_base_url(origin.uri());
    for value in [
        json!({"candidates":[{"content":{"parts":[]}}],"usageMetadata":{"promptTokenCount":4,"candidatesTokenCount":8}}),
        json!({"candidates":[{"finishReason":"STOP","content":{"parts":[]}}]}),
    ] {
        origin.reset().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(value))
            .mount(&origin)
            .await;
        let result = model.generate_nonstream(request(false)).await.unwrap();
        assert_ne!(
            result
                .provider_metadata
                .as_ref()
                .and_then(|m| m.get("adam.verifiedTerminalUsage")),
            Some(&json!(true))
        );
    }
    origin.reset().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_raw("{broken", "application/json"))
        .mount(&origin)
        .await;
    assert!(matches!(
        model.generate_nonstream(request(false)).await,
        Err(adam_model::ModelError::Parse { .. })
    ));
}

#[tokio::test]
async fn response_tool_mode_omits_conversation_but_keeps_reasoning_and_provider_errors() {
    let server = MockServer::start().await;
    let value = response(
        vec![
            json!({"text":"Thinking.","thought":true}),
            json!({"text":"Do not expose this explanation."}),
        ],
        "",
    );
    let body = format!(
        "data: {value}\n\ndata: {}\n\n",
        json!({"error":{"status":"OVERLOADED","message":"provider error"}})
    );
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(body, "text/event-stream"))
        .mount(&server)
        .await;
    let model = GoogleModel::new("gemini-2.5-flash-lite", "fixture").with_base_url(server.uri());
    let parts: Vec<_> = model
        .stream(request(true))
        .await
        .unwrap()
        .map(|p| p.unwrap())
        .collect()
        .await;
    assert!(
        parts
            .iter()
            .any(|p| matches!(p,ModelStreamPart::ReasoningDelta{delta,..}if delta=="Thinking."))
    );
    assert!(parts.iter().any(|p|matches!(p,ModelStreamPart::Error{message,error_type:Some(kind)}if message=="provider error"&&kind=="OVERLOADED")));
    assert!(!parts.iter().any(|p| matches!(
        p,
        ModelStreamPart::TextStart { .. }
            | ModelStreamPart::TextDelta { .. }
            | ModelStreamPart::TextEnd { .. }
    )));
    assert!(matches!(
        parts.last(),
        Some(ModelStreamPart::Finish {
            finish_reason: FinishReason::Error,
            ..
        })
    ));
    assert!(
        model
            .verified_terminal_usage(parts.last().unwrap())
            .is_none()
    );
}
