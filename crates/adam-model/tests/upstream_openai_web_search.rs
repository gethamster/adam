//! AI #22330/#22346: hosted search status and stateless context replay.
#![allow(clippy::result_large_err)]
use adam_model::providers::OpenAiResponsesModel;
use adam_model::{GeneratedPart, LanguageModel, ModelRequest, ToolSpec};
use adam_protocol::JsonObject;
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};
fn tool(name: &str, id: &str) -> ToolSpec {
    ToolSpec::Provider {
        name: name.into(),
        id: id.into(),
        args: Default::default(),
        provider_options: None,
    }
}
fn request(messages: Value, store: bool, name: &str, id: &str) -> ModelRequest {
    let mut request = ModelRequest::new(serde_json::from_value(messages).unwrap());
    request.tools = vec![tool(name, id)];
    request.provider_options = Some(JsonObject::from_iter([(
        "openai".into(),
        json!({"store":store}),
    )]));
    request
}
#[tokio::test]
async fn streamed_search_failures_and_incomplete_results_are_errors_for_both_custom_variants() {
    let server = MockServer::start().await;
    for (id, name) in [
        ("openai.web_search", "search"),
        ("openai.web_search_preview", "preview"),
    ] {
        for status in ["completed", "failed", "incomplete"] {
            for action in [None, Some(json!({"type":"search","query":"AI SDK"}))] {
                server.reset().await;
                let mut item = json!({"id":"ws","type":"web_search_call","status":status});
                if let Some(action) = action.clone() {
                    item["action"] = action;
                }
                let frames = [
                    json!({"type":"response.output_item.added","item":{"id":"ws","type":"web_search_call","status":"in_progress"}}),
                    json!({"type":"response.output_item.done","item":item}),
                    json!({"type":"response.completed","response":{"id":"resp","usage":{"input_tokens":1,"output_tokens":1}}}),
                ];
                Mock::given(method("POST"))
                    .respond_with(
                        ResponseTemplate::new(200).set_body_raw(
                            frames
                                .into_iter()
                                .map(|frame| format!("data: {frame}\n\n"))
                                .collect::<String>(),
                            "text/event-stream",
                        ),
                    )
                    .mount(&server)
                    .await;
                let result = OpenAiResponsesModel::new("gpt-6-sol", "fixture")
                    .with_base_url(server.uri())
                    .generate(request(
                        json!([{"role":"user","content":"search"}]),
                        false,
                        name,
                        id,
                    ))
                    .await
                    .unwrap();
                assert_eq!(result.content.len(), 2);
                let GeneratedPart::ToolCall {
                    tool_name,
                    input,
                    provider_executed,
                    ..
                } = &result.content[0]
                else {
                    panic!("search call missing")
                };
                assert_eq!(tool_name, name);
                assert_eq!(input, &json!({}));
                assert!(*provider_executed);
                let GeneratedPart::ToolResult {
                    tool_name,
                    result,
                    is_error,
                    ..
                } = &result.content[1]
                else {
                    panic!("search result missing")
                };
                assert_eq!(tool_name, name);
                assert_eq!(*is_error, status != "completed");
                assert_eq!(
                    result,
                    &if status != "completed" {
                        json!({"status":status})
                    } else if action.is_some() {
                        json!({"action":{"type":"search","query":"AI SDK"}})
                    } else {
                        json!({})
                    }
                );
            }
        }
    }
}
#[test]
fn stateless_search_results_reconstruct_sources_page_actions_and_provider_item_identity() {
    for (id, name) in [
        ("openai.web_search", "search"),
        ("openai.web_search_preview", "preview"),
    ] {
        for (result, action) in [
            (
                json!({"action":{"type":"search","query":"AI","queries":["AI","SDK"],"unknown":"omit"},"sources":[{"type":"url","url":"https://ai-sdk.dev","extra":true},{"type":"api","name":"catalog"}]}),
                json!({"type":"search","query":"AI","queries":["AI","SDK"],"sources":[{"type":"url","url":"https://ai-sdk.dev"},{"type":"api","name":"catalog"}]}),
            ),
            (
                json!({"action":{"type":"openPage","url":"https://ai-sdk.dev/docs"}}),
                json!({"type":"open_page","url":"https://ai-sdk.dev/docs"}),
            ),
            (
                json!({"action":{"type":"findInPage","url":"https://ai-sdk.dev/docs","pattern":"streamText"}}),
                json!({"type":"find_in_page","url":"https://ai-sdk.dev/docs","pattern":"streamText"}),
            ),
        ] {
            let messages = json!([{"role":"assistant","content":[{"type":"text","text":"Before"},{"type":"tool-call","toolCallId":"call","toolName":name,"input":{},"providerExecuted":true},{"type":"tool-result","toolCallId":"call","toolName":name,"output":{"type":"json","value":result},"providerOptions":{"openai":{"itemId":"ws-original"}}},{"type":"text","text":"After"}]}]);
            let model = OpenAiResponsesModel::new("gpt-6-sol", "fixture");
            let body = model
                .build_body(&request(messages.clone(), false, name, id))
                .unwrap();
            assert_eq!(
                body["input"][1],
                json!({"type":"web_search_call","id":"ws-original","status":"completed","action":action})
            );
            assert_eq!(body["input"].as_array().unwrap().len(), 3);
            let stored = model
                .build_body(&request(messages, true, name, id))
                .unwrap();
            assert_eq!(
                stored["input"][1],
                json!({"type":"item_reference","id":"ws-original"})
            );
        }
    }
}
#[tokio::test]
async fn unreplayable_results_warn_and_never_become_successful_searches_or_function_outputs() {
    let server = MockServer::start().await;
    Mock::given(method("POST")).respond_with(ResponseTemplate::new(200).set_body_raw("data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":1,\"output_tokens\":0}}}\n\n","text/event-stream")).mount(&server).await;
    for value in [
        json!({}),
        json!({"action":{"type":"search","query":42}}),
        json!({"action":{"type":"search"},"sources":[{"type":"url","url":42}]}),
    ] {
        let req = request(
            json!([{"role":"assistant","content":[{"type":"tool-result","toolCallId":"ws","toolName":"search","output":{"type":"json","value":value}}]}]),
            false,
            "search",
            "openai.web_search",
        );
        let model = OpenAiResponsesModel::new("gpt-6-sol", "fixture").with_base_url(server.uri());
        assert_eq!(model.build_body(&req).unwrap()["input"], json!([]));
        let result = model.generate(req).await.unwrap();
        assert_eq!(result.warnings.len(), 1);
    }
}

#[test]
fn native_hosted_search_options_map_only_valid_provider_fields() {
    let mut req = request(
        json!([{"role":"user","content":"search"}]),
        false,
        "search",
        "openai.web_search",
    );
    let ToolSpec::Provider { args, .. } = &mut req.tools[0] else {
        unreachable!()
    };
    *args=serde_json::from_value(json!({"externalWebAccess":false,"searchContextSize":"high","filters":{"allowedDomains":["example.com"],"blockedDomains":["blocked.example"],"private":"omit"},"userLocation":{"type":"approximate","country":"US","timezone":"America/Los_Angeles","private":"omit"},"type":"function","private":"omit"})).unwrap();
    let model = OpenAiResponsesModel::new("gpt-6-sol", "fixture");
    assert_eq!(
        model.build_body(&req).unwrap()["tools"][0],
        json!({"type":"web_search","external_web_access":false,"search_context_size":"high","filters":{"allowed_domains":["example.com"],"blocked_domains":["blocked.example"]},"user_location":{"type":"approximate","country":"US","timezone":"America/Los_Angeles"}})
    );
    for bad in [
        json!({"externalWebAccess":"yes"}),
        json!({"searchContextSize":"huge"}),
        json!({"filters":{"allowedDomains":[42]}}),
        json!({"userLocation":{"type":"precise"}}),
    ] {
        let ToolSpec::Provider { args, .. } = &mut req.tools[0] else {
            unreachable!()
        };
        *args = serde_json::from_value(bad).unwrap();
        assert!(model.build_body(&req).is_err());
    }
}

#[test]
fn existing_native_wire_option_spellings_remain_compatible_without_allowing_conflicts() {
    let model = OpenAiResponsesModel::new("gpt-6-sol", "fixture");
    let mut req = request(
        json!([{"role":"user","content":"search"}]),
        false,
        "search",
        "openai.web_search",
    );
    let ToolSpec::Provider { args, .. } = &mut req.tools[0] else {
        unreachable!()
    };
    *args=serde_json::from_value(json!({"external_web_access":false,"search_context_size":"low","filters":{"allowed_domains":["example.com"]},"user_location":{"type":"approximate","country":"US"}})).unwrap();
    assert_eq!(
        model.build_body(&req).unwrap()["tools"][0],
        json!({"type":"web_search","external_web_access":false,"search_context_size":"low","filters":{"allowed_domains":["example.com"]},"user_location":{"type":"approximate","country":"US"}})
    );
    let ToolSpec::Provider { args, .. } = &mut req.tools[0] else {
        unreachable!()
    };
    args.insert("externalWebAccess".into(), json!(true));
    assert!(model.build_body(&req).is_err());
}

#[tokio::test]
async fn completed_search_item_without_added_frame_fences_retry_classification() {
    use futures::StreamExt;
    let frames = [
        json!({"type":"response.output_item.done","item":{"type":"web_search_call","id":"ws","status":"completed","action":{"type":"search","query":"AI"}}}),
        json!({"type":"error","error":{"type":"server_error","code":null,"message":"later failure"}}),
    ];
    let stream = adam_model::providers::openai_responses::parse_responses_stream(
        futures::stream::iter(frames.into_iter().map(|frame| {
            Ok(adam_model::sse::SseEvent {
                data: frame.to_string(),
                ..Default::default()
            })
        })),
        None,
    );
    let parts: Vec<_> = stream.collect().await;
    assert!(
        parts
            .iter()
            .any(|part| matches!(part, Ok(adam_model::ModelStreamPart::ToolResult { .. })))
    );
    let error = parts.into_iter().find_map(Result::err).unwrap();
    assert_eq!(error.status_code(), None);
}

#[tokio::test]
async fn generated_hosted_search_survives_serialization_and_next_actual_http_request() {
    let server = MockServer::start().await;
    let action = json!({"type":"search","query":"AI SDK","sources":[{"type":"url","url":"https://ai-sdk.dev"}]});
    let frames = [
        json!({"type":"response.output_item.added","item":{"type":"web_search_call","id":"ws","status":"in_progress"}}),
        json!({"type":"response.output_item.done","item":{"type":"web_search_call","id":"ws","status":"completed","action":action}}),
        json!({"type":"response.completed","response":{"usage":{"input_tokens":1,"output_tokens":1}}}),
    ];
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(
                frames
                    .into_iter()
                    .map(|frame| format!("data: {frame}\n\n"))
                    .collect::<String>(),
                "text/event-stream",
            ),
        )
        .mount(&server)
        .await;
    let model = OpenAiResponsesModel::new("gpt-6-sol", "fixture").with_base_url(server.uri());
    let generated = model
        .generate(request(
            json!([{"role":"user","content":"search"}]),
            false,
            "search",
            "openai.web_search",
        ))
        .await
        .unwrap();
    let parts:Vec<Value>=generated.content.into_iter().map(|part|match part {
        GeneratedPart::ToolCall {tool_call_id,tool_name,input,provider_executed,..}=>json!({"type":"tool-call","toolCallId":tool_call_id,"toolName":tool_name,"input":input,"providerExecuted":provider_executed}),
        GeneratedPart::ToolResult {tool_call_id,tool_name,result,is_error}=>json!({"type":"tool-result","toolCallId":tool_call_id,"toolName":tool_name,"output":{"type":if is_error{"error-json"}else{"json"},"value":result},"providerExecuted":true}),
        _=>panic!("unexpected generated part"),
    }).collect();
    let bytes = serde_json::to_vec(
        &json!([{"role":"assistant","content":parts},{"role":"user","content":"continue"}]),
    )
    .unwrap();
    let restored: Vec<adam_protocol::ModelMessage> = serde_json::from_slice(&bytes).unwrap();
    let mut next = request(json!([]), false, "search", "openai.web_search");
    next.messages = restored;
    let result = model.generate(next).await.unwrap();
    assert!(result.warnings.is_empty());
    let calls = server.received_requests().await.unwrap();
    assert_eq!(calls.len(), 2);
    let body: Value = serde_json::from_slice(&calls[1].body).unwrap();
    assert_eq!(
        body["input"][0],
        json!({"type":"web_search_call","id":"ws","status":"completed","action":action})
    );
    assert_eq!(body["input"].as_array().unwrap().len(), 2);
}

#[test]
fn hosted_search_sources_are_requested_without_overwriting_authored_includes() {
    let model = OpenAiResponsesModel::new("gpt-6-sol", "fixture");
    for id in ["openai.web_search", "openai.web_search_preview"] {
        for include in [
            Value::Null,
            json!([]),
            json!(["file_search_call.results"]),
            json!(["web_search_call.action.sources"]),
        ] {
            let mut req = request(json!([]), false, "custom_search", id);
            req.provider_options.as_mut().unwrap()["openai"]["include"] = include.clone();
            let body = model.build_body(&req).unwrap();
            let includes = body["include"].as_array().unwrap();
            assert_eq!(
                includes
                    .iter()
                    .filter(|v| *v == "web_search_call.action.sources")
                    .count(),
                1
            );
            if include == json!(["file_search_call.results"]) {
                assert_eq!(includes[0], "file_search_call.results");
            }
        }
        let mut invalid = request(json!([]), false, "custom_search", id);
        invalid.provider_options.as_mut().unwrap()["openai"]["include"] = json!("not-an-array");
        assert!(model.build_body(&invalid).is_err());
    }
}

#[tokio::test]
async fn json_custom_search_results_replay_after_serialization_for_both_variants() {
    let server = MockServer::start().await;
    for id in ["openai.web_search", "openai.web_search_preview"] {
        server.reset().await;
        let action = json!({"type":"search","query":"AI SDK","sources":[{"type":"url","url":"https://ai-sdk.dev"}]});
        Mock::given(method("POST")).respond_with(ResponseTemplate::new(200).set_body_json(json!({"status":"completed","output":[{"type":"web_search_call","id":"ws","status":"completed","action":action}],"usage":{"input_tokens":1,"output_tokens":1}}))).mount(&server).await;
        let mut first = request(
            json!([{"role":"user","content":"search"}]),
            false,
            "webSearch",
            id,
        );
        first.provider_options.as_mut().unwrap()["openai"]["stream"] = json!(false);
        let model = OpenAiResponsesModel::new("gpt-6-sol", "fixture").with_base_url(server.uri());
        let generated = model.generate(first).await.unwrap();
        let parts:Vec<Value>=generated.content.into_iter().map(|part|match part {
            GeneratedPart::ToolCall{tool_call_id,tool_name,input,provider_executed,..}=>json!({"type":"tool-call","toolCallId":tool_call_id,"toolName":tool_name,"input":input,"providerExecuted":provider_executed}),
            GeneratedPart::ToolResult{tool_call_id,tool_name,result,is_error:false}=>json!({"type":"tool-result","toolCallId":tool_call_id,"toolName":tool_name,"output":{"type":"json","value":result},"providerExecuted":true}),
            _=>panic!("unexpected search output"),
        }).collect();
        let restored: Vec<adam_protocol::ModelMessage> = serde_json::from_slice(
            &serde_json::to_vec(
                &json!([{"role":"assistant","content":parts},{"role":"user","content":"continue"}]),
            )
            .unwrap(),
        )
        .unwrap();
        let mut next = request(json!([]), false, "webSearch", id);
        next.messages = restored;
        next.provider_options.as_mut().unwrap()["openai"]["stream"] = json!(false);
        assert!(model.generate(next).await.unwrap().warnings.is_empty());
        let calls = server.received_requests().await.unwrap();
        assert_eq!(calls.len(), 2);
        let body: Value = serde_json::from_slice(&calls[1].body).unwrap();
        assert_eq!(
            body["input"][0],
            json!({"type":"web_search_call","id":"ws","status":"completed","action":action})
        );
        assert_eq!(body["stream"], false);
    }
}
