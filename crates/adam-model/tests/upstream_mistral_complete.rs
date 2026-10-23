//! Native Chat portability from frozen vercel/ai 4022ccf; no paid provider calls.
#![allow(clippy::result_large_err)]
use adam_definitions::agent::Reasoning;
use adam_model::{
    FinishReason, GeneratedPart, LanguageModel, ModelRequest, ToolChoice, ToolSpec,
    providers::MistralChatModel,
};
use adam_protocol::ModelMessage;
use serde_json::{Value, json};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

fn model(server: &MockServer) -> MistralChatModel {
    MistralChatModel::new("magistral-small-latest", "fixture").with_base_url(server.uri())
}
fn history(value: Value) -> Vec<ModelMessage> {
    serde_json::from_value(value).unwrap()
}
fn tool_request() -> ModelRequest {
    let mut r = ModelRequest::new(history(json!([
        {"role":"user","content":[{"type":"image","image":{"type":"url","url":"https://example.invalid/p.png"},"mediaType":"image/png"},{"type":"file","data":"cGRm","mediaType":"application/pdf"}]},
        {"role":"assistant","content":[{"type":"reasoning","text":"think"},{"type":"text","text":"checking"},{"type":"tool-call","toolCallId":"call1","toolName":"lookup","input":{"q":"hi"}}]},
        {"role":"tool","content":[{"type":"tool-result","toolCallId":"call1","toolName":"lookup","output":{"type":"error-json","value":{"error":"missing"}}}]},
        {"role":"assistant","content":"continue"}
    ])));
    r.tools = vec![ToolSpec::function(
        "lookup",
        Some("Look up".into()),
        serde_json::from_value(json!({"type":"object"})).unwrap(),
    )];
    r.tool_choice = Some(ToolChoice::Required);
    r.reasoning = Some(Reasoning::Max);
    r.provider_options = json!({"mistral":{"safePrompt":true,"parallelToolCalls":false,"documentImageLimit":2,"documentPageLimit":3,"promptCacheKey":"prefix","model":"evil","messages":[],"reasoning_effort":"evil"}}).as_object().cloned();
    r
}
#[test]
fn native_history_tools_options_and_reasoning_use_mistral_wire_shapes() {
    let r = tool_request();
    let saved = serde_json::to_value(&r.messages).unwrap();
    let body = MistralChatModel::new("magistral-small-latest", "fixture")
        .build_body(&r)
        .unwrap();
    assert_eq!(body["model"], "magistral-small-latest");
    assert_eq!(body["safe_prompt"], true);
    assert_eq!(body["reasoning_effort"], "high");
    assert_eq!(body["parallel_tool_calls"], false);
    assert_eq!(body["document_image_limit"], 2);
    assert_eq!(body["document_page_limit"], 3);
    assert_eq!(body["prompt_cache_key"], "prefix");
    assert_eq!(body["tool_choice"], "any");
    assert_eq!(
        body["tools"][0],
        json!({"type":"function","function":{"name":"lookup","description":"Look up","parameters":{"type":"object"}}})
    );
    assert_eq!(
        body["messages"][0]["content"],
        json!([{"type":"image_url","image_url":"https://example.invalid/p.png"},{"type":"document_url","document_url":"data:application/pdf;base64,cGRm"}])
    );
    assert_eq!(
        body["messages"][1]["content"],
        json!([{"type":"thinking","thinking":[{"type":"text","text":"think"}],"closed":true},{"type":"text","text":"checking"}])
    );
    assert_eq!(
        body["messages"][1]["tool_calls"][0],
        json!({"id":"call1","type":"function","function":{"name":"lookup","arguments":"{\"q\":\"hi\"}"}})
    );
    assert_eq!(
        body["messages"][2],
        json!({"role":"tool","name":"lookup","tool_call_id":"call1","content":"{\"error\":\"missing\"}"})
    );
    assert_eq!(body["messages"][3]["prefix"], true);
    assert_eq!(serde_json::to_value(&r.messages).unwrap(), saved);
}
#[test]
fn native_reasoning_explicit_option_precedence_and_nonreasoning_model_omission() {
    for reasoning in [
        Reasoning::None,
        Reasoning::Minimal,
        Reasoning::Low,
        Reasoning::Medium,
        Reasoning::High,
        Reasoning::Xhigh,
        Reasoning::Max,
        Reasoning::ProviderDefault,
    ] {
        let mut r = ModelRequest {
            reasoning: Some(reasoning),
            ..Default::default()
        };
        let body = MistralChatModel::new("future-model", "fixture")
            .build_body(&r)
            .unwrap();
        assert_eq!(
            body.get("reasoning_effort").and_then(Value::as_str),
            match reasoning {
                Reasoning::ProviderDefault => None,
                Reasoning::None => Some("none"),
                _ => Some("high"),
            }
        );
        r.provider_options = json!({"mistral":{"reasoningEffort":"none"}})
            .as_object()
            .cloned();
        assert_eq!(
            MistralChatModel::new("future-model", "fixture")
                .build_body(&r)
                .unwrap()["reasoning_effort"],
            "none"
        );
        assert!(
            MistralChatModel::new("mistral-large-latest", "fixture")
                .build_body(&r)
                .unwrap()
                .get("reasoning_effort")
                .is_none()
        );
    }
}
async fn serve(server: &MockServer, frames: &[Value], stream: bool) {
    // The source schemas require choice indices and a usage total on actual wire receipts.
    let frames = frames
        .iter()
        .cloned()
        .map(|mut value| {
            if let Some(choices) = value["choices"].as_array_mut() {
                for (index, choice) in choices.iter_mut().enumerate() {
                    choice["index"] = json!(index);
                }
            }
            if let Some(usage) = value.get_mut("usage").and_then(Value::as_object_mut) {
                let total = usage["prompt_tokens"].as_i64().unwrap_or(0)
                    + usage["completion_tokens"].as_i64().unwrap_or(0);
                usage.entry("total_tokens").or_insert(json!(total));
            }
            if !stream {
                value["object"] = json!("chat.completion");
            }
            value
        })
        .collect::<Vec<_>>();
    let response = if stream {
        ResponseTemplate::new(200).set_body_raw(
            frames
                .iter()
                .map(|v| format!("data: {v}\n\n"))
                .collect::<String>()
                + "data: [DONE]\n\n",
            "text/event-stream",
        )
    } else {
        ResponseTemplate::new(200).set_body_json(&frames[0])
    };
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(response)
        .mount(server)
        .await;
}
#[tokio::test]
async fn native_json_and_stream_content_reasoning_tools_and_usage_complete() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        server.reset().await;
        let content = json!([{"type":"text","text":"before"},{"type":"thinking","thinking":[{"type":"text","text":"because"}]},{"type":"text","text":"after"},{"type":"reference","reference_ids":["source",1]},{"type":"image_url","image_url":{"url":"https://example.invalid/p","detail":null}}]);
        let calls = json!([{"index":0,"id":"tool1","function":{"name":"lookup","arguments":"{\"q\":\"hi\"}"}}]);
        let choice = if stream {
            json!({"delta":{"content":content,"tool_calls":calls},"finish_reason":"tool_calls"})
        } else {
            json!({"message":{"role":"assistant","content":content,"tool_calls":calls},"finish_reason":"tool_calls"})
        };
        serve(&server,&[json!({"id":"receipt","model":"magistral-small-latest","choices":[choice],"usage":{"prompt_tokens":10,"completion_tokens":4,"total_tokens":14,"num_cached_tokens":3,"prompt_tokens_details":{"cached_tokens":2},"completion_tokens_details":{"reasoning_tokens":1}}})],stream).await;
        let result = if stream {
            model(&server).generate(tool_request()).await
        } else {
            model(&server).generate_nonstream(tool_request()).await
        }
        .unwrap();
        assert_eq!(result.text(), "beforeafter");
        assert!(matches!(&result.content[0], GeneratedPart::Text{text,..} if text=="before"));
        assert!(matches!(&result.content[1], GeneratedPart::Reasoning{text,..} if text=="because"));
        assert!(matches!(&result.content[2], GeneratedPart::Text{text,..} if text=="after"));
        assert!(
            matches!(result.tool_calls().next(), Some(GeneratedPart::ToolCall{tool_call_id,tool_name,input,..}) if tool_call_id=="tool1"&&tool_name=="lookup"&&input==&json!({"q":"hi"}))
        );
        assert_eq!(result.finish_reason, Some(FinishReason::ToolCalls));
        assert_eq!(
            (
                result.usage.input_tokens,
                result.usage.cache_read_tokens,
                result.usage.output_tokens,
                result.usage.reasoning_tokens
            ),
            (7, 3, 4, 1)
        );
        assert_eq!(
            result.provider_metadata.unwrap()["adam.verifiedTerminalUsage"],
            true
        );
    }
}
#[tokio::test]
async fn native_stream_parallel_fragmented_tools_remain_correlated() {
    let server = MockServer::start().await;
    serve(&server,&[
      json!({"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"a","function":{"name":"one","arguments":"{\"x\":"}},{"index":1,"id":"b","function":{"name":"two","arguments":"{"}}]}}]}),
      json!({"choices":[{"index":0,"delta":{"tool_calls":[{"index":1,"function":{"arguments":"\"y\":2}"}},{"index":0,"function":{"arguments":"1}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":2,"completion_tokens":1}})
    ],true).await;
    let r = model(&server)
        .generate(ModelRequest::default())
        .await
        .unwrap();
    let calls = r.tool_calls().collect::<Vec<_>>();
    assert_eq!(calls.len(), 2);
    assert!(
        matches!(calls[0],GeneratedPart::ToolCall{tool_call_id,input,..} if tool_call_id=="a"&&input==&json!({"x":1}))
    );
    assert!(
        matches!(calls[1],GeneratedPart::ToolCall{tool_call_id,input,..} if tool_call_id=="b"&&input==&json!({"y":2}))
    );
}

#[test]
fn native_tool_choices_and_outputs_match_upstream() {
    let model = MistralChatModel::new("model", "fixture");
    let mut r = tool_request();
    for (choice, wire, names) in [
        (None, "", vec!["lookup"]),
        (Some(ToolChoice::Auto), "auto", vec!["lookup"]),
        (Some(ToolChoice::None), "none", vec!["lookup"]),
        (
            Some(ToolChoice::Tool {
                tool_name: "lookup".into(),
            }),
            "any",
            vec!["lookup"],
        ),
        (
            Some(ToolChoice::Tool {
                tool_name: "absent".into(),
            }),
            "any",
            vec![],
        ),
    ] {
        r.tool_choice = choice;
        let b = model.build_body(&r).unwrap();
        if wire.is_empty() {
            assert!(b.get("tool_choice").is_none());
        } else {
            assert_eq!(b["tool_choice"], wire);
        }
        assert_eq!(
            b["tools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|t| t["function"]["name"].as_str().unwrap())
                .collect::<Vec<_>>(),
            names
        );
    }
    r.tools.clear();
    let b = model.build_body(&r).unwrap();
    assert!(b.get("parallel_tool_calls").is_none());
    assert!(b.get("tool_choice").is_none());
    for (output, expected) in [
        (json!({"type":"text","value":"ok"}), "ok"),
        (json!({"type":"error-text","value":"error"}), "error"),
        (json!({"type":"json","value":{"ok":true}}), "{\"ok\":true}"),
        (
            json!({"type":"execution-denied"}),
            "Tool call execution denied.",
        ),
        (
            json!({"type":"execution-denied","reason":"denied"}),
            "denied",
        ),
        (
            json!({"type":"content","value":[{"type":"text","text":"part"}]}),
            "[{\"type\":\"text\",\"text\":\"part\"}]",
        ),
    ] {
        r.messages = history(
            json!([{"role":"assistant","content":[{"type":"text","text":"one"},{"type":"text","text":"two"},{"type":"tool-approval-request","approvalId":"a","toolCallId":"c"}]},{"role":"tool","content":[{"type":"tool-approval-response","approvalId":"a","approved":true},{"type":"tool-result","toolCallId":"c","toolName":"lookup","output":output}]}]),
        );
        let b = model.build_body(&r).unwrap();
        assert_eq!(b["messages"][0]["content"], "onetwo");
        assert!(b["messages"][0].get("prefix").is_none());
        assert_eq!(b["messages"][1]["content"], expected);
    }
}
#[test]
fn native_materialized_media_variants_and_invalid_boundaries() {
    use adam_protocol::{FileData, UserContentPart, UserMessageContent};
    let model = MistralChatModel::new("model", "fixture");
    let r = ModelRequest::new(vec![ModelMessage::User {
        content: UserMessageContent::Parts(vec![
            UserContentPart::Image {
                image: FileData::Bytes(vec![1, 2, 3]),
                media_type: None,
                provider_options: None,
            },
            UserContentPart::File {
                data: FileData::Url("https://example.invalid/file.pdf".parse().unwrap()),
                media_type: "application/pdf".into(),
                filename: Some("a.pdf".into()),
                provider_options: None,
            },
        ]),
        kind: None,
        metadata: None,
        provider_options: None,
    }]);
    let b = model.build_body(&r).unwrap();
    assert_eq!(
        b["messages"][0]["content"][0]["image_url"],
        "data:image/png;base64,AQID"
    );
    assert_eq!(
        b["messages"][0]["content"][1]["document_url"],
        "https://example.invalid/file.pdf"
    );
    for data in [
        json!({"type":"url","url":"file:///private/secret"}),
        json!({"type":"data","data":{"type":"reference","reference":"secret"}}),
        json!({"type":"text","text":"secret"}),
    ] {
        let r = ModelRequest::new(history(
            json!([{"role":"user","content":[{"type":"file","mediaType":"application/pdf","data":data}]}]),
        ));
        assert_eq!(model.build_body(&r).unwrap_err().tag(), "config");
    }
    for part in [
        json!({"type":"custom","kind":"unrecognized"}),
        json!({"type":"file","data":"abc","mediaType":"image/png"}),
        json!({"type":"tool-result","toolCallId":"c","toolName":"lookup","output":{"type":"text","value":"x"}}),
    ] {
        let r = ModelRequest::new(history(json!([{"role":"assistant","content":[part]}])));
        assert_eq!(model.build_body(&r).unwrap_err().tag(), "config");
    }
    for options in [
        json!({"safePrompt":null}),
        json!({"documentImageLimit":false}),
        json!({"parallelToolCalls":1}),
        json!({"promptCacheKey":7}),
        json!({"reasoningEffort":null}),
        json!({"stream":"no"}),
    ] {
        let r = ModelRequest {
            provider_options: json!({"mistral":options}).as_object().cloned(),
            ..Default::default()
        };
        assert_eq!(model.build_body(&r).unwrap_err().tag(), "config");
    }
}
#[tokio::test]
async fn native_malformed_parts_and_tool_shapes_fail_before_certification() {
    let server = MockServer::start().await;
    for content in [
        json!({}),
        json!([{"type":"text","text":1}]),
        json!([{"type":"thinking","thinking":[{"type":"other","text":"x"}]}]),
        json!([{"type":"reference","reference_ids":[{}]}]),
        json!([{"type":"image_url","image_url":{"url":"a"}}]),
        json!([{"type":"unknown"}]),
    ] {
        for stream in [false, true] {
            server.reset().await;
            let choice = if stream {
                json!({"delta":{"content":content},"finish_reason":"stop"})
            } else {
                json!({"message":{"role":"assistant","content":content},"finish_reason":"stop"})
            };
            serve(
                &server,
                &[json!({"choices":[choice],"usage":{"prompt_tokens":2,"completion_tokens":1}})],
                stream,
            )
            .await;
            let r = if stream {
                model(&server).generate(ModelRequest::default()).await
            } else {
                model(&server)
                    .generate_nonstream(ModelRequest::default())
                    .await
            };
            assert!(matches!(r, Err(adam_model::ModelError::Parse { .. })));
        }
    }
    for call in [
        json!({"index":"invalid","function":{}}),
        json!({"id":2,"function":{}}),
        json!({"function":true}),
        json!({"function":{"arguments":{}}}),
    ] {
        server.reset().await;
        serve(&server,&[json!({"choices":[{"index":0,"delta":{"tool_calls":[call]},"finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":1}})],true).await;
        assert!(matches!(
            model(&server).generate(ModelRequest::default()).await,
            Err(adam_model::ModelError::Parse { .. })
        ));
    }
}
#[tokio::test]
async fn native_cache_aliases_and_malformed_nested_usage_remain_honest() {
    let server = MockServer::start().await;
    for (extra, cached, verified) in [
        (
            json!({"prompt_tokens_details":{"cached_tokens":2}}),
            2,
            true,
        ),
        (json!({"prompt_token_details":{"cached_tokens":1}}), 1, true),
        (
            json!({"num_cached_tokens":0,"prompt_tokens_details":{"cached_tokens":2}}),
            0,
            true,
        ),
        (json!({"num_cached_tokens":9}), 3, false),
        (json!({"prompt_tokens_details":"malformed"}), 0, false),
        (json!({"completion_tokens_details":false}), 0, false),
        (
            json!({"completion_tokens_details":{"reasoning_tokens":9}}),
            0,
            false,
        ),
    ] {
        server.reset().await;
        let mut usage = json!({"prompt_tokens":3,"completion_tokens":2});
        usage
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        serve(
            &server,
            &[json!({"choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":usage})],
            true,
        )
        .await;
        let result = model(&server).generate(ModelRequest::default()).await;
        if !extra["prompt_tokens_details"].is_null() && !extra["prompt_tokens_details"].is_object()
            || !extra["completion_tokens_details"].is_null()
                && !extra["completion_tokens_details"].is_object()
        {
            assert!(matches!(result, Err(adam_model::ModelError::Parse { .. })));
            continue;
        }
        let r = result.unwrap();
        assert_eq!(r.usage.cache_read_tokens, cached);
        assert_eq!(
            r.provider_metadata
                .as_ref()
                .is_some_and(|m| m.get("adam.verifiedTerminalUsage") == Some(&json!(true))),
            verified
        );
    }
}

#[tokio::test]
async fn native_cancelled_stream_emits_abort_once_then_ends() {
    use futures::StreamExt;
    let server = MockServer::start().await;
    serve(&server,&[json!({"choices":[{"index":0,"delta":{"content":"a"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}})],true).await;
    let token = adam_definitions::context::CancelToken::new();
    let r = ModelRequest {
        abort: Some(token.clone()),
        ..Default::default()
    };
    let mut parts = model(&server).stream(r).await.unwrap();
    let _ = parts.next().await;
    token.cancel();
    assert!(matches!(
        parts.next().await,
        Some(Err(adam_model::ModelError::Aborted))
    ));
    assert!(parts.next().await.is_none());
}
#[tokio::test]
async fn native_unsupported_tools_warn_and_error_finish_remains_portable_with_arrays() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        server.reset().await;
        let content = json!([{"type":"thinking","thinking":[{"type":"text","text":"partial reasoning"}]},{"type":"text","text":"partial"}]);
        let choice = if stream {
            json!({"delta":{"content":content},"finish_reason":"error"})
        } else {
            json!({"message":{"role":"assistant","content":content},"finish_reason":"error"})
        };
        serve(
            &server,
            &[json!({"choices":[choice],"usage":{"prompt_tokens":1,"completion_tokens":1}})],
            stream,
        )
        .await;
        let r = ModelRequest {
            reasoning: Some(Reasoning::Low),
            top_k: Some(12),
            tools: vec![ToolSpec::Provider {
                name: "search".into(),
                id: "other.search".into(),
                args: Default::default(),
                provider_options: None,
            }],
            ..Default::default()
        };
        let result = if stream {
            model(&server).generate(r).await
        } else {
            model(&server).generate_nonstream(r).await
        }
        .unwrap();
        assert_eq!(result.finish_reason, Some(FinishReason::Error));
        assert_eq!(result.warnings.len(), 3);
        assert!(
            result
                .warnings
                .iter()
                .any(|warning| warning.contains("topK"))
        );
        assert_eq!(result.text(), "partial");
        let body: Value =
            serde_json::from_slice(&server.received_requests().await.unwrap()[0].body).unwrap();
        assert!(body.get("tools").is_none());
        let restored: adam_model::GenerateResult =
            serde_json::from_slice(&serde_json::to_vec(&result).unwrap()).unwrap();
        assert_eq!(restored.finish_reason, Some(FinishReason::Error));
    }
}

#[tokio::test]
async fn native_tool_journey_replays_serialized_history_into_next_http_request() {
    let server = MockServer::start().await;
    Mock::given(method("POST")).and(path("/chat/completions")).respond_with(|request:&wiremock::Request| {
        let body:Value=serde_json::from_slice(&request.body).unwrap();
        let followup=body["messages"].as_array().unwrap().iter().any(|m|m["role"]=="tool");
        if followup {
            let assistant=&body["messages"][1];let tool=&body["messages"][2];
            assert_eq!(assistant["tool_calls"][0]["id"],"durable-call");assert!(assistant.get("prefix").is_none());
            assert_eq!(assistant["content"][0]["type"],"thinking");assert_eq!(tool["tool_call_id"],"durable-call");assert_eq!(tool["content"],"{\"value\":42}");
            ResponseTemplate::new(200).set_body_json(json!({"object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":[{"type":"text","text":"42"}]},"finish_reason":"stop"}],"usage":{"prompt_tokens":12,"completion_tokens":2,"total_tokens":14}}))
        } else {
            assert_eq!(body["tools"][0]["function"]["name"],"lookup");
            ResponseTemplate::new(200).set_body_raw(format!("data: {}\n\ndata: [DONE]\n\n",json!({"choices":[{"index":0,"delta":{"content":[{"type":"thinking","thinking":[{"type":"text","text":"lookup needed"}]}],"tool_calls":[{"index":0,"id":"durable-call","function":{"name":"lookup","arguments":"{\"q\":\"answer\"}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":8,"completion_tokens":3,"total_tokens":11}})),"text/event-stream")
        }
    }).mount(&server).await;
    let mut request = ModelRequest::new(vec![ModelMessage::user_text("Find the answer")]);
    request.tools = tool_request().tools;
    let first = model(&server).generate(request.clone()).await.unwrap();
    assert_eq!(first.finish_reason, Some(FinishReason::ToolCalls));
    let saved = tempfile::NamedTempFile::new().unwrap();
    serde_json::to_writer(saved.as_file(), &first).unwrap();
    let recovered: adam_model::GenerateResult =
        serde_json::from_reader(std::fs::File::open(saved.path()).unwrap()).unwrap();
    let mut parts = Vec::new();
    for part in recovered.content {
        match part {
        GeneratedPart::Reasoning{text,..}=>parts.push(json!({"type":"reasoning","text":text})),
        GeneratedPart::ToolCall{tool_call_id,tool_name,input,..}=>parts.push(json!({"type":"tool-call","toolCallId":tool_call_id,"toolName":tool_name,"input":input})),
        _=>panic!("unexpected fixture content"),
    }
    }
    request
        .messages
        .push(serde_json::from_value(json!({"role":"assistant","content":parts})).unwrap());
    request.messages.push(serde_json::from_value(json!({"role":"tool","content":[{"type":"tool-result","toolCallId":"durable-call","toolName":"lookup","output":{"type":"json","value":{"value":42}}}]})).unwrap());
    request.messages =
        serde_json::from_slice(&serde_json::to_vec(&request.messages).unwrap()).unwrap();
    let second = model(&server).generate_nonstream(request).await.unwrap();
    assert_eq!(second.text(), "42");
    assert_eq!(second.finish_reason, Some(FinishReason::Stop));
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn native_full_response_schemas_reject_missing_required_fields() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        for omission in [
            "index",
            "total_tokens",
            "prompt_tokens",
            "completion_tokens",
            "invalid_object",
        ] {
            if stream && omission == "invalid_object" {
                continue;
            }
            server.reset().await;
            let mut value = json!({"object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"delta":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}});
            match omission {
                "index" => {
                    value["choices"][0].as_object_mut().unwrap().remove("index");
                }
                "invalid_object" => {
                    value["object"] = json!("other");
                }
                key => {
                    value["usage"].as_object_mut().unwrap().remove(key);
                }
            }
            let response = if stream {
                ResponseTemplate::new(200).set_body_raw(
                    format!("data: {value}\n\ndata: [DONE]\n\n"),
                    "text/event-stream",
                )
            } else {
                ResponseTemplate::new(200).set_body_json(value)
            };
            Mock::given(method("POST"))
                .respond_with(response)
                .mount(&server)
                .await;
            let result = if stream {
                model(&server).generate(ModelRequest::default()).await
            } else {
                model(&server)
                    .generate_nonstream(ModelRequest::default())
                    .await
            };
            assert!(
                matches!(result, Err(adam_model::ModelError::Parse { .. })),
                "{stream} {omission}"
            );
        }
    }
}

#[test]
fn native_standard_call_settings_and_strict_tool_schema_are_portable() {
    let model = MistralChatModel::new("future-model", "fixture");
    let mut request = ModelRequest {
        top_p: Some(0.8),
        top_k: Some(20),
        frequency_penalty: Some(0.1),
        presence_penalty: Some(-0.2),
        stop_sequences: Some(vec!["STOP".into()]),
        seed: Some(-7),
        temperature: Some(0.4),
        ..Default::default()
    };
    let mut tool = ToolSpec::function("lookup", None, Default::default());
    if let ToolSpec::Function { strict, .. } = &mut tool {
        *strict = Some(true);
    }
    let b = model.build_body(&request).unwrap();
    assert_eq!(b["top_p"], 0.8);
    assert_eq!(b["frequency_penalty"], 0.1);
    assert_eq!(b["presence_penalty"], -0.2);
    assert_eq!(b["stop"], json!(["STOP"]));
    assert_eq!(b["random_seed"], -7);
    assert_eq!(b["temperature"], 0.4);
    assert!(b.get("top_k").is_none());
    request.tools = vec![tool];
    let b = model.build_body(&request).unwrap();
    assert_eq!(b["tools"][0]["function"]["strict"], true);
    for nonfinite in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let mut r = ModelRequest {
            top_p: Some(nonfinite),
            ..Default::default()
        };
        assert_eq!(model.build_body(&r).unwrap_err().tag(), "config");
        r.top_p = None;
        r.frequency_penalty = Some(nonfinite);
        assert_eq!(model.build_body(&r).unwrap_err().tag(), "config");
        r.frequency_penalty = None;
        r.presence_penalty = Some(nonfinite);
        assert_eq!(model.build_body(&r).unwrap_err().tag(), "config");
        r.presence_penalty = None;
        r.temperature = Some(nonfinite);
        assert_eq!(model.build_body(&r).unwrap_err().tag(), "config");
    }
}
#[test]
fn legacy_tool_specs_and_history_retain_serialized_shapes_with_new_optional_fields() {
    let legacy = json!({"type":"function","name":"lookup","description":"Lookup","input_schema":{"type":"object"}});
    let tool: ToolSpec = serde_json::from_value(legacy.clone()).unwrap();
    assert_eq!(serde_json::to_value(&tool).unwrap(), legacy);
    assert!(matches!(tool, ToolSpec::Function { strict: None, .. }));
    let mut modern = legacy.clone();
    modern["strict"] = json!(false);
    let tool: ToolSpec = serde_json::from_value(modern.clone()).unwrap();
    assert_eq!(serde_json::to_value(tool).unwrap(), modern);
    let request = ModelRequest::default();
    assert!(
        request.top_p.is_none()
            && request.top_k.is_none()
            && request.frequency_penalty.is_none()
            && request.presence_penalty.is_none()
            && request.stop_sequences.is_none()
            && request.seed.is_none()
    );
    let original = json!([{"role":"assistant","content":[{"type":"tool-call","toolCallId":"legacy-wire-id","toolName":"lookup","input":{"q":"hi"},"providerOptions":{"opaque":{"signature":"retain"}}}]}]);
    assert_eq!(
        serde_json::to_value(history(original.clone())).unwrap(),
        original
    );
}

#[test]
fn native_media_subtypes_resolve_from_inline_signatures_and_top_level_urls() {
    use base64::Engine;
    let model = MistralChatModel::new("model", "fixture");
    for (data, kind) in [
        (b"GIF87a".as_slice(), "image/gif"),
        (b"GIF89a".as_slice(), "image/gif"),
        (b"\x89PNG".as_slice(), "image/png"),
        (b"\xff\xd8".as_slice(), "image/jpeg"),
        (b"RIFFxxxxWEBP".as_slice(), "image/webp"),
        (b"BMxxxx\0\0\0\0".as_slice(), "image/bmp"),
        (b"II*\0".as_slice(), "image/tiff"),
        (b"MM\0*".as_slice(), "image/tiff"),
        (b"\0\0\0\x20ftypavif".as_slice(), "image/avif"),
        (b"\0\0\0\x20ftypheic".as_slice(), "image/heic"),
        (b"%PDF".as_slice(), "application/pdf"),
    ] {
        let top = kind.split('/').next().unwrap();
        let encoded = base64::engine::general_purpose::STANDARD.encode(data);
        for declared in [top.to_owned(), format!("{top}/*"), format!("{top}/")] {
            let r = ModelRequest::new(history(
                json!([{"role":"user","content":[{"type":"file","data":{"type":"data","data":encoded},"mediaType":declared}]}]),
            ));
            let body = model.build_body(&r).unwrap();
            let field = if top == "image" {
                "image_url"
            } else {
                "document_url"
            };
            assert_eq!(
                body["messages"][0]["content"][0][field],
                format!("data:{kind};base64,{encoded}")
            );
        }
    }
    let r = ModelRequest::new(history(
        json!([{"role":"user","content":[{"type":"file","data":{"type":"url","url":"https://example.invalid/image"},"mediaType":"image"}]}]),
    ));
    assert_eq!(
        model.build_body(&r).unwrap()["messages"][0]["content"][0]["image_url"],
        "https://example.invalid/image"
    );
    for (kind, data) in [
        ("application", "https://example.invalid/a.pdf"),
        ("application/*", "YWJj"),
        ("image/*", "YWJj"),
        ("audio", "UklGRnh4eHhXQVZF"),
    ] {
        let r = ModelRequest::new(history(
            json!([{"role":"user","content":[{"type":"file","mediaType":kind,"data":data}]}]),
        ));
        assert_eq!(model.build_body(&r).unwrap_err().tag(), "config");
    }
}
