//! AI #22330: JSON Responses must retain hosted-search errors and subsequent output.
#![allow(clippy::result_large_err)]
use adam_model::providers::OpenAiResponsesModel;
use adam_model::{FinishReason, GeneratedPart, LanguageModel, ModelRequest, ToolSpec};
use adam_protocol::{JsonObject, ModelMessage};
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

fn request(id: &str, name: &str) -> ModelRequest {
    let mut request = ModelRequest::new(vec![ModelMessage::user_text("Search")]);
    request.tools = vec![ToolSpec::Provider {
        name: name.into(),
        id: id.into(),
        args: Default::default(),
        provider_options: None,
    }];
    request.provider_options = Some(JsonObject::from_iter([(
        "openai".into(),
        json!({"stream":false}),
    )]));
    request
}
fn response(output: Value) -> Value {
    json!({"id":"resp_json","model":"gpt-6-sol","created_at":1711115037,"output":output,"usage":{"input_tokens":9,"output_tokens":4,"input_tokens_details":{"cached_tokens":2},"output_tokens_details":{"reasoning_tokens":1}}})
}
#[tokio::test]
async fn json_search_statuses_keep_following_text_for_both_custom_variants() {
    let server = MockServer::start().await;
    for (id, name) in [
        ("openai.web_search", "search"),
        ("openai.web_search_preview", "preview"),
    ] {
        for status in ["failed", "incomplete", "completed"] {
            for action in [Value::Null, json!({"type":"search","query":"AI SDK"})] {
                server.reset().await;
                Mock::given(method("POST")).respond_with(ResponseTemplate::new(200).set_body_json(response(json!([
                    {"type":"web_search_call","id":"ws","status":status,"action":action},
                    {"type":"message","id":"msg","role":"assistant","phase":"final_answer","content":[{"type":"output_text","text":"Search handled","annotations":[]}]}
                ])))).mount(&server).await;
                let result = OpenAiResponsesModel::new("gpt-6-sol", "fixture")
                    .with_base_url(server.uri())
                    .generate(request(id, name))
                    .await
                    .unwrap();
                assert_eq!(result.text(), "Search handled");
                assert_eq!(result.content.len(), 3);
                assert!(
                    matches!(&result.content[0],GeneratedPart::ToolCall{tool_name,provider_executed:true,..} if tool_name==name)
                );
                assert!(
                    matches!(&result.content[1],GeneratedPart::ToolResult{tool_name,is_error,..} if tool_name==name && *is_error==(status!="completed"))
                );
                let GeneratedPart::ToolResult { result: output, .. } = &result.content[1] else {
                    unreachable!()
                };
                assert_eq!(
                    output,
                    &if status != "completed" {
                        json!({"status":status})
                    } else if action.is_null() {
                        json!({})
                    } else {
                        json!({"action":{"type":"search","query":"AI SDK"}})
                    }
                );
                assert_eq!(result.usage.input_tokens, 7);
                assert_eq!(result.usage.cache_read_tokens, 2);
                assert_eq!(result.usage.output_tokens, 4);
                assert_eq!(result.response.id.as_deref(), Some("resp_json"));
                assert_eq!(result.finish_reason, Some(FinishReason::Stop));
                let calls = server.received_requests().await.unwrap();
                let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
                assert_eq!(body["stream"], false);
                assert_eq!(calls[0].headers.get("accept").unwrap(), "application/json");
            }
        }
    }
}
#[tokio::test]
async fn json_reasoning_function_calls_and_text_metadata_keep_native_order() {
    let server = MockServer::start().await;
    Mock::given(method("POST")).respond_with(ResponseTemplate::new(200).set_body_json(response(json!([
        {"type":"reasoning","id":"rs","summary":[{"type":"summary_text","text":"Think"},{"type":"summary_text","text":"Again"}],"encrypted_content":"encrypted"},
        {"type":"function_call","id":"fc","call_id":"call","name":"lookup","arguments":"{\"x\":1}","namespace":"catalog","async":true,"caller":{"type":"program","caller_id":"program"}},
        {"type":"message","id":"msg","role":"assistant","phase":"commentary","content":[{"type":"output_text","text":"Working","annotations":[]}]}
    ])))).mount(&server).await;
    let result = OpenAiResponsesModel::new("gpt-6-sol", "fixture")
        .with_base_url(server.uri())
        .generate(request("openai.web_search", "search"))
        .await
        .unwrap();
    assert_eq!(result.content.len(), 4);
    assert!(
        matches!(&result.content[0],GeneratedPart::Reasoning{text,provider_metadata:Some(meta)} if text=="Think" && meta["openai"]["reasoningEncryptedContent"]=="encrypted")
    );
    assert!(matches!(&result.content[1],GeneratedPart::Reasoning{text,..} if text=="Again"));
    assert!(
        matches!(&result.content[2],GeneratedPart::ToolCall{input,provider_metadata:Some(meta),..} if input==&json!({"x":1}) && meta["openai"]["namespace"]=="catalog" && meta["openai"]["callerId"]=="program")
    );
    assert!(
        matches!(&result.content[3],GeneratedPart::Text{provider_metadata:Some(meta),..} if meta["openai"]["itemId"]=="msg" && meta["openai"]["phase"]=="commentary")
    );
    assert_eq!(result.finish_reason, Some(FinishReason::ToolCalls));
}
#[tokio::test]
async fn json_missing_output_malformed_items_and_provider_errors_fail_without_retry() {
    let server = MockServer::start().await;
    for body in [
        json!({"id":"no_output","incomplete_details":{"reason":"max_output_tokens"}}),
        response(json!([{"type":"web_search_call","id":42,"status":"completed"}])),
        response(json!([{"type":"image_generation_call","id":"image","result":"opaque"}])),
        json!({"error":{"message":"provider failed","code":"server_error","type":"server_error"}}),
    ] {
        server.reset().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(&server)
            .await;
        let result = OpenAiResponsesModel::new("gpt-6-sol", "fixture")
            .with_base_url(server.uri())
            .generate(request("openai.web_search", "search"))
            .await;
        let error = result.expect_err("invalid or unsupported JSON output must not disappear");
        assert!(!error.is_retryable());
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }
}

#[tokio::test]
async fn json_empty_signed_reasoning_annotations_and_finish_receipts_are_preserved() {
    let server = MockServer::start().await;
    let annotations = json!([
        {"type":"url_citation","start_index":0,"end_index":1,"url":"https://ai-sdk.dev","title":"SDK","unknown":"omit"},
        {"type":"file_citation","file_id":"file","filename":"notes.txt","index":1},
        {"type":"container_file_citation","container_id":"container","file_id":"file2","filename":"result.txt","start_index":0,"end_index":1},
        {"type":"file_path","file_id":"file3","index":2}
    ]);
    for invalid_usage in [false, true] {
        server.reset().await;
        let mut value = response(json!([
            {"type":"reasoning","id":"rs","summary":[],"encrypted_content":"encrypted"},
            {"type":"message","id":"msg","role":"assistant","content":[{"type":"output_text","text":"A","annotations":annotations,"logprobs":[{"token":"A","logprob":-0.1,"top_logprobs":[]}]}]}
        ]));
        value["incomplete_details"] = json!({"reason":"max_output_tokens"});
        value["service_tier"] = json!("default");
        value["reasoning"] = json!({"context":"retained-context"});
        if invalid_usage {
            value["usage"]["input_tokens_details"]["cached_tokens"] = json!(99);
        }
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(value))
            .mount(&server)
            .await;
        let mut req = request("openai.web_search", "search");
        req.provider_options.as_mut().unwrap()["openai"]["logprobs"] = json!(true);
        let result = OpenAiResponsesModel::new("gpt-6-sol", "fixture")
            .with_base_url(server.uri())
            .generate(req)
            .await
            .unwrap();
        assert!(
            matches!(&result.content[0],GeneratedPart::Reasoning{text,provider_metadata:Some(meta)} if text.is_empty() && meta["openai"]["reasoningEncryptedContent"]=="encrypted")
        );
        let GeneratedPart::Text {
            provider_metadata: Some(meta),
            ..
        } = &result.content[1]
        else {
            panic!("annotated text missing")
        };
        assert_eq!(meta["openai"]["annotations"].as_array().unwrap().len(), 4);
        assert!(meta["openai"]["annotations"][0].get("unknown").is_none());
        assert_eq!(result.finish_reason, Some(FinishReason::Length));
        let metadata = result.provider_metadata.unwrap();
        assert_eq!(
            metadata.get("adam.verifiedTerminalUsage").is_some(),
            !invalid_usage
        );
        assert_eq!(metadata["openai"]["serviceTier"], "default");
        assert_eq!(metadata["openai"]["reasoningContext"], "retained-context");
        assert_eq!(metadata["openai"]["logprobs"][0][0]["token"], "A");
    }
}

#[tokio::test]
async fn explicit_json_transport_refuses_redirects_and_stream_entry_point_forces_streaming() {
    let origin = MockServer::start().await;
    let foreign = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(307).insert_header("location", foreign.uri()))
        .mount(&origin)
        .await;
    let model = OpenAiResponsesModel::new("gpt-6-sol", "fixture")
        .with_base_url(origin.uri())
        .with_header("api-key", "fixture-custom");
    let error = model
        .generate_nonstream(request("openai.web_search", "search"))
        .await
        .unwrap_err();
    assert_eq!(error.status_code(), Some(307));
    assert!(foreign.received_requests().await.unwrap().is_empty());
    let token = adam_definitions::context::CancelToken::new();
    token.cancel();
    let mut req = request("openai.web_search", "search");
    req.abort = Some(token);
    assert!(matches!(
        model.generate_nonstream(req).await,
        Err(adam_model::ModelError::Aborted)
    ));
    assert_eq!(origin.received_requests().await.unwrap().len(), 1);
    origin.reset().await;
    Mock::given(method("POST")).respond_with(ResponseTemplate::new(200).set_body_raw("data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n","text/event-stream")).mount(&origin).await;
    adam_model::model::collect_stream(
        model
            .stream(request("openai.web_search", "search"))
            .await
            .unwrap(),
    )
    .await
    .unwrap();
    let calls = origin.received_requests().await.unwrap();
    let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
    assert_eq!(body["stream"], true);
    assert_eq!(
        calls[0].headers.get("authorization").unwrap(),
        "Bearer fixture"
    );
    assert_eq!(calls[0].headers.get("api-key").unwrap(), "fixture-custom");
}

#[tokio::test]
async fn json_nonterminal_cancelled_or_unknown_explicit_status_never_qualifies_usage() {
    let server = MockServer::start().await;
    for status in [
        json!("queued"),
        json!("in_progress"),
        json!("cancelled"),
        json!("unknown"),
        json!(true),
        Value::Null,
    ] {
        server.reset().await;
        let mut value = response(
            json!([{"type":"message","id":"msg","role":"assistant","content":[{"type":"output_text","text":"Partial","annotations":[]}]}]),
        );
        value["status"] = status.clone();
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(value))
            .mount(&server)
            .await;
        let result = OpenAiResponsesModel::new("gpt-6-sol", "fixture")
            .with_base_url(server.uri())
            .generate(request("openai.web_search", "search"))
            .await;
        let error = result.expect_err(&format!(
            "Explicit nonterminal status {status} cannot qualify a terminal receipt"
        ));
        assert!(!error.is_retryable());
    }
}

#[tokio::test]
async fn json_explicit_terminal_status_controls_finish_and_rejects_contradictory_details() {
    let server = MockServer::start().await;
    for (status, details, expected) in [
        ("completed", Value::Null, Some(FinishReason::Stop)),
        ("incomplete", Value::Null, Some(FinishReason::Other)),
        (
            "incomplete",
            json!({"reason":"max_output_tokens"}),
            Some(FinishReason::Length),
        ),
        ("completed", json!({"reason":"max_output_tokens"}), None),
        ("incomplete", json!({"reason":42}), None),
        ("incomplete", json!("invalid"), None),
    ] {
        server.reset().await;
        let mut value = response(json!([]));
        value["status"] = json!(status);
        value["incomplete_details"] = details;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(value))
            .mount(&server)
            .await;
        let result = OpenAiResponsesModel::new("gpt-6-sol", "fixture")
            .with_base_url(server.uri())
            .generate(request("openai.web_search", "search"))
            .await;
        match expected {
            Some(reason) => assert_eq!(result.unwrap().finish_reason, Some(reason)),
            None => assert!(result.is_err()),
        }
    }
}
