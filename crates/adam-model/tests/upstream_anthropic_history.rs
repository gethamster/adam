//! Native regressions from vercel/ai#21623/#21875/#22438/#22440.
#![allow(clippy::result_large_err)]
use adam_model::providers::AnthropicModel;
use adam_model::{LanguageModel, ModelRequest, ToolChoice, ToolSpec};
use adam_protocol::ModelMessage;
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

fn request(messages: Value) -> ModelRequest {
    ModelRequest::new(serde_json::from_value(messages).unwrap())
}
fn model() -> AnthropicModel {
    AnthropicModel::new("claude-opus-5-5", "fixture")
}
fn provider(name: &str, id: &str) -> ToolSpec {
    ToolSpec::Provider {
        name: name.into(),
        id: id.into(),
        args: Default::default(),
        provider_options: None,
    }
}
fn response() -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_raw("data: {\"type\":\"message_start\",\"message\":{\"id\":\"m\",\"model\":\"claude-opus-5-5\",\"usage\":{\"input_tokens\":1}}}\n\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":0}}\n\ndata: {\"type\":\"message_stop\"}\n\n","text/event-stream")
}

#[test]
fn keeps_direct_and_active_programmatic_callers_even_when_source_is_missing() {
    for caller in [
        json!({"type":"direct"}),
        json!({"type":"code_execution_20250825","toolId":"source"}),
        json!({"type":"code_execution_20260120","toolId":"source"}),
    ] {
        let req = request(
            json!([{"role":"user","content":"look"},{"role":"assistant","content":[{"type":"tool-call","toolCallId":"lookup","toolName":"lookup","input":{},"providerOptions":{"anthropic":{"caller":caller}}}]},{"role":"tool","content":[{"type":"tool-result","toolCallId":"lookup","toolName":"lookup","output":{"type":"text","value":"185.42"}}]}]),
        );
        let body = model().build_body(&req).unwrap();
        let mut expected = caller;
        if let Some(id) = expected.as_object_mut().unwrap().remove("toolId") {
            expected["tool_id"] = id;
        }
        assert_eq!(body["messages"][1]["content"][0]["caller"], expected);
    }
}

#[tokio::test]
async fn normalizes_historical_orphaned_callers_once_without_mutating_input_or_cache() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(response())
        .mount(&server)
        .await;
    for kind in ["code_execution_20250825", "code_execution_20260120"] {
        let caller = json!({"anthropic":{"caller":{"type":kind,"toolId":"pruned"},"cacheControl":{"type":"ephemeral"}}});
        let req = request(json!([{"role":"assistant","content":[
            {"type":"tool-call","toolCallId":"search","toolName":"web_search","input":{"query":"AI"},"providerExecuted":true,"providerOptions":caller},
            {"type":"tool-result","toolCallId":"search","toolName":"web_search","output":{"type":"json","value":[]},"providerOptions":caller}
        ]},{"role":"user","content":"next"}]));
        let original = serde_json::to_value(&req.messages).unwrap();
        let adapter = model().with_base_url(server.uri());
        let body = adapter.build_body(&req).unwrap();
        assert_eq!(serde_json::to_value(&req.messages).unwrap(), original);
        for block in body["messages"][0]["content"].as_array().unwrap() {
            assert!(block.get("caller").is_none());
            assert_eq!(block["cache_control"], json!({"type":"ephemeral"}));
        }
        let generated = adapter.generate(req).await.unwrap();
        assert_eq!(
            generated
                .warnings
                .iter()
                .filter(|w| w.contains("source code execution tool pruned"))
                .count(),
            1
        );
    }
}

#[test]
fn resolves_sources_against_emitted_code_execution_blocks_with_custom_names() {
    for (source_name, executed, keep) in [
        ("run_code", true, true),
        ("code_execution", false, false),
        ("web_search", true, false),
        ("unsupported", true, false),
    ] {
        let mut req = request(json!([{"role":"assistant","content":[
            {"type":"tool-call","toolCallId":"source","toolName":source_name,"input":{"type":"programmatic-tool-call","code":"await lookup({})"},"providerExecuted":executed,"providerOptions":{"anthropic":{"caller":{"type":"direct"}}}},
            {"type":"tool-call","toolCallId":"lookup","toolName":"lookup","input":{},"providerOptions":{"anthropic":{"caller":{"type":"code_execution_20260120","toolId":"source"}}}}
        ]},{"role":"user","content":"next"}]));
        req.tools = vec![provider("run_code", "anthropic.code_execution_20260120")];
        let body = model().build_body(&req).unwrap();
        let content = body["messages"][0]["content"].as_array().unwrap();
        let lookup = content.iter().find(|b| b["id"] == "lookup").unwrap();
        assert_eq!(
            lookup.get("caller").is_some(),
            keep,
            "{source_name}/{executed}"
        );
        if keep {
            assert!(
                content
                    .iter()
                    .any(|b| b["type"] == "server_tool_use" && b["name"] == "code_execution")
            );
        }
    }
}

#[test]
fn invalid_computer_toolset_calls_keep_their_action_and_existing_error_result() {
    for (input, member) in [
        (json!({"coordinate":[1,2]}), "computer"),
        (json!({"action":null,"coordinate":[1,2]}), "computer"),
        (json!("invalid JSON"), "computer"),
        (
            json!({"action":"left_click","coordinate":[1,2]}),
            "left_click",
        ),
    ] {
        for configured in [false, true] {
            let mut req = request(
                json!([{"role":"assistant","content":[{"type":"tool-call","toolCallId":"bad","toolName":"desktop","input":input,"providerOptions":{"anthropic":{"toolsetName":"computer"}}}]},{"role":"tool","content":[{"type":"tool-result","toolCallId":"bad","toolName":"desktop","output":{"type":"error-text","value":"Invalid input"},"providerOptions":{"anthropic":{"toolsetName":"computer"}}}]}]),
            );
            if configured {
                req.tools = vec![provider("desktop", "anthropic.computer_toolset_20260801")];
            }
            let body = model().build_body(&req).unwrap();
            let call = &body["messages"][0]["content"][0];
            assert_eq!(call["name"], member);
            assert_eq!(call["toolset_name"], "computer");
            assert_eq!(
                call["input"],
                if input.is_object() {
                    input.clone()
                } else {
                    json!({"rawInvalidInput":input})
                }
            );
            let result = &body["messages"][1]["content"][0];
            assert_eq!(result["toolset_name"], "computer");
            assert_eq!(result["is_error"], true);
        }
    }
}

#[test]
fn regex_and_bm25_search_errors_round_trip_error_json_and_persisted_json() {
    for name in ["tool_search_tool_regex", "tool_search_tool_bm25"] {
        for output in [
            json!({"type":"error-json","value":"{\"type\":\"tool_search_tool_result_error\",\"errorCode\":\"invalid_tool_input\"}"}),
            json!({"type":"json","value":{"type":"tool_search_tool_result_error","errorCode":"invalid_tool_input"}}),
            json!({"type":"error-json","value":{"unknown":true}}),
        ] {
            let req = request(
                json!([{"role":"assistant","content":[{"type":"tool-call","toolCallId":"search","toolName":name,"input":{},"providerExecuted":true},{"type":"tool-result","toolCallId":"search","toolName":name,"output":output}]}]),
            );
            let body = model().build_body(&req).unwrap();
            let result = &body["messages"][0]["content"][1];
            assert_eq!(result["type"], "tool_search_tool_result");
            assert_eq!(
                result["content"],
                json!({"type":"tool_search_tool_result_error","error_code":if output["value"]["unknown"]==true {"unavailable"}else{"invalid_tool_input"}})
            );
        }
    }
}

#[test]
fn none_keeps_client_and_server_tool_definitions_for_replayed_history() {
    for id in ["claude-sonnet-4-5", "claude-opus-5-5"] {
        let mut req = ModelRequest::new(vec![ModelMessage::user_text("finish")]);
        req.tools = vec![
            ToolSpec::function(
                "lookup",
                None,
                json!({"type":"object"}).as_object().unwrap().clone(),
            ),
            provider("web_search", "anthropic.web_search_20250305"),
        ];
        req.tool_choice = Some(ToolChoice::None);
        let body = AnthropicModel::new(id, "fixture").build_body(&req).unwrap();
        assert_eq!(body["tools"].as_array().unwrap().len(), 2);
        assert_eq!(body["tool_choice"], json!({"type":"none"}));
    }
}

#[tokio::test]
async fn streamed_prepopulated_tool_calls_keep_custom_names_and_caller_metadata() {
    let server = MockServer::start().await;
    let events = [
        json!({"type":"message_start","message":{"usage":{"input_tokens":1}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"server_tool_use","id":"code","name":"code_execution","input":{"code":"lookup()"},"caller":{"type":"direct"}}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":1}}),
        json!({"type":"message_stop"}),
    ];
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(
                events
                    .iter()
                    .map(|e| format!("data: {e}\n\n"))
                    .collect::<String>(),
                "text/event-stream",
            ),
        )
        .mount(&server)
        .await;
    let mut req = ModelRequest::new(vec![ModelMessage::user_text("look")]);
    req.tools = vec![provider("run_code", "anthropic.code_execution_20260120")];
    let result = model()
        .with_base_url(server.uri())
        .generate(req)
        .await
        .unwrap();
    let json = serde_json::to_value(
        result
            .content
            .into_iter()
            .filter(|part| !matches!(part, adam_model::GeneratedPart::Custom { .. }))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    assert_eq!(json[0]["tool_name"], "run_code");
    assert_eq!(json[0]["input"], json!({"code":"lookup()"}));
    assert_eq!(
        json[0]["provider_metadata"]["anthropic"]["caller"],
        json!({"type":"direct"})
    );
}

#[tokio::test]
async fn streamed_computer_members_map_to_one_custom_tool_with_action() {
    let server = MockServer::start().await;
    let events = [
        json!({"type":"message_start","message":{"usage":{"input_tokens":1}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"click","name":"left_click","toolset_name":"computer","input":{}}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"coordinate\":[1,2]}"}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":1}}),
        json!({"type":"message_stop"}),
    ];
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(
                events
                    .iter()
                    .map(|e| format!("data: {e}\n\n"))
                    .collect::<String>(),
                "text/event-stream",
            ),
        )
        .mount(&server)
        .await;
    let mut req = ModelRequest::new(vec![ModelMessage::user_text("click")]);
    req.tools = vec![provider("desktop", "anthropic.computer_toolset_20260801")];
    let result = model()
        .with_base_url(server.uri())
        .generate(req)
        .await
        .unwrap();
    let json = serde_json::to_value(
        result
            .content
            .into_iter()
            .filter(|part| !matches!(part, adam_model::GeneratedPart::Custom { .. }))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    assert_eq!(json[0]["tool_name"], "desktop");
    assert_eq!(
        json[0]["input"],
        json!({"action":"left_click","coordinate":[1,2]})
    );
    assert_eq!(
        json[0]["provider_metadata"]["anthropic"]["toolsetName"],
        "computer"
    );
}

#[test]
fn computer_toolset_definition_uses_native_member_configuration_without_a_name_field() {
    let mut req = ModelRequest::new(vec![]);
    req.tools = vec![ToolSpec::Provider {
        name: "desktop".into(),
        id: "anthropic.computer_toolset_20260801".into(),
        args: json!({"configs":{"left_click":{"enabled":true,"deferLoading":true}}})
            .as_object()
            .unwrap()
            .clone(),
        provider_options: None,
    }];
    let body = model().build_body(&req).unwrap();
    assert_eq!(
        body["tools"][0],
        json!({"type":"computer_toolset_20260801","configs":{"left_click":{"enabled":true,"defer_loading":true}}})
    );
}

#[tokio::test]
async fn streamed_search_errors_preserve_the_original_code_on_next_step_replay() {
    let server = MockServer::start().await;
    let events = [
        json!({"type":"message_start","message":{"usage":{"input_tokens":1}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"server_tool_use","id":"search","name":"tool_search_tool_regex","input":{"pattern":"["}}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"content_block_start","index":1,"content_block":{"type":"tool_search_tool_result","tool_use_id":"search","content":{"type":"tool_search_tool_result_error","error_code":"invalid_tool_input"}}}),
        json!({"type":"content_block_stop","index":1}),
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":1}}),
        json!({"type":"message_stop"}),
    ];
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(
                events
                    .iter()
                    .map(|e| format!("data: {e}\n\n"))
                    .collect::<String>(),
                "text/event-stream",
            ),
        )
        .mount(&server)
        .await;
    let result = model()
        .with_base_url(server.uri())
        .generate(ModelRequest::new(vec![ModelMessage::user_text("search")]))
        .await
        .unwrap();
    let json = serde_json::to_value(
        result
            .content
            .into_iter()
            .filter(|part| !matches!(part, adam_model::GeneratedPart::Custom { .. }))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    assert_eq!(json[1]["tool_name"], "tool_search_tool_regex");
    let next = request(
        json!([{"role":"assistant","content":[{"type":"tool-call","toolCallId":"search","toolName":"tool_search_tool_regex","input":{"pattern":"["},"providerExecuted":true},{"type":"tool-result","toolCallId":"search","toolName":json[1]["tool_name"],"output":{"type":"error-json","value":json[1]["result"]}}]}]),
    );
    let body = model().build_body(&next).unwrap();
    assert_eq!(
        body["messages"][0]["content"][1]["content"]["error_code"],
        "invalid_tool_input"
    );
}

#[test]
fn custom_search_names_use_native_definitions_and_failed_result_blocks() {
    for (id, wire) in [
        (
            "anthropic.tool_search_regex_20251119",
            "tool_search_tool_regex_20251119",
        ),
        (
            "anthropic.tool_search_bm25_20251119",
            "tool_search_tool_bm25_20251119",
        ),
    ] {
        let mut req = request(
            json!([{"role":"assistant","content":[{"type":"tool-call","toolCallId":"search","toolName":"finder","input":{},"providerExecuted":true},{"type":"tool-result","toolCallId":"search","toolName":"finder","output":{"type":"error-json","value":{"errorCode":"invalid_tool_input"}}}]}]),
        );
        req.tools = vec![provider("finder", id)];
        let body = model().build_body(&req).unwrap();
        assert_eq!(body["tools"][0]["type"], wire);
        assert_eq!(
            body["messages"][0]["content"][1]["type"],
            "tool_search_tool_result"
        );
        assert_eq!(
            body["messages"][0]["content"][1]["content"]["error_code"],
            "invalid_tool_input"
        );
    }
}
