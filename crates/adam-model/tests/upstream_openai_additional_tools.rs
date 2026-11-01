//! AI #23291: history-loaded functions stay executable but enter the wire at their result.
use adam_model::providers::{
    AzureAuthentication, AzureOpenAiProvider, AzureProviderSettings, OpenAiResponsesModel,
};
use adam_model::{LanguageModel, ModelRequest};
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

fn definition() -> Value {
    json!({"type":"function","name":"list_issues","parameters":{"type":"object","properties":{"team":{"type":"string"}},"required":["team"]},"strict":true})
}
fn tools() -> Value {
    json!([
        {"type":"function","name":"search","input_schema":{"type":"object"}},
        {"type":"function","name":"list_issues","input_schema":{"type":"object"},"provider_options":{"openai":{"omitFromRequestTools":true}}}
    ])
}
fn result(options: Value) -> Value {
    json!({"role":"tool","content":[{"type":"tool-result","toolCallId":"call_search","toolName":"search","output":{"type":"text","value":"found"},"providerOptions":options}]})
}
fn request(messages: Value, options: Value) -> ModelRequest {
    let mut request = ModelRequest::new(serde_json::from_value(messages).unwrap());
    request.tools = serde_json::from_value(tools()).unwrap();
    request.provider_options = serde_json::from_value(options).unwrap();
    request
}
async fn fixture(server: &MockServer, stream: bool) {
    server.reset().await;
    let reply = if stream {
        ResponseTemplate::new(200).set_body_raw("data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n", "text/event-stream")
    } else {
        ResponseTemplate::new(200).set_body_json(
            json!({"status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1}}),
        )
    };
    Mock::given(method("POST"))
        .respond_with(reply)
        .mount(server)
        .await;
}
async fn body(server: &MockServer, request: ModelRequest) -> Value {
    OpenAiResponsesModel::new("gpt-6-astra", "fixture")
        .with_base_url(server.uri())
        .generate(request)
        .await
        .unwrap();
    let calls = server.received_requests().await.unwrap();
    assert_eq!(calls.len(), 1);
    serde_json::from_slice(&calls[0].body).unwrap()
}

#[tokio::test]
async fn ordered_definitions_survive_storage_streaming_and_manual_replay() {
    let server = MockServer::start().await;
    for store in [false, true] {
        for stream in [false, true] {
            fixture(&server, stream).await;
            let messages = json!([
                {"role":"assistant","content":[{"type":"tool-call","toolCallId":"call_search","toolName":"search","input":{}}]},
                result(json!({"openai":{"additionalTools":[definition()]}})),
                {"role":"user","content":"continue"}
            ]);
            let request = request(
                messages.clone(),
                json!({"openai":{"store":store,"stream":stream}}),
            );
            let original_tools = serde_json::to_value(&request.tools).unwrap();
            let wire = body(&server, request.clone()).await;
            assert_eq!(wire["tools"].as_array().unwrap().len(), 1);
            assert_eq!(wire["tools"][0]["name"], "search");
            assert_eq!(wire["input"][1]["type"], "function_call_output");
            assert_eq!(
                wire["input"][2],
                json!({"type":"additional_tools","role":"developer","tools":[definition()]})
            );
            assert_eq!(wire["input"][3]["role"], "user");
            assert_eq!(serde_json::to_value(&request.messages).unwrap(), messages);
            assert_eq!(
                serde_json::to_value(&request.tools).unwrap(),
                original_tools
            );
            fixture(&server, stream).await;
            let restored =
                serde_json::from_value(serde_json::to_value(&request.messages).unwrap()).unwrap();
            let mut replay = request.clone();
            replay.messages = restored;
            replay
                .messages
                .push(adam_protocol::ModelMessage::user_text("one more"));
            let replay = body(&server, replay).await;
            assert_eq!(
                replay["input"].as_array().unwrap()[..4],
                wire["input"].as_array().unwrap()[..]
            );
        }
    }
}

#[tokio::test]
async fn additional_definition_schema_is_strict_and_invalid_history_never_dispatches() {
    let server = MockServer::start().await;
    for invalid in [
        json!(null),
        json!({}),
        json!([{"type":"function","name":"","parameters":{}}]),
        json!([{"type":"function","name":"x","parameters":[],"strict":false}]),
        json!([{"type":"function","name":"x","parameters":{},"extra":true}]),
        json!([{"type":"function","name":"x","parameters":{},"strict":null}]),
    ] {
        fixture(&server, false).await;
        let request = request(
            json!([result(json!({"openai":{"additionalTools":invalid}}))]),
            json!({"openai":{"stream":false}}),
        );
        let result = OpenAiResponsesModel::new("gpt-6-astra", "fixture")
            .with_base_url(server.uri())
            .generate(request)
            .await;
        assert!(result.is_err(), "invalid definitions {invalid}");
        assert!(server.received_requests().await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn empty_definitions_add_nothing_and_all_omitted_tools_retain_empty_wire_array() {
    let server = MockServer::start().await;
    fixture(&server, false).await;
    let mut request = request(
        json!([result(json!({"openai":{"additionalTools":[]}}))]),
        json!({"openai":{"stream":false}}),
    );
    request.tools.remove(0);
    let wire = body(&server, request).await;
    assert_eq!(wire["input"].as_array().unwrap().len(), 1);
    assert_eq!(wire["tools"], json!([]));
}

#[tokio::test]
async fn forced_omitted_function_fails_before_http() {
    let server = MockServer::start().await;
    fixture(&server, false).await;
    let mut request = request(json!([]), json!({"openai":{"stream":false}}));
    request.tool_choice = Some(adam_model::ToolChoice::Tool {
        tool_name: "list_issues".into(),
    });
    let result = OpenAiResponsesModel::new("gpt-6-astra", "fixture")
        .with_base_url(server.uri())
        .generate(request)
        .await;
    assert!(result.is_err());
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn azure_typed_history_and_part_namespace_survive_projection() {
    let server = MockServer::start().await;
    fixture(&server, false).await;
    let model = AzureOpenAiProvider::new(
        AzureProviderSettings {
            base_url: Some(server.uri()),
            ..Default::default()
        },
        AzureAuthentication::ApiKey("fixture".into()),
    )
    .unwrap()
    .responses("deployment", None)
    .unwrap();
    let request = request(
        json!([result(
            json!({"azure":{"additionalTools":[definition()]},"openai":{"additionalTools":[{"type":"function","name":"wrong_namespace","parameters":{}}]}})
        )]),
        json!({"azure":{"stream":false}}),
    );
    model.generate(request).await.unwrap();
    let calls = server.received_requests().await.unwrap();
    let wire: Value = serde_json::from_slice(&calls[0].body).unwrap();
    assert_eq!(
        wire["input"][1],
        json!({"type":"additional_tools","role":"developer","tools":[definition()]})
    );
    assert_eq!(wire["tools"].as_array().unwrap().len(), 1);
}

#[test]
fn azure_project_keeps_typed_history_items_and_only_types_ordinary_messages() {
    let model = AzureOpenAiProvider::new(
        AzureProviderSettings {
            base_url: Some("https://fixture.services.ai.azure.com/api/projects/test".into()),
            ..Default::default()
        },
        AzureAuthentication::ApiKey("fixture".into()),
    )
    .unwrap()
    .responses("deployment", None)
    .unwrap();
    let request = request(
        json!([
            result(json!({"azure":{"additionalTools":[definition()]}})),
            {"role":"user","content":"continue"}
        ]),
        json!({"azure":{"stream":false}}),
    );
    let wire = model.build_body(&request).unwrap();
    assert_eq!(
        wire["input"][1],
        json!({"type":"additional_tools","role":"developer","tools":[definition()]})
    );
    assert_eq!(wire["input"][2]["type"], "message");
}

#[tokio::test]
async fn allowed_choice_reports_source_warnings_and_consumes_only_selected_namespace() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        fixture(&server, stream).await;
        let request = request(
            json!([]),
            json!({"openai":{"stream":stream,"allowedTools":{"toolNames":["search","list_issues","typo_tool"]}}}),
        );
        let result = OpenAiResponsesModel::new("gpt-6-astra", "fixture")
            .with_base_url(server.uri())
            .generate(request)
            .await
            .unwrap();
        assert_eq!(result.warnings.len(), 2);
        assert!(
            result.warnings[0].contains("list_issues") && result.warnings[0].contains("omitted")
        );
        assert!(
            result.warnings[1].contains("typo_tool") && result.warnings[1].contains("not part")
        );
        let wire: Value =
            serde_json::from_slice(&server.received_requests().await.unwrap()[0].body).unwrap();
        assert_eq!(
            wire["tool_choice"]["tools"],
            json!([{"type":"function","name":"search"},{"type":"function","name":"typo_tool"}])
        );
        assert!(wire.get("allowedTools").is_none());
    }
    let model = AzureOpenAiProvider::new(
        AzureProviderSettings {
            base_url: Some(server.uri()),
            ..Default::default()
        },
        AzureAuthentication::ApiKey("fixture".into()),
    )
    .unwrap()
    .responses("deployment", None)
    .unwrap();
    for azure in [
        Value::Null,
        json!({}),
        json!({"stream":false,"allowedTools":{"toolNames":["search"]}}),
    ] {
        fixture(&server, false).await;
        let request = request(
            json!([]),
            json!({"azure":azure,"openai":{"stream":false,"allowedTools":{"toolNames":["typo_tool"]}}}),
        );
        // An explicit Azure object suppresses OpenAI stream and choice alike.
        let wire = model.build_body(&request).unwrap();
        if azure == json!({}) {
            assert!(wire.get("tool_choice").is_none());
        } else {
            assert_eq!(
                wire["tool_choice"]["tools"][0]["name"],
                if azure.is_null() {
                    "typo_tool"
                } else {
                    "search"
                }
            );
            model.generate(request).await.unwrap();
            let calls = server.received_requests().await.unwrap();
            assert_eq!(calls.len(), 1);
            let actual: Value = serde_json::from_slice(&calls[0].body).unwrap();
            assert_eq!(actual["tool_choice"], wire["tool_choice"]);
            assert!(actual.get("allowedTools").is_none());
        }
        assert!(wire.get("allowedTools").is_none());
    }
}

#[tokio::test]
async fn invalid_allowed_choice_never_reaches_transport() {
    let server = MockServer::start().await;
    for value in [
        Value::Null,
        json!({"toolNames":[]}),
        json!({"toolNames":["search"],"mode":null}),
    ] {
        fixture(&server, false).await;
        let request = request(
            json!([]),
            json!({"openai":{"stream":false,"allowedTools":value}}),
        );
        assert!(
            OpenAiResponsesModel::new("gpt-6-astra", "fixture")
                .with_base_url(server.uri())
                .generate(request)
                .await
                .is_err()
        );
        assert!(server.received_requests().await.unwrap().is_empty());
    }
}
