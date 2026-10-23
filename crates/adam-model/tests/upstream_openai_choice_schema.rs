//! Full portable request contracts from AI #23452, #21678 and #21913.
#![allow(clippy::result_large_err)]
use adam_model::providers::{OpenAiChatModel, OpenAiResponsesModel};
use adam_model::{LanguageModel, ModelRequest, ResponseFormat, ToolChoice, ToolSpec};
use adam_protocol::{JsonObject, ModelMessage};
use serde_json::{Value, json};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

fn hosted(name: &str, kind: &str, args: Value) -> ToolSpec {
    ToolSpec::Provider {
        name: name.into(),
        id: format!("openai.{kind}"),
        args: args.as_object().unwrap().clone(),
        provider_options: None,
    }
}

fn search_request(name: &str, kind: &str, args: Value) -> ModelRequest {
    let mut request = ModelRequest::new(vec![ModelMessage::user_text("search")]);
    request.tools = vec![hosted(name, kind, args)];
    request.tool_choice = Some(ToolChoice::Tool {
        tool_name: name.into(),
    });
    request
}

#[test]
fn forced_hosted_search_uses_provider_type_for_both_variants_and_custom_names() {
    let model = OpenAiResponsesModel::new("fixture", "fixture");
    for kind in ["web_search", "web_search_preview"] {
        for name in [kind, "findCurrentFacts"] {
            let request = search_request(name, kind, json!({}));
            let body = model.build_body(&request).unwrap();
            assert_eq!(body["tools"], json!([{"type":kind}]));
            assert_eq!(body["tool_choice"], json!({"type":kind}));
            assert_eq!(request.tools[0].name(), name);
        }
    }
}

#[test]
fn forced_choice_does_not_change_function_or_unrelated_provider_names() {
    let model = OpenAiResponsesModel::new("fixture", "fixture");
    let mut request = search_request("search", "web_search", json!({}));
    request
        .tools
        .push(ToolSpec::function("lookup", None, JsonObject::new()));
    request
        .tools
        .push(hosted("preview", "web_search_preview", json!({})));
    request
        .tools
        .push(ToolSpec::function("web_search", None, JsonObject::new()));
    for (name, expected) in [
        ("lookup", json!({"type":"function","name":"lookup"})),
        ("web_search", json!({"type":"function","name":"web_search"})),
        ("search", json!({"type":"web_search"})),
        ("preview", json!({"type":"web_search_preview"})),
        (
            "notDeclared",
            json!({"type":"function","name":"notDeclared"}),
        ),
        (
            "web_search_suffix",
            json!({"type":"function","name":"web_search_suffix"}),
        ),
    ] {
        request.tool_choice = Some(ToolChoice::Tool {
            tool_name: name.into(),
        });
        assert_eq!(model.build_body(&request).unwrap()["tool_choice"], expected);
    }
    for (choice, expected) in [
        (ToolChoice::Auto, "auto"),
        (ToolChoice::None, "none"),
        (ToolChoice::Required, "required"),
    ] {
        request.tool_choice = Some(choice);
        assert_eq!(model.build_body(&request).unwrap()["tool_choice"], expected);
    }
    request.tools.clear();
    assert!(
        !model
            .build_body(&request)
            .unwrap()
            .contains_key("tool_choice")
    );
}

#[tokio::test]
async fn ordinary_function_named_web_search_keeps_function_choice_on_http() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/responses"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"status":"completed","output":[]})),
        )
        .mount(&server)
        .await;
    let mut request = search_request("research", "web_search", json!({}));
    request
        .tools
        .push(ToolSpec::function("web_search", None, JsonObject::new()));
    request.tool_choice = Some(ToolChoice::Tool {
        tool_name: "web_search".into(),
    });
    request.provider_options =
        Some(serde_json::from_value(json!({"openai":{"stream":false}})).unwrap());
    OpenAiResponsesModel::new("fixture", "fixture")
        .with_base_url(server.uri())
        .generate(request)
        .await
        .unwrap();
    let calls = server.received_requests().await.unwrap();
    assert_eq!(calls.len(), 1);
    let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
    assert_eq!(
        body["tool_choice"],
        json!({"type":"function","name":"web_search"})
    );
    assert_eq!(body["tools"][1]["name"], "web_search");
}

#[tokio::test]
async fn forced_hosted_options_reach_actual_json_and_sse_requests() {
    let server = MockServer::start().await;
    let location = json!({"type":"approximate","country":"US","city":"San Francisco","region":"California","timezone":"America/Los_Angeles"});
    for kind in ["web_search", "web_search_preview"] {
        for stream in [false, true] {
            server.reset().await;
            let response = if stream {
                ResponseTemplate::new(200).set_body_raw("data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n", "text/event-stream")
            } else {
                ResponseTemplate::new(200).set_body_json(json!({"status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1}}))
            };
            Mock::given(method("POST"))
                .and(path("/responses"))
                .respond_with(response)
                .mount(&server)
                .await;
            let mut request = search_request(
                "research",
                kind,
                json!({"searchContextSize":"high","userLocation":location}),
            );
            request.provider_options =
                Some(serde_json::from_value(json!({"openai":{"stream":stream}})).unwrap());
            let original = request.tools.clone();
            let result = OpenAiResponsesModel::new("fixture", "fixture")
                .with_base_url(server.uri())
                .generate(request.clone())
                .await
                .unwrap();
            assert!(result.warnings.is_empty());
            let calls = server.received_requests().await.unwrap();
            assert_eq!(calls.len(), 1);
            let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
            assert_eq!(
                body["tools"],
                json!([{"type":kind,"search_context_size":"high","user_location":location}])
            );
            assert_eq!(body["tool_choice"], json!({"type":kind}));
            assert_eq!(body["stream"], stream);
            assert_eq!(request.tools, original);
        }
    }
}

fn schema_request(schema: Value) -> ModelRequest {
    let mut request = ModelRequest::new(vec![ModelMessage::user_text("generate")]);
    let schema = schema.as_object().unwrap().clone();
    request.tools = vec![ToolSpec::function("validate", None, schema.clone())];
    request.response_format = Some(ResponseFormat::Json {
        schema: Some(schema),
        name: Some("person".into()),
        description: None,
    });
    request
}

fn schemas(request: &ModelRequest) -> Vec<Value> {
    let chat = OpenAiChatModel::new("fixture", "fixture")
        .build_body(request)
        .unwrap();
    let responses = OpenAiResponsesModel::new("fixture", "fixture")
        .build_body(request)
        .unwrap();
    vec![
        chat["tools"][0]["function"]["parameters"].clone(),
        chat["response_format"]["json_schema"]["schema"].clone(),
        responses["tools"][0]["parameters"].clone(),
        responses["text"]["format"]["schema"].clone(),
    ]
}

#[test]
fn empty_or_line_terminated_root_definition_names_are_not_expanded() {
    for keyword in ["definitions", "$defs"] {
        for name in [
            "",
            "node\n",
            "node\r",
            "node\u{2028}",
            "node\u{2029}",
            "x\ny",
        ] {
            let original = json!({"allOf":[{"$ref":format!("#/{keyword}/{name}")}],(keyword):{(name):{"type":"object","required":["value"]}}});
            for wire in schemas(&schema_request(original.clone())) {
                assert_eq!(wire, original, "root reference {keyword}/{name:?}");
            }
        }
    }
}

#[test]
fn singleton_reference_rewriting_preserves_constraints_root_overlay_and_literal_data() {
    for keyword in ["definitions", "$defs"] {
        let reference = format!("#/{keyword}/person~1~0name");
        let definition = json!({"type":"object","properties":{"name":{"type":"string","minLength":3,"pattern":"^[A-Z]+$"},"relatives":{"type":"array","items":{"allOf":[{"$ref":reference}]}}},"required":["name","relatives"],"additionalProperties":false,"title":"definition title"});
        let original = json!({"allOf":[{"$ref":reference}],"title":"authored title","default":{"allOf":[{"$ref":"literal"}]},(keyword):{"person/~name":definition}});
        let request = schema_request(original.clone());
        let mut normalized_definition = definition.clone();
        normalized_definition["properties"]["relatives"]["items"] = json!({"$ref":reference});
        let mut expected = normalized_definition.clone();
        expected["title"] = json!("authored title");
        expected["default"] = original["default"].clone();
        expected[keyword] = json!({"person/~name":normalized_definition});
        for wire in schemas(&request) {
            assert_eq!(wire, expected);
        }
        assert_eq!(
            serde_json::to_value(request.tools[0].input_schema().unwrap()).unwrap(),
            original
        );
        let Some(ResponseFormat::Json {
            schema: Some(authored),
            ..
        }) = request.response_format
        else {
            panic!("authored output schema missing")
        };
        assert_eq!(serde_json::to_value(authored).unwrap(), original);
    }
}

#[test]
fn non_singletons_dangling_and_boolean_root_definitions_stay_intact() {
    for original in [
        json!({"allOf":[{"$ref":"#/definitions/missing"}],"definitions":{}}),
        json!({"allOf":[{"$ref":"#/definitions/node"}],"definitions":{"node":true}}),
        json!({"allOf":[{"$ref":"#/definitions/node"}],"definitions":{"node":false}}),
        json!({"allOf":[{"$ref":"https://example.invalid/node"}]}),
        json!({"allOf":[{"$ref":"#/other/node"}],"other":{"node":{"type":"object"}}}),
        json!({"allOf":[{"$ref":"#/definitions/node","description":"sibling"}],"definitions":{"node":{"type":"object"}}}),
        json!({"allOf":[{"type":"object"},{"required":["name"]}]}),
        json!({"allOf":[]}),
    ] {
        for wire in schemas(&schema_request(original.clone())) {
            assert_eq!(wire, original);
        }
    }
    // Nested singleton wrappers become direct refs even when a root ref cannot expand.
    let original = json!({"type":"object","properties":{"next":{"allOf":[{"$ref":"#/definitions/"}],"description":"keep"}},"definitions":{"":true}});
    for wire in schemas(&schema_request(original)) {
        assert_eq!(
            wire["properties"]["next"],
            json!({"$ref":"#/definitions/","description":"keep"})
        );
    }
}

#[test]
fn recursive_wrappers_normalize_in_schema_children_and_keep_quoted_names() {
    let wrapped = json!({"allOf":[{"$ref":"#/definitions/node"}]});
    let direct = json!({"$ref":"#/definitions/node"});
    for keyword in [
        "properties",
        "patternProperties",
        "definitions",
        "$defs",
        "dependencies",
    ] {
        let original = json!({"type":"object",(keyword):{"child":wrapped}});
        let expected = json!({"type":"object",(keyword):{"child":direct}});
        for wire in schemas(&schema_request(original)) {
            assert_eq!(wire, expected);
        }
    }
    for keyword in [
        "additionalProperties",
        "additionalItems",
        "contains",
        "not",
        "if",
        "then",
        "else",
        "items",
    ] {
        let original = json!({"type":"object",(keyword):wrapped});
        let expected = json!({"type":"object",(keyword):direct});
        for wire in schemas(&schema_request(original)) {
            assert_eq!(wire, expected);
        }
    }
    for keyword in ["anyOf", "oneOf", "items"] {
        let original = json!({"type":"object",(keyword):[wrapped,true]});
        let expected = json!({"type":"object",(keyword):[direct,true]});
        for wire in schemas(&schema_request(original)) {
            assert_eq!(wire, expected);
        }
    }
    for name in ["quoted\"name", "back\\slash", "雪", "node~01"] {
        let encoded = name.replace('~', "~0").replace('/', "~1");
        let original = json!({"allOf":[{"$ref":format!("#/$defs/{encoded}")}],"$defs":{(name):{"type":"object","required":["value"]}}});
        for wire in schemas(&schema_request(original)) {
            assert_eq!(wire["type"], "object");
            assert_eq!(wire["required"], json!(["value"]));
            assert_eq!(
                wire["$defs"][name],
                json!({"type":"object","required":["value"]})
            );
        }
    }
    let dependencies = json!({"type":"object","dependencies":{"name":["age"]},"default":{"allOf":[{"$ref":"literal"}]}});
    for wire in schemas(&schema_request(dependencies.clone())) {
        assert_eq!(wire, dependencies);
    }
}

#[tokio::test]
async fn recursive_schemas_reach_both_actual_api_consumers_without_mutating_validation() {
    let server = MockServer::start().await;
    for responses in [false, true] {
        for stream in [false, true] {
            server.reset().await;
            let endpoint = if responses {
                "/responses"
            } else {
                "/chat/completions"
            };
            let response = match (responses,stream) {
                (true,true) => ResponseTemplate::new(200).set_body_raw("data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n","text/event-stream"),
                (true,false) => ResponseTemplate::new(200).set_body_json(json!({"status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1}})),
                (false,true) => ResponseTemplate::new(200).set_body_raw("data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1}}\n\ndata: [DONE]\n\n","text/event-stream"),
                (false,false) => ResponseTemplate::new(200).set_body_json(json!({"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}})),
            };
            Mock::given(method("POST"))
                .and(path(endpoint))
                .respond_with(response)
                .mount(&server)
                .await;
            let original = json!({"default":{"name":"ALICE","relatives":[]},"allOf":[{"$ref":"#/definitions/person"}],"definitions":{"person":{"type":"object","properties":{"name":{"type":"string","minLength":3},"relatives":{"type":"array","items":{"allOf":[{"$ref":"#/definitions/person"}]}}},"required":["name","relatives"],"additionalProperties":false}}});
            let mut request = schema_request(original.clone());
            request.provider_options =
                Some(serde_json::from_value(json!({"openai":{"stream":stream}})).unwrap());
            let result = if responses {
                OpenAiResponsesModel::new("fixture", "fixture")
                    .with_base_url(server.uri())
                    .generate(request.clone())
                    .await
            } else {
                OpenAiChatModel::new("fixture", "fixture")
                    .with_base_url(server.uri())
                    .generate(request.clone())
                    .await
            }
            .unwrap();
            assert!(result.warnings.is_empty());
            let calls = server.received_requests().await.unwrap();
            assert_eq!(calls.len(), 1);
            let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
            let format = if responses {
                &body["text"]["format"]
            } else {
                &body["response_format"]["json_schema"]
            };
            assert_eq!(format["strict"], false);
            if responses {
                assert_eq!(body["tools"][0]["strict"], false);
            }
            let (tool, output) = if responses {
                (
                    &body["tools"][0]["parameters"],
                    &body["text"]["format"]["schema"],
                )
            } else {
                (
                    &body["tools"][0]["function"]["parameters"],
                    &body["response_format"]["json_schema"]["schema"],
                )
            };
            for wire in [tool, output] {
                assert_eq!(wire["type"], "object");
                assert!(wire.get("allOf").is_none());
                assert_eq!(wire["required"], json!(["name", "relatives"]));
                assert_eq!(wire["properties"]["name"]["minLength"], 3);
                assert_eq!(wire["additionalProperties"], false);
                assert_eq!(
                    wire["properties"]["relatives"]["items"],
                    json!({"$ref":"#/definitions/person"})
                );
                assert_eq!(wire["default"], original["default"]);
            }
            assert_eq!(
                serde_json::to_value(request.tools[0].input_schema().unwrap()).unwrap(),
                original
            );
        }
    }
}
