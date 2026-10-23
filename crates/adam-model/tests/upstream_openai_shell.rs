//! Hosted Responses shell projection and history from vercel/ai#23441.
use adam_model::providers::OpenAiResponsesModel;
use adam_model::{GeneratedPart, LanguageModel, ModelRequest, ToolSpec};
use adam_protocol::JsonObject;
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

fn request(messages: Value, stream: bool, store: bool, environment: Value) -> ModelRequest {
    let mut request = ModelRequest::new(serde_json::from_value(messages).unwrap());
    request.tools = vec![ToolSpec::Provider {
        name: "remote_terminal".into(),
        id: "openai.shell".into(),
        args: serde_json::from_value(if environment.is_null() {
            json!({})
        } else {
            json!({"environment":environment})
        })
        .unwrap(),
        provider_options: None,
    }];
    request.provider_options = Some(JsonObject::from_iter([(
        "openai".into(),
        json!({"stream":stream,"store":store}),
    )]));
    request
}
fn call() -> Value {
    json!({"type":"shell_call","id":"sc-original","call_id":"call-shell","status":"completed","action":{"commands":["pwd","echo done"],"timeout_ms":750.5,"max_output_length":2048}})
}
fn output() -> Value {
    json!({"type":"shell_call_output","id":"so-distinct","call_id":"call-shell","status":"completed","max_output_length":2048,"output":[{"stdout":"/work","stderr":"","outcome":{"type":"exit","exit_code":0}},{"stdout":"","stderr":"timeout","outcome":{"type":"timeout"}}]})
}
async fn mount(server: &MockServer, stream: bool, added: bool, items: Vec<Value>) {
    let response = if stream {
        let mut frames = Vec::new();
        for item in items {
            if added {
                frames.push(json!({"type":"response.output_item.added","item":item}));
            }
            frames.push(json!({"type":"response.output_item.done","item":item}));
        }
        frames.push(json!({"type":"response.completed","response":{"id":"resp-shell","usage":{"input_tokens":1,"output_tokens":1}}}));
        ResponseTemplate::new(200).set_body_raw(
            frames
                .into_iter()
                .map(|v| format!("data: {v}\n\n"))
                .collect::<String>(),
            "text/event-stream",
        )
    } else {
        ResponseTemplate::new(200).set_body_json(json!({"id":"resp-shell","status":"completed","output":items,"usage":{"input_tokens":1,"output_tokens":1}}))
    };
    Mock::given(method("POST"))
        .respond_with(response)
        .mount(server)
        .await;
}

#[tokio::test]
async fn json_and_stream_shell_calls_outputs_keep_controls_names_and_distinct_identity() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        for added in [false, true] {
            for environment in [
                json!({"type":"containerAuto"}),
                json!({"type":"containerReference","containerId":"cn"}),
                json!({"type":"local"}),
                json!({}),
            ] {
                server.reset().await;
                mount(&server, stream, added, vec![call(), output()]).await;
                let result = OpenAiResponsesModel::new("gpt-6-sol", "fixture")
                    .with_base_url(server.uri())
                    .generate(request(
                        json!([{"role":"user","content":"inspect"}]),
                        stream,
                        false,
                        environment.clone(),
                    ))
                    .await
                    .unwrap();
                assert_eq!(result.content.len(), 2);
                let GeneratedPart::ToolCall {
                    tool_call_id,
                    tool_name,
                    input,
                    provider_executed,
                    provider_metadata,
                    invalid,
                    ..
                } = &result.content[0]
                else {
                    panic!("shell call missing")
                };
                assert_eq!(tool_call_id, "call-shell");
                assert_eq!(tool_name, "remote_terminal");
                assert_eq!(
                    input,
                    &json!({"action":{"commands":["pwd","echo done"],"timeoutMs":750.5,"maxOutputLength":2048}})
                );
                assert_eq!(
                    *provider_executed,
                    matches!(
                        environment["type"].as_str(),
                        Some("containerAuto" | "containerReference")
                    )
                );
                assert!(invalid.is_none());
                assert_eq!(
                    provider_metadata.as_ref().unwrap()["openai"]["itemId"],
                    "sc-original"
                );
                let GeneratedPart::ToolResult {
                    tool_call_id,
                    tool_name,
                    result,
                    is_error,
                } = &result.content[1]
                else {
                    panic!("shell output missing")
                };
                assert_eq!(tool_call_id, "call-shell");
                assert_eq!(tool_name, "remote_terminal");
                assert!(!is_error);
                assert_eq!(
                    result,
                    &json!({"maxOutputLength":2048,"output":[{"stdout":"/work","stderr":"","outcome":{"type":"exit","exitCode":0}},{"stdout":"","stderr":"timeout","outcome":{"type":"timeout"}}]})
                );
            }
        }
    }
}

#[tokio::test]
async fn nullable_wire_controls_are_omitted_and_invalid_wire_controls_fail() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        server.reset().await;
        let mut c = call();
        c["action"]["timeout_ms"] = Value::Null;
        c["action"]["max_output_length"] = Value::Null;
        let mut o = output();
        o["max_output_length"] = Value::Null;
        mount(&server, stream, false, vec![c, o]).await;
        let result = OpenAiResponsesModel::new("gpt-6-sol", "fixture")
            .with_base_url(server.uri())
            .generate(request(
                json!([]),
                stream,
                false,
                json!({"type":"containerAuto"}),
            ))
            .await
            .unwrap();
        let GeneratedPart::ToolCall { input, .. } = &result.content[0] else {
            panic!()
        };
        assert_eq!(input, &json!({"action":{"commands":["pwd","echo done"]}}));
        let GeneratedPart::ToolResult { result, .. } = &result.content[1] else {
            panic!()
        };
        assert!(result.get("maxOutputLength").is_none());
        for item in [
            json!({"type":"shell_call","id":"sc","call_id":"call","status":"completed","action":{"commands":[123]}}),
            json!({"type":"shell_call","id":"sc","call_id":"call","status":"completed","action":{"commands":[],"timeout_ms":"SECRET"}}),
            json!({"type":"shell_call_output","id":"out","call_id":"call","status":"completed","output":[{"stdout":"","stderr":"","outcome":{"type":"exit","exit_code":"SECRET"}}]}),
        ] {
            server.reset().await;
            mount(&server, stream, false, vec![item]).await;
            let error = OpenAiResponsesModel::new("gpt-6-sol", "fixture")
                .with_base_url(server.uri())
                .generate(request(json!([]), stream, false, json!({})))
                .await
                .unwrap_err();
            assert!(!error.to_string().contains("SECRET"));
        }
    }
}

#[test]
fn shell_declarations_validate_and_project_all_environment_branches() {
    let model = OpenAiResponsesModel::new("gpt-6-sol", "fixture");
    for (environment, expected) in [
        (Value::Null, json!({"type":"shell"})),
        (
            json!({}),
            json!({"type":"shell","environment":{"type":"local"}}),
        ),
        (
            json!({"type":"local","skills":[{"name":"inspect","description":"inspect files","path":"/skills/inspect","unknown":"omit"}],"unknown":true}),
            json!({"type":"shell","environment":{"type":"local","skills":[{"name":"inspect","description":"inspect files","path":"/skills/inspect"}]}}),
        ),
        (
            json!({"type":"containerReference","containerId":"cn","unknown":true}),
            json!({"type":"shell","environment":{"type":"container_reference","container_id":"cn"}}),
        ),
        (
            json!({"type":"containerAuto","fileIds":["file-a"],"memoryLimit":"4g","networkPolicy":{"type":"allowlist","allowedDomains":["example.com"],"domainSecrets":[{"domain":"example.com","name":"TOKEN","value":"fixture","extra":"omit"}]},"skills":[{"type":"skillReference","providerReference":{"openai":"skill-a"}},{"type":"skillReference","providerReference":{"openai":""},"version":"2"},{"type":"inline","name":"inspect","description":"files","source":{"type":"base64","mediaType":"application/zip","data":"UEs="}}]}),
            json!({"type":"shell","environment":{"type":"container_auto","file_ids":["file-a"],"memory_limit":"4g","network_policy":{"type":"allowlist","allowed_domains":["example.com"],"domain_secrets":[{"domain":"example.com","name":"TOKEN","value":"fixture"}]},"skills":[{"type":"skill_reference","skill_id":"skill-a","version":"latest"},{"type":"skill_reference","skill_id":"","version":"2"},{"type":"inline","name":"inspect","description":"files","source":{"type":"base64","media_type":"application/zip","data":"UEs="}}]}}),
        ),
        (
            json!({"type":"containerAuto","networkPolicy":{"type":"disabled","allowedDomains":["ignored"]}}),
            json!({"type":"shell","environment":{"type":"container_auto","network_policy":{"type":"disabled"}}}),
        ),
    ] {
        let mut req = request(json!([]), false, false, environment);
        req.tool_choice = Some(adam_model::ToolChoice::Tool {
            tool_name: "remote_terminal".into(),
        });
        let before = serde_json::to_value(&req.messages).unwrap();
        let body = model.build_body(&req).unwrap();
        assert_eq!(body["tools"][0], expected);
        assert_eq!(
            body["tool_choice"],
            json!({"type":"function","name":"shell"})
        );
        assert_eq!(serde_json::to_value(&req.messages).unwrap(), before);
    }
}

#[tokio::test]
async fn invalid_shell_declarations_fail_before_http_without_leaking_reference_or_secret() {
    let server = MockServer::start().await;
    for environment in [
        json!({"type":"unsupported"}),
        json!({"type":"containerReference"}),
        json!({"type":"containerAuto","memoryLimit":"2g"}),
        json!({"type":"containerAuto","fileIds":null}),
        json!({"type":"containerAuto","networkPolicy":{"type":"allowlist"}}),
        json!({"type":"containerAuto","skills":[{"type":"skillReference","providerReference":{"azure":"SECRET"}}]}),
        json!({"skills":[{"name":"x","path":"/x"}]}),
        json!({"type":"local","skills":null}),
    ] {
        server.reset().await;
        let error = OpenAiResponsesModel::new("gpt-6-sol", "fixture")
            .with_base_url(server.uri())
            .generate(request(json!([]), false, false, environment))
            .await
            .unwrap_err();
        assert!(!error.to_string().contains("SECRET"));
        assert!(server.received_requests().await.unwrap().is_empty());
    }
}

fn history(assistant_output: bool, provider_executed: bool, identified: bool) -> Value {
    let mut call = json!({"type":"tool-call","toolCallId":"call-shell","toolName":"remote_terminal","input":{"action":{"commands":["pwd"],"timeoutMs":25,"maxOutputLength":64,"unknown":true}},"providerExecuted":provider_executed});
    if identified {
        call["providerOptions"] = json!({"openai":{"itemId":"sc-original"}});
    }
    let result = json!({"type":"tool-result","toolCallId":"call-shell","toolName":"remote_terminal","output":{"type":"json","value":{"maxOutputLength":64,"output":[{"stdout":"/work","stderr":"","outcome":{"type":"exit","exitCode":0}}]}},"providerOptions":{"openai":{"itemId":"sc-original"}}});
    if assistant_output {
        json!([{"role":"assistant","content":[call,result]}])
    } else {
        json!([{"role":"assistant","content":[call]},{"role":"tool","content":[result]}])
    }
}

#[tokio::test]
async fn shell_history_replay_preserves_separate_output_and_both_store_modes() {
    let server = MockServer::start().await;
    for store in [false, true] {
        for assistant in [false, true] {
            for provider in [false, true] {
                for identified in [false, true] {
                    server.reset().await;
                    mount(&server, false, false, vec![]).await;
                    let messages = history(assistant, provider, identified);
                    let serialized = serde_json::to_string(&messages).unwrap();
                    let req = request(
                        serde_json::from_str(&serialized).unwrap(),
                        false,
                        store,
                        json!({"type":"containerAuto"}),
                    );
                    let before = serde_json::to_value(&req.messages).unwrap();
                    OpenAiResponsesModel::new("gpt-6-sol", "fixture")
                        .with_base_url(server.uri())
                        .generate(req.clone())
                        .await
                        .unwrap();
                    let body: Value = server.received_requests().await.unwrap()[0]
                        .body_json()
                        .unwrap();
                    let items = body["input"].as_array().unwrap();
                    if store && identified {
                        assert_eq!(
                            items[0],
                            json!({"type":"item_reference","id":"sc-original"})
                        );
                    } else if store && provider {
                        assert_eq!(items.len(), 1);
                    } else {
                        assert_eq!(items[0]["type"], "shell_call");
                        assert_eq!(items[0]["call_id"], "call-shell");
                        assert_eq!(
                            items[0]["action"],
                            json!({"commands":["pwd"],"timeout_ms":25,"max_output_length":64})
                        );
                        assert_eq!(
                            items[0].get("id"),
                            identified.then(|| json!("sc-original")).as_ref()
                        );
                    }
                    assert_eq!(
                        items.last().unwrap(),
                        &json!({"type":"shell_call_output","call_id":"call-shell","max_output_length":64,"output":[{"stdout":"/work","stderr":"","outcome":{"type":"exit","exit_code":0}}]})
                    );
                    assert_eq!(serde_json::to_value(&req.messages).unwrap(), before);
                }
            }
        }
    }
}

#[test]
fn shell_continuation_filters_only_source_owned_calls_and_keeps_plain_function_pairs() {
    let model = OpenAiResponsesModel::new("gpt-6-sol", "fixture");
    for key in ["conversation", "previousResponseId"] {
        for store in [false, true] {
            let mut messages = history(true, true, true);
            messages.as_array_mut().unwrap().push(json!({"role":"assistant","content":[{"type":"tool-call","toolCallId":"plain","toolName":"ordinary","input":{},"providerOptions":{"openai":{"itemId":"fc"}}}]}));
            messages.as_array_mut().unwrap().push(json!({"role":"tool","content":[{"type":"tool-result","toolCallId":"plain","toolName":"ordinary","output":{"type":"text","value":"ok"}}]}));
            let mut req = request(messages, false, store, json!({}));
            req.provider_options.as_mut().unwrap()["openai"][key] = json!("existing");
            let body = model.build_body(&req).unwrap();
            let items = body["input"].as_array().unwrap();
            if key == "conversation" {
                assert!(
                    !items
                        .iter()
                        .any(|i| i["type"] == "shell_call" || i["type"] == "shell_call_output")
                );
                assert!(!items.iter().any(|i| i["type"] == "function_call"));
            } else {
                assert_eq!(
                    items.iter().filter(|i| i["type"] == "shell_call").count(),
                    usize::from(!store)
                );
                assert!(items.iter().any(|i| i["type"] == "shell_call_output"));
                assert!(
                    items
                        .iter()
                        .any(|i| i["type"] == "function_call" && i["call_id"] == "plain")
                );
            }
            assert!(
                items
                    .iter()
                    .any(|i| i["type"] == "function_call_output" && i["call_id"] == "plain")
            );
            assert!(!items.iter().any(|i| i["type"] == "item_reference"));
        }
    }
}

#[test]
fn shell_history_schema_rejects_null_controls_but_omits_nonjson_assistant_results() {
    let model = OpenAiResponsesModel::new("gpt-6-sol", "fixture");
    for (part, key) in [
        (0, "timeoutMs"),
        (0, "maxOutputLength"),
        (1, "maxOutputLength"),
    ] {
        let mut messages = history(true, false, false);
        if part == 0 {
            messages[0]["content"][part]["input"]["action"][key] = Value::Null;
        } else {
            messages[0]["content"][part]["output"]["value"][key] = Value::Null;
        }
        assert!(
            model
                .build_body(&request(messages, false, false, json!({})))
                .is_err()
        );
    }
    let mut messages = history(true, false, false);
    messages[0]["content"][1]["output"] = json!({"type":"text","value":"not json"});
    let body = model
        .build_body(&request(messages, false, false, json!({})))
        .unwrap();
    assert_eq!(body["input"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn generated_shell_roundtrips_through_serialized_history_and_a_second_actual_request() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        for store in [false, true] {
            server.reset().await;
            mount(&server, stream, false, vec![call(), output()]).await;
            let model =
                OpenAiResponsesModel::new("gpt-6-sol", "fixture").with_base_url(server.uri());
            let generated = model
                .generate(request(
                    json!([]),
                    stream,
                    store,
                    json!({"type":"containerAuto"}),
                ))
                .await
                .unwrap();
            let parts: Vec<Value> = generated.content.into_iter().map(|part| match part {
                GeneratedPart::ToolCall {tool_call_id,tool_name,input,provider_executed,provider_metadata,..} => json!({"type":"tool-call","toolCallId":tool_call_id,"toolName":tool_name,"input":input,"providerExecuted":provider_executed,"providerOptions":provider_metadata}),
                GeneratedPart::ToolResult {tool_call_id,tool_name,result,is_error:false}=>json!({"type":"tool-result","toolCallId":tool_call_id,"toolName":tool_name,"output":{"type":"json","value":result},"providerExecuted":true}),
                _=>panic!("unexpected shell output"),
            }).collect();
            let serialized =
                serde_json::to_vec(&json!([{"role":"assistant","content":parts}])).unwrap();
            server.reset().await;
            mount(&server, stream, false, vec![]).await;
            model
                .generate(request(
                    serde_json::from_slice(&serialized).unwrap(),
                    stream,
                    store,
                    json!({"type":"containerAuto"}),
                ))
                .await
                .unwrap();
            let body: Value = server.received_requests().await.unwrap()[0]
                .body_json()
                .unwrap();
            assert_eq!(
                body["input"][0]["type"],
                if store {
                    "item_reference"
                } else {
                    "shell_call"
                }
            );
            assert_eq!(body["input"][0]["id"], "sc-original");
            assert_eq!(
                body["input"][1],
                output()
                    .as_object()
                    .map(|o| {
                        let mut o = o.clone();
                        o.remove("id");
                        o.remove("status");
                        Value::Object(o)
                    })
                    .unwrap()
            );
        }
    }
}

#[test]
fn execution_denied_json_is_skipped_only_in_the_assistant_result_branch() {
    let model = OpenAiResponsesModel::new("gpt-6-sol", "fixture");
    for assistant in [false, true] {
        let mut messages = history(assistant, false, false);
        let (message, part) = if assistant { (0, 1) } else { (1, 0) };
        messages[message]["content"][part]["output"] =
            json!({"type":"json","value":{"type":"execution-denied","reason":"declined"}});
        let result = model.build_body(&request(messages, false, false, json!({})));
        if assistant {
            assert_eq!(result.unwrap()["input"].as_array().unwrap().len(), 1);
        } else {
            assert!(result.is_err());
        }
    }
}

#[tokio::test]
async fn modeled_shell_wire_items_validate_identity_and_status_on_added_and_done() {
    let server = MockServer::start().await;
    for stream in [true, false] {
        for added in [true, false] {
            for kind in ["call", "output"] {
                for key in ["status", "id", "call_id"] {
                    server.reset().await;
                    let mut item = if kind == "call" { call() } else { output() };
                    item.as_object_mut().unwrap().remove(key);
                    mount(&server, stream, added, vec![item]).await;
                    assert!(
                        OpenAiResponsesModel::new("gpt-6-sol", "fixture")
                            .with_base_url(server.uri())
                            .generate(request(json!([]), stream, false, json!({})))
                            .await
                            .is_err(),
                        "missing {key} in {kind} (stream={stream},added={added})"
                    );
                }
                for status in [json!("invalid"), Value::Null, json!(12)] {
                    server.reset().await;
                    let mut item = if kind == "call" { call() } else { output() };
                    item["status"] = status;
                    mount(&server, stream, added, vec![item]).await;
                    assert!(
                        OpenAiResponsesModel::new("gpt-6-sol", "fixture")
                            .with_base_url(server.uri())
                            .generate(request(json!([]), stream, false, json!({})))
                            .await
                            .is_err()
                    );
                }
            }
        }
    }
}

#[test]
fn shell_history_alias_mapping_ignores_unknown_ids_and_keeps_last_known_precedence() {
    let model = OpenAiResponsesModel::new("gpt-6-sol", "fixture");
    for (alias, ids, expected) in [
        ("shell", vec!["vendor.unknown"], "shell_call"),
        ("shell", vec!["openai.unknown"], "shell_call"),
        ("shell", vec!["openai.web_search"], "function_call"),
        (
            "remote_terminal",
            vec!["openai.web_search", "openai.shell", "vendor.unknown"],
            "shell_call",
        ),
        (
            "remote_terminal",
            vec!["openai.shell", "openai.web_search"],
            "function_call",
        ),
    ] {
        let mut messages = history(false, false, false);
        messages[0]["content"][0]["toolName"] = json!(alias);
        messages[1]["content"][0]["toolName"] = json!(alias);
        let mut req = request(messages, false, false, json!({}));
        for id in ids {
            req.tools.push(ToolSpec::Provider {
                name: alias.into(),
                id: id.into(),
                args: Default::default(),
                provider_options: None,
            });
        }
        let body = model.build_body(&req).unwrap();
        assert_eq!(body["input"][0]["type"], expected, "alias {alias}");
        assert_eq!(
            body["input"][1]["type"],
            if expected == "shell_call" {
                "shell_call_output"
            } else {
                "function_call_output"
            }
        );
    }
}

#[test]
fn forced_shell_choices_follow_source_function_fallback_and_last_known_alias_mapping() {
    let model = OpenAiResponsesModel::new("gpt-6-sol", "fixture");
    for (ids, expected) in [
        (vec![], json!({"type":"function","name":"shell"})),
        (
            vec!["vendor.unknown"],
            json!({"type":"function","name":"shell"}),
        ),
        (
            vec!["openai.web_search", "openai.shell"],
            json!({"type":"function","name":"shell"}),
        ),
        (
            vec!["openai.shell", "openai.web_search"],
            json!({"type":"web_search"}),
        ),
        (
            vec!["openai.code_interpreter"],
            json!({"type":"code_interpreter"}),
        ),
        (
            vec!["openai.local_shell"],
            json!({"type":"function","name":"local_shell"}),
        ),
    ] {
        let mut req = request(json!([]), false, false, json!({}));
        for id in ids {
            req.tools.push(ToolSpec::Provider {
                name: "remote_terminal".into(),
                id: id.into(),
                args: Default::default(),
                provider_options: None,
            });
        }
        req.tool_choice = Some(adam_model::ToolChoice::Tool {
            tool_name: "remote_terminal".into(),
        });
        assert_eq!(model.build_body(&req).unwrap()["tool_choice"], expected);
    }
}
