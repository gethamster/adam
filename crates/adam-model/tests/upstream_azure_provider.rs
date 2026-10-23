//! Frozen Azure deployment identity, option namespaces and stateless replay contracts.
#![allow(clippy::result_large_err)]
use adam_definitions::agent::{ModelApi, ModelInstance};
use adam_model::ModelRequest;
use adam_model::resolve::{DefaultModelResolver, EnvCredentials};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

fn resolver() -> DefaultModelResolver {
    DefaultModelResolver::new(EnvCredentials {
        extra: BTreeMap::from([("AZURE_FIXTURE_KEY".into(), "azure-fixture".into())]),
        ..Default::default()
    })
}
fn instance(server: &MockServer, api: ModelApi, deployment_urls: bool) -> ModelInstance {
    ModelInstance {
        provider: if api == ModelApi::Responses {
            "azure.responses"
        } else {
            "azure.chat"
        }
        .into(),
        model_id: "production-chat".into(),
        base_url: Some(format!("{}/openai", server.uri())),
        api_key_env: Some("AZURE_FIXTURE_KEY".into()),
        api: Some(api),
        provider_options: serde_json::from_value(json!({"azure":{
            "modelId":"gpt-5", "apiVersion":"2026-01-01", "useDeploymentBasedUrls":deployment_urls
        }}))
        .unwrap(),
    }
}
fn request(messages: Value, options: Value) -> ModelRequest {
    let mut req = ModelRequest::new(serde_json::from_value(messages).unwrap());
    req.provider_options = serde_json::from_value(options).unwrap();
    req
}
async fn fixture(server: &MockServer, stream: bool) {
    server.reset().await;
    let response = json!({
        "id":"response-fixture", "model":"returned-provider-model", "created":1, "created_at":1,
        "status":"completed", "output":[],
        "choices":[{"index":0,"message":{"role":"assistant","content":"OK"},"text":"OK","finish_reason":"stop"}],
        "usage":{"prompt_tokens":2,"completion_tokens":1,"input_tokens":2,"output_tokens":1,"total_tokens":3}
    });
    // Both protocols accept extra fields. Keeping the RED fixture readable by the
    // existing generic Chat route lets assertions observe its actual wrong request.
    let response = if stream {
        let created = json!({"type":"response.created","response":response,"id":"response-fixture","model":"returned-provider-model","created":1,"choices":[]});
        let completed = json!({"type":"response.completed","response":response,"id":"response-fixture","model":"returned-provider-model","created":1,"choices":[{"index":0,"delta":{"content":"OK"},"text":"OK","finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":1,"total_tokens":3}});
        ResponseTemplate::new(200).set_body_raw(
            format!("data: {created}\n\ndata: {completed}\n\ndata: [DONE]\n\n"),
            "text/event-stream",
        )
    } else {
        ResponseTemplate::new(200).set_body_json(response)
    };
    Mock::given(method("POST"))
        .respond_with(response)
        .mount(server)
        .await;
}

#[tokio::test]
async fn resolver_azure_responses_routes_by_deployment_and_reports_the_underlying_model() {
    let server = MockServer::start().await;
    for deployment_urls in [false, true] {
        for stream in [false, true] {
            fixture(&server, stream).await;
            let model = resolver()
                .resolve_instance(&instance(&server, ModelApi::Responses, deployment_urls))
                .unwrap();
            let mut req = request(
                json!([{"role":"system","content":"Helpful"},{"role":"user","content":"Hello"}]),
                json!({"azure":{"stream":stream}}),
            );
            req.temperature = Some(0.5);
            let result = model.generate(req).await.unwrap();
            let calls = server.received_requests().await.unwrap();
            assert_eq!(calls.len(), 1);
            let expected = if deployment_urls {
                "/openai/deployments/production-chat/responses"
            } else {
                "/openai/responses"
            };
            assert_eq!(calls[0].url.path(), expected);
            assert_eq!(
                calls[0].url.query(),
                deployment_urls.then_some("api-version=2026-01-01")
            );
            assert_eq!(calls[0].headers["api-key"], "azure-fixture");
            assert!(!calls[0].headers.contains_key("authorization"));
            let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
            assert_eq!(body["model"], "production-chat");
            assert_eq!(body["input"][0]["role"], "developer");
            assert!(body.get("temperature").is_none());
            for key in [
                "modelId",
                "resourceName",
                "apiVersion",
                "useDeploymentBasedUrls",
            ] {
                assert!(body.get(key).is_none(), "{key}");
            }
            assert_eq!(model.provider(), "azure.responses");
            assert_eq!(model.model_id(), "gpt-5");
            assert_eq!(
                result.response.model_id.as_deref(),
                Some("returned-provider-model")
            );
        }
    }
}

#[tokio::test]
async fn azure_chat_keeps_the_frozen_openai_reasoning_summary_warning() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        for summary in [
            None,
            Some(Value::Null),
            Some(json!("detailed")),
            Some(json!(42)),
        ] {
            fixture(&server, stream).await;
            let model = resolver()
                .resolve_instance(&instance(&server, ModelApi::ChatCompletions, false))
                .unwrap();
            let mut options = json!({"azure":{"stream":stream,"reasoningSummary":"ignored Azure value"},"openai":{"stream":stream}});
            if let Some(value) = &summary {
                options["openai"]["reasoningSummary"] = value.clone();
            }
            let result = model
                .generate(request(json!([{"role":"user","content":"Hello"}]), options))
                .await
                .unwrap();
            let warned = summary.as_ref().is_some_and(|value| !value.is_null());
            assert_eq!(result.warnings.len(), usize::from(warned));
            if warned {
                assert!(
                    result.warnings[0].contains("reasoningSummary")
                        && result.warnings[0].contains("Responses")
                );
            }
            let calls = server.received_requests().await.unwrap();
            let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
            assert!(body.get("reasoningSummary").is_none());
            assert_eq!(calls[0].url.path(), "/openai/chat/completions");
            assert_eq!(model.provider(), "azure.chat");
        }
    }
}

#[tokio::test]
async fn azure_custom_hosted_replay_uses_azure_item_identity_in_both_storage_modes() {
    let server = MockServer::start().await;
    for tool_id in ["openai.web_search", "openai.web_search_preview"] {
        for store in [false, true] {
            for item_id in [None, Some("ws_azure")] {
                let azure_metadata = item_id.map(|id| json!({"itemId":id})).unwrap_or(json!({}));
                let expected_id = item_id.unwrap_or("call_search");
                fixture(&server, false).await;
                let model = resolver()
                    .resolve_instance(&instance(&server, ModelApi::Responses, false))
                    .unwrap();
                let mut req = request(
                    json!([
                        {"role":"assistant","content":[{"type":"tool-result","toolCallId":"call_search","toolName":"webSearch","providerOptions":{"azure":azure_metadata,"openai":{"itemId":"wrong_openai_id"}},"output":{"type":"json","value":{"action":{"type":"search","query":"Azure SDK"},"sources":[{"type":"url","url":"https://example.com/docs"}]}}}]},
                        {"role":"user","content":"Summarize"}
                    ]),
                    json!({"azure":{"stream":false,"store":store}}),
                );
                req.tools = serde_json::from_value(
                    json!([{"type":"provider","id":tool_id,"name":"webSearch","args":{}}]),
                )
                .unwrap();
                model.generate(req).await.unwrap();
                let calls = server.received_requests().await.unwrap();
                let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
                assert_eq!(
                    body["input"][0],
                    if store {
                        json!({"type":"item_reference","id":expected_id})
                    } else {
                        json!({"type":"web_search_call","id":expected_id,"status":"completed","action":{"type":"search","query":"Azure SDK","sources":[{"type":"url","url":"https://example.com/docs"}]}})
                    }
                );
                assert_eq!(
                    body["tools"][0]["type"],
                    tool_id.strip_prefix("openai.").unwrap()
                );
                assert!(
                    body["include"]
                        .as_array()
                        .unwrap()
                        .contains(&json!("web_search_call.action.sources"))
                );
            }
        }
    }
}

#[test]
fn azure_completion_api_adds_one_wire_value_without_rewriting_existing_values() {
    for (name, api) in [
        ("responses", ModelApi::Responses),
        ("chat-completions", ModelApi::ChatCompletions),
        ("messages", ModelApi::Messages),
        ("gemini", ModelApi::Gemini),
    ] {
        assert_eq!(serde_json::to_value(api).unwrap(), json!(name));
        assert_eq!(
            serde_json::from_value::<ModelApi>(json!(name)).unwrap(),
            api
        );
    }
    let completion = serde_json::from_value::<ModelApi>(json!("completions"));
    assert!(
        completion.is_ok(),
        "legacy Completion needs a distinct serialized API, not Chat fallback"
    );
}

#[test]
fn authored_compiler_retains_explicit_empty_model_identity_with_a_real_azure_deployment() {
    use adam_compiler::model_catalog::EmptyModelCatalog;
    use adam_compiler::normalize_agent_config::{
        NormalizeModelInput, normalize_authored_model_reference,
    };
    use adam_definitions::agent::StaticModel;
    use adam_definitions::source_ref::ModuleSourceRef;
    let source = ModuleSourceRef::new("azure-source", "agents/azure.rs");
    let model = StaticModel::Instance(ModelInstance {
        provider: "azure.responses".into(),
        model_id: String::new(),
        base_url: None,
        api_key_env: None,
        api: Some(ModelApi::Responses),
        provider_options: serde_json::from_value(
            json!({"azure":{"deploymentId":"production-chat"}}),
        )
        .unwrap(),
    });
    let compiled = normalize_authored_model_reference(NormalizeModelInput {
        model_catalog: &EmptyModelCatalog,
        purpose: "Azure source model",
        context_window_tokens: Some(8192),
        provider_options: None,
        source: Some(&source),
        source_path: None,
        value: &model,
    });
    assert!(
        compiled.is_ok(),
        "an explicit empty override is distinct from an absent deployment: {compiled:?}"
    );
    assert_eq!(compiled.unwrap().id, "azure/");
}

#[test]
fn azure_compiler_exception_rejects_other_providers_apis_and_invalid_deployments() {
    use adam_compiler::model_catalog::EmptyModelCatalog;
    use adam_compiler::normalize_agent_config::{
        NormalizeModelInput, normalize_authored_model_reference,
    };
    use adam_definitions::{agent::StaticModel, source_ref::ModuleSourceRef};
    let source = ModuleSourceRef::new("azure-source", "agents/azure.rs");
    for (provider, api, deployment) in [
        ("openai", ModelApi::Responses, json!("valid")),
        ("azure.deepseek", ModelApi::ChatCompletions, json!("valid")),
        ("azure.unknown", ModelApi::Responses, json!("valid")),
        ("azure.responses", ModelApi::Messages, json!("valid")),
        ("azure.chat", ModelApi::Responses, json!("valid")),
        ("azure", ModelApi::Responses, json!("")),
        ("azure", ModelApi::Responses, Value::Null),
        ("azure", ModelApi::Responses, json!(42)),
    ] {
        let model = StaticModel::Instance(ModelInstance {
            provider: provider.into(),
            model_id: String::new(),
            base_url: None,
            api_key_env: None,
            api: Some(api),
            provider_options: serde_json::from_value(json!({"azure":{"deploymentId":deployment}}))
                .unwrap(),
        });
        assert!(
            normalize_authored_model_reference(NormalizeModelInput {
                model_catalog: &EmptyModelCatalog,
                purpose: "invalid Azure model",
                context_window_tokens: Some(8192),
                provider_options: None,
                source: Some(&source),
                source_path: None,
                value: &model,
            })
            .is_err(),
            "{provider} {api:?}"
        );
    }
}

#[tokio::test]
async fn azure_nullish_and_explicit_empty_model_identity_survive_resolver_and_http() {
    let server = MockServer::start().await;
    for override_value in [
        None,
        Some(Value::Null),
        Some(json!("")),
        Some(json!("gpt-5")),
    ] {
        fixture(&server, false).await;
        let mut descriptor = instance(&server, ModelApi::Responses, false);
        let config = descriptor
            .provider_options
            .as_mut()
            .unwrap()
            .get_mut("azure")
            .unwrap();
        config.remove("modelId");
        if let Some(value) = &override_value {
            config.insert("modelId".into(), value.clone());
        }
        let serialized = serde_json::to_value(&descriptor).unwrap();
        let descriptor = serde_json::from_value(serialized).unwrap();
        let model = resolver().resolve_instance(&descriptor).unwrap();
        assert_eq!(
            model.model_id(),
            override_value
                .as_ref()
                .and_then(Value::as_str)
                .unwrap_or("production-chat")
        );
        let mut req = request(
            json!([{"role":"user","content":"hello"}]),
            json!({"azure":{"stream":false}}),
        );
        req.temperature = Some(0.5);
        model.generate(req).await.unwrap();
        let calls = server.received_requests().await.unwrap();
        let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
        assert_eq!(body["model"], "production-chat");
        assert_eq!(
            body.get("temperature").is_none(),
            override_value == Some(json!("gpt-5"))
        );
    }
}

#[test]
fn unsupported_completion_pairs_fail_before_generic_or_native_provider_fallbacks() {
    let resolver = resolver();
    for provider in [
        "openai",
        "anthropic",
        "google",
        "google.vertex.chat",
        "mistral",
        "gateway",
        "ollama",
        "compatible",
        "azure.deepseek",
    ] {
        let descriptor = ModelInstance {
            provider: provider.into(),
            model_id: "model".into(),
            base_url: Some("http://127.0.0.1:1".into()),
            api_key_env: Some("AZURE_FIXTURE_KEY".into()),
            api: Some(ModelApi::Completions),
            provider_options: None,
        };
        assert!(
            resolver.resolve_instance(&descriptor).is_err(),
            "{provider}"
        );
    }
    for (provider, api) in [
        ("azure.responses", ModelApi::ChatCompletions),
        ("azure.chat", ModelApi::Responses),
        ("azure", ModelApi::Messages),
        ("azure.unknown", ModelApi::Responses),
    ] {
        let descriptor = ModelInstance {
            provider: provider.into(),
            model_id: "deployment".into(),
            base_url: Some("http://127.0.0.1:1".into()),
            api_key_env: Some("AZURE_FIXTURE_KEY".into()),
            api: Some(api),
            provider_options: None,
        };
        assert!(
            resolver.resolve_instance(&descriptor).is_err(),
            "{provider}"
        );
    }
}

#[tokio::test]
async fn azure_responses_nullish_namespace_falls_back_but_empty_namespace_suppresses() {
    let server = MockServer::start().await;
    for azure in [
        None,
        Some(Value::Null),
        Some(json!({})),
        Some(json!({"reasoningSummary":"detailed"})),
    ] {
        fixture(&server, azure.as_ref().is_some_and(Value::is_object)).await;
        let model = resolver()
            .resolve_instance(&instance(&server, ModelApi::Responses, false))
            .unwrap();
        let mut options =
            json!({"openai":{"stream":false,"reasoningSummary":"auto","store":false}});
        if let Some(value) = &azure {
            options["azure"] = value.clone();
        }
        let req = request(json!([{"role":"user","content":"hello"}]), options);
        model.generate(req).await.unwrap();
        let calls = server.received_requests().await.unwrap();
        let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
        let fallback = azure.as_ref().is_none_or(Value::is_null);
        assert_eq!(body["store"], json!(!fallback));
        assert_eq!(
            body["reasoning"].get("summary").cloned(),
            if fallback {
                Some(json!("auto"))
            } else {
                azure
                    .as_ref()
                    .and_then(|v| v.get("reasoningSummary"))
                    .cloned()
            }
        );
    }
}

#[tokio::test]
async fn azure_legacy_completion_uses_text_protocol_in_json_and_sse_with_both_url_modes() {
    let server = MockServer::start().await;
    for deployment_urls in [false, true] {
        for stream in [false, true] {
            server.reset().await;
            let response = json!({"id":"legacy-id","model":"returned-legacy","created":12,"choices":[{"index":0,"text":"answer","finish_reason":"stop","logprobs":{"tokens":["answer"],"token_logprobs":[-0.1],"top_logprobs":[{"answer":-0.1}]}}],"usage":{"prompt_tokens":7,"completion_tokens":1,"total_tokens":8}});
            let template = if stream {
                ResponseTemplate::new(200).set_body_raw(
                    format!("data: {response}\n\ndata: [DONE]\n\n"),
                    "text/event-stream",
                )
            } else {
                ResponseTemplate::new(200).set_body_json(response)
            };
            Mock::given(method("POST"))
                .respond_with(template)
                .mount(&server)
                .await;
            let mut descriptor = instance(&server, ModelApi::Completions, deployment_urls);
            descriptor.provider = "azure.completion".into();
            let model = resolver().resolve_instance(&descriptor).unwrap();
            let mut req = request(
                json!([{"role":"system","content":"Be helpful"},{"role":"user","content":[{"type":"text","text":"first"},{"type":"text","text":" second"}]},{"role":"assistant","content":"earlier"},{"role":"user","content":"next"}]),
                json!({"openai":{"logprobs":true,"user":"base"},"azure":{"stream":stream,"logprobs":2.5,"user":"azure","echo":true,"logitBias":{"13":-4},"suffix":"!"}}),
            );
            req.temperature = Some(0.5);
            req.stop_sequences = Some(vec!["END".into()]);
            let result = model.generate(req).await.unwrap();
            assert_eq!(result.text(), "answer");
            assert_eq!(result.response.model_id.as_deref(), Some("returned-legacy"));
            assert_eq!(result.usage.input_tokens, 7);
            assert_eq!(result.usage.output_tokens, 1);
            assert!(
                result
                    .provider_metadata
                    .as_ref()
                    .unwrap()
                    .contains_key("openai")
            );
            let calls = server.received_requests().await.unwrap();
            assert_eq!(
                calls[0].url.path(),
                if deployment_urls {
                    "/openai/deployments/production-chat/completions"
                } else {
                    "/openai/completions"
                }
            );
            let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
            assert_eq!(
                body["prompt"],
                "Be helpful\n\nuser:\nfirst second\n\nassistant:\nearlier\n\nuser:\nnext\n\nassistant:\n"
            );
            assert_eq!(body["model"], "production-chat");
            assert_eq!(body["temperature"], 0.5);
            assert_eq!(body["stop"], json!(["\nuser:", "END"]));
            assert_eq!(body["logprobs"], 2.5);
            assert_eq!(body["logit_bias"], json!({"13":-4}));
            assert_eq!(body["user"], "azure");
            assert_eq!(body["suffix"], "!");
            assert!(body.get("messages").is_none());
            assert!(body.get("input").is_none());
        }
    }
}

#[tokio::test]
async fn azure_completion_rejects_nonportable_prompt_and_invalid_options_before_http() {
    let server = MockServer::start().await;
    let mut descriptor = instance(&server, ModelApi::Completions, false);
    descriptor.provider = "azure.completion".into();
    let model = resolver().resolve_instance(&descriptor).unwrap();
    for messages in [
        json!([]),
        json!([{"role":"user","content":"hello"},{"role":"system","content":"late"}]),
        json!([{"role":"assistant","content":[{"type":"tool-call","toolCallId":"c","toolName":"f","input":{}}]}]),
        json!([{"role":"tool","content":[{"type":"tool-result","toolCallId":"c","toolName":"f","output":{"type":"text","value":"ok"}}]}]),
    ] {
        assert!(
            model
                .generate(request(messages, json!({"azure":{"stream":false}})))
                .await
                .is_err()
        );
    }
    for (key, value) in [
        ("echo", json!("true")),
        ("logprobs", json!([])),
        ("logitBias", json!({"1":"bad"})),
        ("suffix", json!(1)),
        ("user", json!(false)),
    ] {
        let mut options = json!({"azure":{"stream":false}});
        options["azure"][key] = value;
        assert!(
            model
                .generate(request(json!([{"role":"user","content":"hello"}]), options))
                .await
                .is_err(),
            "{key}"
        );
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn azure_authentication_headers_redaction_and_redirects_use_guarded_transport() {
    use adam_model::model::LanguageModel;
    use adam_model::model_auth::transport::ModelAuth;
    use adam_model::providers::{AzureAuthentication, AzureOpenAiProvider, AzureProviderSettings};
    let server = MockServer::start().await;
    for token in [false, true] {
        fixture(&server, false).await;
        let auth = if token {
            AzureAuthentication::EntraToken(ModelAuth::from("private-token"))
        } else {
            AzureAuthentication::ApiKey(ModelAuth::from("private-key"))
        };
        let settings = AzureProviderSettings {
            base_url: Some(server.uri()),
            ..Default::default()
        };
        let provider = AzureOpenAiProvider::new(settings, auth).unwrap();
        assert!(!format!("{provider:?}").contains("private-"));
        let model = provider.responses("deployment", None).unwrap();
        let req = request(
            json!([{"role":"user","content":"hello"}]),
            json!({"azure":{"stream":false}}),
        );
        model.generate(req).await.unwrap();
        let calls = server.received_requests().await.unwrap();
        let header = if token { "authorization" } else { "api-key" };
        assert_eq!(
            calls[0].headers[header],
            if token {
                "Bearer private-token"
            } else {
                "private-key"
            }
        );
        assert!(!String::from_utf8_lossy(&calls[0].body).contains("private-"));
        server.reset().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(429).set_body_string("private-token private-key"))
            .mount(&server)
            .await;
        let error = model
            .generate(request(
                json!([{"role":"user","content":"hello"}]),
                json!({"azure":{"stream":false}}),
            ))
            .await
            .unwrap_err();
        assert_eq!(error.status_code(), Some(429));
        assert!(error.is_retryable());
        assert!(!format!("{error:?} {error}").contains("private-"));
    }
    let destination = MockServer::start().await;
    server.reset().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(307).insert_header("location", destination.uri()))
        .mount(&server)
        .await;
    let model = resolver()
        .resolve_instance(&instance(&server, ModelApi::Responses, false))
        .unwrap();
    assert!(
        model
            .generate(request(
                json!([{"role":"user","content":"hello"}]),
                json!({"azure":{"stream":false}})
            ))
            .await
            .is_err()
    );
    assert!(destination.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn completion_validates_each_namespace_before_azure_overrides_openai() {
    let server = MockServer::start().await;
    fixture(&server, false).await;
    let mut descriptor = instance(&server, ModelApi::Completions, false);
    descriptor.provider = "azure.completion".into();
    let model = resolver().resolve_instance(&descriptor).unwrap();
    let req = request(
        json!([{"role":"user","content":"hello"}]),
        json!({"openai":{"echo":"invalid"},"azure":{"stream":false,"echo":true}}),
    );
    let result = model.generate(req).await;
    assert!(
        result.is_err(),
        "Azure override must not hide malformed OpenAI options"
    );
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn azure_post_output_sse_errors_redact_server_echo_and_remain_terminal() {
    let server = MockServer::start().await;
    for api in [ModelApi::Responses, ModelApi::ChatCompletions] {
        server.reset().await;
        let output = if api == ModelApi::Responses {
            let added = json!({"type":"response.output_item.added","item":{"id":"message1","type":"message"}});
            let delta = json!({"type":"response.output_text.delta","item_id":"message1","output_index":0,"content_index":0,"delta":"hello"});
            format!("data: {added}\n\ndata: {delta}\n\n")
        } else {
            let delta = json!({"id":"chat1","choices":[{"index":0,"delta":{"content":"hello"},"finish_reason":null}]});
            format!("data: {delta}\n\n")
        };
        let error = json!({"type":"error","error":{"message":"PRIVATE-SERVER-CREDENTIAL-ECHO","code":"server_error"}});
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_raw(format!("{output}data: {error}\n\n"), "text/event-stream"),
            )
            .mount(&server)
            .await;
        let model = resolver()
            .resolve_instance(&instance(&server, api, false))
            .unwrap();
        let error = model
            .generate(request(
                json!([{"role":"user","content":"hello"}]),
                json!({}),
            ))
            .await
            .unwrap_err();
        assert!(!error.is_retryable());
        assert!(
            !format!("{error:?} {error}").contains("PRIVATE-SERVER-CREDENTIAL-ECHO"),
            "{api:?}"
        );
    }
}

#[tokio::test]
async fn azure_request_system_blocks_keep_positioned_reasoning_updates() {
    let server = MockServer::start().await;
    fixture(&server, false).await;
    let mut descriptor = instance(&server, ModelApi::Responses, false);
    descriptor
        .provider_options
        .as_mut()
        .unwrap()
        .get_mut("azure")
        .unwrap()
        .insert("modelId".into(), json!("gpt-6"));
    let model = resolver().resolve_instance(&descriptor).unwrap();
    let mut req = request(
        json!([{"role":"user","content":"hello"}]),
        json!({"azure":{"stream":false}}),
    );
    req.system = serde_json::from_value(json!([{"content":"","providerOptions":{"azure":{"reasoningEffortUpdate":"high"},"openai":{"reasoningEffortUpdate":"low"}}},{"content":"Be helpful"}])).unwrap();
    model.generate(req).await.unwrap();
    let calls = server.received_requests().await.unwrap();
    let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
    assert_eq!(
        body["input"][0],
        json!({"type":"configuration_update","reasoning":{"effort":"high"}})
    );
    assert_eq!(
        body["input"][1],
        json!({"role":"developer","content":"Be helpful"})
    );
    assert!(body.get("instructions").is_none());
}

#[tokio::test]
async fn azure_unknown_options_cannot_replace_typed_request_history() {
    let server = MockServer::start().await;
    for api in [ModelApi::Responses, ModelApi::ChatCompletions] {
        fixture(&server, false).await;
        let model = resolver()
            .resolve_instance(&instance(&server, api, false))
            .unwrap();
        let req = request(
            json!([{"role":"user","content":"typed original"}]),
            json!({"openai":{"stream":false,"input":[{"role":"user","content":"replacement"}],"messages":[{"role":"user","content":"replacement"}],"unknownSecret":"DO-NOT-SEND"},"azure":{"stream":false,"input":[{"role":"user","content":"replacement"}],"unknownSecret":"DO-NOT-SEND"}}),
        );
        model.generate(req).await.unwrap();
        let calls = server.received_requests().await.unwrap();
        let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
        let serialized = body.to_string();
        assert!(serialized.contains("typed original"));
        assert!(!serialized.contains("replacement"));
        assert!(!serialized.contains("DO-NOT-SEND"));
    }
}

#[tokio::test]
async fn azure_completion_truncated_or_failed_stream_never_verifies_terminal_usage() {
    use futures::TryStreamExt;
    let server = MockServer::start().await;
    for (done, failed, late_stop) in [
        (false, false, false),
        (true, false, false),
        (true, true, false),
        (true, true, true),
    ] {
        server.reset().await;
        let output = json!({"choices":[{"index":0,"text":"answer","finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":1,"total_tokens":3}});
        let error = if failed {
            format!("data: {}\n\n", json!({"error":{"message":"failed"}}))
        } else {
            String::new()
        };
        let late = if late_stop {
            format!("data: {output}\n\n")
        } else {
            String::new()
        };
        let terminal = if done { "data: [DONE]\n\n" } else { "" };
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(
                format!("data: {output}\n\n{error}{late}{terminal}"),
                "text/event-stream",
            ))
            .mount(&server)
            .await;
        let mut descriptor = instance(&server, ModelApi::Completions, false);
        descriptor.provider = "azure.completion".into();
        let model = resolver().resolve_instance(&descriptor).unwrap();
        let parts: Vec<_> = model
            .stream(request(
                json!([{"role":"user","content":"hello"}]),
                json!({}),
            ))
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let verified: Vec<_> = parts
            .iter()
            .filter_map(|part| model.verified_terminal_usage(part))
            .collect();
        assert_eq!(
            verified.len(),
            usize::from(done && !failed),
            "done={done} failed={failed}"
        );
    }
}
