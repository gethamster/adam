//! Azure-owned option projection keeps source keys out of the service wire body.
use adam_model::providers::{
    AzureAuthentication, AzureLanguageModelSettings, AzureOpenAiProvider, AzureProviderSettings,
};
use adam_model::{LanguageModel, ModelRequest};
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};
async fn fixture(server: &MockServer) {
    server.reset().await;
    Mock::given(method("POST")).respond_with(ResponseTemplate::new(200).set_body_json(json!({"id":"response","model":"returned","created":1,"created_at":1,"status":"completed","output":[],"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"input_tokens":1,"output_tokens":1,"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}))).mount(server).await;
}
#[tokio::test]
async fn source_authored_option_names_project_into_endpoint_specific_wire_fields() {
    let server = MockServer::start().await;
    let provider = AzureOpenAiProvider::new(
        AzureProviderSettings {
            base_url: Some(server.uri()),
            ..Default::default()
        },
        AzureAuthentication::ApiKey("fixture".into()),
    )
    .unwrap();
    for chat in [false, true] {
        fixture(&server).await;
        let settings = Some(AzureLanguageModelSettings {
            model_id: Some(if chat { "gpt-4.1" } else { "gpt-5.6" }.into()),
        });
        let model = if chat {
            provider.chat("deployment", settings)
        } else {
            provider.responses("deployment", settings)
        }
        .unwrap();
        let options = json!({"stream":false,"parallelToolCalls":false,"promptCacheKey":"cache-key","promptCacheOptions":{"mode":"explicit","ttl":"30m"},"safetyIdentifier":"safe-user","textVerbosity":"high","reasoningContext":"current_turn"});
        let mut request = ModelRequest::new(vec![adam_protocol::ModelMessage::user_text("typed")]);
        request.provider_options = Some(serde_json::Map::from_iter([(
            if chat { "openai" } else { "azure" }.into(),
            options,
        )]));
        model.generate(request).await.unwrap();
        let body: Value =
            serde_json::from_slice(&server.received_requests().await.unwrap()[0].body).unwrap();
        assert_eq!(body["parallel_tool_calls"], false);
        assert_eq!(body["prompt_cache_key"], "cache-key");
        assert_eq!(
            body["prompt_cache_options"],
            json!({"mode":"explicit","ttl":"30m"})
        );
        assert_eq!(body["safety_identifier"], "safe-user");
        if chat {
            assert_eq!(body["verbosity"], "high");
        } else {
            assert_eq!(body["text"]["verbosity"], "high");
            assert_eq!(body["reasoning"]["context"], "current_turn");
        }
        for key in [
            "parallelToolCalls",
            "promptCacheKey",
            "promptCacheOptions",
            "safetyIdentifier",
            "textVerbosity",
            "reasoningContext",
        ] {
            assert!(body.get(key).is_none(), "{key}");
        }
    }
}
#[tokio::test]
async fn web_search_source_opt_out_is_consumed_without_sending_internal_controls() {
    let server = MockServer::start().await;
    fixture(&server).await;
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
    let mut request = ModelRequest::new(vec![adam_protocol::ModelMessage::user_text("typed")]);
    request.provider_options = serde_json::from_value(
        json!({"azure":{"stream":false,"includeWebSearchSources":false,"strictJsonSchema":false}}),
    )
    .unwrap();
    request.tools = serde_json::from_value(
        json!([{"type":"provider","name":"search","id":"openai.web_search","args":{}}]),
    )
    .unwrap();
    model.generate(request).await.unwrap();
    let body: Value =
        serde_json::from_slice(&server.received_requests().await.unwrap()[0].body).unwrap();
    assert!(
        !body["include"]
            .as_array()
            .is_some_and(|values| values.contains(&json!("web_search_call.action.sources")))
    );
    assert!(body.get("includeWebSearchSources").is_none());
    assert!(body.get("strictJsonSchema").is_none());
}

#[tokio::test]
async fn completion_accepts_mathematically_integral_json_number_usage() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        server.reset().await;
        let response = json!({"choices":[{"index":0,"text":"ok","finish_reason":"stop"}],"usage":{"prompt_tokens":2.0,"completion_tokens":1.0,"total_tokens":3.0}});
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
        let model = AzureOpenAiProvider::new(
            AzureProviderSettings {
                base_url: Some(server.uri()),
                ..Default::default()
            },
            AzureAuthentication::ApiKey("fixture".into()),
        )
        .unwrap()
        .completion("deployment", None)
        .unwrap();
        let mut request = ModelRequest::new(vec![adam_protocol::ModelMessage::user_text("typed")]);
        request.provider_options =
            serde_json::from_value(json!({"azure":{"stream":stream}})).unwrap();
        let result = model.generate(request).await.unwrap();
        assert_eq!(result.usage.input_tokens, 2);
        assert_eq!(result.usage.output_tokens, 1);
    }
}

#[tokio::test]
async fn azure_schema_defaults_nullish_verbosity_and_auto_context_follow_source_options() {
    let server = MockServer::start().await;
    let provider = AzureOpenAiProvider::new(
        AzureProviderSettings {
            base_url: Some(server.uri()),
            ..Default::default()
        },
        AzureAuthentication::ApiKey("fixture".into()),
    )
    .unwrap();
    for chat in [false, true] {
        for strict in [
            None,
            Some(Value::Null),
            Some(json!(false)),
            Some(json!(true)),
        ] {
            if chat && strict == Some(Value::Null) {
                continue;
            }
            fixture(&server).await;
            let settings = Some(AzureLanguageModelSettings {
                model_id: Some("gpt-6".into()),
            });
            let model = if chat {
                provider.chat("deployment", settings)
            } else {
                provider.responses("deployment", settings)
            }
            .unwrap();
            let mut options = json!({"stream":false});
            if !chat {
                options["textVerbosity"] = Value::Null;
            }
            if let Some(strict) = &strict {
                options["strictJsonSchema"] = strict.clone();
            }
            if !chat {
                options["reasoningContext"] = json!("auto");
            }
            let mut request =
                ModelRequest::new(vec![adam_protocol::ModelMessage::user_text("typed")]);
            request.provider_options = Some(serde_json::Map::from_iter([(
                if chat { "openai" } else { "azure" }.into(),
                options,
            )]));
            request.response_format = Some(adam_model::ResponseFormat::Json {
                schema: Some(
                    serde_json::from_value(json!({"type":"object","properties":{"ok":{"type":"boolean"}},"required":["ok"],"additionalProperties":false})).unwrap(),
                ),
                name: Some("result".into()),
                description: None,
            });
            model.generate(request).await.unwrap();
            let body: Value =
                serde_json::from_slice(&server.received_requests().await.unwrap()[0].body).unwrap();
            let format = if chat {
                &body["response_format"]["json_schema"]
            } else {
                &body["text"]["format"]
            };
            assert_eq!(
                format["strict"],
                strict.and_then(|value| value.as_bool()).unwrap_or(true)
            );
            assert!(body.get("strictJsonSchema").is_none());
            assert!(body.get("textVerbosity").is_none());
            assert!(body["text"].get("verbosity").is_none());
            assert!(body.get("verbosity").is_none());
            if !chat {
                assert_eq!(body["reasoning"]["context"], "auto");
            }
        }
    }
}

#[tokio::test]
async fn azure_chat_optional_schema_controls_reject_null_before_http() {
    let server = MockServer::start().await;
    let model = AzureOpenAiProvider::new(
        AzureProviderSettings {
            base_url: Some(server.uri()),
            ..Default::default()
        },
        AzureAuthentication::ApiKey("fixture".into()),
    )
    .unwrap()
    .chat("deployment", None)
    .unwrap();
    for control in ["strictJsonSchema", "textVerbosity"] {
        fixture(&server).await;
        let mut request = ModelRequest::new(vec![adam_protocol::ModelMessage::user_text("typed")]);
        let mut options = json!({"stream":false});
        options[control] = Value::Null;
        request.provider_options = Some(serde_json::Map::from_iter([("openai".into(), options)]));
        assert!(
            model.generate(request).await.is_err(),
            "Chat must reject explicit null for {control}"
        );
        assert!(
            server.received_requests().await.unwrap().is_empty(),
            "{control}"
        );
    }
}

#[tokio::test]
async fn azure_responses_optional_and_unimplemented_controls_fail_before_http() {
    let server = MockServer::start().await;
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
    let mut violations = Vec::new();
    for (control, value) in [
        ("reasoningContext", Value::Null),
        ("includeWebSearchSources", Value::Null),
        ("allowedTools", json!({"toolNames":["lookup"]})),
        ("allowedTools", Value::Null),
        ("passThroughUnsupportedFiles", json!(true)),
        ("passThroughUnsupportedFiles", json!(false)),
        ("passThroughUnsupportedFiles", Value::Null),
    ] {
        fixture(&server).await;
        let mut request = ModelRequest::new(vec![adam_protocol::ModelMessage::user_text("typed")]);
        let mut options = json!({"stream":false});
        options[control] = value;
        request.provider_options = Some(serde_json::Map::from_iter([("azure".into(), options)]));
        if model.generate(request).await.is_ok()
            || !server.received_requests().await.unwrap().is_empty()
        {
            violations.push(control);
        }
    }
    assert!(violations.is_empty(), "unfenced controls: {violations:?}");
}

#[tokio::test]
async fn azure_reasoning_context_obeys_underlying_and_forced_capability_with_warning() {
    let server = MockServer::start().await;
    for (id, force, enabled) in [
        ("gpt-4.1", None, false),
        ("gpt-6", None, true),
        ("custom", Some(true), true),
        ("gpt-6", Some(false), false),
    ] {
        fixture(&server).await;
        let model = AzureOpenAiProvider::new(
            AzureProviderSettings {
                base_url: Some(server.uri()),
                ..Default::default()
            },
            AzureAuthentication::ApiKey("fixture".into()),
        )
        .unwrap()
        .responses(
            "deployment",
            Some(AzureLanguageModelSettings {
                model_id: Some(id.into()),
            }),
        )
        .unwrap();
        let mut request = ModelRequest::new(vec![adam_protocol::ModelMessage::user_text("typed")]);
        let mut options = json!({"stream":false,"reasoningContext":"current_turn"});
        if let Some(force) = force {
            options["forceReasoning"] = json!(force);
        }
        request.provider_options = Some(serde_json::Map::from_iter([("azure".into(), options)]));
        let result = model.generate(request).await.unwrap();
        let body: Value =
            serde_json::from_slice(&server.received_requests().await.unwrap()[0].body).unwrap();
        assert_eq!(
            body["reasoning"]["context"].as_str(),
            enabled.then_some("current_turn")
        );
        assert_eq!(
            result
                .warnings
                .iter()
                .filter(|warning| warning.contains("reasoningContext"))
                .count(),
            usize::from(!enabled)
        );
        assert!(body.get("reasoningContext").is_none());
    }
}
