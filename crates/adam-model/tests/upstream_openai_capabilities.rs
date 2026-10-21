//! Frozen #21305/#21306/#21307 and #21747/#21748/#21749 capability behavior.
#![allow(clippy::result_large_err)]
use adam_definitions::agent::Reasoning;
use adam_model::providers::{GatewayModel, OpenAiChatModel, OpenAiResponsesModel};
use adam_model::{
    GenerateResult, LanguageModel, ModelRequest, SharedModel, SystemMessage, ToolSpec,
};
use adam_protocol::ModelMessage;
use serde_json::{Value, json};
use std::sync::Arc;
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

async fn fixture(server: &MockServer, responses: bool, stream: bool) {
    let value = if responses {
        json!({"id":"r","status":"completed","output":[{"id":"m","type":"message","status":"completed","role":"assistant","content":[{"type":"output_text","text":"OK","annotations":[]}]}],"usage":{"input_tokens":4,"output_tokens":2}})
    } else {
        json!({"choices":[{"message":{"role":"assistant","content":"OK"},"finish_reason":"stop"}],"usage":{"prompt_tokens":4,"completion_tokens":2}})
    };
    let template = if !stream {
        ResponseTemplate::new(200).set_body_json(value)
    } else if responses {
        ResponseTemplate::new(200).set_body_raw(
            format!(
                "data: {}\n\ndata: {}\n\ndata: {}\n\ndata: {}\n\n",
                json!({"type":"response.output_item.added","item":{"id":"m","type":"message"}}),
                json!({"type":"response.output_text.delta","item_id":"m","delta":"OK"}),
                json!({"type":"response.output_item.done","item":{"id":"m","type":"message"}}),
                json!({"type":"response.completed","response":value})
            ),
            "text/event-stream",
        )
    } else {
        ResponseTemplate::new(200).set_body_raw("data: {\"choices\":[{\"delta\":{\"content\":\"OK\"},\"finish_reason\":\"stop\"}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":4,\"completion_tokens\":2}}\n\ndata: [DONE]\n\n","text/event-stream")
    };
    Mock::given(method("POST"))
        .respond_with(template)
        .mount(server)
        .await;
}
async fn generate(
    server: &MockServer,
    id: &str,
    responses: bool,
    stream: bool,
    options: Value,
    reasoning: Option<Reasoning>,
) -> (GenerateResult, Value) {
    server.reset().await;
    fixture(server, responses, stream).await;
    let model: SharedModel = if responses {
        Arc::new(OpenAiResponsesModel::new(id, "fixture").with_base_url(server.uri()))
    } else {
        Arc::new(OpenAiChatModel::new(id, "fixture").with_base_url(server.uri()))
    };
    let mut request = ModelRequest::new(vec![ModelMessage::user_text("Describe a holiday.")]);
    request.max_output_tokens = Some(128);
    request.reasoning = reasoning;
    let mut options = options.as_object().unwrap().clone();
    options.insert("stream".into(), json!(stream));
    request.provider_options = json!({"openai":options}).as_object().cloned();
    let result = model.generate(request).await.unwrap();
    let calls = server.received_requests().await.unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(
        calls[0].headers.get("authorization").unwrap(),
        "Bearer fixture"
    );
    assert_eq!(
        calls[0].url.path(),
        if responses {
            "/responses"
        } else {
            "/chat/completions"
        }
    );
    (result, serde_json::from_slice(&calls[0].body).unwrap())
}
#[tokio::test]
async fn sol_luna_disabled_reasoning_uses_native_wire_and_no_unsupported_warning() {
    let server = MockServer::start().await;
    for id in ["gpt-6-sol", "gpt-6-luna"] {
        for responses in [false, true] {
            for stream in [false, true] {
                let (result, body) = generate(
                    &server,
                    id,
                    responses,
                    stream,
                    json!({"reasoningEffort":"none"}),
                    None,
                )
                .await;
                assert_eq!(body["model"], id);
                assert!(body.get("reasoningEffort").is_none());
                assert_eq!(
                    if responses {
                        &body["reasoning"]["effort"]
                    } else {
                        &body["reasoning_effort"]
                    },
                    "none"
                );
                assert!(result.warnings.is_empty(), "{:?}", result.warnings);
                assert_eq!(result.text(), "OK");
                assert_eq!(
                    (result.usage.input_tokens, result.usage.output_tokens),
                    (4, 2)
                );
                assert_eq!(
                    body[if responses {
                        "max_output_tokens"
                    } else {
                        "max_completion_tokens"
                    }],
                    128
                );
            }
        }
    }
}
#[tokio::test]
async fn exact_effort_sets_apply_to_raw_and_typed_requests_with_provider_precedence() {
    let server = MockServer::start().await;
    for id in ["gpt-6-astra", "gpt-6.1-sol", "gpt-6-sol", "gpt-6-luna"] {
        for responses in [false, true] {
            for effort in ["none", "minimal", "low", "medium", "high", "xhigh", "max"] {
                let (result, body) = generate(
                    &server,
                    id,
                    responses,
                    true,
                    json!({"reasoningEffort":effort}),
                    Some(Reasoning::High),
                )
                .await;
                let supported = effort != "minimal"
                    && (effort != "none" || matches!(id, "gpt-6-sol" | "gpt-6-luna"));
                let value = if responses {
                    &body["reasoning"]["effort"]
                } else {
                    &body["reasoning_effort"]
                };
                assert_eq!(
                    value.as_str(),
                    supported.then_some(effort),
                    "{id} {responses} {effort}"
                );
                assert_eq!(
                    result
                        .warnings
                        .iter()
                        .any(|w| w.contains("reasoningEffort")),
                    !supported
                );
            }
        }
    }
}
#[test]
fn system_roles_follow_recognizable_models_and_explicit_mode_without_rewriting_unknown_ids() {
    for id in [
        "gpt-6.1-sol",
        "gpt-6-sol",
        "gpt-5.6",
        "google/gemini-4-argon",
        "ft:gpt-6.1-sol:custom",
        "gpt-6-",
        "gpt-+6-sol",
        "gpt-6-sol-",
        "gpt-6--",
    ] {
        for responses in [false, true] {
            let mut request = ModelRequest::new(vec![
                ModelMessage::System {
                    content: "History policy".into(),
                    provider_options: None,
                },
                ModelMessage::user_text("Hello"),
            ]);
            request.system = vec![SystemMessage::new("Caller policy")];
            let body = if responses {
                OpenAiResponsesModel::new(id, "fixture")
                    .build_body(&request)
                    .unwrap()
            } else {
                OpenAiChatModel::new(id, "fixture")
                    .build_body(&request)
                    .unwrap()
            };
            let known = matches!(
                id,
                "gpt-6.1-sol" | "gpt-6-sol" | "gpt-5.6" | "gpt-6-sol-" | "gpt-6--"
            );
            let expected = if known { "developer" } else { "system" };
            assert_eq!(
                if responses {
                    &body["input"][0]["role"]
                } else {
                    &body["messages"][0]["role"]
                },
                expected,
                "{id}"
            );
            request.provider_options = json!({"openai":{"systemMessageMode":"remove"}})
                .as_object()
                .cloned();
            let body = if responses {
                OpenAiResponsesModel::new(id, "fixture")
                    .build_body(&request)
                    .unwrap()
            } else {
                OpenAiChatModel::new(id, "fixture")
                    .build_body(&request)
                    .unwrap()
            };
            let messages = body[if responses { "input" } else { "messages" }]
                .as_array()
                .unwrap();
            assert!(
                messages
                    .iter()
                    .all(|item| item["role"] != "system" && item["role"] != "developer")
            );
        }
    }
}
#[tokio::test]
async fn effective_sampling_distinguishes_sol_luna_none_from_six_one_and_astra() {
    let server = MockServer::start().await;
    for id in ["gpt-6-sol", "gpt-6-luna", "gpt-6.1-sol", "gpt-6-astra"] {
        for responses in [false, true] {
            let (result, body) = generate(
                &server,
                id,
                responses,
                true,
                json!({"reasoningEffort":"none","temperature":0.3,"top_p":0.8}),
                None,
            )
            .await;
            let allowed = matches!(id, "gpt-6-sol" | "gpt-6-luna");
            assert_eq!(body.get("temperature").is_some(), allowed);
            assert_eq!(body.get("top_p").is_some(), allowed);
            assert_eq!(
                result.warnings.iter().any(|w| w.contains("temperature")),
                !allowed
            );
        }
    }
}
#[tokio::test]
async fn service_tier_aliases_and_responses_async_options_obey_source_capabilities() {
    let server = MockServer::start().await;
    for responses in [false, true] {
        for tier in ["flex", "priority", "fast"] {
            let (result, body) = generate(
                &server,
                "gpt-6.1-sol",
                responses,
                true,
                json!({"serviceTier":tier,"reasoningEffort":"low"}),
                None,
            )
            .await;
            assert_eq!(body["service_tier"], tier);
            assert!(body.get("serviceTier").is_none());
            assert!(result.warnings.is_empty(), "{:?}", result.warnings);
        }
    }
    for (id, flag, forward) in [
        ("gpt-6.1-sol", true, true),
        ("gpt-5.6", true, false),
        ("gpt-5.6", false, true),
    ] {
        let mut request = ModelRequest::new(vec![ModelMessage::user_text("Call")]);
        let mut tool = ToolSpec::function(
            "lookup",
            None,
            json!({"type":"object"}).as_object().unwrap().clone(),
        );
        *tool.provider_options_mut() = json!({"openai":{"async":flag}}).as_object().cloned();
        request.tools.push(tool);
        let body = OpenAiResponsesModel::new(id, "fixture")
            .build_body(&request)
            .unwrap();
        assert_eq!(body["tools"][0]["async"].as_bool(), forward.then_some(flag));
    }
}
#[test]
fn compatible_tuara_and_gateway_requests_keep_their_identity_and_opaque_history() {
    let request=ModelRequest::new(serde_json::from_value(json!([
        {"role":"system","content":"Policy"},
        {"role":"assistant","content":[{"type":"tool-call","toolCallId":"call","toolName":"lookup","input":{},"providerOptions":{"openaiChat":{"extraContent":{"google":{"thought_signature":"opaque"}}}}}]},
        {"role":"tool","content":[{"type":"tool-result","toolCallId":"call","toolName":"lookup","output":{"type":"text","value":"ok"}}]}
    ])).unwrap());
    let model = OpenAiChatModel::new("google/gemini-4-argon", "fixture")
        .with_provider("tuara.chat", "tuara");
    let body = model.build_body(&request).unwrap();
    assert_eq!(body["model"], "google/gemini-4-argon");
    assert_eq!(body["messages"][0]["role"], "system");
    assert_eq!(
        body["messages"][1]["tool_calls"][0]["extra_content"],
        json!({"google":{"thought_signature":"opaque"}})
    );
    for id in [
        "openai/gpt-6-sol",
        "openai/gpt-6-sol-fast",
        "openai/gpt-6-luna",
        "openai/gpt-6-luna-fast",
        "openai/gpt-6.1-sol",
    ] {
        let model = GatewayModel::new(id, "fixture", "https://example.invalid/v1");
        assert_eq!(model.model_id(), id);
        assert_eq!(model.provider(), "gateway");
    }
}

#[tokio::test]
async fn async_and_positioned_configuration_reach_the_actual_responses_endpoint() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        server.reset().await;
        fixture(&server, true, stream).await;
        let mut request = ModelRequest::new(vec![
            ModelMessage::System {
                content: String::new(),
                provider_options: json!({"openai":{"reasoningEffortUpdate":"high"}})
                    .as_object()
                    .cloned(),
            },
            ModelMessage::user_text("Call"),
        ]);
        request.temperature = Some(0.2);
        request.reasoning = Some(Reasoning::Low);
        request.provider_options = json!({"openai":{"stream":stream,"serviceTier":"priority"}})
            .as_object()
            .cloned();
        let mut tool = ToolSpec::function(
            "lookup",
            None,
            json!({"type":"object"}).as_object().unwrap().clone(),
        );
        *tool.provider_options_mut() = json!({"openai":{"async":true}}).as_object().cloned();
        request.tools.push(tool);
        let before = serde_json::to_value(&request.messages).unwrap();
        let result = OpenAiResponsesModel::new("gpt-6.1-sol", "fixture")
            .with_base_url(server.uri())
            .generate(request.clone())
            .await
            .unwrap();
        assert_eq!(result.text(), "OK");
        assert_eq!(serde_json::to_value(&request.messages).unwrap(), before);
        let calls = server.received_requests().await.unwrap();
        let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
        assert_eq!(
            body["input"][0],
            json!({"type":"configuration_update","reasoning":{"effort":"high"}})
        );
        assert_eq!(body["reasoning"]["effort"], "low");
        assert_eq!(body["tools"][0]["async"], true);
        assert_eq!(body["service_tier"], "priority");
        assert!(body.get("temperature").is_none());
    }
}
#[tokio::test]
async fn malformed_capability_controls_fail_before_io_and_unsupported_tiers_warn() {
    let server = MockServer::start().await;
    fixture(&server, true, true).await;
    for responses in [false, true] {
        for options in [
            json!({"reasoningEffort":false}),
            json!({"reasoningEffort":"infinite"}),
            json!({"forceReasoning":42}),
            json!({"systemMessageMode":"elevated"}),
            json!({"serviceTier":"unbounded"}),
        ] {
            let mut request = ModelRequest::new(vec![ModelMessage::user_text("Hello")]);
            request.provider_options = json!({"openai":options}).as_object().cloned();
            let model: SharedModel = if responses {
                Arc::new(
                    OpenAiResponsesModel::new("gpt-6.1-sol", "fixture").with_base_url(server.uri()),
                )
            } else {
                Arc::new(OpenAiChatModel::new("gpt-6.1-sol", "fixture").with_base_url(server.uri()))
            };
            assert!(matches!(
                model.generate(request).await,
                Err(adam_model::ModelError::Config(_))
            ));
        }
    }
    assert!(server.received_requests().await.unwrap().is_empty());
    for responses in [false, true] {
        for id in ["custom-model", "gpt-5-nano"] {
            for tier in ["flex", "priority"] {
                let (result, body) = generate(
                    &server,
                    id,
                    responses,
                    true,
                    json!({"serviceTier":tier}),
                    None,
                )
                .await;
                let supported = id == "gpt-5-nano" && tier == "flex";
                assert_eq!(body["service_tier"].as_str(), supported.then_some(tier));
                assert_eq!(
                    result.warnings.iter().any(|w| w.contains("serviceTier")),
                    !supported
                );
            }
        }
    }
}

#[tokio::test]
async fn catalog_ids_preserve_gateway_wire_and_native_image_schema_tool_support() {
    let server = MockServer::start().await;
    for id in [
        "openai/gpt-6-sol",
        "openai/gpt-6-sol-fast",
        "openai/gpt-6-luna",
        "openai/gpt-6-luna-fast",
        "openai/gpt-6.1-sol",
    ] {
        server.reset().await;
        fixture(&server, false, true).await;
        let result = GatewayModel::new(id, "fixture", server.uri())
            .generate(ModelRequest::new(vec![ModelMessage::user_text("Holiday")]))
            .await
            .unwrap();
        assert_eq!(result.text(), "OK");
        let calls = server.received_requests().await.unwrap();
        assert_eq!(calls.len(), 1);
        let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
        assert_eq!(body["model"], id);
        assert_eq!(
            calls[0].headers.get("authorization").unwrap(),
            "Bearer fixture"
        );
        assert_eq!(calls[0].url.path(), "/chat/completions");
    }
    for id in ["gpt-6-sol", "gpt-6-luna", "gpt-6.1-sol"] {
        for responses in [false, true] {
            server.reset().await;
            fixture(&server, responses, true).await;
            let mut request = ModelRequest::new(
                serde_json::from_value(json!([
                    {"role":"user","content":[{"type":"text","text":"Describe"},
                     {"type":"image","image":"data:image/png;base64,aW1n","mediaType":"image/png"}]}
                ]))
                .unwrap(),
            );
            request.response_format = Some(adam_model::ResponseFormat::Json {
                schema: json!({"type":"object","properties":{"ok":{"type":"boolean"}},"required":["ok"],"additionalProperties":false}).as_object().cloned(),
                name: Some("answer".into()), description: None,
            });
            request.tools.push(ToolSpec::function(
                "lookup",
                None,
                json!({"type":"object","properties":{},"additionalProperties":false})
                    .as_object()
                    .unwrap()
                    .clone(),
            ));
            let model: SharedModel = if responses {
                Arc::new(OpenAiResponsesModel::new(id, "fixture").with_base_url(server.uri()))
            } else {
                Arc::new(OpenAiChatModel::new(id, "fixture").with_base_url(server.uri()))
            };
            assert_eq!(model.generate(request).await.unwrap().text(), "OK");
            let calls = server.received_requests().await.unwrap();
            let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
            let (part, format, tool_name) = if responses {
                (
                    &body["input"][0]["content"][1],
                    &body["text"]["format"],
                    &body["tools"][0]["name"],
                )
            } else {
                (
                    &body["messages"][0]["content"][1],
                    &body["response_format"],
                    &body["tools"][0]["function"]["name"],
                )
            };
            assert_eq!(
                part["type"],
                if responses {
                    "input_image"
                } else {
                    "image_url"
                }
            );
            assert_eq!(
                if responses {
                    &part["image_url"]
                } else {
                    &part["image_url"]["url"]
                },
                "data:image/png;base64,aW1n"
            );
            assert_eq!(format["type"], "json_schema");
            assert_eq!(
                if responses {
                    &format["schema"]["properties"]["ok"]["type"]
                } else {
                    &format["json_schema"]["schema"]["properties"]["ok"]["type"]
                },
                "boolean"
            );
            assert_eq!(tool_name, "lookup");
        }
    }
}
