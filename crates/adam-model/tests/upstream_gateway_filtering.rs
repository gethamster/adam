//! Source-bound Gateway has filtering through the documented Chat REST envelope.
#![allow(clippy::result_large_err)]
use adam_model::providers::{GatewayModel, OpenAiChatModel};
use adam_model::{LanguageModel, ModelError, ModelRequest};
use adam_protocol::ModelMessage;
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

fn request(options: Value) -> ModelRequest {
    let mut request = ModelRequest::new(vec![ModelMessage::user_text("Weather?")]);
    request.max_output_tokens = Some(64);
    request.provider_options = json!({"gateway":options}).as_object().cloned();
    request
}
fn model(server: &MockServer) -> GatewayModel {
    GatewayModel::new(
        "anthropic/claude-sonnet-4.6",
        "gateway-fixture",
        server.uri(),
    )
    .with_vercel_options()
}
async fn success(server: &MockServer) {
    Mock::given(method("POST")).respond_with(ResponseTemplate::new(200).set_body_raw(
        "data: {\"choices\":[{\"delta\":{\"content\":\"OK\"},\"finish_reason\":\"stop\"}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":4,\"completion_tokens\":2}}\n\ndata: [DONE]\n\n",
        "text/event-stream")).mount(server).await;
}
async fn body(server: &MockServer) -> Value {
    let calls = server.received_requests().await.unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].url.path(), "/chat/completions");
    assert_eq!(
        calls[0].headers.get("authorization").unwrap(),
        "Bearer gateway-fixture"
    );
    assert!(calls[0].headers.get("ai-language-model-id").is_none());
    serde_json::from_slice(&calls[0].body).unwrap()
}
#[tokio::test]
async fn has_and_explicit_byok_use_rest_envelope_without_changing_native_controls() {
    let server = MockServer::start().await;
    for byok in [None, Some(json!({"anthropic":[{"apiKey":"byok-fixture"}]}))] {
        server.reset().await;
        success(&server).await;
        let mut options = json!({"has":["reasoning","tool-use"],"temperature":0.2});
        if let Some(byok) = &byok {
            options["byok"] = byok.clone();
        }
        let req = request(options);
        let original = req.provider_options.clone();
        let result = model(&server).generate(req.clone()).await.unwrap();
        assert_eq!(result.text(), "OK");
        assert_eq!(
            (result.usage.input_tokens, result.usage.output_tokens),
            (4, 2)
        );
        assert_eq!(req.provider_options, original);
        let wire = body(&server).await;
        assert_eq!(
            wire["providerOptions"]["gateway"]["has"],
            json!(["reasoning", "tool-use"])
        );
        assert_eq!(
            wire["providerOptions"]["gateway"].get("byok"),
            byok.as_ref()
        );
        assert!(wire.get("has").is_none());
        assert!(wire.get("byok").is_none());
        assert_eq!(wire["temperature"], 0.2);
        assert_eq!(wire["max_completion_tokens"], 64);
        assert_eq!(wire["model"], "anthropic/claude-sonnet-4.6");
    }
}
#[tokio::test]
async fn frozen_capability_and_weight_format_values_are_forwarded_exactly() {
    let server = MockServer::start().await;
    for has in [
        json!([]),
        json!([
            "implicit-caching",
            "vision",
            "reasoning",
            "tool-use",
            "structured-output"
        ]),
        json!([
            "quantization:FP8",
            "!quantization:int4",
            "quantization:custom._-1"
        ]),
    ] {
        server.reset().await;
        success(&server).await;
        model(&server)
            .generate(request(json!({"has":has})))
            .await
            .unwrap();
        assert_eq!(
            body(&server).await["providerOptions"]["gateway"]["has"],
            has
        );
    }
}
#[tokio::test]
async fn malformed_has_fails_before_io_in_both_supported_authored_locations() {
    let server = MockServer::start().await;
    success(&server).await;
    for has in [
        json!(null),
        json!("reasoning"),
        json!({"reasoning":true}),
        json!([true]),
        json!(["structured-outputs"]),
        json!(["unknown"]),
        json!(["quantization:"]),
        json!(["quantization:space bad"]),
        json!(["!quantization:fp8\n"]),
        json!([format!("quantization:{}", "a".repeat(33))]),
    ] {
        for nested in [false, true] {
            let options = if nested {
                json!({"providerOptions":{"gateway":{"has":has}}})
            } else {
                json!({"has":has})
            };
            assert!(matches!(
                model(&server).generate(request(options)).await,
                Err(ModelError::Config(_))
            ));
        }
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}
#[tokio::test]
async fn nested_wire_options_survive_but_conflicting_constraints_fail_closed() {
    let server = MockServer::start().await;
    success(&server).await;
    let nested = json!({"gateway":{"has":["tool-use"],"order":["anthropic"]},"anthropic":{"thinking":{"type":"disabled"}}});
    model(&server)
        .generate(request(
            json!({"has":["tool-use"],"providerOptions":nested}),
        ))
        .await
        .unwrap();
    assert_eq!(body(&server).await["providerOptions"], nested);
    server.reset().await;
    success(&server).await;
    for options in [
        json!({"has":["reasoning"],"providerOptions":{"gateway":{"has":["tool-use"]}}}),
        json!({"byok":{"anthropic":[{"apiKey":"one"}]},"providerOptions":{"gateway":{"byok":{"anthropic":[{"apiKey":"two"}]}}}}),
        json!({"byok":"not-an-object"}),
        json!({"byok":{"anthropic":{}}}),
        json!({"byok":{"anthropic":["not-a-record"]}}),
        json!({"providerOptions":false}),
        json!({"providerOptions":{"gateway":"bad"}}),
    ] {
        let error = model(&server).generate(request(options)).await.unwrap_err();
        assert!(matches!(error, ModelError::Config(_)));
        assert!(!error.to_string().contains("one"));
        assert!(!error.to_string().contains("two"));
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}
#[tokio::test]
async fn no_eligible_provider_error_is_never_retried_without_the_filter() {
    let server = MockServer::start().await;
    for byok in [false, true] {
        server.reset().await;
        let failure = json!({"error":{"message":"No eligible provider model satisfies requested capabilities","code":"no_eligible_provider"}});
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(400).set_body_json(&failure))
            .mount(&server)
            .await;
        let mut options = json!({"has":["reasoning","tool-use"]});
        if byok {
            options["byok"] = json!({"anthropic":[{"apiKey":"byok-fixture"}]});
        }
        let error = model(&server).generate(request(options)).await.unwrap_err();
        assert_eq!(error.status_code(), Some(400));
        assert!(!error.is_retryable());
        if !byok {
            assert!(matches!(&error,ModelError::ApiCall{data:Some(value),..} if value==&failure));
        }
        assert_eq!(
            body(&server).await["providerOptions"]["gateway"]["has"],
            json!(["reasoning", "tool-use"])
        );
    }
}
#[tokio::test]
async fn reflected_byok_credentials_are_not_retained_in_http_or_stream_errors() {
    let server = MockServer::start().await;
    for stream in [false, true] {
        server.reset().await;
        let error = json!({"error":{"message":"rejected byok-fixture-secret","echo":{"apiKey":"byok-fixture-secret"}}});
        let response = if stream {
            ResponseTemplate::new(200)
                .set_body_raw(format!("data: {error}\n\n"), "text/event-stream")
        } else {
            ResponseTemplate::new(400).set_body_json(error)
        };
        Mock::given(method("POST"))
            .respond_with(response)
            .mount(&server)
            .await;
        let err = model(&server)
            .generate(request(
                json!({"has":["tool-use"],"byok":{"anthropic":[{"apiKey":"byok-fixture-secret"}]}}),
            ))
            .await
            .unwrap_err();
        assert!(!format!("{err:?}").contains("byok-fixture-secret"));
        assert!(!err.to_string().contains("byok-fixture-secret"));
        if !stream {
            assert_eq!(err.status_code(), Some(400));
        }
    }
}
#[tokio::test]
async fn generic_gateway_and_chat_tuara_paths_keep_existing_option_and_history_wire() {
    let server = MockServer::start().await;
    for tuara in [false, true] {
        server.reset().await;
        success(&server).await;
        let mut req =
            request(json!({"has":["private-capability"],"byok":{"private":[{"key":"fixture"}]}}));
        req.messages=serde_json::from_value(json!([
          {"role":"assistant","content":[{"type":"tool-call","toolCallId":"call","toolName":"weather","input":{},"providerOptions":{"openaiChat":{"extraContent":{"google":{"thought_signature":"opaque"}}}}}]},
          {"role":"tool","content":[{"type":"tool-result","toolCallId":"call","toolName":"weather","output":{"type":"text","value":"sunny"}}]}
        ])).unwrap();
        if tuara {
            req.provider_options=json!({"tuara":{"has":["private-capability"],"byok":{"private":[{"key":"fixture"}]}}}).as_object().cloned();
            OpenAiChatModel::new("google/gemini-4-argon", "gateway-fixture")
                .with_base_url(server.uri())
                .with_provider("tuara.chat", "tuara")
                .generate(req)
                .await
                .unwrap();
        } else {
            GatewayModel::new("private/model", "gateway-fixture", server.uri())
                .generate(req)
                .await
                .unwrap();
        }
        let wire = body(&server).await;
        assert_eq!(wire["has"], json!(["private-capability"]));
        assert!(wire.get("providerOptions").is_none());
        assert_eq!(
            wire["messages"][0]["tool_calls"][0]["extra_content"]["google"]["thought_signature"],
            "opaque"
        );
    }
}

#[tokio::test]
async fn byok_privacy_preserves_status_and_retry_classification_without_remote_payload() {
    let server = MockServer::start().await;
    for (status, failure, retry) in [
        (
            409,
            json!({"type":"error","error":{"message":"reflected-credential","type":"busy"}}),
            true,
        ),
        (
            429,
            json!({"type":"error","error":{"message":"reflected-credential","code":"insufficient_quota"}}),
            false,
        ),
        (
            503,
            json!({"type":"response.failed","response":{"error":{"message":"reflected-credential","type":"insufficient_quota"}}}),
            false,
        ),
        (
            503,
            json!({"error":{"message":"reflected-credential"}}),
            true,
        ),
    ] {
        for byok in [false, true] {
            server.reset().await;
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(status).set_body_json(&failure))
                .mount(&server)
                .await;
            let mut options = json!({"has":["tool-use"]});
            if byok {
                options["byok"] = json!({"anthropic":[{"apiKey":"reflected-credential"}]});
            }
            let error = model(&server).generate(request(options)).await.unwrap_err();
            assert_eq!(error.status_code(), Some(status));
            assert_eq!(error.is_retryable(), retry, "{status}, byok={byok}");
            if byok {
                assert!(!format!("{error:?}").contains("reflected-credential"));
            }
        }
    }
}

#[tokio::test]
async fn known_vercel_resolver_routes_opt_in_while_explicit_custom_instances_stay_generic() {
    use adam_definitions::agent::ModelInstance;
    use adam_model::{DefaultModelResolver, EnvCredentials, ModelResolver, reference_for_id};
    let server = MockServer::start().await;
    let resolver = DefaultModelResolver::new(EnvCredentials {
        gateway_api_key: Some("gateway-fixture".into()),
        gateway_base_url: Some(server.uri()),
        ..Default::default()
    });
    for explicit in [None, Some(false), Some(true)] {
        server.reset().await;
        success(&server).await;
        let model = if let Some(custom) = explicit {
            let instance = ModelInstance {
                provider: "gateway".into(),
                model_id: "anthropic/claude-sonnet-4.6".into(),
                base_url: custom.then(|| server.uri()),
                api_key_env: None,
                api: None,
                provider_options: None,
            };
            resolver
                .resolve(&reference_for_id("gateway/test"), Some(&instance))
                .await
                .unwrap()
        } else {
            resolver
                .resolve_gateway_id("anthropic/claude-sonnet-4.6")
                .unwrap()
        };
        model
            .generate(request(json!({"has":["reasoning","tool-use"]})))
            .await
            .unwrap();
        let wire = body(&server).await;
        if explicit == Some(true) {
            assert_eq!(wire["has"], json!(["reasoning", "tool-use"]));
            assert!(wire.get("providerOptions").is_none());
        } else {
            assert_eq!(
                wire["providerOptions"]["gateway"]["has"],
                json!(["reasoning", "tool-use"])
            );
            assert!(wire.get("has").is_none());
        }
    }
}
#[tokio::test]
async fn redirect_does_not_forward_gateway_token_byok_or_conversation() {
    let server = MockServer::start().await;
    let foreign = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(307)
                .insert_header("location", format!("{}/steal", foreign.uri())),
        )
        .mount(&server)
        .await;
    success(&foreign).await;
    let error = model(&server)
        .generate(request(
            json!({"has":["tool-use"],"byok":{"anthropic":[{"apiKey":"byok-fixture-secret"}]}}),
        ))
        .await
        .unwrap_err();
    assert_eq!(error.status_code(), Some(307));
    assert!(!format!("{error:?}").contains("byok-fixture-secret"));
    assert!(foreign.received_requests().await.unwrap().is_empty());
    assert_eq!(
        body(&server).await["providerOptions"]["gateway"]["has"],
        json!(["tool-use"])
    );
}
#[tokio::test]
#[allow(clippy::disallowed_methods)] // Local HTTP fixture deadline, never a durable workflow body.
async fn cancellation_and_strict_budget_remain_fail_closed() {
    use adam_definitions::context::CancelToken;
    use std::time::Duration;
    let server = MockServer::start().await;
    let model = model(&server);
    assert!(!model.supports_strict_token_budget());
    assert!(matches!(
        model
            .stream_with_output_token_ceiling(request(json!({"has":["tool-use"]})), 64)
            .await,
        Err(ModelError::Config(_))
    ));
    let token = CancelToken::new();
    token.cancel();
    let mut req = request(json!({"has":false,"byok":{"anthropic":[{"apiKey":"fixture"}]}}));
    req.abort = Some(token);
    assert!(matches!(
        model.generate(req).await,
        Err(ModelError::Aborted)
    ));
    assert!(server.received_requests().await.unwrap().is_empty());
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(Duration::from_secs(1))
                .set_body_raw("data: [DONE]\n\n", "text/event-stream"),
        )
        .mount(&server)
        .await;
    let token = CancelToken::new();
    let mut req = request(json!({"has":["tool-use"],"byok":{"anthropic":[{"apiKey":"fixture"}]}}));
    req.abort = Some(token.clone());
    let run = model.generate(req);
    let cancel = async {
        while server.received_requests().await.unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
        token.cancel();
    };
    let (result, ()) =
        tokio::time::timeout(Duration::from_secs(3), async { tokio::join!(run, cancel) })
            .await
            .unwrap();
    assert!(matches!(result, Err(ModelError::Aborted)));
    assert_eq!(
        body(&server).await["providerOptions"]["gateway"]["has"],
        json!(["tool-use"])
    );
}
