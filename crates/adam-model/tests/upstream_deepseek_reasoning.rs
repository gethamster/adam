//! DeepSeek #22493/#22517/#22519: future reasoning protocol and legacy exceptions.
#![allow(clippy::result_large_err)]
use adam_model::providers::OpenAiChatModel;
use adam_model::{LanguageModel, ModelRequest};
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};
fn history() -> ModelRequest {
    ModelRequest::new(serde_json::from_value(json!([
        {"role":"user","content":"Hello"},
        {"role":"assistant","content":[{"type":"reasoning","text":"Prior "},{"type":"reasoning","text":"reasoning."},{"type":"text","text":"Hi"}]},
        {"role":"user","content":"Again"},
        {"role":"assistant","content":[{"type":"text","text":"Hello again"}]},
        {"role":"user","content":"Continue"},
        {"role":"assistant","content":[{"type":"reasoning","text":"Active reasoning."},{"type":"tool-call","toolCallId":"call","toolName":"lookup","input":{}}]},
    ])).unwrap())
}
async fn server() -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST")).respond_with(ResponseTemplate::new(200).set_body_raw(
        "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2}}\n\ndata: [DONE]\n\n", "text/event-stream"
    )).mount(&server).await;
    server
}
#[tokio::test]
async fn future_models_replay_every_reasoning_turn_and_legacy_models_keep_only_active_reasoning() {
    let server = server().await;
    for (provider, namespace) in [("deepseek.chat", "deepseek"), ("azure.deepseek", "azure")] {
        for (model_id, modern) in [
            ("deepseek-v5-pro", true),
            ("deepseek-v10-flash", true),
            ("deepseek-next", true),
            ("provider/deepseek-v5-pro", true),
            ("deepseek-v4-flash-vision-exp", true),
            ("deepseek-flash", true),
            ("deepseek-pro", true),
            ("DeepSeek-R1", true),
            ("deepseek-chat", false),
            ("deepseek-reasoner", false),
            ("deepseek-v3.2", false),
            ("provider/deepseek-v2.5", false),
            ("provider.deepseek-v3.2", false),
            ("deepseek-reasoner-extra", false),
            ("deepseek-v30", true),
            ("deepseek-chatty", true),
            ("prefixdeepseek-chat", true),
        ] {
            let request = history();
            let before = serde_json::to_value(&request.messages).unwrap();
            OpenAiChatModel::new(model_id, "fixture")
                .with_provider(provider, namespace)
                .with_base_url(server.uri())
                .generate(request.clone())
                .await
                .unwrap();
            assert_eq!(serde_json::to_value(&request.messages).unwrap(), before);
            let calls = server.received_requests().await.unwrap();
            let body: Value = serde_json::from_slice(&calls.last().unwrap().body).unwrap();
            let messages = &body["messages"];
            if modern {
                assert_eq!(
                    messages[1]["reasoning_content"], "Prior reasoning.",
                    "{model_id}"
                );
                assert_eq!(messages[3]["reasoning_content"], "", "{model_id}");
            } else {
                assert!(messages[1].get("reasoning_content").is_none(), "{model_id}");
                assert!(messages[3].get("reasoning_content").is_none(), "{model_id}");
            }
            assert_eq!(
                messages[5]["reasoning_content"], "Active reasoning.",
                "{model_id}"
            );
            assert_eq!(messages[5]["content"], "");
            assert_eq!(messages[5]["tool_calls"][0]["id"], "call");
        }
    }
}
#[tokio::test]
async fn thinking_defaults_remove_sampling_only_when_supported_and_enabled() {
    let server = server().await;
    for (provider, model_id, thinking, omit_sampling) in [
        ("deepseek.chat", "deepseek-next", None, true),
        ("deepseek.chat", "deepseek-chat", None, false),
        ("deepseek.chat", "deepseek-reasoner", None, true),
        ("deepseek.chat", "deepseek-v3.2", None, false),
        ("deepseek.chat", "deepseek-next", Some("disabled"), false),
        ("deepseek.chat", "deepseek-chat", Some("enabled"), true),
        ("azure.deepseek", "DeepSeek-R1", None, false),
        (
            "azure.deepseek",
            "custom-deployment",
            Some("enabled"),
            false,
        ),
    ] {
        let namespace = if provider == "azure.deepseek" {
            "azure"
        } else {
            "deepseek"
        };
        let mut req = history();
        req.temperature = Some(0.2);
        let mut options = json!({"top_p":0.8});
        if let Some(thinking) = thinking {
            options["thinking"] = json!({"type":thinking});
        }
        req.provider_options = json!({(namespace):options}).as_object().cloned();
        let result = OpenAiChatModel::new(model_id, "fixture")
            .with_provider(provider, namespace)
            .with_base_url(server.uri())
            .generate(req)
            .await
            .unwrap();
        let calls = server.received_requests().await.unwrap();
        let body: Value = serde_json::from_slice(&calls.last().unwrap().body).unwrap();
        assert_eq!(
            body.get("temperature").is_none(),
            omit_sampling,
            "{provider}/{model_id}/{thinking:?}"
        );
        assert_eq!(body.get("top_p").is_none(), omit_sampling);
        assert_eq!(
            result.warnings.iter().any(|w| w.contains("temperature")),
            omit_sampling
        );
        if provider == "azure.deepseek" {
            assert!(body.get("thinking").is_none());
        }
    }
}
#[test]
fn generic_chat_does_not_acquire_deepseek_reasoning_requirements() {
    let body = OpenAiChatModel::new("deepseek-next", "fixture")
        .build_body(&history())
        .unwrap();
    assert!(body["messages"][1].get("reasoning_content").is_none());
}

#[tokio::test]
async fn native_constructor_and_resolver_keep_deepseek_and_azure_credentials_separate() {
    use adam_definitions::agent::{ModelApi, ModelInstance};
    use adam_model::providers::DeepSeekModel;
    use adam_model::{DefaultModelResolver, EnvCredentials};
    let direct = DeepSeekModel::new("deepseek-next", "fixture");
    assert_eq!(direct.provider(), "deepseek.chat");
    assert_eq!(direct.base_url(), "https://api.deepseek.com");
    assert!(!direct.supports_strict_token_budget());
    let resolver = DefaultModelResolver::new(EnvCredentials {
        extra: [
            ("DEEPSEEK_API_KEY".into(), "deepseek-fixture".into()),
            ("AZURE_API_KEY".into(), "azure-fixture".into()),
        ]
        .into(),
        ..Default::default()
    });
    let bare = resolver
        .resolve_gateway_id("deepseek/deepseek-next")
        .unwrap();
    assert_eq!(bare.provider(), "deepseek.chat");
    let gateway = DefaultModelResolver::new(EnvCredentials {
        gateway_api_key: Some("gateway-fixture".into()),
        extra: [("DEEPSEEK_API_KEY".into(), "deepseek-fixture".into())].into(),
        ..Default::default()
    });
    assert_eq!(
        gateway
            .resolve_gateway_id("deepseek/deepseek-next")
            .unwrap()
            .provider(),
        "gateway"
    );
    for provider in ["deepseek.chat", "azure.deepseek"] {
        assert!(
            resolver
                .resolve_instance(&ModelInstance {
                    provider: provider.into(),
                    model_id: "deployment".into(),
                    base_url: Some("https://example.test/v1".into()),
                    api_key_env: None,
                    api: Some(ModelApi::Responses),
                    provider_options: None
                })
                .is_err()
        );
        assert!(
            resolver
                .resolve_instance(&ModelInstance {
                    provider: provider.into(),
                    model_id: "deployment".into(),
                    base_url: Some("https://example.test/v1".into()),
                    api_key_env: Some("MISSING_OVERRIDE".into()),
                    api: None,
                    provider_options: None
                })
                .is_err()
        );
    }
    let server = server().await;
    for (provider, expected_header, expected_key) in [
        ("deepseek.chat", "authorization", "Bearer deepseek-fixture"),
        ("azure.deepseek", "api-key", "azure-fixture"),
    ] {
        let model = resolver
            .resolve_instance(&ModelInstance {
                provider: provider.into(),
                model_id: "custom-deployment".into(),
                base_url: Some(server.uri()),
                api_key_env: None,
                api: Some(ModelApi::ChatCompletions),
                provider_options: None,
            })
            .unwrap();
        assert_eq!(model.provider(), provider);
        model.generate(history()).await.unwrap();
        let calls = server.received_requests().await.unwrap();
        let call = calls.last().unwrap();
        assert_eq!(call.headers.get(expected_header).unwrap(), expected_key);
        assert!(
            call.headers
                .get(if expected_header == "api-key" {
                    "authorization"
                } else {
                    "api-key"
                })
                .is_none()
        );
        assert_eq!(call.url.path(), "/chat/completions");
    }
    let missing = DefaultModelResolver::new(EnvCredentials::default());
    assert!(
        missing
            .resolve_gateway_id("deepseek/deepseek-next")
            .is_err()
    );
    assert!(
        resolver
            .resolve_instance(&ModelInstance {
                provider: "azure.deepseek".into(),
                model_id: "deployment".into(),
                base_url: None,
                api_key_env: None,
                api: None,
                provider_options: None
            })
            .is_err()
    );
}

#[test]
fn native_thinking_effort_and_invalid_options_have_explicit_precedence() {
    use adam_definitions::agent::Reasoning;
    use adam_model::providers::DeepSeekModel;
    let model = DeepSeekModel::new("deepseek-next", "fixture");
    for (reasoning, expected) in [
        (Reasoning::Minimal, "low"),
        (Reasoning::Low, "low"),
        (Reasoning::Medium, "high"),
        (Reasoning::High, "high"),
        (Reasoning::Xhigh, "max"),
        (Reasoning::Max, "max"),
    ] {
        let mut req = history();
        req.reasoning = Some(reasoning);
        req.max_output_tokens = Some(19);
        let body = model.build_body(&req).unwrap();
        assert_eq!(body["thinking"]["type"], "enabled");
        assert_eq!(body["reasoning_effort"], expected);
        assert_eq!(body["max_tokens"], 19);
        assert!(body.get("max_completion_tokens").is_none());
    }
    let mut req = history();
    req.reasoning = Some(Reasoning::Low);
    req.provider_options =
        json!({"deepseek":{"reasoningEffort":"medium","thinking":{"type":"adaptive"}}})
            .as_object()
            .cloned();
    let body = model.build_body(&req).unwrap();
    assert_eq!(body["reasoning_effort"], "high");
    assert_eq!(body["thinking"], json!({"type":"enabled"}));
    req.provider_options =
        json!({"deepseek":{"thinking":{"type":"disabled"},"reasoningEffort":"max"}})
            .as_object()
            .cloned();
    let body = model.build_body(&req).unwrap();
    assert!(body.get("reasoning_effort").is_none());
    for invalid in [
        json!({"thinking":true}),
        json!({"thinking":{"type":"invalid"}}),
        json!({"reasoningEffort":7}),
        json!({"reasoningEffort":"unsupported"}),
        json!({"reasoningEffort":"low","reasoning_effort":"high"}),
    ] {
        req.provider_options = json!({"deepseek":invalid}).as_object().cloned();
        assert!(matches!(
            model.build_body(&req),
            Err(adam_model::ModelError::Config(_))
        ));
    }
}

#[tokio::test]
async fn generated_reasoning_survives_serialized_history_and_the_next_native_request() {
    use adam_model::{GeneratedPart, providers::DeepSeekModel};
    let server = MockServer::start().await;
    Mock::given(method("POST")).respond_with(ResponseTemplate::new(200).set_body_raw(
        "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"generated prior\"}}]}\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"answer\"},\"finish_reason\":\"stop\"}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2}}\n\ndata: [DONE]\n\n", "text/event-stream"
    )).mount(&server).await;
    let model = DeepSeekModel::new("deepseek-next", "fixture").with_base_url(server.uri());
    let result = model
        .generate(ModelRequest::new(vec![
            adam_protocol::ModelMessage::user_text("Hello"),
        ]))
        .await
        .unwrap();
    let assistant: Vec<_> = result
        .content
        .iter()
        .map(|part| match part {
            GeneratedPart::Text { text, .. } => json!({"type":"text","text":text}),
            GeneratedPart::Reasoning { text, .. } => json!({"type":"reasoning","text":text}),
            _ => panic!("unexpected part"),
        })
        .collect();
    let history = json!([{"role":"user","content":"Hello"},{"role":"assistant","content":assistant},{"role":"user","content":"Again"}]);
    let restored = serde_json::from_slice(&serde_json::to_vec(&history).unwrap()).unwrap();
    model.generate(ModelRequest::new(restored)).await.unwrap();
    let calls = server.received_requests().await.unwrap();
    assert_eq!(calls.len(), 2);
    let body: Value = serde_json::from_slice(&calls[1].body).unwrap();
    assert_eq!(body["messages"][1]["reasoning_content"], "generated prior");
    assert_eq!(body["messages"][1]["content"], "answer");
}

#[tokio::test]
async fn native_deepseek_credentials_and_conversation_never_follow_foreign_redirects() {
    use adam_model::providers::DeepSeekModel;
    let origin = MockServer::start().await;
    let foreign = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(307)
                .insert_header("Location", format!("{}/capture", foreign.uri())),
        )
        .mount(&origin)
        .await;
    for model in [
        DeepSeekModel::new("deepseek-next", "direct-fixture").with_base_url(origin.uri()),
        DeepSeekModel::azure("custom-deployment", "azure-fixture", origin.uri()),
    ] {
        assert!(matches!(
            model.generate(history()).await,
            Err(adam_model::ModelError::ApiCall { status: 307, .. })
        ));
    }
    assert_eq!(origin.received_requests().await.unwrap().len(), 2);
    assert!(foreign.received_requests().await.unwrap().is_empty());
}
