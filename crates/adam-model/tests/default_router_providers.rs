//! Built-in routers keep their own credentials, model namespaces, and Chat transport.
#![allow(clippy::result_large_err)]

use adam_definitions::agent::{ModelApi, ModelInstance};
use adam_model::resolve::{DefaultModelResolver, EnvCredentials};
use adam_model::{ModelError, ModelRequest};
use adam_protocol::ModelMessage;
use serde_json::{Value, json};
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn credentials() -> EnvCredentials {
    EnvCredentials {
        gateway_api_key: Some("unrelated-gateway-key".into()),
        local_gateway: true,
        extra: [
            ("OPENROUTER_API_KEY".into(), "openrouter-key".into()),
            ("TUARA_API_KEY".into(), "tuara-key".into()),
        ]
        .into(),
        ..Default::default()
    }
}

fn instance(provider: &str) -> ModelInstance {
    ModelInstance {
        provider: provider.into(),
        model_id: "openai/gpt-oss-120b".into(),
        base_url: None,
        api_key_env: None,
        api: None,
        provider_options: None,
    }
}

#[test]
fn explicit_routers_are_available_without_custom_configuration_and_override_gateway() {
    let resolver = DefaultModelResolver::new(credentials());
    for provider in ["openrouter", "tuara"] {
        let model = resolver
            .resolve_gateway_id(&format!("{provider}/openai/gpt-oss-120b"))
            .unwrap();
        assert_eq!(model.provider(), format!("{provider}.chat"));
        assert_eq!(model.model_id(), "openai/gpt-oss-120b");
        for identity in [provider.to_string(), format!("{provider}.chat")] {
            let model = resolver.resolve_instance(&instance(&identity)).unwrap();
            assert_eq!(model.provider(), format!("{provider}.chat"));
            assert_eq!(model.model_id(), "openai/gpt-oss-120b");
        }
    }
}

#[test]
fn selected_router_receives_the_complete_authored_id_and_explicit_router_wins() {
    for provider in ["openrouter", "tuara"] {
        let mut credentials = credentials();
        credentials
            .extra
            .insert("EVE_MODEL_CONNECTION".into(), provider.into());
        let resolver = DefaultModelResolver::new(credentials);
        let model = resolver
            .resolve_gateway_id("anthropic/claude-sonnet-5")
            .unwrap();
        assert_eq!(model.provider(), format!("{provider}.chat"));
        assert_eq!(model.model_id(), "anthropic/claude-sonnet-5");
        let model = resolver
            .resolve_gateway_id("openrouter/openai/gpt-oss-120b")
            .unwrap();
        assert_eq!(model.provider(), "openrouter.chat");
        assert_eq!(model.model_id(), "openai/gpt-oss-120b");
    }
}

#[test]
fn routers_require_their_own_key_and_reject_incompatible_apis() {
    let resolver = DefaultModelResolver::new(EnvCredentials {
        gateway_api_key: Some("unrelated-gateway-key".into()),
        local_gateway: true,
        ..Default::default()
    });
    for (provider, key) in [
        ("openrouter", "OPENROUTER_API_KEY"),
        ("tuara", "TUARA_API_KEY"),
    ] {
        let error = match resolver.resolve_instance(&instance(provider)) {
            Err(error) => error,
            Ok(_) => panic!("{provider} must require its own credential"),
        };
        assert!(error.to_string().contains(key), "{error}");
        assert!(
            resolver
                .resolve_gateway_id(&format!("{provider}/openai/gpt-oss-120b"))
                .is_err()
        );
        let mut instance = instance(provider);
        instance.api = Some(ModelApi::Responses);
        assert!(matches!(
            DefaultModelResolver::new(credentials()).resolve_instance(&instance),
            Err(ModelError::Config(_))
        ));
    }
}

#[tokio::test]
async fn routers_send_namespaced_ids_and_separate_bearer_keys_to_chat_endpoints() {
    for provider in ["openrouter", "tuara"] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .and(header("authorization", format!("Bearer {provider}-key")))
            .respond_with(ResponseTemplate::new(200).set_body_raw(
                "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n",
                "text/event-stream",
            ))
            .expect(1)
            .mount(&server).await;
        let mut instance = instance(provider);
        instance.base_url = Some(format!("{}/v1", server.uri()));
        let model = DefaultModelResolver::new(credentials())
            .resolve_instance(&instance)
            .unwrap();
        let mut request = ModelRequest::new(vec![ModelMessage::user_text("hello")]);
        request.provider_options = json!({provider: {"temperature": 0.2}}).as_object().cloned();
        assert_eq!(model.generate(request).await.unwrap().text(), "ok");
        let requests = server.received_requests().await.unwrap();
        let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
        assert_eq!(body["model"], "openai/gpt-oss-120b");
        assert_eq!(body["temperature"], 0.2);
        assert!(!String::from_utf8_lossy(&requests[0].body).contains("-key"));
    }
}
