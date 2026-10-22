//! Additive native Mistral foundation for AI #21744/#21745. Old descriptors stay compatible.
#![allow(clippy::result_large_err)]

use std::collections::BTreeMap;

use adam_definitions::agent::{ModelApi, ModelInstance};
use adam_model::ModelRequest;
use adam_model::resolve::{DefaultModelResolver, EnvCredentials};
use adam_protocol::ModelMessage;
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

fn credentials() -> EnvCredentials {
    EnvCredentials {
        extra: BTreeMap::from([("MISTRAL_API_KEY".into(), "native-fixture".into())]),
        ..Default::default()
    }
}

fn instance(provider: &str) -> ModelInstance {
    ModelInstance {
        provider: provider.into(),
        model_id: "mistral-large-latest".into(),
        base_url: None,
        api_key_env: None,
        api: None,
        provider_options: None,
    }
}

#[test]
fn native_no_base_instances_and_direct_ids_resolve_without_changing_identity() {
    let resolver = DefaultModelResolver::new(credentials());
    for provider in ["mistral", "mistral.chat"] {
        for api in [None, Some(ModelApi::ChatCompletions)] {
            let authored = ModelInstance {
                api,
                ..instance(provider)
            };
            let replayed: ModelInstance =
                serde_json::from_slice(&serde_json::to_vec(&authored).unwrap()).unwrap();
            let resolved = resolver.resolve_instance(&replayed).unwrap();
            assert_eq!(resolved.provider(), "mistral.chat");
            assert_eq!(resolved.model_id(), "mistral-large-latest");
            assert!(!resolved.supports_strict_token_budget());
        }
    }
    let resolved = resolver
        .resolve_gateway_id("mistral/mistral-large-latest")
        .unwrap();
    assert_eq!(resolved.provider(), "mistral.chat");
    assert_eq!(resolved.model_id(), "mistral-large-latest");
}

#[test]
fn existing_explicit_and_local_gateway_routes_win_even_with_a_mistral_key() {
    let explicit = DefaultModelResolver::new(EnvCredentials {
        gateway_api_key: Some("gateway-fixture".into()),
        ..credentials()
    });
    let local = DefaultModelResolver::new(EnvCredentials {
        local_gateway: true,
        ..credentials()
    });
    for resolver in [explicit, local] {
        let model = resolver
            .resolve_gateway_id("mistral/mistral-large-latest")
            .unwrap();
        assert_eq!(model.provider(), "gateway");
        assert_eq!(model.model_id(), "mistral/mistral-large-latest");
    }
}

#[test]
fn new_native_resolution_requires_its_selected_key_and_supported_api() {
    let resolver = DefaultModelResolver::new(credentials());
    let mut selected = instance("mistral.chat");
    selected.api_key_env = Some("MISSING_SELECTED_KEY".into());
    let error = resolver.resolve_instance(&selected).err().unwrap();
    assert!(error.to_string().contains("MISSING_SELECTED_KEY"));
    for provider in ["mistral.conversation", "mistral.embedding"] {
        assert!(resolver.resolve_instance(&instance(provider)).is_err());
    }
    for api in [ModelApi::Responses, ModelApi::Messages, ModelApi::Gemini] {
        assert!(
            resolver
                .resolve_instance(&ModelInstance {
                    api: Some(api),
                    ..instance("mistral")
                })
                .is_err()
        );
    }
    assert!(
        DefaultModelResolver::new(EnvCredentials::default())
            .resolve_gateway_id("mistral/mistral-large-latest")
            .is_err()
    );
}

#[tokio::test]
async fn replayed_explicit_base_descriptors_keep_generic_payload_and_selected_credentials() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"error"}],
            "usage":{"prompt_tokens":3,"completion_tokens":1}
        })))
        .mount(&server)
        .await;
    let resolver = DefaultModelResolver::new(EnvCredentials {
        extra: BTreeMap::from([
            ("MISTRAL_API_KEY".into(), "ambient-must-not-rebind".into()),
            ("SELECTED_COMPAT_KEY".into(), "explicit-fixture".into()),
        ]),
        ..Default::default()
    });
    // Both IDs already use this generic path; a suffix must not reinterpret old history.
    for provider in ["mistral", "mistral.chat", "mistral.conversation"] {
        for selected in ["SELECTED_COMPAT_KEY", "MISSING_COMPAT_KEY"] {
            let authored = ModelInstance {
                base_url: Some(server.uri()),
                api_key_env: Some(selected.into()),
                ..instance(provider)
            };
            let replayed: ModelInstance =
                serde_json::from_slice(&serde_json::to_vec(&authored).unwrap()).unwrap();
            let model = resolver.resolve_instance(&replayed).unwrap();
            assert_eq!(model.provider(), "mistral.chat");
            let mut request = ModelRequest::new(serde_json::from_value(json!([
                {"role":"system","content":"Policy"},
                {"role":"assistant","content":[{"type":"tool-call","toolCallId":"old-call","toolName":"lookup","input":{},"providerOptions":{"openaiChat":{"extraContent":{"google":{"thought_signature":"opaque"}}}}}]},
                {"role":"tool","content":[{"type":"tool-result","toolCallId":"old-call","toolName":"lookup","output":{"type":"text","value":"ok"}}]}
            ])).unwrap());
            request.messages.push(ModelMessage::user_text("Continue"));
            request.provider_options =
                json!({"mistral":{"stream":false,"structuredOutputs":false}})
                    .as_object()
                    .cloned();
            let result = model.generate(request).await.unwrap();
            assert_eq!(result.finish_reason, Some(adam_model::FinishReason::Other));
            let requests = server.received_requests().await.unwrap();
            let sent = requests.last().unwrap();
            let body: Value = serde_json::from_slice(&sent.body).unwrap();
            assert_eq!(
                body["messages"][0],
                json!({"role":"system","content":"Policy"})
            );
            assert_eq!(
                body["messages"][1]["tool_calls"][0]["extra_content"],
                json!({"google":{"thought_signature":"opaque"}})
            );
            assert_eq!(body["structuredOutputs"], false);
            let auth = sent
                .headers
                .get("authorization")
                .map(|v| v.to_str().unwrap())
                .unwrap_or("");
            assert_eq!(
                auth.trim_end(),
                if selected == "SELECTED_COMPAT_KEY" {
                    "Bearer explicit-fixture"
                } else {
                    "Bearer"
                }
            );
            assert!(!auth.contains("ambient"));
        }
    }
}
