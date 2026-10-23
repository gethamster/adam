//! Azure authored factories compile into deployment-aware native model instances.
use adam::models::azure::{Azure, AzureLanguageModelSettings, AzureProviderSettings};
use adam_compiler::model_catalog::EmptyModelCatalog;
use adam_compiler::normalize_agent_config::{
    NormalizeModelInput, normalize_authored_model_reference,
};
use adam_definitions::agent::{ModelApi, StaticModel};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_model::ModelRequest;
use adam_model::resolve::{DefaultModelResolver, EnvCredentials};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

#[tokio::test]
async fn authored_azure_identity_compiler_and_real_http_distinguish_omitted_nullish_empty_override()
{
    let server = MockServer::start().await;
    let factory = Azure::new(AzureProviderSettings {
        base_url: Some(server.uri()),
        ..Default::default()
    })
    .with_api_key_env("AZURE_AUTHORING_TEST_KEY");
    let resolver = DefaultModelResolver::new(EnvCredentials {
        extra: BTreeMap::from([("AZURE_AUTHORING_TEST_KEY".into(), "authoring-key".into())]),
        ..Default::default()
    });
    let source = ModuleSourceRef::new("azure-authoring", "agents/azure.rs");
    for settings in [
        None,
        Some(json!({})),
        Some(json!({"modelId":null})),
        Some(json!({"modelId":""})),
        Some(json!({"modelId":"gpt-5"})),
    ] {
        let settings: Option<AzureLanguageModelSettings> =
            settings.map(|value| serde_json::from_value(value).unwrap());
        for api in [
            ModelApi::Responses,
            ModelApi::ChatCompletions,
            ModelApi::Completions,
        ] {
            server.reset().await;
            Mock::given(method("POST")).respond_with(ResponseTemplate::new(200).set_body_json(json!({"id":"id","model":"response-model","created":1,"created_at":1,"status":"completed","output":[],"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"text":"ok","finish_reason":"stop"}],"usage":{"input_tokens":1,"output_tokens":1,"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}))).mount(&server).await;
            let authored = match api {
                ModelApi::Responses => factory.responses("production-deployment", settings.clone()),
                ModelApi::ChatCompletions => {
                    factory.chat("production-deployment", settings.clone())
                }
                ModelApi::Completions => {
                    factory.completion("production-deployment", settings.clone())
                }
                _ => unreachable!(),
            }
            .unwrap();
            let expected = settings
                .as_ref()
                .and_then(|s| s.model_id.as_deref())
                .unwrap_or("production-deployment");
            let compiled = normalize_authored_model_reference(NormalizeModelInput {
                model_catalog: &EmptyModelCatalog,
                purpose: "authored Azure model",
                context_window_tokens: Some(8192),
                provider_options: None,
                source: Some(&source),
                source_path: None,
                value: &authored,
            })
            .unwrap();
            assert_eq!(compiled.id, format!("azure/{expected}"));
            let StaticModel::Instance(descriptor) = authored else {
                panic!("instance")
            };
            assert_eq!(descriptor.model_id, expected);
            assert_eq!(
                descriptor.provider_options.as_ref().unwrap()["azure"]["deploymentId"],
                "production-deployment"
            );
            let model = resolver.resolve_instance(&descriptor).unwrap();
            assert_eq!(model.model_id(), expected);
            let mut request =
                ModelRequest::new(vec![adam_protocol::ModelMessage::user_text("hello")]);
            request.provider_options =
                serde_json::from_value(json!({"azure":{"stream":false},"openai":{"stream":false}}))
                    .unwrap();
            request.temperature = Some(0.5);
            let result = model.generate(request).await.unwrap();
            assert_eq!(result.response.model_id.as_deref(), Some("response-model"));
            let calls = server.received_requests().await.unwrap();
            let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
            assert_eq!(body["model"], "production-deployment");
            assert!(body.get("deploymentId").is_none());
            assert!(body.get("modelId").is_none());
        }
    }
}

#[test]
fn azure_factory_aliases_auth_names_and_empty_deployment_validation_are_serializable() {
    let factory = Azure::default();
    let expected = factory.responses("deployment", None).unwrap();
    assert_eq!(factory.model("deployment", None).unwrap(), expected);
    assert_eq!(
        factory.language_model("deployment", None).unwrap(),
        expected
    );
    assert_eq!(adam::models::azure("deployment").unwrap(), expected);
    for result in [
        factory.model("", None),
        factory.chat("", None),
        factory.completion("", None),
    ] {
        assert!(result.is_err());
    }
    assert!(
        factory
            .with_api_key_env("KEY_NAME")
            .with_token_env("TOKEN_NAME")
            .model("deployment", None)
            .is_err()
    );
    let authored = Azure::default()
        .with_token_env("TOKEN_NAME")
        .chat("deployment", None)
        .unwrap();
    let encoded = serde_json::to_string(&authored).unwrap();
    assert!(encoded.contains("TOKEN_NAME"));
    assert!(!encoded.contains("Bearer"));
}
