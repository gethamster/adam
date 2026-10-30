//! Host credential ownership must precede static keys and refuse URL retargeting.
use adam_definitions::BoxFuture;
use adam_definitions::agent::{ModelApi, ModelInstance};
use adam_definitions::context::CancelToken;
use adam_model::model_auth::{
    host_source::install_host_credential_factory,
    protocol::{CredentialKind, DevelopmentModelCredential},
    transport::{ModelAuth, ModelCredentialSource},
};
use adam_model::providers::AnthropicModel;
use adam_model::{DefaultModelResolver, EnvCredentials, LanguageModel, ModelRequest, ModelResult};
use adam_protocol::ModelMessage;
use std::sync::Arc;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{header, method},
};
struct Source;
impl ModelCredentialSource for Source {
    fn resolve<'a>(
        &'a self,
        _: Option<&'a str>,
        _: Option<&'a CancelToken>,
    ) -> BoxFuture<'a, ModelResult<DevelopmentModelCredential>> {
        Box::pin(async {
            Ok(DevelopmentModelCredential::new(
                CredentialKind::Oidc,
                "host-token",
            ))
        })
    }
    fn retry_unauthorized(&self, _: &DevelopmentModelCredential) -> bool {
        true
    }
}
struct Reset;
impl Drop for Reset {
    fn drop(&mut self) {
        install_host_credential_factory(None);
    }
}
#[tokio::test]
async fn host_factory_prevents_retargeting_and_anthropic_uses_bearer() {
    install_host_credential_factory(Some(Arc::new(|provider| {
        matches!(provider, "openai" | "anthropic")
            .then(|| Arc::new(Source) as Arc<dyn ModelCredentialSource>)
    })));
    let _reset = Reset;
    let resolver = DefaultModelResolver::new(EnvCredentials::default());
    for provider in ["openai", "anthropic"] {
        let base = ModelInstance {
            provider: provider.into(),
            model_id: "test".into(),
            base_url: None,
            api_key_env: None,
            api: None,
            provider_options: None,
        };
        assert!(resolver.resolve_instance(&base).is_ok());
        assert!(
            resolver
                .resolve_gateway_id(&format!("{provider}/test"))
                .is_ok()
        );
        assert!(
            resolver
                .resolve_instance(&ModelInstance {
                    base_url: Some("https://evil.test/v1".into()),
                    ..base.clone()
                })
                .is_err()
        );
        assert!(
            resolver
                .resolve_instance(&ModelInstance {
                    api_key_env: Some("OTHER_KEY".into()),
                    ..base.clone()
                })
                .is_err()
        );
        assert!(
            resolver
                .resolve_instance(&ModelInstance {
                    api: Some(ModelApi::Completions),
                    ..base
                })
                .is_err()
        );
    }
    install_host_credential_factory(Some(Arc::new(|provider| {
        (provider == "openai").then(|| Arc::new(Source) as Arc<dyn ModelCredentialSource>)
    })));
    let static_resolver = DefaultModelResolver::new(EnvCredentials {
        anthropic_api_key: Some("must-not-use".into()),
        gateway_api_key: Some("must-not-use".into()),
        ..Default::default()
    });
    assert!(
        static_resolver
            .resolve_gateway_id("anthropic/test")
            .is_err()
    );
    assert!(static_resolver.resolve_gateway_id("groq/test").is_err());
    assert!(
        static_resolver
            .resolve_instance(&ModelInstance {
                provider: "anthropic".into(),
                model_id: "test".into(),
                base_url: None,
                api_key_env: None,
                api: None,
                provider_options: None
            })
            .is_err()
    );
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(header("authorization", "Bearer host-token"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw("data: {\"type\":\"message_stop\"}\n\n", "text/event-stream"),
        )
        .expect(1)
        .mount(&server)
        .await;
    let model = AnthropicModel::new("test", ModelAuth::Source(Arc::new(Source)))
        .with_base_url(server.uri());
    let _stream = model
        .stream(ModelRequest::new(vec![ModelMessage::user_text("hello")]))
        .await
        .unwrap();
    let requests = server.received_requests().await.unwrap();
    assert!(!requests[0].headers.contains_key("x-api-key"));
}
